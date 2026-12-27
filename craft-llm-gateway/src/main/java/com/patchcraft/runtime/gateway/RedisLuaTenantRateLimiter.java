package com.patchcraft.runtime.gateway;

import com.patchcraft.runtime.common.exception.RateLimitExceededException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Clock;
import java.util.List;

/**
 * Distributed multi-node per-tenant Token Bucket rate limiter backed by an atomic Redis Lua script.
 * Executes refill, consumption, TTL expiry, and Retry-After calculation in a single Redis RTT
 * with zero race conditions across horizontally scaled CraftRuntime instances.
 */
public class RedisLuaTenantRateLimiter implements TenantRateLimiter {

    private static final String TOKEN_BUCKET_LUA = """
            local key = KEYS[1]
            local capacity = tonumber(ARGV[1])
            local refill_per_ms = tonumber(ARGV[2])
            local now_ms = tonumber(ARGV[3])
            local ttl_ms = tonumber(ARGV[4])

            local data = redis.call('HMGET', key, 'tokens', 'ts')
            local tokens = tonumber(data[1])
            local last_ts = tonumber(data[2])

            if tokens == nil or last_ts == nil then
              tokens = capacity
              last_ts = now_ms
            elseif now_ms > last_ts then
              local elapsed = now_ms - last_ts
              tokens = math.min(capacity, tokens + (elapsed * refill_per_ms))
              last_ts = now_ms
            end

            if tokens >= 1.0 then
              tokens = tokens - 1.0
              redis.call('HMSET', key, 'tokens', tostring(tokens), 'ts', tostring(last_ts))
              redis.call('PEXPIRE', key, ttl_ms)
              return {1, 0, math.floor(tokens)}
            else
              local deficit = 1.0 - tokens
              local retry_sec = math.max(1, math.ceil(deficit / math.max(0.000001, refill_per_ms * 1000.0)))
              redis.call('HMSET', key, 'tokens', tostring(tokens), 'ts', tostring(last_ts))
              redis.call('PEXPIRE', key, ttl_ms)
              return {0, retry_sec, 0}
            end
            """;

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<List> script;
    private final double capacity;
    private final double refillPerMs;
    private final long keyTtlMs;
    private final Clock clock;

    public RedisLuaTenantRateLimiter(StringRedisTemplate redisTemplate, int requestsPerMinute) {
        this(redisTemplate, requestsPerMinute, Clock.systemUTC());
    }

    public RedisLuaTenantRateLimiter(StringRedisTemplate redisTemplate, int requestsPerMinute, Clock clock) {
        this.redisTemplate = redisTemplate;
        this.capacity = Math.max(1, requestsPerMinute);
        this.refillPerMs = this.capacity / 60_000.0;
        this.keyTtlMs = 120_000L;
        this.clock = clock;

        this.script = new DefaultRedisScript<>();
        this.script.setScriptText(TOKEN_BUCKET_LUA);
        this.script.setResultType(List.class);
    }

    @Override
    public void checkAndConsume(String tenantId) {
        checkAndConsume(tenantId, (int) capacity);
    }

    @Override
    public void checkAndConsume(String tenantId, int rpmOverride) {
        checkAndConsumeWithStatus(tenantId, rpmOverride);
    }

    @Override
    @SuppressWarnings("unchecked")
    public RateLimitStatus checkAndConsumeWithStatus(String tenantId, int rpmOverride) {
        String keySuffix = (tenantId == null || tenantId.isBlank()) ? "anonymous" : tenantId.trim();
        String redisKey = "craft:rl:tenant:" + keySuffix;
        double effectiveCap = rpmOverride > 0 ? rpmOverride : capacity;
        double effectiveRefillPerMs = effectiveCap / 60_000.0;

        List<Long> result = (List<Long>) redisTemplate.execute(
                script,
                List.of(redisKey),
                String.valueOf(effectiveCap),
                String.valueOf(effectiveRefillPerMs),
                String.valueOf(clock.millis()),
                String.valueOf(keyTtlMs)
        );

        int capInt = (int) Math.round(effectiveCap);
        if (result == null || result.size() < 2) {
            return new RateLimitStatus(capInt, -1);
        }
        long allowed = result.get(0);
        long retryAfter = result.get(1);
        if (allowed == 0L) {
            throw new RateLimitExceededException(keySuffix, Math.max(1L, retryAfter));
        }
        int remaining = result.size() >= 3 ? (int) Math.max(0L, result.get(2)) : -1;
        return new RateLimitStatus(capInt, remaining);
    }
}
