package com.patchcraft.runtime.orchestrator.lock;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Multi-pod production Redis lease lock using atomic `SET key ownerToken NX PX ttlMs`
 * for acquisition and an atomic Lua compare-and-delete script for safe owner-fenced release.
 */
public class RedisDistributedLeaseLock implements DistributedLeaseLock {

    private static final String COMPARE_AND_DELETE_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
              return redis.call('DEL', KEYS[1])
            else
              return 0
            end
            """;

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<Long> unlockScript;

    public RedisDistributedLeaseLock(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
        this.unlockScript = new DefaultRedisScript<>();
        this.unlockScript.setScriptText(COMPARE_AND_DELETE_LUA);
        this.unlockScript.setResultType(Long.class);
    }

    @Override
    public Optional<String> tryAcquire(String lockKey, Duration leaseTtl) {
        if (lockKey == null || lockKey.isBlank()) {
            throw new IllegalArgumentException("lockKey must not be blank");
        }
        Duration effectiveTtl = (leaseTtl == null || leaseTtl.toMillis() < 100L)
                ? Duration.ofSeconds(30)
                : leaseTtl;
        String ownerToken = "lease_" + UUID.randomUUID().toString().replace("-", "");
        Boolean ok = redisTemplate.opsForValue().setIfAbsent(lockKey.trim(), ownerToken, effectiveTtl);
        return Boolean.TRUE.equals(ok) ? Optional.of(ownerToken) : Optional.empty();
    }

    @Override
    public boolean release(String lockKey, String ownerToken) {
        if (lockKey == null || ownerToken == null) {
            return false;
        }
        Long deleted = redisTemplate.execute(unlockScript, List.of(lockKey.trim()), ownerToken);
        return deleted != null && deleted > 0L;
    }
}
