package com.patchcraft.runtime.gateway;

import com.patchcraft.runtime.common.exception.RateLimitExceededException;

import java.time.Clock;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe per-tenant Token Bucket rate limiter enforcing tenant RPM quotas.
 */
public class TenantTokenBucketLimiter implements TenantRateLimiter {
    private final double capacity;
    private final double refillPerSecond;
    private final Clock clock;
    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    public TenantTokenBucketLimiter(int requestsPerMinute) {
        this(requestsPerMinute, Clock.systemUTC());
    }

    public TenantTokenBucketLimiter(int requestsPerMinute, Clock clock) {
        this.capacity = Math.max(1, requestsPerMinute);
        this.refillPerSecond = this.capacity / 60.0;
        this.clock = clock;
    }

    public void checkAndConsume(String tenantId) {
        String key = (tenantId == null || tenantId.isBlank()) ? "anonymous" : tenantId;
        Bucket bucket = buckets.computeIfAbsent(key, k -> new Bucket(capacity, clock.millis()));
        long retryAfter = bucket.tryConsume(refillPerSecond, capacity, clock.millis());
        if (retryAfter > 0) {
            throw new RateLimitExceededException(key, retryAfter);
        }
    }

    private static final class Bucket {
        private double tokens;
        private long lastRefillMillis;

        Bucket(double initialTokens, long nowMillis) {
            this.tokens = initialTokens;
            this.lastRefillMillis = nowMillis;
        }

        synchronized long tryConsume(double refillPerSecond, double capacity, long nowMillis) {
            if (nowMillis > lastRefillMillis) {
                double elapsedSec = (nowMillis - lastRefillMillis) / 1000.0;
                tokens = Math.min(capacity, tokens + elapsedSec * refillPerSecond);
                lastRefillMillis = nowMillis;
            }
            if (tokens >= 1.0) {
                tokens -= 1.0;
                return 0L;
            }
            double deficit = 1.0 - tokens;
            return Math.max(1L, (long) Math.ceil(deficit / Math.max(0.001, refillPerSecond)));
        }
    }
}
