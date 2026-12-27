package com.patchcraft.runtime.gateway;

/**
 * Per-tenant RPM rate limiter interface implemented by in-memory Token Bucket (local dev)
 * and atomic Redis Lua Token Bucket (multi-node prod clusters).
 */
@FunctionalInterface
public interface TenantRateLimiter {
    record RateLimitStatus(int limit, int remaining) {}

    void checkAndConsume(String tenantId);

    default void checkAndConsume(String tenantId, int rpmOverride) {
        checkAndConsume(tenantId);
    }

    default RateLimitStatus checkAndConsumeWithStatus(String tenantId, int rpmOverride) {
        if (rpmOverride > 0) {
            checkAndConsume(tenantId, rpmOverride);
            return new RateLimitStatus(rpmOverride, -1);
        }
        checkAndConsume(tenantId);
        return new RateLimitStatus(-1, -1);
    }
}
