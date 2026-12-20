package com.patchcraft.runtime.gateway;

/**
 * Per-tenant RPM rate limiter interface implemented by in-memory Token Bucket (local dev)
 * and atomic Redis Lua Token Bucket (multi-node prod clusters).
 */
@FunctionalInterface
public interface TenantRateLimiter {
    void checkAndConsume(String tenantId);

    default void checkAndConsume(String tenantId, int rpmOverride) {
        checkAndConsume(tenantId);
    }
}
