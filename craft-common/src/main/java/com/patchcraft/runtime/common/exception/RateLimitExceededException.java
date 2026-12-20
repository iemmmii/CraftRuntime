package com.patchcraft.runtime.common.exception;

public class RateLimitExceededException extends CraftRuntimeException {
    private final String tenantId;
    private final long retryAfterSeconds;

    public RateLimitExceededException(String tenantId, long retryAfterSeconds) {
        super("Rate limit exceeded for tenant " + tenantId + "; retry after " + retryAfterSeconds + "s");
        this.tenantId = tenantId;
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public String getTenantId() {
        return tenantId;
    }

    public long getRetryAfterSeconds() {
        return retryAfterSeconds;
    }
}
