package com.patchcraft.runtime.common.exception;

public class TenantSuspendedException extends CraftRuntimeException {
    private final String tenantId;

    public TenantSuspendedException(String tenantId, String message) {
        super(message);
        this.tenantId = tenantId;
    }

    public String getTenantId() {
        return tenantId;
    }
}
