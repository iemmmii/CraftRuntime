package com.patchcraft.runtime.sandbox;

import java.time.Instant;

public record SandboxLease(
        String containerId,
        String taskId,
        Instant acquiredAt,
        Instant expiresAt,
        boolean fromWarmPool
) {
    public boolean isExpired(Instant now) {
        return now.isAfter(expiresAt);
    }
}
