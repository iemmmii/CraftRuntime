package com.patchcraft.runtime.sandbox;

public record SandboxPoolMetrics(
        int warmIdleCount,
        int activeLeaseCount,
        int maxTotal,
        long totalCreated,
        long totalDestroyed,
        long warmPoolHits,
        long coldStarts,
        long totalReaped
) {
    public double warmHitRate() {
        long borrows = warmPoolHits + coldStarts;
        return borrows == 0 ? 0.0 : (double) warmPoolHits / borrows;
    }
}
