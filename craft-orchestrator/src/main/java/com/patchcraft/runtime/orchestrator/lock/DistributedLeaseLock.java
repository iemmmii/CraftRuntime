package com.patchcraft.runtime.orchestrator.lock;

import java.time.Duration;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Distributed cluster leader lease lock preventing multi-pod @Scheduled thundering-herd DB scans.
 * Implementations MUST enforce owner-token compare-and-delete on release so a slow/GC-paused
 * replica can never accidentally delete a subsequent leader's lease.
 */
public interface DistributedLeaseLock {

    Optional<String> tryAcquire(String lockKey, Duration leaseTtl);

    boolean release(String lockKey, String ownerToken);

    default <T> Optional<T> runWithLease(String lockKey, Duration leaseTtl, Supplier<T> action) {
        Optional<String> tokenOpt = tryAcquire(lockKey, leaseTtl);
        if (tokenOpt.isEmpty()) {
            return Optional.empty();
        }
        String token = tokenOpt.get();
        try {
            return Optional.ofNullable(action.get());
        } finally {
            try {
                release(lockKey, token);
            } catch (RuntimeException ignored) {
                // Lease has a bounded TTL and will auto-expire; never mask primary action outcome
            }
        }
    }
}
