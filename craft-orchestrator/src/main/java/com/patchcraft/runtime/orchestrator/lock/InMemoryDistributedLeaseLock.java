package com.patchcraft.runtime.orchestrator.lock;

import java.time.Clock;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Thread-safe in-memory atomic CAS lease lock with TTL expiry and owner-token fencing
 * used in local single-node mode and multi-threaded concurrency tests.
 */
public class InMemoryDistributedLeaseLock implements DistributedLeaseLock {
    private record Lease(String ownerToken, long expiresAtMillis) {}

    private final ConcurrentHashMap<String, Lease> leases = new ConcurrentHashMap<>();
    private final Clock clock;

    public InMemoryDistributedLeaseLock() {
        this(Clock.systemUTC());
    }

    public InMemoryDistributedLeaseLock(Clock clock) {
        this.clock = clock;
    }

    @Override
    public Optional<String> tryAcquire(String lockKey, Duration leaseTtl) {
        if (lockKey == null || lockKey.isBlank()) {
            throw new IllegalArgumentException("lockKey must not be blank");
        }
        long ttlMs = Math.max(100L, leaseTtl != null ? leaseTtl.toMillis() : 30_000L);
        long now = clock.millis();
        String candidateToken = "lease_" + UUID.randomUUID().toString().replace("-", "");
        AtomicReference<String> acquired = new AtomicReference<>();

        leases.compute(lockKey.trim(), (k, existing) -> {
            if (existing == null || existing.expiresAtMillis() <= now) {
                acquired.set(candidateToken);
                return new Lease(candidateToken, now + ttlMs);
            }
            return existing;
        });
        return Optional.ofNullable(acquired.get());
    }

    @Override
    public boolean release(String lockKey, String ownerToken) {
        if (lockKey == null || ownerToken == null) {
            return false;
        }
        boolean[] released = {false};
        leases.computeIfPresent(lockKey.trim(), (k, existing) -> {
            if (existing.ownerToken().equals(ownerToken)) {
                released[0] = true;
                return null;
            }
            return existing;
        });
        return released[0];
    }
}
