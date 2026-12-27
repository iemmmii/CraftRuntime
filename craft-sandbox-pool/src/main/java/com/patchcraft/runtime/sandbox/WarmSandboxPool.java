package com.patchcraft.runtime.sandbox;

import com.patchcraft.runtime.common.exception.SandboxPoolExhaustedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe Warm Container Pool with strict capacity ceiling, lease timeout tracking,
 * workspace recycling, async warm replenishment, and scheduled zombie container reaping.
 */
public class WarmSandboxPool implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(WarmSandboxPool.class);

    private final SandboxPoolProperties props;
    private final DockerClientAdapter adapter;
    private final Clock clock;

    private final ReentrantLock lock = new ReentrantLock(true);
    private final Condition slotAvailable = lock.newCondition();
    private final Deque<String> warmIdle = new ArrayDeque<>();
    private final Map<String, SandboxLease> activeLeases = new HashMap<>();
    private int creatingCount = 0;
    private int releasingCount = 0;
    private volatile boolean closed = false;

    private final AtomicLong totalCreated = new AtomicLong();
    private final AtomicLong totalDestroyed = new AtomicLong();
    private final AtomicLong warmPoolHits = new AtomicLong();
    private final AtomicLong coldStarts = new AtomicLong();
    private final AtomicLong totalReaped = new AtomicLong();

    private final ExecutorService replenisher = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "craft-sandbox-replenisher");
        t.setDaemon(true);
        return t;
    });

    public WarmSandboxPool(SandboxPoolProperties props, DockerClientAdapter adapter) {
        this(props, adapter, Clock.systemUTC());
    }

    public WarmSandboxPool(SandboxPoolProperties props, DockerClientAdapter adapter, Clock clock) {
        this.props = props;
        this.adapter = adapter;
        this.clock = clock;
    }

    /**
     * Pre-warms up to `warmSize` idle containers on startup.
     */
    public void preWarm() {
        if (!props.isEnabled() || closed) {
            return;
        }
        int toCreate;
        lock.lock();
        try {
            if (closed) {
                return;
            }
            int currentTotal = warmIdle.size() + activeLeases.size() + creatingCount + releasingCount;
            int desiredWarm = Math.min(props.getWarmSize(), props.getMaxTotal());
            toCreate = Math.max(0, Math.min(desiredWarm - warmIdle.size(), props.getMaxTotal() - currentTotal));
            creatingCount += toCreate;
        } finally {
            lock.unlock();
        }

        for (int i = 0; i < toCreate; i++) {
            String cid = null;
            boolean destroyAfterCreate = false;
            try {
                if (!closed) {
                    cid = adapter.createWarmContainer(props);
                    totalCreated.incrementAndGet();
                }
            } catch (Exception e) {
                log.warn("Pre-warm container creation failed: {}", e.getMessage());
            } finally {
                lock.lock();
                try {
                    creatingCount--;
                    if (cid != null) {
                        if (closed) {
                            destroyAfterCreate = true;
                        } else {
                            warmIdle.addLast(cid);
                            slotAvailable.signal();
                        }
                    }
                } finally {
                    lock.unlock();
                }
            }
            if (destroyAfterCreate) {
                safeDestroy(cid);
            }
        }
    }

    /**
     * Borrows a sandbox container for `taskId`, preferring a pre-warmed idle container.
     * Performs all blocking Docker CLI health-check / create / destroy I/O strictly OUTSIDE `lock`
     * while preserving `warmIdle + activeLeases + creatingCount + releasingCount <= maxTotal`.
     */
    public SandboxLease borrow(String taskId) {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(props.getBorrowTimeoutMs());

        while (true) {
            String warmCandidate = null;
            boolean needColdCreate = false;

            lock.lock();
            try {
                if (closed) {
                    throw new SandboxPoolExhaustedException("Sandbox pool is closed for task " + taskId);
                }
                if (!warmIdle.isEmpty()) {
                    warmCandidate = warmIdle.pollFirst();
                    // Keep slot accounted for while probing container health outside the lock
                    releasingCount++;
                } else {
                    int currentTotal = warmIdle.size() + activeLeases.size() + creatingCount + releasingCount;
                    if (currentTotal < props.getMaxTotal()) {
                        creatingCount++;
                        needColdCreate = true;
                    } else {
                        long remaining = deadlineNanos - System.nanoTime();
                        if (remaining <= 0) {
                            throw new SandboxPoolExhaustedException(
                                    "Sandbox pool exhausted (maxTotal=" + props.getMaxTotal() + ") for task " + taskId);
                        }
                        try {
                            slotAvailable.awaitNanos(remaining);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw new SandboxPoolExhaustedException("Interrupted while waiting for sandbox container");
                        }
                        continue;
                    }
                }
            } finally {
                lock.unlock();
            }

            if (warmCandidate != null) {
                boolean healthy = false;
                boolean destroyBecauseClosed = false;
                try {
                    healthy = !closed && adapter.isHealthy(warmCandidate);
                    if (!healthy) {
                        safeDestroy(warmCandidate);
                    }
                } finally {
                    lock.lock();
                    try {
                        releasingCount--;
                        if (healthy && !closed) {
                            Instant now = clock.instant();
                            SandboxLease lease = new SandboxLease(
                                    warmCandidate,
                                    taskId,
                                    now,
                                    now.plusSeconds(props.getLeaseTimeoutSeconds()),
                                    true
                            );
                            activeLeases.put(warmCandidate, lease);
                            warmPoolHits.incrementAndGet();
                            scheduleAsyncReplenish();
                            return lease;
                        }
                        if (healthy && closed) {
                            destroyBecauseClosed = true;
                        }
                        slotAvailable.signalAll();
                    } finally {
                        lock.unlock();
                    }
                }
                if (destroyBecauseClosed) {
                    safeDestroy(warmCandidate);
                    throw new SandboxPoolExhaustedException("Sandbox pool closed during borrow for task " + taskId);
                }
                continue;
            }

            if (needColdCreate) {
                String cid = null;
                boolean destroyBecauseClosed = false;
                try {
                    if (!closed) {
                        cid = adapter.createWarmContainer(props);
                        totalCreated.incrementAndGet();
                    }
                } finally {
                    lock.lock();
                    try {
                        creatingCount--;
                        if (cid != null && !closed) {
                            Instant now = clock.instant();
                            SandboxLease lease = new SandboxLease(
                                    cid,
                                    taskId,
                                    now,
                                    now.plusSeconds(props.getLeaseTimeoutSeconds()),
                                    false
                            );
                            activeLeases.put(cid, lease);
                            coldStarts.incrementAndGet();
                            return lease;
                        } else {
                            if (cid != null) {
                                destroyBecauseClosed = true;
                            }
                            slotAvailable.signalAll();
                        }
                    } finally {
                        lock.unlock();
                    }
                }
                if (destroyBecauseClosed) {
                    safeDestroy(cid);
                }
                throw new SandboxPoolExhaustedException("Failed to allocate sandbox container for task " + taskId);
            }
        }
    }

    /**
     * Releases a borrowed container. When `recycle=true` and workspace reset succeeds, returns it
     * to the warm pool; otherwise destroys it cleanly.
     */
    public void release(String containerId, boolean recycle) {
        if (containerId == null || containerId.isBlank()) {
            return;
        }
        SandboxLease removed;
        lock.lock();
        try {
            removed = activeLeases.remove(containerId);
            if (removed != null) {
                // Keep capacity accounted for until container is recycled into warmIdle or fully destroyed
                releasingCount++;
            }
        } finally {
            lock.unlock();
        }
        if (removed == null) {
            return;
        }

        boolean recycled = false;
        try {
            if (!closed && recycle && adapter.isHealthy(containerId) && adapter.resetWorkspace(containerId)) {
                lock.lock();
                try {
                    if (!closed && warmIdle.size() < props.getWarmSize()) {
                        warmIdle.addLast(containerId);
                        recycled = true;
                        releasingCount--;
                        slotAvailable.signal();
                    }
                } finally {
                    lock.unlock();
                }
            }

            if (!recycled) {
                safeDestroy(containerId);
                lock.lock();
                try {
                    releasingCount--;
                    slotAvailable.signalAll();
                } finally {
                    lock.unlock();
                }
                scheduleAsyncReplenish();
            }
        } catch (Throwable t) {
            if (!recycled) {
                lock.lock();
                try {
                    releasingCount--;
                    slotAvailable.signalAll();
                } finally {
                    lock.unlock();
                }
            }
            throw t;
        }
    }

    /**
     * Reaps both expired active leases and unmanaged zombie containers labeled managed-by=craft-runtime.
     */
    @Scheduled(fixedDelayString = "${craft.sandbox.reaper-interval-ms:60000}")
    public int reapExpiredAndZombieContainers() {
        if (closed) {
            return 0;
        }
        Instant now = clock.instant();
        List<String> expiredIds = new ArrayList<>();
        Set<String> tracked = new HashSet<>();

        lock.lock();
        try {
            for (SandboxLease lease : activeLeases.values()) {
                if (lease.isExpired(now)) {
                    expiredIds.add(lease.containerId());
                } else {
                    tracked.add(lease.containerId());
                }
            }
            for (String expId : expiredIds) {
                activeLeases.remove(expId);
            }
            // Account for expired containers until safeDestroy() finishes so borrow() cannot overshoot maxTotal
            releasingCount += expiredIds.size();
            tracked.addAll(warmIdle);
        } finally {
            lock.unlock();
        }

        int reaped = 0;
        for (String expId : expiredIds) {
            log.warn("Reaping expired sandbox lease container {}", expId);
            try {
                safeDestroy(expId);
                reaped++;
            } finally {
                lock.lock();
                try {
                    releasingCount--;
                } finally {
                    lock.unlock();
                }
            }
        }

        Set<String> liveManaged = adapter.listManagedContainers();
        for (String cid : liveManaged) {
            boolean isUntracked;
            lock.lock();
            try {
                isUntracked = !tracked.contains(cid)
                        && !activeLeases.containsKey(cid)
                        && !warmIdle.contains(cid)
                        && creatingCount == 0
                        && releasingCount == 0;
            } finally {
                lock.unlock();
            }
            if (isUntracked) {
                log.warn("Reaping orphaned zombie container {}", cid);
                safeDestroy(cid);
                reaped++;
            }
        }

        if (reaped > 0) {
            totalReaped.addAndGet(reaped);
            lock.lock();
            try {
                slotAvailable.signalAll();
            } finally {
                lock.unlock();
            }
            scheduleAsyncReplenish();
        }
        return reaped;
    }

    public boolean hasAvailableCapacity() {
        lock.lock();
        try {
            if (closed) {
                return false;
            }
            if (!warmIdle.isEmpty()) {
                return true;
            }
            int currentTotal = warmIdle.size() + activeLeases.size() + creatingCount + releasingCount;
            return currentTotal < props.getMaxTotal();
        } finally {
            lock.unlock();
        }
    }

    public SandboxPoolMetrics metrics() {
        lock.lock();
        try {
            return new SandboxPoolMetrics(
                    warmIdle.size(),
                    activeLeases.size(),
                    props.getMaxTotal(),
                    totalCreated.get(),
                    totalDestroyed.get(),
                    warmPoolHits.get(),
                    coldStarts.get(),
                    totalReaped.get()
            );
        } finally {
            lock.unlock();
        }
    }

    private void scheduleAsyncReplenish() {
        if (!closed && !replenisher.isShutdown()) {
            try {
                replenisher.submit(this::preWarm);
            } catch (RejectedExecutionException ignored) {
                // Pool is shutting down; skip replenishment safely
            }
        }
    }

    private void safeDestroy(String containerId) {
        try {
            adapter.destroyContainer(containerId);
            totalDestroyed.incrementAndGet();
        } catch (Exception e) {
            log.warn("Failed destroying container {}: {}", containerId, e.getMessage());
        }
    }

    @Override
    public void close() {
        closed = true;
        replenisher.shutdownNow();
        List<String> toDestroy = new ArrayList<>();
        lock.lock();
        try {
            toDestroy.addAll(warmIdle);
            warmIdle.clear();
            toDestroy.addAll(activeLeases.keySet());
            activeLeases.clear();
            slotAvailable.signalAll();
        } finally {
            lock.unlock();
        }
        for (String cid : toDestroy) {
            safeDestroy(cid);
        }
    }
}
