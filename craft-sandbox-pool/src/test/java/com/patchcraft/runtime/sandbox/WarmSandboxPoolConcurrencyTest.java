package com.patchcraft.runtime.sandbox;

import com.patchcraft.runtime.common.exception.SandboxPoolExhaustedException;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WarmSandboxPoolConcurrencyTest {

    static final class TrackingAdapter implements DockerClientAdapter {
        final Set<String> live = ConcurrentHashMap.newKeySet();
        final AtomicInteger peakLive = new AtomicInteger(0);
        final AtomicInteger resetCount = new AtomicInteger(0);

        @Override
        public String createWarmContainer(SandboxPoolProperties props) {
            String cid = "ctr-" + UUID.randomUUID().toString().substring(0, 8);
            live.add(cid);
            peakLive.accumulateAndGet(live.size(), Math::max);
            return cid;
        }

        @Override
        public boolean isHealthy(String containerId) {
            return live.contains(containerId);
        }

        @Override
        public boolean resetWorkspace(String containerId) {
            resetCount.incrementAndGet();
            return live.contains(containerId);
        }

        @Override
        public void destroyContainer(String containerId) {
            live.remove(containerId);
        }

        @Override
        public Set<String> listManagedContainers() {
            return Set.copyOf(live);
        }
    }

    @Test
    void twentyConcurrentWorkersRespectMaxTotalCeilingWithZeroLeaks() throws Exception {
        SandboxPoolProperties props = new SandboxPoolProperties();
        props.setWarmSize(2);
        props.setMaxTotal(5);
        props.setBorrowTimeoutMs(5000);
        props.setLeaseTimeoutSeconds(60);

        TrackingAdapter adapter = new TrackingAdapter();
        try (WarmSandboxPool pool = new WarmSandboxPool(props, adapter)) {
            pool.preWarm();
            assertThat(pool.metrics().warmIdleCount()).isEqualTo(2);

            ExecutorService workers = Executors.newFixedThreadPool(20);
            CountDownLatch startGate = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(20);
            ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();

            for (int i = 0; i < 20; i++) {
                final String taskId = "task-" + i;
                workers.submit(() -> {
                    try {
                        startGate.await();
                        SandboxLease lease = pool.borrow(taskId);
                        Thread.sleep(25);
                        pool.release(lease.containerId(), true);
                    } catch (Throwable t) {
                        errors.add(t);
                    } finally {
                        done.countDown();
                    }
                });
            }

            startGate.countDown();
            assertThat(done.await(15, TimeUnit.SECONDS)).isTrue();
            workers.shutdownNow();

            assertThat(errors).isEmpty();
            // Strict capacity invariant: live containers never exceeded maxTotal=5
            assertThat(adapter.peakLive.get()).isLessThanOrEqualTo(5);
            assertThat(pool.metrics().activeLeaseCount()).isZero();
            assertThat(pool.metrics().warmPoolHits()).isGreaterThan(0);
            assertThat(adapter.resetCount.get()).isGreaterThan(0);
        }
        // After pool.close(), zero leaked containers remain
        assertThat(adapter.live).isEmpty();
    }

    @Test
    void reaperReclaimsExpiredLeasesAndOrphanedZombieContainers() {
        SandboxPoolProperties props = new SandboxPoolProperties();
        props.setWarmSize(0);
        props.setMaxTotal(2);
        props.setLeaseTimeoutSeconds(10);
        props.setBorrowTimeoutMs(100);

        AtomicReference<Instant> fakeNow = new AtomicReference<>(Instant.parse("2026-12-20T10:00:00Z"));
        Clock mutableClock = new Clock() {
            @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(java.time.ZoneId zone) { return this; }
            @Override public Instant instant() { return fakeNow.get(); }
        };

        TrackingAdapter adapter = new TrackingAdapter();
        try (WarmSandboxPool pool = new WarmSandboxPool(props, adapter, mutableClock)) {
            SandboxLease l1 = pool.borrow("t1");
            SandboxLease l2 = pool.borrow("t2");

            // Pool is full -> 3rd borrow fails fast with SandboxPoolExhaustedException
            assertThatThrownBy(() -> pool.borrow("t3"))
                    .isInstanceOf(SandboxPoolExhaustedException.class);

            // Inject an orphaned zombie container not tracked by pool
            adapter.live.add("zombie-999");

            // Advance clock past lease expiry (10s) and invoke Reaper
            fakeNow.set(Instant.parse("2026-12-20T10:01:00Z"));
            int reaped = pool.reapExpiredAndZombieContainers();

            assertThat(reaped).isEqualTo(3);
            assertThat(adapter.live).doesNotContain(l1.containerId(), l2.containerId(), "zombie-999");
            assertThat(pool.metrics().activeLeaseCount()).isZero();
            assertThat(pool.metrics().totalReaped()).isEqualTo(3);
        }
    }

    @Test
    void closedPoolRejectsNewBorrowsAndLeavesZeroLeakedContainers() {
        SandboxPoolProperties props = new SandboxPoolProperties();
        props.setWarmSize(2);
        props.setMaxTotal(3);
        props.setBorrowTimeoutMs(200);

        TrackingAdapter adapter = new TrackingAdapter();
        WarmSandboxPool pool = new WarmSandboxPool(props, adapter);
        pool.preWarm();
        assertThat(adapter.live).hasSize(2);

        pool.close();
        assertThat(adapter.live).isEmpty();
        assertThat(pool.reapExpiredAndZombieContainers()).isZero();
        assertThatThrownBy(() -> pool.borrow("after-close"))
                .isInstanceOf(SandboxPoolExhaustedException.class)
                .hasMessageContaining("closed");
        assertThat(adapter.live).isEmpty();
    }
}
