package com.patchcraft.runtime.orchestrator.lock;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class DistributedLeaseLockTest {

    @Test
    void sixteenConcurrentReplicasElectExactlyOneLeaderWithoutThunderingHerd() throws Exception {
        InMemoryDistributedLeaseLock lock = new InMemoryDistributedLeaseLock();
        int replicas = 16;
        ExecutorService pool = Executors.newFixedThreadPool(replicas);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch holdLock = new CountDownLatch(1);
        AtomicInteger leadersExecuted = new AtomicInteger(0);
        AtomicInteger skipped = new AtomicInteger(0);

        List<Future<?>> futures = new java.util.ArrayList<>();
        for (int i = 0; i < replicas; i++) {
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    Optional<Integer> res = lock.runWithLease("craft:lock:watchdog", Duration.ofSeconds(10), () -> {
                        int count = leadersExecuted.incrementAndGet();
                        try {
                            holdLock.await(300, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                        return count;
                    });
                    if (res.isEmpty()) {
                        skipped.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        startGate.countDown();
        Thread.sleep(100);
        holdLock.countDown();
        for (Future<?> f : futures) {
            f.get(5, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        assertThat(leadersExecuted.get()).isEqualTo(1);
        assertThat(skipped.get()).isEqualTo(replicas - 1);

        // Lock must be released after leader finishes so next tick succeeds
        assertThat(lock.tryAcquire("craft:lock:watchdog", Duration.ofSeconds(10))).isPresent();
    }

    @Test
    void expiredLeaseAllowsFailoverAndFencesStaleLeaderFromDeletingNewLeaderLock() {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-21T00:00:00Z"));
        Clock clock = new Clock() {
            @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(java.time.ZoneId zone) { return this; }
            @Override public Instant instant() { return now.get(); }
        };
        InMemoryDistributedLeaseLock lock = new InMemoryDistributedLeaseLock(clock);

        String podAToken = lock.tryAcquire("craft:lock:sweep", Duration.ofSeconds(30)).orElseThrow();
        // Pod B cannot steal while lease is active
        assertThat(lock.tryAcquire("craft:lock:sweep", Duration.ofSeconds(30))).isEmpty();

        // Simulate Pod A GC pause exceeding 30s lease TTL -> Pod B safely takes over
        now.set(Instant.parse("2026-12-21T00:00:35Z"));
        String podBToken = lock.tryAcquire("craft:lock:sweep", Duration.ofSeconds(30)).orElseThrow();
        assertThat(podBToken).isNotEqualTo(podAToken);

        // Pod A wakes up and attempts late unlock -> MUST return false and NOT disturb Pod B's lease!
        assertThat(lock.release("craft:lock:sweep", podAToken)).isFalse();
        assertThat(lock.tryAcquire("craft:lock:sweep", Duration.ofSeconds(30))).isEmpty();

        // Pod B releases cleanly with its own owner token
        assertThat(lock.release("craft:lock:sweep", podBToken)).isTrue();
        assertThat(lock.tryAcquire("craft:lock:sweep", Duration.ofSeconds(30))).isPresent();
    }

    @Test
    @SuppressWarnings("unchecked")
    void redisDistributedLeaseLockUsesAtomicSetNxPxAndLuaCompareAndDelete() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent(eq("craft:lock:redis-test"), anyString(), eq(Duration.ofSeconds(45))))
                .thenReturn(true, false);
        when(redis.execute(any(RedisScript.class), eq(List.of("craft:lock:redis-test")), anyString()))
                .thenReturn(1L, 0L);

        RedisDistributedLeaseLock lock = new RedisDistributedLeaseLock(redis);
        Optional<String> token = lock.tryAcquire("craft:lock:redis-test", Duration.ofSeconds(45));
        assertThat(token).isPresent();
        assertThat(lock.tryAcquire("craft:lock:redis-test", Duration.ofSeconds(45))).isEmpty();

        assertThat(lock.release("craft:lock:redis-test", token.get())).isTrue();
        assertThat(lock.release("craft:lock:redis-test", "stale-token")).isFalse();
        verify(redis, times(2)).execute(any(RedisScript.class), eq(List.of("craft:lock:redis-test")), anyString());
    }
}
