package com.patchcraft.runtime.orchestrator.sse;

import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.common.exception.RateLimitExceededException;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SseEventBroadcasterConcurrencyTest {

    private static final Pattern ID_PATTERN = Pattern.compile("id:(\\d+)");

    private static final class RecordingSseEmitter extends SseEmitter {
        final CopyOnWriteArrayList<Long> deliveredSeqIds = new CopyOnWriteArrayList<>();

        RecordingSseEmitter(long timeout) {
            super(timeout);
        }

        @Override
        public void send(SseEventBuilder builder) throws IOException {
            Set<ResponseBodyEmitter.DataWithMediaType> parts = builder.build();
            for (ResponseBodyEmitter.DataWithMediaType part : parts) {
                if (part.getData() instanceof String text) {
                    Matcher m = ID_PATTERN.matcher(text);
                    if (m.find()) {
                        deliveredSeqIds.add(Long.parseLong(m.group(1)));
                        return;
                    }
                }
            }
        }
    }

    private static AgentEventEntity makeEvent(String taskId, long seqId) {
        AgentEventEntity e = new AgentEventEntity();
        e.setTaskId(taskId);
        e.setSeqId(seqId);
        e.setStepCount((int) seqId);
        e.setEventType(EventType.THOUGHT);
        e.setPayloadJson("{\"seq\":" + seqId + "}");
        e.setCreatedAt(Instant.now());
        return e;
    }

    @Test
    void concurrentSubscribeAndBroadcastDeliversExactMonotonicSequenceWithZeroDuplicatesOrDrops() throws Exception {
        final String taskId = "task-sse-race";
        final List<RecordingSseEmitter> created = new CopyOnWriteArrayList<>();
        SseEventBroadcaster broadcaster = new SseEventBroadcaster() {
            @Override
            protected SseEmitter createEmitter(long timeoutMs) {
                RecordingSseEmitter emitter = new RecordingSseEmitter(timeoutMs);
                created.add(emitter);
                return emitter;
            }
        };

        // Simulate persistent DB log that concurrently grows while a reconnecting client subscribes with Last-Event-ID=5
        CopyOnWriteArrayList<AgentEventEntity> persistedDb = new CopyOnWriteArrayList<>();
        for (long i = 1; i <= 15; i++) {
            persistedDb.add(makeEvent(taskId, i));
        }

        CountDownLatch backlogEntered = new CountDownLatch(1);
        CountDownLatch readyToReturnBacklog = new CountDownLatch(1);

        ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            // Thread 1: Reconnects with Last-Event-ID = 5; backlog query pauses briefly while live broadcasts contend on the subscriber lock
            Future<SseEmitter> subFuture = pool.submit(() -> broadcaster.subscribe(taskId, 5L, () -> {
                backlogEntered.countDown();
                try {
                    readyToReturnBacklog.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                // Snapshot includes overlap events 6..25 (simulating DB commit visibility overlap)
                return persistedDb.stream().filter(e -> e.getSeqId() > 5L && e.getSeqId() <= 25L).toList();
            }));

            assertThat(backlogEntered.await(3, TimeUnit.SECONDS)).isTrue();

            // Simulate events 16..25 committed to DB right as backlog snapshot is read
            List<AgentEventEntity> liveEvents = new ArrayList<>();
            for (long seq = 16; seq <= 60; seq++) {
                AgentEventEntity ev = makeEvent(taskId, seq);
                liveEvents.add(ev);
                if (seq <= 25) {
                    persistedDb.add(ev);
                }
            }

            // Thread 2: Starts broadcasting 16..60 concurrently while Thread 1 holds synchronized(sub)
            CountDownLatch broadcastStarted = new CountDownLatch(1);
            Future<?> pubFuture = pool.submit(() -> {
                broadcastStarted.countDown();
                for (AgentEventEntity ev : liveEvents) {
                    broadcaster.broadcast(ev);
                }
            });

            assertThat(broadcastStarted.await(3, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(25); // ensure publisher is actively contending on synchronized(sub)
            readyToReturnBacklog.countDown();

            subFuture.get(5, TimeUnit.SECONDS);
            pubFuture.get(5, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        assertThat(created).hasSize(1);
        List<Long> received = new ArrayList<>(created.get(0).deliveredSeqIds);

        // Expect exact contiguous monotonic delivery 6..60 with ZERO duplicates and ZERO gaps!
        List<Long> expected = new ArrayList<>();
        for (long seq = 6; seq <= 60; seq++) {
            expected.add(seq);
        }
        assertThat(received).containsExactlyElementsOf(expected);
    }

    @Test
    void enforcesPerTaskAndGlobalSubscriberLimitsAndCleansUpDisconnectedClients() {
        SseEventBroadcaster broadcaster = new SseEventBroadcaster(2, 3) {
            @Override
            protected SseEmitter createEmitter(long timeoutMs) {
                return new RecordingSseEmitter(timeoutMs);
            }
        };

        broadcaster.subscribe("task-a", 0L, List::of);
        broadcaster.subscribe("task-a", 0L, List::of);
        assertThat(broadcaster.activeSubscribers("task-a")).isEqualTo(2);
        assertThat(broadcaster.totalActiveSubscribers()).isEqualTo(2);

        // 3rd subscriber on task-a hits per-task cap (2)
        assertThatThrownBy(() -> broadcaster.subscribe("task-a", 0L, List::of))
                .isInstanceOf(RateLimitExceededException.class);
        assertThat(broadcaster.totalActiveSubscribers()).isEqualTo(2);

        // 3rd total subscriber on task-b succeeds, 4th hits global cap (3)
        broadcaster.subscribe("task-b", 0L, List::of);
        assertThat(broadcaster.totalActiveSubscribers()).isEqualTo(3);
        assertThatThrownBy(() -> broadcaster.subscribe("task-c", 0L, List::of))
                .isInstanceOf(RateLimitExceededException.class);
        assertThat(broadcaster.totalActiveSubscribers()).isEqualTo(3);
    }

    @Test
    void keepAliveHeartbeatPingsActiveEmittersAndEvictsBrokenSockets() {
        List<Boolean> failFlags = List.of(false, true);
        java.util.concurrent.atomic.AtomicInteger idx = new java.util.concurrent.atomic.AtomicInteger(0);
        SseEventBroadcaster broadcaster = new SseEventBroadcaster(10, 10) {
            @Override
            protected SseEmitter createEmitter(long timeoutMs) {
                boolean shouldFail = failFlags.get(idx.getAndIncrement());
                return new SseEmitter(timeoutMs) {
                    @Override
                    public void send(SseEventBuilder builder) throws IOException {
                        if (shouldFail) {
                            throw new IOException("Broken pipe");
                        }
                    }
                };
            }
        };

        broadcaster.subscribe("task-hb", 0L, List::of);
        broadcaster.subscribe("task-hb", 0L, List::of);
        assertThat(broadcaster.activeSubscribers("task-hb")).isEqualTo(2);

        int sent = broadcaster.sendKeepAliveHeartbeats();
        assertThat(sent).isEqualTo(1);
        assertThat(broadcaster.getTotalKeepAlivePings()).isEqualTo(1L);
        assertThat(broadcaster.activeSubscribers("task-hb")).isEqualTo(1);
        assertThat(broadcaster.totalActiveSubscribers()).isEqualTo(1);
    }
}
