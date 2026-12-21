package com.patchcraft.runtime.app;

import com.patchcraft.runtime.common.contract.AgentEvent;
import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus;
import com.patchcraft.runtime.orchestrator.outbox.WebhookOutboxService;
import com.patchcraft.runtime.orchestrator.repository.WebhookOutboxRepository;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.sandbox.WarmSandboxPool;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
class TaskConcurrencyAndIdempotencyTest {

    @Autowired TaskOrchestrationService orchestrationService;
    @Autowired WebhookOutboxService outboxService;
    @Autowired WebhookOutboxRepository outboxRepo;
    @Autowired WarmSandboxPool sandboxPool;
    @Autowired MockMvc mockMvc;

    @Test
    void sixteenConcurrentDuplicateEventsAreIdempotentWithZeroExceptionsAndSingleRow() throws Exception {
        AgentTaskEntity task = orchestrationService.submitTask(
                "tenant-conc",
                "https://github.com/iemmmii/PatchCraft.git",
                "Test concurrent duplicate event delivery",
                50_000L,
                "http://localhost:8080/v1",
                "deepseek-chat",
                null
        );
        String taskId = task.getTaskId();

        int threads = 16;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<AgentEventEntity>> futures = new ArrayList<>();

        try {
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    go.await(5, TimeUnit.SECONDS);
                    AgentEvent dup = new AgentEvent(
                            "1.0",
                            taskId,
                            1L,
                            1,
                            EventType.THOUGHT,
                            Instant.now(),
                            "trace-dup",
                            Map.of("content", "Duplicate redelivery storm")
                    );
                    return orchestrationService.ingestEvent(dup);
                }));
            }

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            Long canonicalId = null;
            for (Future<AgentEventEntity> f : futures) {
                AgentEventEntity saved = f.get(10, TimeUnit.SECONDS);
                assertThat(saved).isNotNull();
                assertThat(saved.getSeqId()).isEqualTo(1L);
                if (canonicalId == null) {
                    canonicalId = saved.getId();
                } else {
                    assertThat(saved.getId()).isEqualTo(canonicalId);
                }
            }
        } finally {
            pool.shutdownNow();
        }

        List<AgentEventEntity> stored = orchestrationService.getEventsAfter(taskId, 0L);
        assertThat(stored).hasSize(1);
        orchestrationService.cancelTask(taskId);
    }

    @Test
    void twentyConcurrentDistinctEventsAndAtomicTokenUpdatesHaveZeroLostUpdates() throws Exception {
        AgentTaskEntity task = orchestrationService.submitTask(
                "tenant-conc",
                "https://github.com/iemmmii/PatchCraft.git",
                "Test concurrent telemetry burst + parallel subagent token updates",
                200_000L,
                "http://localhost:8080/v1",
                "deepseek-chat",
                null
        );
        String taskId = task.getTaskId();

        int workers = 20;
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        List<Future<?>> futures = new ArrayList<>();

        try {
            for (int i = 1; i <= workers; i++) {
                final long seq = i;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        go.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    orchestrationService.ingestEvent(new AgentEvent(
                            "1.0",
                            taskId,
                            seq,
                            (int) seq,
                            EventType.TOOL_CALL,
                            Instant.now(),
                            "trace-burst",
                            Map.of("command", "echo step-" + seq)
                    ));
                    orchestrationService.recordTokenUsage(taskId, 125L, 0.0025);
                }));
            }

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        List<AgentEventEntity> events = orchestrationService.getEventsAfter(taskId, 0L);
        AgentTaskEntity reloaded = orchestrationService.getTask(taskId);
        assertThat(events).hasSize(workers);
        assertThat(reloaded.getLastSeqId()).isEqualTo(workers);
        // Exact atomic sum: 20 * 125 = 2500 tokens, zero lost updates under 20-thread contention!
        assertThat(reloaded.getTokenUsed()).isEqualTo(2500L);
        assertThat(reloaded.getCostUsd()).isCloseTo(0.05, org.assertj.core.data.Offset.offset(1e-6));

        // Verify GET /api/system/analytics aggregates persisted tasks, events, tokens & warm sandbox pool metrics
        mockMvc.perform(get("/api/system/analytics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalTasks").isNumber())
                .andExpect(jsonPath("$.totalEvents").isNumber())
                .andExpect(jsonPath("$.totalTokensUsed").isNumber())
                .andExpect(jsonPath("$.sandboxPool.maxTotal").isNumber());

        orchestrationService.cancelTask(taskId);
    }

    @Test
    void twelveConcurrentDuplicateTaskSubmissionsWithSameIdempotencyKeyAllocateSingleTask() throws Exception {
        int threads = 12;
        String idemKey = "idem-storm-key-001";
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<AgentTaskEntity>> futures = new ArrayList<>();

        try {
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    go.await(5, TimeUnit.SECONDS);
                    return orchestrationService.submitTask(
                            "tenant-idem",
                            "https://github.com/iemmmii/PatchCraft.git",
                            "Deduplicate concurrent retry storm",
                            50_000L,
                            null,
                            null,
                            null,
                            null,
                            idemKey
                    );
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            String canonicalTaskId = null;
            for (Future<AgentTaskEntity> f : futures) {
                AgentTaskEntity t = f.get(10, TimeUnit.SECONDS);
                assertThat(t).isNotNull();
                if (canonicalTaskId == null) {
                    canonicalTaskId = t.getTaskId();
                } else {
                    assertThat(t.getTaskId()).isEqualTo(canonicalTaskId);
                }
            }
            assertThat(canonicalTaskId).isNotNull();
            orchestrationService.cancelTask(canonicalTaskId);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void eightConcurrentReplicasDispatchingSameOutboxBatchDeliverEachWebhookExactlyOnce() throws Exception {
        java.util.concurrent.CopyOnWriteArrayList<String> receivedKeys = new java.util.concurrent.CopyOnWriteArrayList<>();
        com.sun.net.httpserver.HttpServer server = com.sun.net.httpserver.HttpServer.create(
                new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/hook", exchange -> {
            // Drain request body before replying so JDK HttpClient never sees a premature TCP RST on keep-alive
            exchange.getRequestBody().readAllBytes();
            String key = exchange.getRequestHeaders().getFirst("X-Craft-Idempotency-Key");
            String sig = exchange.getRequestHeaders().getFirst("X-Craft-Signature-256");
            if (key != null && sig != null && sig.startsWith("sha256=")) {
                receivedKeys.add(key);
            }
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        String callbackUrl = "http://127.0.0.1:" + server.getAddress().getPort() + "/hook";

        int rowCount = 10;
        List<String> expectedTaskIds = new ArrayList<>();
        try {
            Instant now = Instant.now();
            for (int i = 0; i < rowCount; i++) {
                String tid = "task_cas_outbox_" + i + "_" + System.nanoTime();
                expectedTaskIds.add(tid);
                WebhookOutboxEntity row = new WebhookOutboxEntity();
                row.setTaskId(tid);
                row.setEventType("TASK_FINISHED");
                row.setTargetUrl(callbackUrl);
                row.setPayloadJson("{\"task_id\":\"" + tid + "\"}");
                row.setStatus(WebhookOutboxStatus.PENDING);
                row.setRetryCount(0);
                row.setMaxRetries(3);
                row.setCreatedAt(now);
                row.setNextRetryAt(now.minusSeconds(1));
                outboxRepo.saveAndFlush(row);
            }

            int pods = 8;
            CountDownLatch ready = new CountDownLatch(pods);
            CountDownLatch go = new CountDownLatch(1);
            ExecutorService pool = Executors.newFixedThreadPool(pods);
            List<Future<Integer>> futures = new ArrayList<>();
            try {
                for (int p = 0; p < pods; p++) {
                    futures.add(pool.submit(() -> {
                        ready.countDown();
                        go.await(5, TimeUnit.SECONDS);
                        return outboxService.dispatchDueBatch();
                    }));
                }
                assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
                go.countDown();

                int totalDelivered = 0;
                for (Future<Integer> f : futures) {
                    totalDelivered += f.get(15, TimeUnit.SECONDS);
                }
                assertThat(totalDelivered).isBetween(1, rowCount);
            } finally {
                pool.shutdownNow();
            }

            // If Spring's @Scheduled outbox poller concurrently claimed a row as a 9th replica, wait briefly for its HTTP POST to finish
            long deadline = System.currentTimeMillis() + 3000;
            while (receivedKeys.size() < rowCount && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }

            // Strictly 10 deliveries across all racing replicas -> ZERO duplicate HTTP POSTs!
            assertThat(receivedKeys).hasSize(rowCount);
            assertThat(new java.util.HashSet<>(receivedKeys)).hasSize(rowCount);
            for (String tid : expectedTaskIds) {
                List<WebhookOutboxEntity> items = outboxRepo.findByTaskIdOrderByCreatedAtAsc(tid);
                assertThat(items).hasSize(1);
                assertThat(items.get(0).getStatus()).isEqualTo(WebhookOutboxStatus.DELIVERED);
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void stuckTaskWatchdogFailsSilentRunningTaskReleasesSandboxAndEnqueuesOutbox() {
        int activeBefore = sandboxPool.metrics().activeLeaseCount();
        AgentTaskEntity task = orchestrationService.submitTask(
                "tenant-watchdog",
                "https://github.com/iemmmii/PatchCraft.git",
                "Simulate silently OOM-killed worker",
                50_000L,
                null,
                null,
                null,
                "http://127.0.0.1:19999/watchdog-cb",
                null
        );
        String taskId = task.getTaskId();
        assertThat(task.getStatus()).isEqualTo(TaskStatus.RUNNING);
        assertThat(sandboxPool.metrics().activeLeaseCount()).isEqualTo(activeBefore + 1);

        try {
            // Advance clock 45 minutes past default 30m stale timeout
            orchestrationService.setClock(java.time.Clock.fixed(
                    Instant.now().plus(java.time.Duration.ofMinutes(45)),
                    java.time.ZoneOffset.UTC
            ));
            int reaped = orchestrationService.recoverStaleActiveTasks();
            assertThat(reaped).isGreaterThanOrEqualTo(1);

            AgentTaskEntity after = orchestrationService.getTask(taskId);
            assertThat(after.getStatus()).isEqualTo(TaskStatus.FAILED);
            assertThat(sandboxPool.metrics().activeLeaseCount()).isLessThanOrEqualTo(activeBefore);

            List<WebhookOutboxEntity> outbox = outboxService.listForTask(taskId);
            assertThat(outbox).hasSize(1);
            assertThat(outbox.get(0).getEventType()).isEqualTo("TASK_FAILED");
            assertThat(outbox.get(0).getPayloadJson()).contains("WATCHDOG_STALE_TASK_TIMEOUT");
            // Clean up synthetic failed outbox row so other tests sharing H2 do not poll unreachable port 19999
            outboxRepo.deleteAll(outbox);
        } finally {
            orchestrationService.setClock(java.time.Clock.systemUTC());
        }
    }
}
