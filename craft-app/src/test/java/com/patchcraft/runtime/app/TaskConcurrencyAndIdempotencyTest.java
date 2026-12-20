package com.patchcraft.runtime.app;

import com.patchcraft.runtime.common.contract.AgentEvent;
import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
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
}
