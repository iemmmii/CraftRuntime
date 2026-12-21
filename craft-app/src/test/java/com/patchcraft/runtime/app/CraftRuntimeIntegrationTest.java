package com.patchcraft.runtime.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.common.contract.*;
import com.patchcraft.runtime.gateway.LlmGatewayProperties;
import com.patchcraft.runtime.gateway.UpstreamLlmClient;
import com.patchcraft.runtime.orchestrator.dispatch.InMemoryCommandDispatcher;
import com.patchcraft.runtime.orchestrator.outbox.WebhookDeliveryClient;
import com.patchcraft.runtime.orchestrator.outbox.WebhookOutboxService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@AutoConfigureObservability
class CraftRuntimeIntegrationTest {

    static final AtomicBoolean FAIL_PRIMARY_UPSTREAM = new AtomicBoolean(false);
    static final java.util.concurrent.CopyOnWriteArrayList<String> DELIVERED_WEBHOOK_KEYS = new java.util.concurrent.CopyOnWriteArrayList<>();

    @TestConfiguration
    static class StubLlmConfig {
        @Bean
        @Primary
        WebhookDeliveryClient stubWebhookDeliveryClient() {
            return (targetUrl, payloadJson, idempotencyKey) -> DELIVERED_WEBHOOK_KEYS.add(idempotencyKey);
        }

        @Bean
        @Primary
        UpstreamLlmClient stubUpstreamLlmClient(ObjectMapper mapper) {
            return (baseUrl, apiKey, requestBody) -> {
                if (FAIL_PRIMARY_UPSTREAM.get() && baseUrl.contains("deepseek")) {
                    throw new RuntimeException("Simulated 503 primary outage");
                }
                String model = String.valueOf(requestBody.getOrDefault("model", "deepseek-chat"));
                return mapper.valueToTree(Map.of(
                        "id", "chatcmpl-test",
                        "model", model,
                        "choices", List.of(Map.of("index", 0, "message", Map.of("role", "assistant", "content", "ok"))),
                        "usage", Map.of(
                                "prompt_tokens", 600,
                                "completion_tokens", 100,
                                "prompt_tokens_details", Map.of("cached_tokens", 400)
                        )
                ));
            };
        }
    }

    @Autowired MockMvc mockMvc;
    @Autowired ObjectMapper objectMapper;
    @Autowired InMemoryCommandDispatcher dispatcher;
    @Autowired LlmGatewayProperties llmProps;
    @Autowired WebhookOutboxService outboxService;
    @Autowired com.patchcraft.runtime.gateway.TaskBudgetTracker budgetTracker;
    @Autowired com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService orchestrationService;

    @BeforeEach
    void reset() {
        dispatcher.clear();
        DELIVERED_WEBHOOK_KEYS.clear();
        FAIL_PRIMARY_UPSTREAM.set(false);
        llmProps.setPrimaryModel("deepseek-primary");
        llmProps.setFastModel("deepseek-fast");
        llmProps.setFallbackBaseUrl("http://fallback-llm.local");
    }

    @Test
    void fullLifecycleEventSourcingHitlSuspendResumeAndTimeTravelFork() throws Exception {
        // 1. Submit task -> allocates warm container & dispatches START command
        MvcResult submitRes = mockMvc.perform(post("/api/tasks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "tenantId": "tenant-alpha",
                                  "repoUrl": "https://github.com/iemmmii/PatchCraft.git",
                                  "problemStatement": "Fix race condition in OrderService",
                                  "tokenBudget": 50000,
                                  "callbackUrl": "https://hooks.internal.test/task-done"
                                }
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andExpect(jsonPath("$.containerId").isNotEmpty())
                .andReturn();

        JsonNode taskJson = objectMapper.readTree(submitRes.getResponse().getContentAsString());
        String taskId = taskJson.get("taskId").asText();
        assertThat(dispatcher.getDispatched()).hasSize(1);
        assertThat(dispatcher.getDispatched().get(0).commandType()).isEqualTo(CommandType.START);

        // 2. Save checkpoint via /internal/tasks/{id}/checkpoints
        String ckptJson = """
                {
                  "schema_version": "1.0",
                  "task_id": "%s",
                  "checkpoint_id": "ckpt_0002_hitl",
                  "step_count": 2,
                  "seq_id": 2,
                  "status": "WAITING_APPROVAL",
                  "created_at": "2026-12-20T10:00:00Z",
                  "messages": [{"role": "system", "content": "sys"}]
                }
                """.formatted(taskId);
        mockMvc.perform(post("/internal/tasks/{taskId}/checkpoints", taskId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(ckptJson))
                .andExpect(status().isCreated());

        // 3. Ingest events (including duplicate seq_id=1 to verify idempotency!)
        AgentEvent ev1 = new AgentEvent("1.0", taskId, 1, 1, EventType.THOUGHT, Instant.now(), "trace-1", Map.of("content", "Inspecting"));
        mockMvc.perform(post("/internal/events").contentType(MediaType.APPLICATION_JSON).content(objectMapper.writeValueAsString(ev1)))
                .andExpect(status().isAccepted());
        mockMvc.perform(post("/internal/events").contentType(MediaType.APPLICATION_JSON).content(objectMapper.writeValueAsString(ev1)))
                .andExpect(status().isAccepted()); // idempotent duplicate

        AgentEvent ev2 = new AgentEvent("1.0", taskId, 2, 2, EventType.APPROVAL_REQUIRED, Instant.now(), "trace-1", Map.of(
                "approval_id", "appr_push_01",
                "checkpoint_id", "ckpt_0002_hitl",
                "tool_name", "bash",
                "command", "git push origin main",
                "risk_reason", "High-risk git push"
        ));
        mockMvc.perform(post("/internal/events").contentType(MediaType.APPLICATION_JSON).content(objectMapper.writeValueAsString(ev2)))
                .andExpect(status().isAccepted());

        // Verify task moved to WAITING_APPROVAL and incremental history replay works
        mockMvc.perform(get("/api/tasks/{taskId}", taskId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("WAITING_APPROVAL"));

        mockMvc.perform(get("/api/tasks/{taskId}/events/history", taskId).param("afterSeqId", "1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].seqId").value(2));

        // 4. Reviewer approves -> transitions WAITING_APPROVAL -> RESUMING & dispatches RESUME command
        mockMvc.perform(post("/api/approvals/{id}/decision", "appr_push_01")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "approval_id": "appr_push_01",
                                  "approved": true,
                                  "modified_command": "git push origin fix/safe",
                                  "reviewer_id": "tech-lead",
                                  "comment": "Push to feature branch instead"
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("APPROVED"));

        assertThat(dispatcher.getDispatched()).hasSize(2);
        assertThat(dispatcher.getDispatched().get(1).commandType()).isEqualTo(CommandType.RESUME);
        assertThat(dispatcher.getDispatched().get(1).checkpointRef()).isEqualTo("ckpt_0002_hitl");

        // 5. Worker resumes and emits TASK_FINISHED -> COMPLETED
        AgentEvent ev3 = new AgentEvent("1.0", taskId, 3, 3, EventType.TASK_FINISHED, Instant.now(), "trace-1",
                Map.of("exit_status", "Submitted", "metrics", Map.of("prompt_tokens", 1200, "completion_tokens", 300, "cost_usd", 0.02)));
        mockMvc.perform(post("/internal/events").contentType(MediaType.APPLICATION_JSON).content(objectMapper.writeValueAsString(ev3)))
                .andExpect(status().isAccepted());

        mockMvc.perform(get("/api/tasks/{taskId}", taskId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.tokenUsed").value(1500));

        // 5a. Terminal task automatically evicted from TaskBudgetTracker RAM (prevents heap leak!)
        assertThat(budgetTracker.isTracked(taskId)).isFalse();

        // 5a-2. Public tenant-scoped Checkpoint Lineage DAG API returns structured summary without bulky stateJson
        mockMvc.perform(get("/api/tasks/{taskId}/checkpoints", taskId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].checkpointId").value("ckpt_0002_hitl"))
                .andExpect(jsonPath("$[0].stepCount").value(2));

        // 5b. Transactional Outbox enqueued atomically with TASK_FINISHED and delivers cleanly
        // (wait briefly in case the @Scheduled outbox poller concurrently CAS-claimed this row a millisecond earlier)
        outboxService.dispatchDueBatch();
        long waitDeadline = System.currentTimeMillis() + 2_000L;
        while (!DELIVERED_WEBHOOK_KEYS.contains(taskId + ":TASK_FINISHED") && System.currentTimeMillis() < waitDeadline) {
            Thread.sleep(20L);
        }
        assertThat(DELIVERED_WEBHOOK_KEYS).contains(taskId + ":TASK_FINISHED");
        mockMvc.perform(get("/api/tasks/{taskId}/outbox", taskId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].status").value("DELIVERED"))
                .andExpect(jsonPath("$[0].targetUrl").value("https://hooks.internal.test/task-done"));

        // 6. Illegal transition on terminal COMPLETED task -> HTTP 409 Conflict
        AgentEvent illegalEv = new AgentEvent("1.0", taskId, 4, 4, EventType.APPROVAL_REQUIRED, Instant.now(), null, Map.of());
        mockMvc.perform(post("/internal/events").contentType(MediaType.APPLICATION_JSON).content(objectMapper.writeValueAsString(illegalEv)))
                .andExpect(status().isConflict());

        // 7. Time-Travel fork from historical checkpoint -> creates child task AND rewrites cloned checkpoint JSON cleanly!
        MvcResult forkRes = mockMvc.perform(post("/api/tasks/{taskId}/fork", taskId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "checkpointId": "ckpt_0002_hitl",
                                  "overrideInstruction": "Try alternative lock-free fix"
                                }
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.parentTaskId").value(taskId))
                .andExpect(jsonPath("$.forkedFromCheckpointId").value("ckpt_0002_hitl"))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andReturn();

        JsonNode forkedTask = objectMapper.readTree(forkRes.getResponse().getContentAsString());
        String forkedTaskId = forkedTask.get("taskId").asText();
        String forkedCkptId = forkedTask.get("latestCheckpointId").asText();

        // Regression test for Audit Bug #1: forked checkpoint JSON must have rewritten task_id, status=RUNNING, seq_id=0, null pending_approval, and override instruction!
        MvcResult ckptRes = mockMvc.perform(get("/internal/tasks/{taskId}/checkpoints/{ckptId}", forkedTaskId, forkedCkptId))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode rewrittenCkpt = objectMapper.readTree(ckptRes.getResponse().getContentAsString());
        assertThat(rewrittenCkpt.get("task_id").asText()).isEqualTo(forkedTaskId);
        assertThat(rewrittenCkpt.get("checkpoint_id").asText()).isEqualTo(forkedCkptId);
        assertThat(rewrittenCkpt.get("parent_checkpoint_id").asText()).isEqualTo("ckpt_0002_hitl");
        assertThat(rewrittenCkpt.get("status").asText()).isEqualTo("RUNNING");
        assertThat(rewrittenCkpt.get("seq_id").asLong()).isZero();
        assertThat(rewrittenCkpt.get("pending_approval").isNull()).isTrue();
        assertThat(rewrittenCkpt.get("messages").toString()).contains("Try alternative lock-free fix");

        // 8. Verify Prometheus actuator endpoint exposes WarmSandboxPool Gauges
        mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("craft_sandbox_warm_idle")));

        // 9. Verify OpenAPI 3 spec is published and documents core control-plane & gateway routes
        mockMvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.info.title").value("CraftRuntime Control Plane API"))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("/api/tasks")))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("/v1/chat/completions")));

        // 10. Verify paginated & filtered task search API
        mockMvc.perform(get("/api/tasks/search")
                        .param("tenantId", "tenant-alpha")
                        .param("status", "COMPLETED")
                        .param("q", "OrderService"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].taskId").value(taskId))
                .andExpect(jsonPath("$.totalElements").value(1));

        // 11. Verify OpenAI-compatible GET /v1/models discovery & admin watchdog sweep endpoint
        mockMvc.perform(get("/v1/models"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.object").value("list"))
                .andExpect(jsonPath("$.data[0].id").value("deepseek-primary"))
                .andExpect(jsonPath("$.data[1].id").value("deepseek-fast"));

        mockMvc.perform(post("/api/system/watchdog/sweep"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.staleTasksRecovered").isNumber())
                .andExpect(jsonPath("$.expiredApprovalsCancelled").isNumber())
                .andExpect(jsonPath("$.containersReaped").isNumber());

        // 12. Verify Tenant Usage Snapshot & Flyway V4 Immutable Audit Trail
        mockMvc.perform(get("/api/tenants/{tenantId}/usage", "tenant-alpha"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("tenant-alpha"))
                .andExpect(jsonPath("$.totalTasks").value(2))
                .andExpect(jsonPath("$.totalTokensUsed").value(1500));

        mockMvc.perform(get("/api/system/audit")
                        .param("tenantId", "tenant-alpha")
                        .param("action", "APPROVAL_DECIDED"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].action").value("APPROVAL_DECIDED"))
                .andExpect(jsonPath("$.content[0].actor").value("tech-lead"))
                .andExpect(jsonPath("$.content[0].requestId").isNotEmpty());

        // 13. Verify custom Actuator HealthIndicator & LLM Gateway Health API
        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.components.craftRuntime.details.sandboxPool.maxTotal").isNumber())
                .andExpect(jsonPath("$.components.craftRuntime.details.llmGateway.circuitBreakerState").value("CLOSED"));

        mockMvc.perform(get("/api/system/gateway-health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.circuitBreakerState").value("CLOSED"))
                .andExpect(jsonPath("$.primaryModel").value("deepseek-primary"));
    }

    @Test
    void llmGatewayRoutesByRoleFallsBackOnOutageAndEnforces402BudgetLimit() throws Exception {
        // Create task with tight 1000-token budget
        MvcResult taskRes = mockMvc.perform(post("/api/tasks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "tenantId": "tenant-llm",
                                  "problemStatement": "Test budget guard",
                                  "tokenBudget": 1000
                                }
                                """))
                .andExpect(status().isCreated())
                .andReturn();
        String taskId = objectMapper.readTree(taskRes.getResponse().getContentAsString()).get("taskId").asText();

        // 1. Subagent role routes to fast model (uses 700 tokens -> within 1000 budget)
        mockMvc.perform(post("/v1/chat/completions")
                        .header("X-Task-Id", taskId)
                        .header("X-Tenant-Id", "tenant-llm")
                        .header("X-Agent-Role", "compressor")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"model": "ignored", "messages": [{"role": "user", "content": "summarize"}]}
                                """))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Craft-Routed-Model", "deepseek-fast"))
                .andExpect(header().string("X-Craft-Used-Fallback", "false"))
                .andExpect(header().exists("X-Craft-Estimated-Cost-Usd"));

        // 2. Primary outage triggers Resilience4j fallback seamlessly (uses +700 -> total 1400 > 1000)
        FAIL_PRIMARY_UPSTREAM.set(true);
        mockMvc.perform(post("/v1/chat/completions")
                        .header("X-Task-Id", taskId)
                        .header("X-Tenant-Id", "tenant-llm")
                        .header("X-Agent-Role", "executor")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"model": "ignored", "messages": [{"role": "user", "content": "fix bug"}]}
                                """))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Craft-Routed-Model", "deepseek-primary"))
                .andExpect(header().string("X-Craft-Used-Fallback", "true"));

        // 3. Next call immediately blocked with HTTP 402 Payment Required!
        mockMvc.perform(post("/v1/chat/completions")
                        .header("X-Task-Id", taskId)
                        .header("X-Tenant-Id", "tenant-llm")
                        .header("X-Agent-Role", "executor")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"model": "ignored", "messages": [{"role": "user", "content": "one more"}]}
                                """))
                .andExpect(status().isPaymentRequired())
                .andExpect(jsonPath("$.error").value("BUDGET_EXCEEDED"));

        // 4. Simulate control-plane restart by evicting in-memory cache -> must hydrate from DB and STILL enforce HTTP 402!
        budgetTracker.evictTask(taskId);
        mockMvc.perform(post("/v1/chat/completions")
                        .header("X-Task-Id", taskId)
                        .header("X-Tenant-Id", "tenant-llm")
                        .header("X-Agent-Role", "executor")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"model": "ignored", "messages": [{"role": "user", "content": "after restart"}]}
                                """))
                .andExpect(status().isPaymentRequired())
                .andExpect(jsonPath("$.error").value("BUDGET_EXCEEDED"));
    }

    @Test
    void mcpRegistryValidatesManifestAndComputesSha256() throws Exception {
        String validManifest = """
                {
                  "server_name": "maven-tools",
                  "version": "1.0.0",
                  "tools": [
                    {
                      "name": "run_unit_tests",
                      "description": "Run JUnit suite",
                      "inputSchema": {"type": "object", "properties": {"module": {"type": "string"}}}
                    }
                  ]
                }
                """;

        mockMvc.perform(post("/api/registry/mcp")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validManifest))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.serverName").value("maven-tools"))
                .andExpect(jsonPath("$.toolCount").value(1))
                .andExpect(jsonPath("$.sha256Checksum").isNotEmpty());

        // Invalid manifest (missing object inputSchema) -> HTTP 400
        mockMvc.perform(post("/api/registry/mcp")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"server_name": "bad", "version": "1.0.0", "tools": [{"name": "t1"}]}
                                """))
                .andExpect(status().isBadRequest());
    }

    @Test
    void enforcesPerTenantConcurrencyQuotaAndRejectsUnsafeCallbackScheme() throws Exception {
        int prevLimit = orchestrationService.getMaxActiveTasksPerTenant();
        orchestrationService.setMaxActiveTasksPerTenant(1);
        try {
            // Unsafe callback URL scheme rejected with 400 BEFORE borrowing a sandbox
            mockMvc.perform(post("/api/tasks")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-quota-a",
                                      "problemStatement": "Bad scheme test",
                                      "callbackUrl": "file:///etc/passwd"
                                    }
                                    """))
                    .andExpect(status().isBadRequest());

            // 1st active task for tenant-quota-a succeeds
            MvcResult firstRes = mockMvc.perform(post("/api/tasks")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-quota-a",
                                      "problemStatement": "Active task 1"
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            String firstTaskId = objectMapper.readTree(firstRes.getResponse().getContentAsString()).get("taskId").asText();

            // 2nd concurrent active task for tenant-quota-a hits noisy-neighbor cap -> HTTP 429
            mockMvc.perform(post("/api/tasks")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-quota-a",
                                      "problemStatement": "Active task 2 blocked"
                                    }
                                    """))
                    .andExpect(status().isTooManyRequests())
                    .andExpect(header().exists("Retry-After"))
                    .andExpect(jsonPath("$.error").value("RATE_LIMIT_EXCEEDED"));

            // Different tenant is completely unaffected -> HTTP 201
            MvcResult otherRes = mockMvc.perform(post("/api/tasks")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-quota-b",
                                      "problemStatement": "Fair tenant succeeds"
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            String otherTaskId = objectMapper.readTree(otherRes.getResponse().getContentAsString()).get("taskId").asText();

            // Verify worker status probe & heartbeat before cancellation -> cancel_requested becomes true after cancel!
            mockMvc.perform(get("/internal/tasks/{taskId}/status", firstTaskId))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cancel_requested").value(false))
                    .andExpect(jsonPath("$.status").value("RUNNING"));
            mockMvc.perform(post("/internal/tasks/{taskId}/heartbeat", firstTaskId))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cancel_requested").value(false));

            // Cancel first task -> quota freed -> tenant-quota-a can submit again!
            mockMvc.perform(post("/api/tasks/{taskId}/cancel", firstTaskId)).andExpect(status().isOk());
            mockMvc.perform(get("/internal/tasks/{taskId}/status", firstTaskId))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cancel_requested").value(true))
                    .andExpect(jsonPath("$.terminal").value(true));
            // Late in-flight TASK_FAILED / APPROVAL_REQUIRED arriving after CANCELLED must be absorbed cleanly without 409 or spurious outbox
            mockMvc.perform(post("/internal/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "schema_version": "1.0",
                                      "task_id": "%s",
                                      "seq_id": 1,
                                      "step_count": 1,
                                      "event_type": "TASK_FAILED",
                                      "timestamp": "2026-12-20T12:00:00Z",
                                      "payload": {"exit_status": "Cancelled"}
                                    }
                                    """.formatted(firstTaskId)))
                    .andExpect(status().isAccepted());
            assertThat(orchestrationService.getTask(firstTaskId).getStatus()).isEqualTo(TaskStatus.CANCELLED);
            assertThat(outboxService.listForTask(firstTaskId)).isEmpty();
            mockMvc.perform(post("/api/tasks/{taskId}/cancel", otherTaskId)).andExpect(status().isOk());

            MvcResult retryRes = mockMvc.perform(post("/api/tasks")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-quota-a",
                                      "problemStatement": "Allowed after release"
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            String retryTaskId = objectMapper.readTree(retryRes.getResponse().getContentAsString()).get("taskId").asText();
            mockMvc.perform(post("/api/tasks/{taskId}/cancel", retryTaskId)).andExpect(status().isOk());
        } finally {
            orchestrationService.setMaxActiveTasksPerTenant(prevLimit);
        }
    }
}
