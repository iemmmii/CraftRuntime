package com.patchcraft.runtime.app;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.app.config.DrainStateManager;
import com.patchcraft.runtime.app.security.JwtTokenService;
import com.patchcraft.runtime.app.security.TenantAuthFilter;
import com.patchcraft.runtime.app.web.GitHubWebhookController;
import com.patchcraft.runtime.gateway.LlmGatewayProperties;
import com.patchcraft.runtime.common.contract.AgentEvent;
import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.orchestrator.dispatch.CommandDispatcher;
import com.patchcraft.runtime.orchestrator.dispatch.InMemoryCommandDispatcher;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.outbox.RestClientWebhookDeliveryClient;
import com.patchcraft.runtime.orchestrator.outbox.WebhookOutboxService;
import com.patchcraft.runtime.orchestrator.repository.AgentTaskRepository;
import com.patchcraft.runtime.orchestrator.repository.TenantApiKeyRepository;
import com.patchcraft.runtime.orchestrator.repository.WebhookOutboxRepository;
import com.patchcraft.runtime.orchestrator.service.LlmUsageLedgerService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.orchestrator.service.TaskScheduleService;
import com.patchcraft.runtime.orchestrator.service.TelemetryMaintenanceService;
import com.patchcraft.runtime.orchestrator.service.TenantPolicyService;
import com.patchcraft.runtime.orchestrator.service.WorkerRegistryService;
import com.patchcraft.runtime.sandbox.WarmSandboxPool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
class SecurityAndWebhookIntegrationTest {

    @Autowired MockMvc mockMvc;
    @Autowired ObjectMapper objectMapper;
    @Autowired JwtTokenService jwtTokenService;
    @Autowired TenantAuthFilter tenantAuthFilter;
    @Autowired DrainStateManager drainStateManager;
    @Autowired TaskOrchestrationService orchestrationService;
    @Autowired LlmUsageLedgerService llmUsageLedgerService;
    @Autowired TelemetryMaintenanceService telemetryService;
    @Autowired TenantPolicyService tenantPolicyService;
    @Autowired TenantApiKeyRepository apiKeyRepository;
    @Autowired AgentTaskRepository taskRepository;
    @Autowired WebhookOutboxRepository outboxRepository;
    @Autowired WebhookOutboxService outboxService;
    @Autowired LlmGatewayProperties llmGatewayProperties;
    @Autowired WarmSandboxPool sandboxPool;
    @Autowired WorkerRegistryService workerRegistryService;
    @Autowired CommandDispatcher commandDispatcher;
    @Autowired TaskScheduleService taskScheduleService;

    @Autowired
    private org.springframework.transaction.PlatformTransactionManager txManager;

    @AfterEach
    void tearDown() {
        tenantAuthFilter.setSecurityEnabled(false);
        drainStateManager.setDraining(false);
        orchestrationService.setClock(Clock.systemUTC());
        telemetryService.setClock(Clock.systemUTC());
        workerRegistryService.setClock(Clock.systemUTC());
        outboxService.setClock(Clock.systemUTC());
        outboxService.resetHostCircuit(null);
    }

    @Test
    void jwtFilterEnforces401And403CrossTenantIsolation() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);

        // 1. Missing token -> 401
        mockMvc.perform(get("/api/tasks"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.error").value("UNAUTHORIZED"));

        // 2. Tampered token & alg:none forged header -> 401
        mockMvc.perform(get("/api/tasks").header(HttpHeaders.AUTHORIZATION, "Bearer invalid.jwt.sig"))
                .andExpect(status().isUnauthorized());
        String algNoneHeader = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString("{\"alg\":\"none\",\"typ\":\"JWT\"}".getBytes());
        String fakePayload = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString("{\"sub\":\"hacker\",\"tenant_id\":\"tenant-A\",\"exp\":9999999999}".getBytes());
        mockMvc.perform(get("/api/tasks").header(HttpHeaders.AUTHORIZATION, "Bearer " + algNoneHeader + "." + fakePayload + ".sig"))
                .andExpect(status().isUnauthorized());

        String tokenA = jwtTokenService.issueToken("tenant-A", "alice", Set.of("USER"), Duration.ofMinutes(10));
        String tokenB = jwtTokenService.issueToken("tenant-B", "bob", Set.of("USER"), Duration.ofMinutes(10));
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(10));

        // 3. Tenant A creates a task -> 201
        MvcResult createRes = mockMvc.perform(post("/api/tasks")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"tenantId": "tenant-A", "problemStatement": "Fix tenant A service"}
                                """))
                .andExpect(status().isCreated())
                .andReturn();
        String taskId = objectMapper.readTree(createRes.getResponse().getContentAsString()).get("taskId").asText();

        // 4. Tenant B tries to read, SSE-stream, or cancel Tenant A's task -> 403 Forbidden!
        mockMvc.perform(get("/api/tasks/{taskId}", taskId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error").value("FORBIDDEN"));

        mockMvc.perform(get("/api/tasks/{taskId}/events", taskId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB))
                .andExpect(status().isForbidden());

        mockMvc.perform(post("/api/tasks/{taskId}/cancel", taskId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB))
                .andExpect(status().isForbidden());

        mockMvc.perform(get("/api/tasks/{taskId}/checkpoints", taskId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB))
                .andExpect(status().isForbidden());

        // Regression test for Audit Bug #2: GET /api/tasks for Tenant B must NOT leak Tenant A's task!
        MvcResult listB = mockMvc.perform(get("/api/tasks")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(listB.getResponse().getContentAsString()).doesNotContain(taskId);

        // Tenant B must also get 403 when trying to approve Tenant A's pending HITL approval!
        orchestrationService.ingestEvent(new AgentEvent(
                "1.0", taskId, 1, 1, EventType.APPROVAL_REQUIRED, Instant.now(), null,
                Map.of("approval_id", "appr_idor_1", "checkpoint_id", "ckpt_i1", "command", "git push", "risk_reason", "push")
        ));
        mockMvc.perform(post("/api/approvals/{id}/decision", "appr_idor_1")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"approval_id": "appr_idor_1", "approved": true, "reviewer_id": "bob"}
                                """))
                .andExpect(status().isForbidden());

        // 5. Admin can inspect Tenant A's task -> 200
        mockMvc.perform(get("/api/tasks/{taskId}", taskId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("tenant-A"));

        // 6. Internal worker endpoints require valid X-Craft-Internal-Token when security is enabled
        mockMvc.perform(get("/internal/tasks/{taskId}/checkpoints", taskId))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/internal/tasks/{taskId}/checkpoints", taskId)
                        .header(TenantAuthFilter.INTERNAL_TOKEN_HEADER, "wrong-secret"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/internal/tasks/{taskId}/checkpoints", taskId)
                        .header(TenantAuthFilter.INTERNAL_TOKEN_HEADER, "craft-internal-dev-token"))
                .andExpect(status().isOk())
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header().exists("X-Request-Id"));

        // 7. LLM Proxy (/v1/chat/completions) rejects unauthenticated callers with 401 and blocks cross-tenant X-Task-Id with 403!
        mockMvc.perform(post("/v1/chat/completions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"model": "deepseek-chat", "messages": [{"role": "user", "content": "hi"}]}
                                """))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(post("/v1/chat/completions")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB)
                        .header("X-Task-Id", taskId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"model": "deepseek-chat", "messages": [{"role": "user", "content": "steal tenant A task"}]}
                                """))
                .andExpect(status().isForbidden());

        // 8. Tenant Usage IDOR & Admin-only Audit Trail / MCP Registry guards
        mockMvc.perform(get("/api/tenants/tenant-A/usage")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("tenant-A"));
        mockMvc.perform(get("/api/tenants/tenant-A/usage")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/system/audit")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/system/audit")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk());
    }

    @Test
    void githubWebhookVerifiesHmacSignatureAndTriggersTaskOnMatchingLabel() throws Exception {
        String payload = """
                {
                  "action": "labeled",
                  "label": {"name": "patchcraft-fix"},
                  "repository": {
                    "clone_url": "https://github.com/iemmmii/demo.git",
                    "owner": {"login": "iemmmii"}
                  },
                  "issue": {
                    "number": 42,
                    "title": "Fix NPE in OrderService",
                    "body": "Occurs when order is already cancelled."
                  }
                }
                """;
        String validSig = "sha256=" + GitHubWebhookController.computeHmacSha256Hex(payload, "craft-dev-webhook-secret");

        // Invalid signature -> 401
        mockMvc.perform(post("/api/webhooks/github")
                        .header("X-GitHub-Event", "issues")
                        .header("X-Hub-Signature-256", "sha256=deadbeef")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isUnauthorized());

        // Valid signature -> 202 Accepted & task launched; duplicate X-GitHub-Delivery returns IDENTICAL task_id!
        MvcResult firstGh = mockMvc.perform(post("/api/webhooks/github")
                        .header("X-GitHub-Event", "issues")
                        .header("X-GitHub-Delivery", "delivery-uuid-42")
                        .header("X-Hub-Signature-256", validSig)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.triggered").value(true))
                .andExpect(jsonPath("$.issue_number").value(42))
                .andExpect(jsonPath("$.task_id").isNotEmpty())
                .andReturn();
        String firstTaskId = objectMapper.readTree(firstGh.getResponse().getContentAsString()).get("task_id").asText();

        mockMvc.perform(post("/api/webhooks/github")
                        .header("X-GitHub-Event", "issues")
                        .header("X-GitHub-Delivery", "delivery-uuid-42")
                        .header("X-Hub-Signature-256", validSig)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.task_id").value(firstTaskId));
    }

    @Test
    void staleHitlApprovalExpiresAndCancelsPausedTaskReleasingSandbox() {
        AgentTaskEntity task = orchestrationService.submitTask(
                "tenant-exp", "local://repo", "Needs approval", 50_000L, null, null, null);
        orchestrationService.ingestEvent(new AgentEvent(
                "1.0", task.getTaskId(), 1, 1, EventType.APPROVAL_REQUIRED, Instant.now(), null,
                Map.of("approval_id", "appr_stale_1", "checkpoint_id", "ckpt_s1", "command", "git push", "risk_reason", "push")
        ));
        assertThat(orchestrationService.getTask(task.getTaskId()).getStatus()).isEqualTo(TaskStatus.WAITING_APPROVAL);

        // Advance clock by 1 hour so approval exceeds 30-min TTL
        orchestrationService.setClock(Clock.fixed(Instant.now().plus(Duration.ofHours(1)), ZoneOffset.UTC));
        int expired = orchestrationService.expireStaleApprovalsOlderThan(Duration.ofMinutes(30));

        assertThat(expired).isGreaterThanOrEqualTo(1);
        assertThat(orchestrationService.getTask(task.getTaskId()).getStatus()).isEqualTo(TaskStatus.CANCELLED);
    }

    @Test
    void authTokenEndpointMintsWorkingScopedJwtAndLogsAuditEvent() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);

        String reqBody = """
                {"tenantId": "tenant-minted", "subject": "svc-ci", "roles": ["user"], "ttlSeconds": 999999}
                """;

        // 1. Missing or invalid X-Craft-Internal-Token -> 401
        mockMvc.perform(post("/api/auth/token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(reqBody))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/api/auth/token")
                        .header(TenantAuthFilter.INTERNAL_TOKEN_HEADER, "bad-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(reqBody))
                .andExpect(status().isUnauthorized());

        // Unsupported role -> 400 Bad Request
        mockMvc.perform(post("/api/auth/token")
                        .header(TenantAuthFilter.INTERNAL_TOKEN_HEADER, "craft-internal-dev-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"tenantId": "tenant-minted", "subject": "svc-ci", "roles": ["SUPER_ROOT"]}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("BAD_REQUEST"));

        // 2. Valid X-Craft-Internal-Token -> 200 with TTL capped to 86400s and normalized uppercase role
        MvcResult issued = mockMvc.perform(post("/api/auth/token")
                        .header(TenantAuthFilter.INTERNAL_TOKEN_HEADER, "craft-internal-dev-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(reqBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.token_type").value("Bearer"))
                .andExpect(jsonPath("$.tenant_id").value("tenant-minted"))
                .andExpect(jsonPath("$.expires_in_seconds").value(86400))
                .andExpect(jsonPath("$.roles[0]").value("USER"))
                .andReturn();

        String mintedJwt = objectMapper.readTree(issued.getResponse().getContentAsString()).get("token").asText();

        // 3. Minted JWT authenticates against /v1/models and own tenant usage, while blocked on other tenant (403)
        mockMvc.perform(get("/v1/models")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintedJwt))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/tenants/tenant-minted/usage")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintedJwt))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("tenant-minted"));

        mockMvc.perform(get("/api/tenants/tenant-other/usage")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintedJwt))
                .andExpect(status().isForbidden());

        // 4. Verify TOKEN_ISSUED audit entry is recorded
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        mockMvc.perform(get("/api/system/audit")
                        .param("action", "TOKEN_ISSUED")
                        .param("tenantId", "tenant-minted")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));
    }

    @Test
    void drainModeRequiresAdminMarksHealthOutOfServiceAndRejectsNewIngressWith503() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String userToken = jwtTokenService.issueToken("tenant-drain", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));

        // 1. Non-admin cannot toggle drain -> 403
        mockMvc.perform(post("/api/system/drain")
                        .param("enabled", "true")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                .andExpect(status().isForbidden());

        try {
            // 2. Admin enables drain -> 200
            mockMvc.perform(post("/api/system/drain")
                            .param("enabled", "true")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.draining").value(true));

            // 3. Actuator readiness/health transitions to 503 OUT_OF_SERVICE
            mockMvc.perform(get("/actuator/health"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.status").value("OUT_OF_SERVICE"));

            // 4. New task submissions & GitHub webhooks fail fast with 503 so load balancers retry healthy replicas
            mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-drain", "problemStatement": "Should reject while draining"}
                                    """))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header().string("Retry-After", "30"))
                    .andExpect(jsonPath("$.error").value("NODE_DRAINING"));

            String ghPayload = "{\"action\":\"labeled\"}";
            String ghSig = "sha256=" + GitHubWebhookController.computeHmacSha256Hex(ghPayload, "craft-dev-webhook-secret");
            mockMvc.perform(post("/api/webhooks/github")
                            .header("X-GitHub-Event", "issues")
                            .header("X-Hub-Signature-256", ghSig)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(ghPayload))
                    .andExpect(status().isServiceUnavailable());
        } finally {
            // 5. Disable drain -> health returns 200 UP
            mockMvc.perform(post("/api/system/drain")
                            .param("enabled", "false")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.draining").value(false));
        }

        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    @Test
    void dynamicTenantPolicyEnforcesConcurrencyBudgetModelAllowlistAndSuspension() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String tenantId = "tenant-gov-tier";
        String userToken = jwtTokenService.issueToken(tenantId, "dev-user", Set.of("USER"), Duration.ofMinutes(5));
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));

        // 1. Non-admin cannot mutate tenant policy -> 403
        mockMvc.perform(put("/api/system/tenants/{id}/policy", tenantId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"planTier": "STARTER", "maxActiveTasks": 1}
                                """))
                .andExpect(status().isForbidden());

        String createdTaskId = null;
        try {
            // 2. Admin configures strict STARTER policy (maxActiveTasks=1, maxTokenBudget=50000, rpmLimit=1, allowedModels=[deepseek-chat])
            mockMvc.perform(put("/api/system/tenants/{id}/policy", tenantId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "planTier": "STARTER",
                                      "enabled": true,
                                      "maxActiveTasks": 1,
                                      "maxTokenBudgetPerTask": 50000,
                                      "rpmLimit": 1,
                                      "monthlyBudgetUsd": 0.05,
                                      "allowedModels": ["deepseek-chat"]
                                    }
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.planTier").value("STARTER"))
                    .andExpect(jsonPath("$.rpmLimit").value(1))
                    .andExpect(jsonPath("$.maxActiveTasks").value(1));

            // 3. Oversized tokenBudget -> 400 Bad Request
            mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-gov-tier", "problemStatement": "Over budget", "tokenBudget": 99999}
                                    """))
                    .andExpect(status().isBadRequest());

            // 4. Disallowed model on /v1/chat/completions -> 403 Forbidden
            mockMvc.perform(post("/v1/chat/completions")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"model": "gpt-4o-pro", "messages": [{"role": "user", "content": "hi"}]}
                                    """))
                    .andExpect(status().isForbidden());

            // 5. First valid task succeeds (201), second concurrent active task hits custom maxActiveTasks=1 -> 429!
            MvcResult t1 = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-gov-tier", "problemStatement": "Task 1", "tokenBudget": 20000}
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            createdTaskId = objectMapper.readTree(t1.getResponse().getContentAsString()).get("taskId").asText();

            mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-gov-tier", "problemStatement": "Task 2 hits quota", "tokenBudget": 20000}
                                    """))
                    .andExpect(status().isTooManyRequests());

            // 6. Usage endpoint reflects active planTier & monthlyBudgetUsd
            mockMvc.perform(get("/api/tenants/{id}/usage", tenantId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.planTier").value("STARTER"))
                    .andExpect(jsonPath("$.maxActiveTasks").value(1))
                    .andExpect(jsonPath("$.monthlyBudgetUsd").value(0.05));

            // 7. Exceeding monthlyBudgetUsd triggers 402 Payment Required on next submission after cancelling active task
            orchestrationService.recordTokenUsage(createdTaskId, 1000L, 0.06);
            orchestrationService.cancelTask(createdTaskId);
            createdTaskId = null;

            mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-gov-tier", "problemStatement": "Over monthly USD cap", "tokenBudget": 10000}
                                    """))
                    .andExpect(status().isPaymentRequired())
                    .andExpect(jsonPath("$.error").value("BUDGET_EXCEEDED"));

            // 8. Suspending tenant -> 403 TENANT_SUSPENDED
            mockMvc.perform(put("/api/system/tenants/{id}/policy", tenantId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"enabled": false}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.enabled").value(false));

            mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-gov-tier", "problemStatement": "Suspended tenant"}
                                    """))
                    .andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.error").value("TENANT_SUSPENDED"));

            // 9. Verify V4 Audit Trail recorded TENANT_POLICY_UPDATED
            mockMvc.perform(get("/api/system/audit")
                            .param("tenantId", tenantId)
                            .param("action", "TENANT_POLICY_UPDATED")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalElements").value(org.hamcrest.Matchers.greaterThanOrEqualTo(2)));
        } finally {
            if (createdTaskId != null) {
                orchestrationService.cancelTask(createdTaskId);
            }
            mockMvc.perform(delete("/api/system/tenants/{id}/policy", tenantId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isNoContent());
        }
    }

    @Test
    void forensicBundleEnforcesTenantIsolationAndRetentionPurgesOnlyExpiredTerminalTelemetry() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String tokenA = jwtTokenService.issueToken("tenant-bundle-a", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String tokenB = jwtTokenService.issueToken("tenant-bundle-b", "bob", Set.of("USER"), Duration.ofMinutes(5));
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));

        AgentTaskEntity terminalTask = orchestrationService.submitTask(
                "tenant-bundle-a", "local://repo", "Completed task for retention test", 20_000L, null, null, null);
        AgentTaskEntity activeTask = orchestrationService.submitTask(
                "tenant-bundle-a", "local://repo", "Active task must survive purge", 20_000L, null, null, null);

        try {
            orchestrationService.ingestEvent(new AgentEvent(
                    "1.0", terminalTask.getTaskId(), 1, 1, EventType.TASK_FINISHED, Instant.now(), null,
                    Map.of("exit_status", "Submitted")
            ));
            orchestrationService.ingestEvent(new AgentEvent(
                    "1.0", activeTask.getTaskId(), 1, 1, EventType.TOOL_CALL, Instant.now(), null,
                    Map.of("command", "pytest")
            ));

            // 1. Cross-tenant bundle access blocked with 403; owning tenant receives full SHA-256 sealed bundle
            mockMvc.perform(get("/api/tasks/{id}/bundle", terminalTask.getTaskId())
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB))
                    .andExpect(status().isForbidden());

            mockMvc.perform(get("/api/tasks/{id}/bundle", terminalTask.getTaskId())
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.schemaVersion").value("1.0"))
                    .andExpect(jsonPath("$.task.taskId").value(terminalTask.getTaskId()))
                    .andExpect(jsonPath("$.events.length()").value(1))
                    .andExpect(jsonPath("$.sha256Checksum").value(org.hamcrest.Matchers.matchesPattern("^[a-f0-9]{64}$")));

            // 2. Non-admin cannot invoke telemetry retention purge -> 403
            mockMvc.perform(post("/api/system/maintenance/purge-old-events")
                            .param("retentionDays", "30")
                            .param("dryRun", "true")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA))
                    .andExpect(status().isForbidden());

            // Advance telemetry clock by 45 days so terminalTask is past 30-day retention window
            telemetryService.setClock(Clock.fixed(Instant.now().plus(Duration.ofDays(45)), ZoneOffset.UTC));

            // 3. Dry run reports affected rows without deleting
            mockMvc.perform(post("/api/system/maintenance/purge-old-events")
                            .param("retentionDays", "30")
                            .param("dryRun", "true")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.dryRun").value(true))
                    .andExpect(jsonPath("$.eligibleTerminalTasks").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                    .andExpect(jsonPath("$.eventsAffected").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));
            assertThat(orchestrationService.getEventsAfter(terminalTask.getTaskId(), 0)).hasSize(1);

            // 4. Live purge deletes terminal task events while STRICTLY preserving active task events & task summary row!
            mockMvc.perform(post("/api/system/maintenance/purge-old-events")
                            .param("retentionDays", "30")
                            .param("dryRun", "false")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.dryRun").value(false));

            assertThat(orchestrationService.getEventsAfter(terminalTask.getTaskId(), 0)).isEmpty();
            assertThat(orchestrationService.getTask(terminalTask.getTaskId()).getStatus()).isEqualTo(TaskStatus.COMPLETED);
            assertThat(orchestrationService.getEventsAfter(activeTask.getTaskId(), 0)).hasSize(1);
        } finally {
            orchestrationService.cancelTask(activeTask.getTaskId());
        }
    }

    @Test
    void hashedTenantApiKeyAuthenticatesEnforcesIsolationAndRevokesCleanly() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String regularToken = jwtTokenService.issueToken("tenant-key-owner", "bob", Set.of("USER"), Duration.ofMinutes(5));

        // 1. Non-admin cannot issue API keys -> 403
        mockMvc.perform(post("/api/system/tenants/tenant-key-owner/api-keys")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + regularToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name": "ci-runner", "roles": ["USER"], "ttlDays": 30}
                                """))
                .andExpect(status().isForbidden());

        // 2. Admin issues API key -> 201 returning plaintext ONCE; DB stores ONLY SHA-256 hash!
        MvcResult issuedRes = mockMvc.perform(post("/api/system/tenants/tenant-key-owner/api-keys")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name": "ci-runner", "roles": ["USER"], "ttlDays": 30}
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.apiKey").value(org.hamcrest.Matchers.startsWith("ck_")))
                .andReturn();

        var issuedJson = objectMapper.readTree(issuedRes.getResponse().getContentAsString());
        String keyId = issuedJson.get("keyId").asText();
        String plaintextKey = issuedJson.get("apiKey").asText();

        var persisted = apiKeyRepository.findById(keyId).orElseThrow();
        assertThat(persisted.getKeyHash()).hasSize(64).doesNotContain(plaintextKey);

        // 3. Plaintext key authenticates against /v1/models and own tenant usage, blocked on other tenant (403)
        mockMvc.perform(get("/v1/models")
                        .header(TenantAuthFilter.API_KEY_HEADER, plaintextKey))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/tenants/tenant-key-owner/usage")
                        .header(TenantAuthFilter.API_KEY_HEADER, plaintextKey))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("tenant-key-owner"));

        mockMvc.perform(get("/api/tenants/tenant-other/usage")
                        .header(TenantAuthFilter.API_KEY_HEADER, plaintextKey))
                .andExpect(status().isForbidden());

        // 4. Metadata listing exposes prefix only (never hash or plaintext secret)
        MvcResult listRes = mockMvc.perform(get("/api/system/tenants/tenant-key-owner/api-keys")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(listRes.getResponse().getContentAsString())
                .contains(keyId)
                .doesNotContain(plaintextKey)
                .doesNotContain(persisted.getKeyHash());

        // 5. Revoke key -> subsequent request immediately rejected with 401!
        mockMvc.perform(delete("/api/system/api-keys/{keyId}", keyId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.revoked").value(true));

        mockMvc.perform(get("/api/tenants/tenant-key-owner/usage")
                        .header(TenantAuthFilter.API_KEY_HEADER, plaintextKey))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void outboundWebhookDeliverySignsPayloadWithReplayResistantHmacSha256() throws Exception {
        java.util.concurrent.atomic.AtomicReference<String> gotSig = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<String> gotTs = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<String> gotBody = new java.util.concurrent.atomic.AtomicReference<>();

        com.sun.net.httpserver.HttpServer server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/signed-hook", exchange -> {
            gotSig.set(exchange.getRequestHeaders().getFirst("X-Craft-Signature-256"));
            gotTs.set(exchange.getRequestHeaders().getFirst("X-Craft-Timestamp"));
            gotBody.set(new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try {
            String payload = "{\"task_id\":\"task_sig_1\",\"status\":\"COMPLETED\"}";
            String ts = "1766275200";
            String expectedSig = WebhookOutboxService.computeSignatureHeader(ts, payload, "craft-dev-outbox-signing-secret");
            RestClientWebhookDeliveryClient client = new RestClientWebhookDeliveryClient();
            client.postJson(
                    "http://127.0.0.1:" + server.getAddress().getPort() + "/signed-hook",
                    payload,
                    "task_sig_1:TASK_FINISHED",
                    Map.of("X-Craft-Timestamp", ts, "X-Craft-Signature-256", expectedSig)
            );
            assertThat(gotTs.get()).isEqualTo(ts);
            assertThat(gotSig.get()).isEqualTo(expectedSig).startsWith("sha256=");
            assertThat(gotBody.get()).isEqualTo(payload);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void taskPriorityTagsExactSearchAndK8sPreStopInternalDrainTokenWorkEndToEnd() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String userToken = jwtTokenService.issueToken("tenant-prio", "carol", Set.of("USER"), Duration.ofMinutes(5));

        String lowId = null;
        String urgentId = null;
        try {
            // 1. Submit low-priority task (priority=9, tag=reprod) and urgent task (priority=1, tag=prod)
            MvcResult lowRes = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-prio", "problemStatement": "Background cleanup", "priority": 9, "tags": ["reprod", "low"]}
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.priority").value(9))
                    .andReturn();
            lowId = objectMapper.readTree(lowRes.getResponse().getContentAsString()).get("taskId").asText();

            MvcResult urgentRes = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-prio", "problemStatement": "Critical prod outage", "priority": 1, "tags": ["prod", "p0"]}
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.priority").value(1))
                    .andReturn();
            urgentId = objectMapper.readTree(urgentRes.getResponse().getContentAsString()).get("taskId").asText();

            // Invalid priority (>10) rejected with 400
            mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-prio", "problemStatement": "Bad prio", "priority": 99}
                                    """))
                    .andExpect(status().isBadRequest());

            // 2. Priority-ordered search places priority=1 ahead of priority=9
            mockMvc.perform(get("/api/tasks/search")
                            .param("sortByPriority", "true")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.content[0].taskId").value(urgentId))
                    .andExpect(jsonPath("$.content[0].priority").value(1));

            // 3. Exact tag filter `tag=prod` matches ONLY urgentId and MUST NOT substring-match `reprod`!
            mockMvc.perform(get("/api/tasks/search")
                            .param("tag", "prod")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalElements").value(1))
                    .andExpect(jsonPath("$.content[0].taskId").value(urgentId));

            // Wildcard tag filter `%` rejected with 400
            mockMvc.perform(get("/api/tasks/search")
                            .param("tag", "%")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isBadRequest());

            // K8s liveness probe endpoint enabled and returning 200 UP
            mockMvc.perform(get("/actuator/health/liveness"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.status").value("UP"));

            // 4. K8s preStop hook can toggle drain using X-Craft-Internal-Token even when security is enabled!
            mockMvc.perform(post("/api/system/drain")
                            .param("enabled", "true")
                            .header(TenantAuthFilter.INTERNAL_TOKEN_HEADER, "craft-internal-dev-token"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.draining").value(true));
        } finally {
            drainStateManager.setDraining(false);
            if (lowId != null) orchestrationService.cancelTask(lowId);
            if (urgentId != null) orchestrationService.cancelTask(urgentId);
        }
    }

    @Test
    void w3cTraceparentPropagationEnrichedTenantAnalyticsAndTenantScopedBatchCancelWorkEndToEnd() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String tenantA = "tenant-obs-a";
        String tenantB = "tenant-obs-b";
        String tokenA = jwtTokenService.issueToken(tenantA, "dev-a", Set.of("USER"), Duration.ofMinutes(5));
        String tokenB = jwtTokenService.issueToken(tenantB, "dev-b", Set.of("USER"), Duration.ofMinutes(5));

        String incomingTraceId = "4bf92f3577b34da6a3ce929d0e0e4736";
        String incomingParentSpan = "00f067aa0ba902b7";
        String incomingTraceparent = "00-" + incomingTraceId + "-" + incomingParentSpan + "-01";

        String taskA1 = null;
        String taskA2 = null;
        String taskB1 = null;
        try {
            // 1. Valid W3C traceparent preserves traceId while minting a fresh child spanId
            MvcResult r1 = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA)
                            .header("traceparent", incomingTraceparent)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-obs-a", "problemStatement": "Canary rollout task 1", "tags": ["canary", "backend"]}
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header().string("X-Trace-Id", incomingTraceId))
                    .andReturn();
            String respTraceparent = r1.getResponse().getHeader("traceparent");
            assertThat(respTraceparent).startsWith("00-" + incomingTraceId + "-").endsWith("-01");
            assertThat(respTraceparent).isNotEqualTo(incomingTraceparent);
            taskA1 = objectMapper.readTree(r1.getResponse().getContentAsString()).get("taskId").asText();

            // 2. Malformed / all-zero traceparent is safely replaced by a newly minted valid W3C traceparent
            MvcResult r2 = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA)
                            .header("traceparent", "00-00000000000000000000000000000000-0000000000000000-01")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-obs-a", "problemStatement": "Canary rollout task 2", "tags": ["canary"]}
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            String mintedTraceId = r2.getResponse().getHeader("X-Trace-Id");
            assertThat(mintedTraceId).matches("^[0-9a-f]{32}$").isNotEqualTo("00000000000000000000000000000000");
            taskA2 = objectMapper.readTree(r2.getResponse().getContentAsString()).get("taskId").asText();

            // Tenant B task with same tag MUST remain untouched by Tenant A's batch cancel
            MvcResult rB = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-obs-b", "problemStatement": "Tenant B task", "tags": ["canary"]}
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            taskB1 = objectMapper.readTree(rB.getResponse().getContentAsString()).get("taskId").asText();

            // 3. Tenant A batch-cancels by tag=canary -> cancels A1 & A2, NEVER cancels Tenant B's task!
            mockMvc.perform(post("/api/tasks/batch-cancel")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tag": "canary"}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cancelledCount").value(2))
                    .andExpect(jsonPath("$.forbiddenCount").value(0));

            assertThat(orchestrationService.getTask(taskA1).getStatus()).isEqualTo(TaskStatus.CANCELLED);
            assertThat(orchestrationService.getTask(taskA2).getStatus()).isEqualTo(TaskStatus.CANCELLED);
            assertThat(orchestrationService.getTask(taskB1).getStatus()).isNotEqualTo(TaskStatus.CANCELLED);

            // 4. Tenant A trying explicit batch-cancel containing Tenant B's taskId -> counted as forbidden, NOT cancelled!
            mockMvc.perform(post("/api/tasks/batch-cancel")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"taskIds\": [\"" + taskA1 + "\", \"" + taskB1 + "\"]}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cancelledCount").value(0))
                    .andExpect(jsonPath("$.skippedTerminalCount").value(1))
                    .andExpect(jsonPath("$.forbiddenCount").value(1));
            assertThat(orchestrationService.getTask(taskB1).getStatus()).isNotEqualTo(TaskStatus.CANCELLED);

            // 5. Enriched TenantUsageSnapshot exposes topTags, completionRatePct, burnPct, and duration latency metrics
            mockMvc.perform(get("/api/tenants/{id}/usage", tenantA)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.tenantId").value(tenantA))
                    .andExpect(jsonPath("$.topTags.canary").value(2))
                    .andExpect(jsonPath("$.topTags.backend").value(1))
                    .andExpect(jsonPath("$.monthlyBudgetBurnPct").isNumber())
                    .andExpect(jsonPath("$.completionRatePct").value(0.0))
                    .andExpect(jsonPath("$.p95DurationMs").isNumber());

            // 6. Event history supports eventType filtering & Web Console v2 serves priority/tags/batch-cancel UI
            orchestrationService.ingestEvent(new com.patchcraft.runtime.common.contract.AgentEvent(
                    "1.0", taskA1, 1L, 1, com.patchcraft.runtime.common.contract.EventType.THOUGHT,
                    java.time.Instant.now(), incomingTraceId, java.util.Map.of("content", "thinking")
            ));
            orchestrationService.ingestEvent(new com.patchcraft.runtime.common.contract.AgentEvent(
                    "1.0", taskA1, 2L, 1, com.patchcraft.runtime.common.contract.EventType.TOOL_CALL,
                    java.time.Instant.now(), incomingTraceId, java.util.Map.of("command", "pytest -q")
            ));
            mockMvc.perform(get("/api/tasks/{id}/events/history", taskA1)
                            .param("eventType", "TOOL_CALL")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.length()").value(1))
                    .andExpect(jsonPath("$[0].eventType").value("TOOL_CALL"));

            mockMvc.perform(get("/index.html"))
                    .andExpect(status().isOk())
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.content().string(
                            org.hamcrest.Matchers.allOf(
                                    org.hamcrest.Matchers.containsString("Batch Cancel Tag"),
                                    org.hamcrest.Matchers.containsString("Tenant Governance"),
                                    org.hamcrest.Matchers.containsString("sortByPriority"),
                                    org.hamcrest.Matchers.containsString("/llm-usage")
                            )
                    ));
        } finally {
            if (taskA1 != null) orchestrationService.cancelTask(taskA1);
            if (taskA2 != null) orchestrationService.cancelTask(taskA2);
            if (taskB1 != null) orchestrationService.cancelTask(taskB1);
        }
    }

    @Test
    void flywayV8LlmFinOpsLedgerPersistsRoleModelBreakdownCacheSavingsAndEnforcesTenantIsolation() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String tenantFin = "tenant-finops-v8";
        String userToken = jwtTokenService.issueToken(tenantFin, "fin-dev", Set.of("USER"), Duration.ofMinutes(5));
        String otherToken = jwtTokenService.issueToken("tenant-other-v8", "eve", Set.of("USER"), Duration.ofMinutes(5));
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));

        com.sun.net.httpserver.HttpServer mockUpstream =
                com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        mockUpstream.createContext("/v1/chat/completions", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] resp = """
                    {"id":"chatcmpl-v8","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":10000,"completion_tokens":500,"prompt_cache_hit_tokens":8000}}
                    """.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, resp.length);
            exchange.getResponseBody().write(resp);
            exchange.close();
        });
        mockUpstream.start();
        String origUpstream = llmGatewayProperties.getUpstreamBaseUrl();
        llmGatewayProperties.setUpstreamBaseUrl("http://127.0.0.1:" + mockUpstream.getAddress().getPort() + "/v1");

        try {
            // 1. Proxied calls for executor & subagent roles populate V8 llm_usage_ledger
            mockMvc.perform(post("/v1/chat/completions")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .header("X-Agent-Role", "executor")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"model": "deepseek-chat", "messages": [{"role": "user", "content": "fix lock"}]}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header().string("X-Craft-Cache-Hit-Pct", "80.0"))
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header().exists("X-Craft-Latency-Ms"));

            mockMvc.perform(post("/v1/chat/completions")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .header("X-Agent-Role", "subagent")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"model": "deepseek-chat", "messages": [{"role": "user", "content": "scan repo"}]}
                                    """))
                    .andExpect(status().isOk());

            // 2. Tenant-scoped FinOps report returns exact calls, role/model breakdowns, 80.0% KV-Cache hit, and USD cache savings
            mockMvc.perform(get("/api/tenants/{id}/llm-usage", tenantFin)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.scope").value("tenant:" + tenantFin))
                    .andExpect(jsonPath("$.totalCalls").value(2))
                    .andExpect(jsonPath("$.totalPromptTokens").value(20000))
                    .andExpect(jsonPath("$.totalCachedTokens").value(16000))
                    .andExpect(jsonPath("$.cacheHitRatePct").value(80.0))
                    .andExpect(jsonPath("$.totalCacheSavingsUsd").value(org.hamcrest.Matchers.greaterThan(0.0)))
                    .andExpect(jsonPath("$.byRole.executor.calls").value(1))
                    .andExpect(jsonPath("$.byRole.subagent.calls").value(1))
                    .andExpect(jsonPath("$.p95LatencyMs").isNumber());

            // 3. Cross-tenant IDOR on /llm-usage -> 403; non-admin on /api/system/llm-usage -> 403; admin -> 200
            mockMvc.perform(get("/api/tenants/{id}/llm-usage", tenantFin)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + otherToken))
                    .andExpect(status().isForbidden());

            mockMvc.perform(get("/api/system/llm-usage")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isForbidden());

            mockMvc.perform(get("/api/system/llm-usage")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.scope").value("global"))
                    .andExpect(jsonPath("$.totalCalls").value(org.hamcrest.Matchers.greaterThanOrEqualTo(2)));
        } finally {
            llmGatewayProperties.setUpstreamBaseUrl(origUpstream);
            mockUpstream.stop(0);
        }
    }

    @Test
    void githubChatOpsTriggersPriorityTaskIgnoresBotsAndTaskRetryEnforcesTerminalAndTenantRules() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String ownerToken = jwtTokenService.issueToken("gh-iemmmii", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String otherToken = jwtTokenService.issueToken("tenant-intruder", "mallory", Set.of("USER"), Duration.ofMinutes(5));

        String botPayload = """
                {
                  "action": "created",
                  "sender": {"login": "patchcraft[bot]", "type": "Bot"},
                  "comment": {"body": "/patchcraft priority=1 fix again"},
                  "repository": {"clone_url": "https://github.com/iemmmii/demo.git", "owner": {"login": "iemmmii"}},
                  "issue": {"number": 88, "title": "Loop guard", "body": "Bot comment"}
                }
                """;
        String botSig = "sha256=" + GitHubWebhookController.computeHmacSha256Hex(botPayload, "craft-dev-webhook-secret");
        mockMvc.perform(post("/api/webhooks/github")
                        .header("X-GitHub-Event", "issue_comment")
                        .header("X-Hub-Signature-256", botSig)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(botPayload))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.ignored").value(true));

        String humanPayload = """
                {
                  "action": "created",
                  "sender": {"login": "gaox", "type": "User"},
                  "comment": {"body": "/patchcraft priority=1 please add unit test for null price"},
                  "repository": {"clone_url": "https://github.com/iemmmii/demo.git", "owner": {"login": "iemmmii"}},
                  "issue": {"number": 88, "title": "Fix null price", "body": "NullPointerException in BillingService"}
                }
                """;
        String humanSig = "sha256=" + GitHubWebhookController.computeHmacSha256Hex(humanPayload, "craft-dev-webhook-secret");

        String origTaskId = null;
        String retriedTaskId = null;
        try {
            MvcResult ghRes = mockMvc.perform(post("/api/webhooks/github")
                            .header("X-GitHub-Event", "issue_comment")
                            .header("X-GitHub-Delivery", "chatops-delivery-88")
                            .header("X-Hub-Signature-256", humanSig)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(humanPayload))
                    .andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.triggered").value(true))
                    .andExpect(jsonPath("$.trigger_mode").value("chatops"))
                    .andExpect(jsonPath("$.priority").value(1))
                    .andReturn();
            origTaskId = objectMapper.readTree(ghRes.getResponse().getContentAsString()).get("task_id").asText();

            // Active task cannot be retried yet -> 400 Bad Request
            mockMvc.perform(post("/api/tasks/{id}/retry", origTaskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken))
                    .andExpect(status().isBadRequest());

            // Cancel original task so it becomes terminal CANCELLED
            orchestrationService.cancelTask(origTaskId);

            // Cross-tenant caller cannot retry -> 403 Forbidden
            mockMvc.perform(post("/api/tasks/{id}/retry", origTaskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + otherToken))
                    .andExpect(status().isForbidden());

            // Owning tenant retries -> 201 Created, preserves priority=1 & tags (+retry), links parentTaskId
            MvcResult retryRes = mockMvc.perform(post("/api/tasks/{id}/retry", origTaskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tokenBudget": 90000, "overrideInstruction": "Also check negative price"}
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.parentTaskId").value(origTaskId))
                    .andExpect(jsonPath("$.priority").value(1))
                    .andExpect(jsonPath("$.tokenBudget").value(90000))
                    .andReturn();
            retriedTaskId = objectMapper.readTree(retryRes.getResponse().getContentAsString()).get("taskId").asText();
            assertThat(orchestrationService.getTask(retriedTaskId).getTagsCsv()).contains("chatops").contains("retry");

            // Verify V4 audit entries recorded for both GITHUB_WEBHOOK_TRIGGERED and TASK_RETRIED
            mockMvc.perform(get("/api/system/audit")
                            .param("action", "GITHUB_WEBHOOK_TRIGGERED")
                            .param("tenantId", "gh-iemmmii")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalElements").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));
            mockMvc.perform(get("/api/system/audit")
                            .param("action", "TASK_RETRIED")
                            .param("tenantId", "gh-iemmmii")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalElements").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));
        } finally {
            if (origTaskId != null) orchestrationService.cancelTask(origTaskId);
            if (retriedTaskId != null) orchestrationService.cancelTask(retriedTaskId);
        }
    }

    @Test
    void llmProxyOpenAiStreamTrueEmitsCompliantSseChunksToolCallsAndRecordsV8Ledger() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String tenantStream = "tenant-sse-stream";
        String userToken = jwtTokenService.issueToken(tenantStream, "stream-dev", Set.of("USER"), Duration.ofMinutes(5));

        java.util.concurrent.atomic.AtomicBoolean upstreamSawStreamFalse = new java.util.concurrent.atomic.AtomicBoolean(false);
        com.sun.net.httpserver.HttpServer mockUpstream =
                com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        mockUpstream.createContext("/v1/chat/completions", exchange -> {
            String reqBody = new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            if (reqBody.contains("\"stream\":false")) {
                upstreamSawStreamFalse.set(true);
            }
            byte[] resp = """
                    {
                      "id": "chatcmpl-stream-1",
                      "object": "chat.completion",
                      "created": 1766275200,
                      "model": "deepseek-chat",
                      "choices": [{
                        "index": 0,
                        "message": {
                          "role": "assistant",
                          "content": "PatchCraft streaming response verified across multiple SSE chunks.",
                          "tool_calls": [{
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "grep_code", "arguments": "{\\"pattern\\":\\"Order\\"}"}
                          }]
                        },
                        "finish_reason": "tool_calls"
                      }],
                      "usage": {"prompt_tokens": 5000, "completion_tokens": 120, "prompt_cache_hit_tokens": 4500}
                    }
                    """.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, resp.length);
            exchange.getResponseBody().write(resp);
            exchange.close();
        });
        mockUpstream.start();
        String origUpstream = llmGatewayProperties.getUpstreamBaseUrl();
        llmGatewayProperties.setUpstreamBaseUrl("http://127.0.0.1:" + mockUpstream.getAddress().getPort() + "/v1");

        try {
            MvcResult sseRes = mockMvc.perform(post("/v1/chat/completions")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .header("X-Agent-Role", "executor")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"model": "deepseek-chat", "stream": true, "messages": [{"role": "user", "content": "find Order"}]}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.content().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM))
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header().string("X-Craft-Stream-Mode", "buffered-sse"))
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header().string("X-Craft-Cache-Hit-Pct", "90.0"))
                    .andReturn();

            assertThat(upstreamSawStreamFalse.get()).isTrue();
            String body = sseRes.getResponse().getContentAsString();
            assertThat(body).contains("data: [DONE]");
            assertThat(body).contains("\"object\":\"chat.completion.chunk\"");
            assertThat(body).contains("\"grep_code\"");
            assertThat(body).contains("\"finish_reason\":\"tool_calls\"");

            // Reassemble content deltas from SSE frames and confirm exact round-trip text
            StringBuilder reassembled = new StringBuilder();
            int chunkCount = 0;
            for (String line : body.split("\n")) {
                if (!line.startsWith("data: ") || line.equals("data: [DONE]")) {
                    continue;
                }
                chunkCount++;
                var node = objectMapper.readTree(line.substring(6));
                var contentNode = node.path("choices").path(0).path("delta").path("content");
                if (contentNode.isTextual()) {
                    reassembled.append(contentNode.asText());
                }
            }
            assertThat(chunkCount).isGreaterThanOrEqualTo(4);
            assertThat(reassembled.toString()).isEqualTo("PatchCraft streaming response verified across multiple SSE chunks.");

            // Verify Flyway V8 FinOps ledger recorded the streamed call with 90.0% KV-Cache hit!
            mockMvc.perform(get("/api/tenants/{id}/llm-usage", tenantStream)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalCalls").value(1))
                    .andExpect(jsonPath("$.cacheHitRatePct").value(90.0));
        } finally {
            llmGatewayProperties.setUpstreamBaseUrl(origUpstream);
            mockUpstream.stop(0);
        }
    }

    @Test
    void priorityBackpressureQueuePromotesP1AheadOfP9WhenPoolCapacityFreesUp() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String userToken = jwtTokenService.issueToken("tenant-pqueue", "dev-q", Set.of("USER"), Duration.ofMinutes(5));

        int maxTotal = sandboxPool.metrics().maxTotal();
        java.util.List<String> fillerTaskIds = new java.util.ArrayList<>();
        String lowPrioId = null;
        String urgentPrioId = null;

        try {
            // 1. Fill all sandbox pool slots across distinct filler tenants so pool has zero free capacity
            while (sandboxPool.hasAvailableCapacity() && fillerTaskIds.size() < maxTotal + 2) {
                AgentTaskEntity filler = orchestrationService.submitTask(
                        "tenant-fill-" + fillerTaskIds.size(),
                        "local://repo",
                        "Pool saturation filler #" + fillerTaskIds.size(),
                        20_000L, null, null, null
                );
                fillerTaskIds.add(filler.getTaskId());
            }
            assertThat(sandboxPool.hasAvailableCapacity()).isFalse();

            // 2. Submit P9 (low) first, then P1 (urgent) with queueIfPoolFull=true -> BOTH stay cleanly PENDING!
            MvcResult lowRes = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-pqueue", "problemStatement": "Low prio refactor", "priority": 9, "tags": ["queued"], "queueIfPoolFull": true}
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.status").value("PENDING"))
                    .andReturn();
            lowPrioId = objectMapper.readTree(lowRes.getResponse().getContentAsString()).get("taskId").asText();

            MvcResult urgentRes = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-pqueue", "problemStatement": "Urgent P0 hotfix", "priority": 1, "tags": ["queued"], "queueIfPoolFull": true}
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.status").value("PENDING"))
                    .andReturn();
            urgentPrioId = objectMapper.readTree(urgentRes.getResponse().getContentAsString()).get("taskId").asText();

            // 3. Non-admin cannot inspect /api/system/queue -> 403; Admin sees P1 first in priority order!
            mockMvc.perform(get("/api/system/queue")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isForbidden());

            mockMvc.perform(get("/api/system/queue")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.queuedCount").value(2))
                    .andExpect(jsonPath("$.topQueuedTasks[0].taskId").value(urgentPrioId))
                    .andExpect(jsonPath("$.topQueuedTasks[0].priority").value(1))
                    .andExpect(jsonPath("$.topQueuedTasks[1].taskId").value(lowPrioId));

            // 4. Release EXACTLY ONE active filler slot and invoke /api/system/queue/promote -> P1 wins, P9 stays PENDING!
            String releasedFiller = fillerTaskIds.remove(0);
            orchestrationService.cancelTask(releasedFiller);

            mockMvc.perform(post("/api/system/queue/promote")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.promotedCount").value(org.hamcrest.Matchers.greaterThanOrEqualTo(0)))
                    .andExpect(jsonPath("$.queueStatus.queuedCount").value(1));

            assertThat(orchestrationService.getTask(urgentPrioId).getStatus()).isEqualTo(TaskStatus.RUNNING);
            assertThat(orchestrationService.getTask(lowPrioId).getStatus()).isEqualTo(TaskStatus.PENDING);

            // 5. Micrometer/Prometheus gauge craft.queue.pending_tasks reports exact remaining queued count (1.0)!
            mockMvc.perform(get("/actuator/metrics/craft.queue.pending_tasks"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.name").value("craft.queue.pending_tasks"))
                    .andExpect(jsonPath("$.measurements[0].value").value(1.0));
        } finally {
            if (urgentPrioId != null) orchestrationService.cancelTask(urgentPrioId);
            if (lowPrioId != null) orchestrationService.cancelTask(lowPrioId);
            for (String fid : fillerTaskIds) {
                orchestrationService.cancelTask(fid);
            }
        }
    }

    @Test
    void flywayV9PerTaskSlaTimeoutAutoRetriesOnceBatchReplaysDeadLettersAndServesConsoleV3() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String userToken = jwtTokenService.issueToken("tenant-sla-v9", "sre-dev", Set.of("USER"), Duration.ofMinutes(5));

        String origTaskId = null;
        String autoChildId = null;
        try {
            // Invalid maxRetries > 3 or timeoutSeconds < 60 rejected with 400
            mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-sla-v9", "problemStatement": "Bad retry", "maxRetries": 9}
                                    """))
                    .andExpect(status().isBadRequest());
            mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-sla-v9", "problemStatement": "Bad timeout", "timeoutSeconds": 10}
                                    """))
                    .andExpect(status().isBadRequest());

            // 1. Submit task with maxRetries=1 and short per-task SLA timeoutSeconds=60
            MvcResult created = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-sla-v9", "problemStatement": "Fix flaky lock", "maxRetries": 1, "timeoutSeconds": 60, "priority": 2, "tags": ["sla"]}
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.maxRetries").value(1))
                    .andExpect(jsonPath("$.retryCount").value(0))
                    .andExpect(jsonPath("$.timeoutSeconds").value(60))
                    .andReturn();
            origTaskId = objectMapper.readTree(created.getResponse().getContentAsString()).get("taskId").asText();

            // 2. Advance clock by 90s (> 60s per-task SLA, even though global watchdog default is 15 min) -> reaped + auto-retried!
            orchestrationService.setClock(Clock.fixed(Instant.now().plusSeconds(90), ZoneOffset.UTC));
            int reaped1 = orchestrationService.recoverStaleActiveTasks();
            assertThat(reaped1).isGreaterThanOrEqualTo(1);

            AgentTaskEntity failedOrig = orchestrationService.getTask(origTaskId);
            assertThat(failedOrig.getStatus()).isEqualTo(TaskStatus.FAILED);
            assertThat(failedOrig.getFailureReason()).isEqualTo("WATCHDOG_STALE_TASK_TIMEOUT");

            var children = taskRepository.findByParentTaskIdOrderByCreatedAtAsc(origTaskId);
            assertThat(children).hasSize(1);
            AgentTaskEntity child = children.get(0);
            autoChildId = child.getTaskId();
            assertThat(child.getRetryCount()).isEqualTo(1);
            assertThat(child.getMaxRetries()).isEqualTo(1);
            assertThat(child.getPriority()).isEqualTo(2);
            assertThat(child.getTagsCsv()).contains("sla").contains("auto-retry");

            // 3. Advancing clock another 120s reaps the auto-retried child WITHOUT spawning a 3rd task (retryCount == maxRetries)!
            orchestrationService.setClock(Clock.fixed(Instant.now().plusSeconds(210), ZoneOffset.UTC));
            orchestrationService.recoverStaleActiveTasks();
            assertThat(orchestrationService.getTask(autoChildId).getStatus()).isEqualTo(TaskStatus.FAILED);
            assertThat(taskRepository.findByParentTaskIdOrderByCreatedAtAsc(autoChildId)).isEmpty();

            // 4. Batch Dead-Letter Outbox Replay: non-admin -> 403, admin -> replays seeded DEAD_LETTER rows cleanly
            var dlq = new com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity();
            dlq.setTaskId(origTaskId);
            dlq.setEventType("TASK_FAILED_DLQ_TEST");
            dlq.setTargetUrl("http://127.0.0.1:9999/hook");
            dlq.setPayloadJson("{\"task_id\":\"" + origTaskId + "\"}");
            dlq.setStatus(com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus.DEAD_LETTER);
            dlq.setRetryCount(5);
            dlq.setMaxRetries(5);
            dlq.setCreatedAt(Instant.now());
            dlq.setNextRetryAt(Instant.now());
            var savedDlq = outboxRepository.saveAndFlush(dlq);

            mockMvc.perform(post("/api/system/outbox/replay-all-dead-letters")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isForbidden());

            mockMvc.perform(post("/api/system/outbox/replay-all-dead-letters")
                            .param("limit", "50")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.replayedCount").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));
            assertThat(outboxRepository.findById(savedDlq.getId()).orElseThrow().getStatus())
                    .isEqualTo(com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus.PENDING);
            // Clean up synthetic unreachable outbox row so it doesn't stall subsequent outbox dispatch tests
            outboxRepository.deleteById(savedDlq.getId());

            // 5. Web Console v3 exposes Priority Queue, Promote Queue, Replay All DLQ, Retry & Event Filter UI!
            mockMvc.perform(get("/index.html"))
                    .andExpect(status().isOk())
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.content().string(
                            org.hamcrest.Matchers.allOf(
                                    org.hamcrest.Matchers.containsString("Priority Waiting Queue"),
                                    org.hamcrest.Matchers.containsString("Promote Queue"),
                                    org.hamcrest.Matchers.containsString("Replay All DLQ"),
                                    org.hamcrest.Matchers.containsString("eventTypeFilter"),
                                    org.hamcrest.Matchers.containsString("queueIfPoolFull")
                            )
                    ));
        } finally {
            orchestrationService.setClock(Clock.systemUTC());
            if (origTaskId != null) orchestrationService.cancelTask(origTaskId);
            if (autoChildId != null) orchestrationService.cancelTask(autoChildId);
        }
    }

    @Test
    void flywayV10PerTenantWebhookSecretMasksPlaintextSignsOutboxAndFinOpsLeaderboardAndCbResetWork() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String tenantWh = "tenant-v10-webhook";
        String userToken = jwtTokenService.issueToken(tenantWh, "sec-dev", Set.of("USER"), Duration.ofMinutes(5));
        String customSecret = "tenant-ultra-custom-hmac-secret-2026";

        java.util.concurrent.atomic.AtomicReference<String> gotSig = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<String> gotTs = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<String> gotBody = new java.util.concurrent.atomic.AtomicReference<>();

        com.sun.net.httpserver.HttpServer hookServer =
                com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        hookServer.createContext("/tenant-hook", exchange -> {
            gotSig.set(exchange.getRequestHeaders().getFirst("X-Craft-Signature-256"));
            gotTs.set(exchange.getRequestHeaders().getFirst("X-Craft-Timestamp"));
            gotBody.set(new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        hookServer.start();

        String taskId = null;
        try {
            // 1. Admin configures per-tenant custom webhook signing secret -> GET/PUT NEVER echo plaintext secret!
            MvcResult polRes = mockMvc.perform(put("/api/system/tenants/{id}/policy", tenantWh)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"planTier": "ENTERPRISE", "webhookSigningSecret": "%s"}
                                    """.formatted(customSecret)))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.hasCustomWebhookSecret").value(true))
                    .andReturn();
            assertThat(polRes.getResponse().getContentAsString()).doesNotContain(customSecret);

            // 2. Submit task with callback URL -> finish -> dispatch Outbox -> signed with tenant's CUSTOM secret!
            String callbackUrl = "http://127.0.0.1:" + hookServer.getAddress().getPort() + "/tenant-hook";
            AgentTaskEntity task = orchestrationService.submitTask(
                    tenantWh, "local://repo", "Verify per-tenant HMAC secret", 40_000L, null, null, null, callbackUrl);
            taskId = task.getTaskId();
            orchestrationService.recordTokenUsage(taskId, 8000L, 0.25);
            orchestrationService.ingestEvent(new AgentEvent(
                    "1.0", taskId, 1L, 1, EventType.TASK_FINISHED, Instant.now(), null, Map.of("exit_status", "Submitted")
            ));

            long waitEnd = System.currentTimeMillis() + 6000;
            while (gotBody.get() == null && System.currentTimeMillis() < waitEnd) {
                outboxService.dispatchDueBatch();
                if (gotBody.get() != null) break;
                Thread.sleep(50);
            }
            assertThat(gotBody.get()).isNotNull().contains(taskId);
            String expectedCustomSig = WebhookOutboxService.computeSignatureHeader(gotTs.get(), gotBody.get(), customSecret);
            assertThat(gotSig.get()).isEqualTo(expectedCustomSig);

            // 3. Admin FinOps Leaderboard: non-admin -> 403; admin -> returns sorted tenants including tenantWh!
            mockMvc.perform(get("/api/system/tenants/leaderboard")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isForbidden());

            MvcResult lbRes = mockMvc.perform(get("/api/system/tenants/leaderboard")
                            .param("sortBy", "cost")
                            .param("limit", "20")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andReturn();
            assertThat(lbRes.getResponse().getContentAsString()).contains(tenantWh).contains("ENTERPRISE");

            // 4. Admin Resilience4j Circuit Breaker reset: non-admin -> 403; admin -> 200 CLOSED + V4 audit!
            mockMvc.perform(post("/api/system/gateway/circuit-breaker/reset")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isForbidden());

            mockMvc.perform(post("/api/system/gateway/circuit-breaker/reset")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.circuitBreakerState").value("CLOSED"));

            mockMvc.perform(get("/api/system/audit")
                            .param("action", "GATEWAY_CB_RESET")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalElements").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));
        } finally {
            hookServer.stop(0);
            if (taskId != null) orchestrationService.cancelTask(taskId);
            mockMvc.perform(delete("/api/system/tenants/{id}/policy", tenantWh)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isNoContent());
        }
    }

    @Test
    void taskLineageDagNdjsonExportWebhookPingAndRateLimitHeadersWorkEndToEnd() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String tenantLin = "tenant-lineage-c25";
        String userToken = jwtTokenService.issueToken(tenantLin, "alice", Set.of("USER"), Duration.ofMinutes(5));
        String otherToken = jwtTokenService.issueToken("tenant-other-c25", "eve", Set.of("USER"), Duration.ofMinutes(5));

        java.util.concurrent.atomic.AtomicReference<String> pingSig = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<String> pingTs = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<String> pingBody = new java.util.concurrent.atomic.AtomicReference<>();

        com.sun.net.httpserver.HttpServer mockServer =
                com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        mockServer.createContext("/ping-hook", exchange -> {
            pingSig.set(exchange.getRequestHeaders().getFirst("X-Craft-Signature-256"));
            pingTs.set(exchange.getRequestHeaders().getFirst("X-Craft-Timestamp"));
            pingBody.set(new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        mockServer.createContext("/v1/chat/completions", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] resp = """
                    {"id":"chatcmpl-rl","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":100,"completion_tokens":10}}
                    """.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, resp.length);
            exchange.getResponseBody().write(resp);
            exchange.close();
        });
        mockServer.start();
        String origUpstream = llmGatewayProperties.getUpstreamBaseUrl();
        llmGatewayProperties.setUpstreamBaseUrl("http://127.0.0.1:" + mockServer.getAddress().getPort() + "/v1");

        String rootId = null;
        String retryId = null;
        try {
            // 1. Build ROOT -> RETRY lineage + emit events for NDJSON export
            AgentTaskEntity root = orchestrationService.submitTask(
                    tenantLin, "local://repo", "Root task", 40_000L, null, null, null);
            rootId = root.getTaskId();
            orchestrationService.ingestEvent(new AgentEvent(
                    "1.0", rootId, 1L, 1, EventType.TASK_STARTED, Instant.now(), null, Map.of("mode", "fresh")
            ));
            orchestrationService.ingestEvent(new AgentEvent(
                    "1.0", rootId, 2L, 1, EventType.TOOL_CALL, Instant.now(), null, Map.of("command", "pytest -q")
            ));
            orchestrationService.cancelTask(rootId);
            AgentTaskEntity retry = orchestrationService.retryTask(rootId, null, "Retry with debug");
            retryId = retry.getTaskId();

            // 2. Lineage API returns ROOT + RETRY when queried from child task; cross-tenant -> 403!
            mockMvc.perform(get("/api/tasks/{id}/lineage", retryId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + otherToken))
                    .andExpect(status().isForbidden());

            mockMvc.perform(get("/api/tasks/{id}/lineage", retryId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.rootTaskId").value(rootId))
                    .andExpect(jsonPath("$.requestedTaskId").value(retryId))
                    .andExpect(jsonPath("$.totalNodes").value(2))
                    .andExpect(jsonPath("$.nodes[0].relation").value("ROOT"))
                    .andExpect(jsonPath("$.nodes[1].relation").value("RETRY"));

            // 3. NDJSON export returns 2 valid JSON lines; cross-tenant -> 403!
            mockMvc.perform(get("/api/tasks/{id}/events/export", rootId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + otherToken))
                    .andExpect(status().isForbidden());

            MvcResult ndjsonRes = mockMvc.perform(get("/api/tasks/{id}/events/export", rootId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isOk())
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.content().contentTypeCompatibleWith("application/x-ndjson"))
                    .andReturn();
            String[] lines = ndjsonRes.getResponse().getContentAsString().trim().split("\n");
            assertThat(lines).hasSize(2);
            assertThat(objectMapper.readTree(lines[0]).get("seq_id").asLong()).isEqualTo(1L);
            assertThat(objectMapper.readTree(lines[1]).get("event_type").asText()).isEqualTo("TOOL_CALL");

            // 4. Admin Outbox Webhook Pre-Flight Ping delivers signed HMAC-SHA256 probe
            String pingUrl = "http://127.0.0.1:" + mockServer.getAddress().getPort() + "/ping-hook";
            mockMvc.perform(post("/api/system/outbox/test-webhook")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"tenantId\":\"" + tenantLin + "\",\"targetUrl\":\"" + pingUrl + "\"}"))
                    .andExpect(status().isForbidden());

            mockMvc.perform(post("/api/system/outbox/test-webhook")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"tenantId\":\"" + tenantLin + "\",\"targetUrl\":\"" + pingUrl + "\"}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.delivered").value(true));
            assertThat(pingBody.get()).contains("WEBHOOK_PING");
            assertThat(pingSig.get()).isEqualTo(
                    WebhookOutboxService.computeSignatureHeader(pingTs.get(), pingBody.get(), "craft-dev-outbox-signing-secret"));

            // 5. LLM Proxy emits X-RateLimit-Limit-Requests & X-RateLimit-Remaining-Requests + craft.llm.upstream.latency timer
            mockMvc.perform(post("/v1/chat/completions")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"model": "deepseek-chat", "messages": [{"role": "user", "content": "ping"}]}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header().exists("X-RateLimit-Limit-Requests"))
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header().exists("X-RateLimit-Remaining-Requests"));

            mockMvc.perform(get("/actuator/metrics/craft.llm.upstream.latency"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.name").value("craft.llm.upstream.latency"));
        } finally {
            llmGatewayProperties.setUpstreamBaseUrl(origUpstream);
            mockServer.stop(0);
            if (retryId != null) orchestrationService.cancelTask(retryId);
            if (rootId != null) orchestrationService.cancelTask(rootId);
        }
    }

    @Test
    void tenantAdmissionCheckDryRunSimulatesAllPolicyBranchesWithoutSideEffectsAndConsoleLinksExist() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String tenantAdm = "tenant-admission-c26";
        String userToken = jwtTokenService.issueToken(tenantAdm, "dev-adm", Set.of("USER"), Duration.ofMinutes(5));
        String otherToken = jwtTokenService.issueToken("tenant-other-c26", "mallory", Set.of("USER"), Duration.ofMinutes(5));

        long tasksBefore = taskRepository.countByTenantId(tenantAdm);
        try {
            // Configure policy: maxActiveTasks=2, maxTokenBudgetPerTask=40000, allowedModels=[deepseek-chat]
            mockMvc.perform(put("/api/system/tenants/{id}/policy", tenantAdm)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"planTier": "STARTER", "maxActiveTasks": 2, "maxTokenBudgetPerTask": 40000, "allowedModels": ["deepseek-chat"]}
                                    """))
                    .andExpect(status().isOk());

            // Cross-tenant admission-check blocked -> 403
            mockMvc.perform(post("/api/tenants/{id}/admission-check", tenantAdm)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + otherToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{}"))
                    .andExpect(status().isForbidden());

            // 1. Valid request -> ADMITTED_IMMEDIATELY (200)
            mockMvc.perform(post("/api/tenants/{id}/admission-check", tenantAdm)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tokenBudget": 25000, "primaryModel": "deepseek-chat"}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.decision").value("ADMITTED_IMMEDIATELY"))
                    .andExpect(jsonPath("$.httpStatus").value(200))
                    .andExpect(jsonPath("$.approvedTokenBudget").value(25000));

            // 2. Oversized budget -> REJECTED (400 TOKEN_BUDGET_EXCEEDS_POLICY_CAP)
            mockMvc.perform(post("/api/tenants/{id}/admission-check", tenantAdm)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tokenBudget": 999999, "primaryModel": "deepseek-chat"}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.decision").value("REJECTED"))
                    .andExpect(jsonPath("$.httpStatus").value(400))
                    .andExpect(jsonPath("$.reason").value("TOKEN_BUDGET_EXCEEDS_POLICY_CAP"));

            // 3. Disallowed model -> REJECTED (403 MODEL_NOT_ALLOWED)
            mockMvc.perform(post("/api/tenants/{id}/admission-check", tenantAdm)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tokenBudget": 20000, "primaryModel": "forbidden-model"}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.decision").value("REJECTED"))
                    .andExpect(jsonPath("$.httpStatus").value(403))
                    .andExpect(jsonPath("$.reason").value("MODEL_NOT_ALLOWED"));

            // 4. Node draining -> REJECTED (503 NODE_DRAINING)
            drainStateManager.setDraining(true);
            mockMvc.perform(post("/api/tenants/{id}/admission-check", tenantAdm)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.decision").value("REJECTED"))
                    .andExpect(jsonPath("$.httpStatus").value(503))
                    .andExpect(jsonPath("$.reason").value("NODE_DRAINING"));
            drainStateManager.setDraining(false);

            // Verify side-effect-free invariant: zero tasks created & zero containers leaked!
            assertThat(taskRepository.countByTenantId(tenantAdm)).isEqualTo(tasksBefore);
            assertThat(sandboxPool.metrics().activeLeaseCount()).isEqualTo(0);

            // 5. Web Console exposes Lineage & NDJSON export links
            mockMvc.perform(get("/index.html"))
                    .andExpect(status().isOk())
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.content().string(
                            org.hamcrest.Matchers.allOf(
                                    org.hamcrest.Matchers.containsString("/lineage"),
                                    org.hamcrest.Matchers.containsString("/events/export")
                            )
                    ));
        } finally {
            drainStateManager.setDraining(false);
            mockMvc.perform(delete("/api/system/tenants/{id}/policy", tenantAdm)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isNoContent());
        }
    }

    @Test
    void metadataPriorityEscalationSystemEventSearchOutboxSummaryBatchSubmitAndPlanTiersWork() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String tenantOp = "tenant-ops-c27";
        String userToken = jwtTokenService.issueToken(tenantOp, "sre-alice", Set.of("USER"), Duration.ofMinutes(5));
        String otherToken = jwtTokenService.issueToken("tenant-other-c27", "bob", Set.of("USER"), Duration.ofMinutes(5));

        java.util.List<String> createdIds = new java.util.ArrayList<>();
        try {
            // 1. Plan tier presets catalog returns FREE/STARTER/PRO/ENTERPRISE
            mockMvc.perform(get("/api/system/plan-tiers")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.length()").value(4))
                    .andExpect(jsonPath("$[0].planTier").value("FREE"));

            // 2. Batch task submit with continueOnError=true: 2 valid + 1 cross-tenant item (rejected cleanly!)
            MvcResult batchRes = mockMvc.perform(post("/api/tasks/batch")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "continueOnError": true,
                                      "tasks": [
                                        {"tenantId": "tenant-ops-c27", "problemStatement": "Batch item 1", "priority": 8, "tags": ["ci"]},
                                        {"tenantId": "tenant-other-c27", "problemStatement": "Cross-tenant hijack"},
                                        {"tenantId": "tenant-ops-c27", "problemStatement": "Batch item 2", "priority": 6, "tags": ["ci"]}
                                      ]
                                    }
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.requestedCount").value(3))
                    .andExpect(jsonPath("$.submittedCount").value(2))
                    .andExpect(jsonPath("$.failedCount").value(1))
                    .andExpect(jsonPath("$.results[0].ok").value(true))
                    .andExpect(jsonPath("$.results[1].ok").value(false))
                    .andExpect(jsonPath("$.results[2].ok").value(true))
                    .andReturn();
            var batchJson = objectMapper.readTree(batchRes.getResponse().getContentAsString());
            String t1 = batchJson.path("results").get(0).path("taskId").asText();
            String t2 = batchJson.path("results").get(2).path("taskId").asText();
            createdIds.add(t1);
            createdIds.add(t2);

            // 3. PATCH /api/tasks/{id}/metadata escalates priority P8 -> P1 & updates tags; cross-tenant -> 403
            mockMvc.perform(patch("/api/tasks/{id}/metadata", t1)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + otherToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"priority": 1}
                                    """))
                    .andExpect(status().isForbidden());

            mockMvc.perform(patch("/api/tasks/{id}/metadata", t1)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"priority": 1, "tags": ["escalated", "p0"]}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.priority").value(1))
                    .andExpect(jsonPath("$.tagsCsv").value(",escalated,p0,"));

            // 4. Global Event Search filters DOOM_LOOP_DETECTED by traceId; non-admin -> 403
            String traceProbe = "trc27aabbccddeeff001122334455667";
            orchestrationService.ingestEvent(new AgentEvent(
                    "1.0", t1, 1L, 3, EventType.DOOM_LOOP_DETECTED, Instant.now(), traceProbe,
                    Map.of("trigger", "repeated_command")
            ));

            mockMvc.perform(get("/api/system/events/search")
                            .param("eventType", "DOOM_LOOP_DETECTED")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isForbidden());

            mockMvc.perform(get("/api/system/events/search")
                            .param("eventType", "DOOM_LOOP_DETECTED")
                            .param("traceId", traceProbe)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalElements").value(1))
                    .andExpect(jsonPath("$.content[0].taskId").value(t1));

            // 5. Outbox Summary endpoint: non-admin -> 403; admin -> 200 with countByStatus & deliverySuccessRatePct
            mockMvc.perform(get("/api/system/outbox/summary")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                    .andExpect(status().isForbidden());

            mockMvc.perform(get("/api/system/outbox/summary")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.countByStatus.DELIVERED").isNumber())
                    .andExpect(jsonPath("$.deliverySuccessRatePct").isNumber());
        } finally {
            for (String id : createdIds) {
                orchestrationService.cancelTask(id);
            }
        }
    }

    @Test
    void mcpRegistrySearchVersionListingAndAdminDeactivationLifecycleWorkEndToEnd() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String userToken = jwtTokenService.issueToken("tenant-mcp-c28", "dev", Set.of("USER"), Duration.ofMinutes(5));

        String manifestJson = """
                {
                  "server_name": "patchcraft-code-tools",
                  "version": "1.2.0",
                  "tools": [
                    {
                      "name": "rename_symbol_ast",
                      "description": "Tree-sitter AST safe refactor",
                      "inputSchema": {"type": "object", "properties": {"old_name": {"type": "string"}}}
                    }
                  ]
                }
                """;
        MvcResult regRes = mockMvc.perform(post("/api/registry/mcp")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(manifestJson))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.serverName").value("patchcraft-code-tools"))
                .andExpect(jsonPath("$.enabled").value(true))
                .andReturn();
        long mcpId = objectMapper.readTree(regRes.getResponse().getContentAsString()).get("id").asLong();

        // 1. Search by tool keyword & list versions
        mockMvc.perform(get("/api/registry/mcp/search")
                        .param("q", "rename_symbol_ast")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$[0].serverName").value("patchcraft-code-tools"));

        mockMvc.perform(get("/api/registry/mcp/{serverName}", "patchcraft-code-tools")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].version").value("1.2.0"));

        // 2. Non-admin cannot deactivate -> 403; Admin deactivates -> 200 enabled=false & hidden from active search!
        mockMvc.perform(post("/api/registry/mcp/{id}/deactivate", mcpId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                .andExpect(status().isForbidden());

        mockMvc.perform(post("/api/registry/mcp/{id}/deactivate", mcpId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(false));

        MvcResult searchAfter = mockMvc.perform(get("/api/registry/mcp/search")
                        .param("q", "rename_symbol_ast")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(searchAfter.getResponse().getContentAsString()).doesNotContain("patchcraft-code-tools");

        // 3. V4 Audit Trail recorded MCP_DEACTIVATED
        mockMvc.perform(get("/api/system/audit")
                        .param("action", "MCP_DEACTIVATED")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));
    }

    @Test
    void tenantQuotaAlertsAndGlobalSystemAlertsEnforceTenantIsolationAndForecastOverruns() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String t1Token = jwtTokenService.issueToken("tenant-alert-c29", "finops-dev", Set.of("USER"), Duration.ofMinutes(5));
        String t2Token = jwtTokenService.issueToken("tenant-other-c29", "intruder", Set.of("USER"), Duration.ofMinutes(5));

        String taskId = null;
        try {
            // Configure tight policy: maxActiveTasks=1, monthlyBudgetUsd=0.05
            mockMvc.perform(put("/api/system/tenants/{tenantId}/policy", "tenant-alert-c29")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"planTier": "STARTER", "enabled": true, "maxActiveTasks": 1, "monthlyBudgetUsd": 0.05}
                                    """))
                    .andExpect(status().isOk());

            // Submit 1 active task -> concurrency hits 100% (1/1 -> CONCURRENCY_AT_LIMIT)
            MvcResult created = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-alert-c29", "problemStatement": "Alert threshold test"}
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            taskId = objectMapper.readTree(created.getResponse().getContentAsString()).get("taskId").asText();

            // Accumulate $0.045 spend (90% of $0.05 -> BUDGET_WARNING)
            orchestrationService.recordTokenUsage(taskId, 5_000L, 0.045);

            // 1. Cross-tenant access blocked -> 403; Non-admin /api/system/alerts blocked -> 403
            mockMvc.perform(get("/api/tenants/{tenantId}/quota-alerts", "tenant-alert-c29")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isForbidden());
            mockMvc.perform(get("/api/system/alerts")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isForbidden());

            // 2. Owner sees EXCEEDED concurrency + BUDGET_WARNING + projectedMonthEndUsd >= 0.045
            mockMvc.perform(get("/api/tenants/{tenantId}/quota-alerts", "tenant-alert-c29")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.overallStatus").value("EXCEEDED"))
                    .andExpect(jsonPath("$.budgetBurnPct").value(90.0))
                    .andExpect(jsonPath("$.concurrencyPct").value(100.0))
                    .andExpect(jsonPath("$.alerts.length()").value(org.hamcrest.Matchers.greaterThanOrEqualTo(2)));

            // 3. Admin global operational alert rollup includes tenant-alert-c29
            mockMvc.perform(get("/api/system/alerts")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.tenantsWithAlerts").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                    .andExpect(jsonPath("$.overallStatus").value("EXCEEDED"));
        } finally {
            if (taskId != null) {
                orchestrationService.cancelTask(taskId);
            }
            tenantPolicyService.deletePolicy("tenant-alert-c29");
        }
    }

    @Test
    void flywayV11TaskTemplatesLifecycleEnforcesVariablesAndTenantIsolation() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String t1Token = jwtTokenService.issueToken("tenant-tpl-a", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String t2Token = jwtTokenService.issueToken("tenant-tpl-b", "bob", Set.of("USER"), Duration.ofMinutes(5));

        String privateTplId = null;
        String globalTplId = null;
        String launchedTaskId = null;
        try {
            // 1. Non-admin cannot create global '*' template -> 403
            mockMvc.perform(post("/api/templates")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "*", "name": "forbidden-global", "problemTemplate": "Fix {{cve}}"}
                                    """))
                    .andExpect(status().isForbidden());

            // 2. Admin creates shared global '*' template; tenant-tpl-a creates private template
            MvcResult gRes = mockMvc.perform(post("/api/templates")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "*",
                                      "name": "global-cve-fix",
                                      "description": "Shared security patching workflow",
                                      "problemTemplate": "Patch {{cve_id}} in module {{module}}",
                                      "defaultPriority": 2,
                                      "defaultTags": ["security", "cve"],
                                      "defaultMaxRetries": 1,
                                      "defaultTimeoutSeconds": 300
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.globalShared").value(true))
                    .andExpect(jsonPath("$.requiredVariables[0]").value("cve_id"))
                    .andExpect(jsonPath("$.requiredVariables[1]").value("module"))
                    .andReturn();
            globalTplId = objectMapper.readTree(gRes.getResponse().getContentAsString()).get("templateId").asText();

            MvcResult pRes = mockMvc.perform(post("/api/templates")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-tpl-a",
                                      "name": "java-lint-cleanup",
                                      "repoUrl": "https://github.com/org/private-svc",
                                      "problemTemplate": "Refactor {{symbol}} in {{service}}",
                                      "defaultPriority": 3,
                                      "defaultTags": ["refactor"]
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.globalShared").value(false))
                    .andReturn();
            privateTplId = objectMapper.readTree(pRes.getResponse().getContentAsString()).get("templateId").asText();

            // 3. Tenant B lists templates -> sees global template, NOT Tenant A's private template
            MvcResult listB = mockMvc.perform(get("/api/templates")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isOk())
                    .andReturn();
            assertThat(listB.getResponse().getContentAsString()).contains("global-cve-fix");
            assertThat(listB.getResponse().getContentAsString()).doesNotContain("java-lint-cleanup");

            // 4. Tenant B cannot launch or delete Tenant A's private template -> 403
            mockMvc.perform(post("/api/templates/{id}/launch", privateTplId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"variables": {"symbol": "foo", "service": "bar"}}
                                    """))
                    .andExpect(status().isForbidden());
            mockMvc.perform(delete("/api/templates/{id}", privateTplId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isForbidden());

            // 5. Missing required variable -> 400 Bad Request
            mockMvc.perform(post("/api/templates/{id}/launch", globalTplId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"variables": {"cve_id": "CVE-2026-9999"}}
                                    """))
                    .andExpect(status().isBadRequest());

            // 6. Launch global template for Tenant B with full variables -> 201 Created + rendered statement + tags + audit!
            MvcResult launched = mockMvc.perform(post("/api/templates/{id}/launch", globalTplId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "variables": {"cve_id": "CVE-2026-9999", "module": "craft-llm-gateway"},
                                      "extraTags": ["urgent"]
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.tenantId").value("tenant-tpl-b"))
                    .andExpect(jsonPath("$.problemStatement").value("Patch CVE-2026-9999 in module craft-llm-gateway"))
                    .andExpect(jsonPath("$.priority").value(2))
                    .andExpect(jsonPath("$.maxRetries").value(1))
                    .andExpect(jsonPath("$.timeoutSeconds").value(300))
                    .andReturn();
            launchedTaskId = objectMapper.readTree(launched.getResponse().getContentAsString()).get("taskId").asText();
            assertThat(orchestrationService.getTask(launchedTaskId).getTagsCsv())
                    .contains("security").contains("tpl-global-cve-fix").contains("urgent");

            // 7. V4 Audit recorded TEMPLATE_SAVED and TEMPLATE_LAUNCHED
            mockMvc.perform(get("/api/system/audit")
                            .param("action", "TEMPLATE_LAUNCHED")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalElements").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));
        } finally {
            if (launchedTaskId != null) orchestrationService.cancelTask(launchedTaskId);
            if (privateTplId != null) {
                mockMvc.perform(delete("/api/templates/{id}", privateTplId)
                                .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                        .andExpect(status().isNoContent());
            }
            if (globalTplId != null) {
                mockMvc.perform(delete("/api/templates/{id}", globalTplId)
                                .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                        .andExpect(status().isNoContent());
            }
        }
    }

    @Test
    void taskExecutionReportAggregatesTelemetryFinOpsAndEnforcesTenantIsolation() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String t1Token = jwtTokenService.issueToken("tenant-rep-c30", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String t2Token = jwtTokenService.issueToken("tenant-other-c30", "mallory", Set.of("USER"), Duration.ofMinutes(5));

        String taskId = null;
        try {
            MvcResult created = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-rep-c30", "problemStatement": "Verify report aggregation", "priority": 3, "tags": ["finops", "report"]}
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            taskId = objectMapper.readTree(created.getResponse().getContentAsString()).get("taskId").asText();

            // Record one LLM usage call into V8 ledger + one event
            llmUsageLedgerService.recordCall(
                    "tenant-rep-c30", taskId, "executor", "deepseek-chat", "deepseek-chat",
                    2000L, 250L, 1500L, 0.0005, 0.000378, 320L, false, "trace-rep-001"
            );
            orchestrationService.ingestEvent(new AgentEvent(
                    "evt_rep_1", taskId, 1L, 1, EventType.TASK_STARTED,
                    Instant.now(), "trace-rep-001", Map.of("mode", "start")
            ));

            // Cross-tenant blocked -> 403
            mockMvc.perform(get("/api/tasks/{id}/report", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isForbidden());

            // Owner retrieves unified Executive Task Report
            mockMvc.perform(get("/api/tasks/{id}/report", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.taskId").value(taskId))
                    .andExpect(jsonPath("$.priority").value(3))
                    .andExpect(jsonPath("$.totalEvents").value(1))
                    .andExpect(jsonPath("$.eventCounts.TASK_STARTED").value(1))
                    .andExpect(jsonPath("$.llmCallCount").value(1))
                    .andExpect(jsonPath("$.llmCacheHitPct").value(75.0))
                    .andExpect(jsonPath("$.llmAvgLatencyMs").value(320))
                    .andExpect(jsonPath("$.totalCostUsd").value(0.0005));

            // Web Console v3.2 serves alerts banner, templates panel, and Report link
            MvcResult html = mockMvc.perform(get("/index.html"))
                    .andExpect(status().isOk())
                    .andReturn();
            String body = html.getResponse().getContentAsString();
            assertThat(body).contains("Saved Task Templates (V11)").contains("alertsBanner").contains("/report");
        } finally {
            if (taskId != null) orchestrationService.cancelTask(taskId);
        }
    }

    @Test
    void flywayV12RecurringTaskSchedulesTriggerToggleAndEnforceTenantIsolation() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String t1Token = jwtTokenService.issueToken("tenant-sched-a", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String t2Token = jwtTokenService.issueToken("tenant-sched-b", "bob", Set.of("USER"), Duration.ofMinutes(5));

        String schedId = null;
        String triggeredTaskId = null;
        try {
            // Invalid interval < 60 rejected -> 400
            mockMvc.perform(post("/api/schedules")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-sched-a", "name": "too-fast", "problemStatement": "Audit", "intervalSeconds": 10}
                                    """))
                    .andExpect(status().isBadRequest());

            MvcResult created = mockMvc.perform(post("/api/schedules")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-sched-a",
                                      "name": "nightly-cve-scan",
                                      "repoUrl": "https://github.com/org/svc",
                                      "problemStatement": "Scan dependencies for CVEs",
                                      "intervalSeconds": 3600,
                                      "priority": 3,
                                      "tags": ["cve", "nightly"]
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.enabled").value(true))
                    .andExpect(jsonPath("$.runCount").value(0))
                    .andReturn();
            schedId = objectMapper.readTree(created.getResponse().getContentAsString()).get("scheduleId").asText();

            // Cross-tenant toggle / trigger / delete blocked -> 403
            mockMvc.perform(post("/api/schedules/{id}/trigger", schedId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isForbidden());
            mockMvc.perform(patch("/api/schedules/{id}/toggle", schedId)
                            .param("enabled", "false")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isForbidden());

            // Owner triggers manually -> task created, runCount incremented!
            MvcResult trig = mockMvc.perform(post("/api/schedules/{id}/trigger", schedId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.runCount").value(1))
                    .andReturn();
            triggeredTaskId = objectMapper.readTree(trig.getResponse().getContentAsString()).get("taskId").asText();
            assertThat(orchestrationService.getTask(triggeredTaskId).getTagsCsv()).contains("scheduled").contains("nightly");

            // Owner disables schedule
            mockMvc.perform(patch("/api/schedules/{id}/toggle", schedId)
                            .param("enabled", "false")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.enabled").value(false));
        } finally {
            if (triggeredTaskId != null) orchestrationService.cancelTask(triggeredTaskId);
            if (schedId != null) {
                mockMvc.perform(delete("/api/schedules/{id}", schedId)
                                .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                        .andExpect(status().isNoContent());
            }
        }
    }

    @Test
    void tenantSelfServiceOutboxAndWebhookSecretRotationEnforceIsolationAndMasking() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String t1Token = jwtTokenService.issueToken("tenant-wh-self", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String t2Token = jwtTokenService.issueToken("tenant-wh-other", "bob", Set.of("USER"), Duration.ofMinutes(5));

        try {
            // Cross-tenant rotate & outbox list blocked -> 403
            mockMvc.perform(post("/api/tenants/{id}/webhook-secret/rotate", "tenant-wh-self")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isForbidden());
            mockMvc.perform(get("/api/tenants/{id}/outbox", "tenant-wh-self")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isForbidden());

            // Owner rotates secret -> returns whsec_... ONCE; policy & audit NEVER leak plaintext!
            MvcResult rotRes = mockMvc.perform(post("/api/tenants/{id}/webhook-secret/rotate", "tenant-wh-self")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.tenantId").value("tenant-wh-self"))
                    .andReturn();
            String secret = objectMapper.readTree(rotRes.getResponse().getContentAsString()).get("webhookSigningSecret").asText();
            assertThat(secret).startsWith("whsec_").hasSize(38);

            MvcResult polRes = mockMvc.perform(get("/api/system/tenants/{id}/policy", "tenant-wh-self")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.hasCustomWebhookSecret").value(true))
                    .andReturn();
            assertThat(polRes.getResponse().getContentAsString()).doesNotContain(secret);

            MvcResult auditRes = mockMvc.perform(get("/api/system/audit")
                            .param("action", "WEBHOOK_SECRET_ROTATED")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalElements").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                    .andReturn();
            assertThat(auditRes.getResponse().getContentAsString()).doesNotContain(secret);

            // Owner can query own outbox deliveries cleanly
            mockMvc.perform(get("/api/tenants/{id}/outbox", "tenant-wh-self")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isOk());
        } finally {
            tenantPolicyService.deletePolicy("tenant-wh-self");
        }
    }

    @Test
    void approvalSummaryAndBatchDecisionEnforceTenantIsolationAndAudit() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String t1Token = jwtTokenService.issueToken("tenant-hitl-b", "reviewer", Set.of("USER"), Duration.ofMinutes(5));
        String t2Token = jwtTokenService.issueToken("tenant-hitl-other", "outsider", Set.of("USER"), Duration.ofMinutes(5));

        String task1 = null;
        String task2 = null;
        try {
            task1 = orchestrationService.submitTask("tenant-hitl-b", "local://r1", "Need approval 1", 20_000L, null, null, null, null).getTaskId();
            task2 = orchestrationService.submitTask("tenant-hitl-b", "local://r2", "Need approval 2", 20_000L, null, null, null, null).getTaskId();

            orchestrationService.ingestEvent(new AgentEvent(
                    "e_appr_1", task1, 1L, 1, EventType.APPROVAL_REQUIRED, Instant.now(), null,
                    Map.of("approval_id", "appr_batch_1", "tool_name", "bash", "command_preview", "git push", "risk_reason", "remote push")
            ));
            orchestrationService.ingestEvent(new AgentEvent(
                    "e_appr_2", task2, 1L, 1, EventType.APPROVAL_REQUIRED, Instant.now(), null,
                    Map.of("approval_id", "appr_batch_2", "tool_name", "bash", "command_preview", "rm -rf build", "risk_reason", "delete")
            ));

            // 1. Summary shows 2 pending approvals for tenant-hitl-b, 0 for outsider
            mockMvc.perform(get("/api/approvals/summary")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.pendingCount").value(2));
            mockMvc.perform(get("/api/approvals/summary")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.pendingCount").value(0));

            // 2. Outsider batch-decision fails all items due to tenant isolation
            mockMvc.perform(post("/api/approvals/batch-decision")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"approvalIds": ["appr_batch_1"], "approved": true, "comment": "unauthorized"}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.decidedCount").value(0))
                    .andExpect(jsonPath("$.failedCount").value(1));

            // 3. Owner approves both in a single batch call -> decidedCount=2, failedCount=0!
            mockMvc.perform(post("/api/approvals/batch-decision")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"approvalIds": ["appr_batch_1", "appr_batch_2"], "approved": false, "comment": "batch rejected"}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.decidedCount").value(2))
                    .andExpect(jsonPath("$.failedCount").value(0));
        } finally {
            if (task1 != null) orchestrationService.cancelTask(task1);
            if (task2 != null) orchestrationService.cancelTask(task2);
        }
    }

    @Test
    void auditExportProducesVerifiableSha256NdjsonAndSummaryEnforcesAdminOnly() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String userToken = jwtTokenService.issueToken("tenant-aud-c32", "dev", Set.of("USER"), Duration.ofMinutes(5));

        mockMvc.perform(get("/api/system/audit/summary")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/system/audit/export")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                .andExpect(status().isForbidden());

        mockMvc.perform(get("/api/system/audit/summary")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalRecords").value(org.hamcrest.Matchers.greaterThanOrEqualTo(0)));

        MvcResult exp = mockMvc.perform(get("/api/system/audit/export")
                        .param("limit", "50")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andReturn();
        String body = exp.getResponse().getContentAsString();
        String hdrSha = exp.getResponse().getHeader("X-Craft-Audit-Sha256");
        assertThat(hdrSha).isNotNull().hasSize(64);
        var md = java.security.MessageDigest.getInstance("SHA-256");
        String computed = java.util.HexFormat.of().formatHex(md.digest(body.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        assertThat(hdrSha).isEqualTo(computed);
    }

    @Test
    void tenantFinOpsByTagAndSaveTaskAsTemplateEnforceIsolationAndAggregation() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String t1Token = jwtTokenService.issueToken("tenant-tagfin", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String t2Token = jwtTokenService.issueToken("tenant-tagfin-other", "bob", Set.of("USER"), Duration.ofMinutes(5));

        String taskId = null;
        String clonedTplId = null;
        try {
            MvcResult cr = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-tagfin", "problemStatement": "Harden SQL query", "priority": 2, "tags": ["security", "sql"]}
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            taskId = objectMapper.readTree(cr.getResponse().getContentAsString()).get("taskId").asText();
            orchestrationService.recordTokenUsage(taskId, 4000L, 0.012);

            // Cross-tenant blocked -> 403
            mockMvc.perform(get("/api/tenants/{id}/finops/by-tag", "tenant-tagfin")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isForbidden());
            mockMvc.perform(post("/api/tasks/{id}/save-as-template", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"name": "stolen-tpl"}
                                    """))
                    .andExpect(status().isForbidden());

            // Owner retrieves cost-by-tag FinOps rollup
            mockMvc.perform(get("/api/tenants/{id}/finops/by-tag", "tenant-tagfin")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].totalCostUsd").value(0.012))
                    .andExpect(jsonPath("$[0].taskCount").value(1));

            // Owner clones historical task into reusable V11 Template
            MvcResult tpl = mockMvc.perform(post("/api/tasks/{id}/save-as-template", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"name": "sql-hardening-preset", "description": "Saved from prod fix"}
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.name").value("sql-hardening-preset"))
                    .andExpect(jsonPath("$.defaultPriority").value(2))
                    .andReturn();
            clonedTplId = objectMapper.readTree(tpl.getResponse().getContentAsString()).get("templateId").asText();
        } finally {
            if (taskId != null) orchestrationService.cancelTask(taskId);
            if (clonedTplId != null) {
                mockMvc.perform(delete("/api/templates/{id}", clonedTplId)
                                .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                        .andExpect(status().isNoContent());
            }
        }
    }

    @Test
    void gatewayRoutingTableAndDryRunRoutePreviewEnforceTenantModelPolicy() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String t1Token = jwtTokenService.issueToken("tenant-route-c32", "dev", Set.of("USER"), Duration.ofMinutes(5));

        try {
            // Non-admin blocked from routing-table -> 403; Admin succeeds
            mockMvc.perform(get("/api/system/gateway/routing-table")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isForbidden());
            mockMvc.perform(get("/api/system/gateway/routing-table")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.roleRouting.compressor").exists())
                    .andExpect(jsonPath("$.roleRouting.executor").exists());

            // Configure model allowlist restricting tenant to deepseek-chat only
            mockMvc.perform(put("/api/system/tenants/{id}/policy", "tenant-route-c32")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"planTier": "PRO", "enabled": true, "rpmLimit": 120, "allowedModels": ["deepseek-chat"]}
                                    """))
                    .andExpect(status().isOk());

            // Allowed route preview -> ALLOW
            mockMvc.perform(post("/api/system/gateway/route-preview")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-route-c32", "agentRole": "executor", "requestedModel": "deepseek-chat"}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.decision").value("ALLOW"))
                    .andExpect(jsonPath("$.effectiveRpmLimit").value(120));

            // Disallowed custom model preview -> DENY_MODEL_POLICY
            mockMvc.perform(post("/api/system/gateway/route-preview")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-route-c32", "agentRole": "", "requestedModel": "forbidden-xl-model"}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.decision").value("DENY_MODEL_POLICY"))
                    .andExpect(jsonPath("$.modelAllowed").value(false));
        } finally {
            tenantPolicyService.deletePolicy("tenant-route-c32");
        }
    }

    @Test
    void slaScorecardComputesGradeEnforcesIsolationAndConsoleV33ServesSchedulesAndSaveTemplate() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String t1Token = jwtTokenService.issueToken("tenant-sla-card", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String t2Token = jwtTokenService.issueToken("tenant-sla-other", "bob", Set.of("USER"), Duration.ofMinutes(5));

        String taskId = null;
        try {
            taskId = orchestrationService.submitTask("tenant-sla-card", "local://r", "SLA task", 30_000L, null, null, null, null).getTaskId();
            orchestrationService.ingestEvent(new AgentEvent(
                    "e_sla_done", taskId, 1L, 1, EventType.TASK_FINISHED, Instant.now(), null, Map.of("exit_status", "Submitted")
            ));

            // Cross-tenant & non-admin cluster SLA blocked -> 403
            mockMvc.perform(get("/api/tenants/{id}/sla-scorecard", "tenant-sla-card")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t2Token))
                    .andExpect(status().isForbidden());
            mockMvc.perform(get("/api/system/sla-scorecard")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isForbidden());

            // Owner receives Grade A SLA scorecard (100% completion, 0% timeout)
            mockMvc.perform(get("/api/tenants/{id}/sla-scorecard", "tenant-sla-card")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + t1Token))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.completedTasks").value(1))
                    .andExpect(jsonPath("$.completionRatePct").value(100.0))
                    .andExpect(jsonPath("$.slaGrade").value("A"));

            // Admin receives cluster-wide SLA scorecard
            mockMvc.perform(get("/api/system/sla-scorecard")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.scope").value("cluster"));

            // Web Console v3.3 exposes Recurring Schedules (V12) & Save Template controls
            MvcResult html = mockMvc.perform(get("/index.html"))
                    .andExpect(status().isOk())
                    .andReturn();
            assertThat(html.getResponse().getContentAsString())
                    .contains("Recurring Task Schedules (V12)")
                    .contains("saveTaskAsTemplate")
                    .contains("/api/system/sla-scorecard");
        } finally {
            if (taskId != null) orchestrationService.cancelTask(taskId);
        }
    }

    @Test
    void flywayV13WorkerFleetHeartbeatDrainAndConsoleV34AuthWorkEndToEnd() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        String userToken = jwtTokenService.issueToken("tenant-wf-c34", "dev", Set.of("USER"), Duration.ofMinutes(5));

        // 1. Internal worker heartbeat requires X-Craft-Internal-Token when security is enabled
        mockMvc.perform(post("/internal/workers/heartbeat")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"workerId": "worker-pod-c34", "hostname": "pod-1", "maxConcurrency": 8, "activeTasks": 2}
                                """))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/internal/workers/heartbeat")
                        .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"workerId": "worker-pod-c34", "hostname": "pod-1", "version": "0.1.0", "supportedModels": ["deepseek-chat"], "maxConcurrency": 8, "activeTasks": 2}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ONLINE"))
                .andExpect(jsonPath("$.draining").value(false));

        // 2. Non-admin cannot inspect /api/system/workers -> 403; Admin sees live fleet capacity (2/8 = 25%)
        mockMvc.perform(get("/api/system/workers")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken))
                .andExpect(status().isForbidden());

        mockMvc.perform(get("/api/system/workers")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.onlineWorkers").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.workers[0].workerId").value("worker-pod-c34"));

        // 3. Admin drains worker -> next worker heartbeat receives draining=true + V4 audit recorded!
        mockMvc.perform(post("/api/system/workers/{id}/drain", "worker-pod-c34")
                        .param("enabled", "true")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.draining").value(true))
                .andExpect(jsonPath("$.status").value("DRAINING"));

        mockMvc.perform(post("/internal/workers/heartbeat")
                        .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"workerId": "worker-pod-c34", "hostname": "pod-1", "maxConcurrency": 8, "activeTasks": 0}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.draining").value(true))
                .andExpect(jsonPath("$.status").value("DRAINING"));

        mockMvc.perform(get("/api/system/audit")
                        .param("action", "WORKER_DRAIN_CHANGED")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));

        // 4. Web Console v3.5 serves RBAC auth bar (JWT / API Key), SSE tickets & Python Worker Fleet panel
        MvcResult html = mockMvc.perform(get("/index.html"))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(html.getResponse().getContentAsString())
                .contains("authFetch")
                .contains("authSecret")
                .contains("/sse-ticket")
                .contains("reconcileWorkers")
                .contains("Python Worker Fleet");
    }

    @Test
    void singleUseSseAuthTicketEnforcesTaskBindingSingleUseAndTenantIsolation() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String tokenA = jwtTokenService.issueToken("tenant-sse-a", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String tokenB = jwtTokenService.issueToken("tenant-sse-b", "bob", Set.of("USER"), Duration.ofMinutes(5));

        String taskA = null;
        String taskB = null;
        try {
            MvcResult rA = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-sse-a", "problemStatement": "Task A for SSE ticket", "tokenBudget": 5000}
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            taskA = objectMapper.readTree(rA.getResponse().getContentAsString()).get("taskId").asText();

            MvcResult rB = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"tenantId": "tenant-sse-b", "problemStatement": "Task B for SSE ticket", "tokenBudget": 5000}
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            taskB = objectMapper.readTree(rB.getResponse().getContentAsString()).get("taskId").asText();

            // 1. Unauthenticated SSE fails with 401
            mockMvc.perform(get("/api/tasks/{id}/events", taskA))
                    .andExpect(status().isUnauthorized());

            // 2. Cross-tenant ticket mint fails with 403
            mockMvc.perform(post("/api/tasks/{id}/sse-ticket", taskA)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenB))
                    .andExpect(status().isForbidden());

            // 3. Owner mints one-time ticket -> authenticates EventSource without headers!
            MvcResult tRes = mockMvc.perform(post("/api/tasks/{id}/sse-ticket", taskA)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.taskId").value(taskA))
                    .andReturn();
            String ticket1 = objectMapper.readTree(tRes.getResponse().getContentAsString()).get("ticket").asText();
            assertThat(ticket1).startsWith("sse_");

            mockMvc.perform(get("/api/tasks/{id}/events", taskA)
                            .param("sse_ticket", ticket1))
                    .andExpect(status().isOk());

            // 4. Replaying same ticket is rejected (strict single-use -> 401)
            mockMvc.perform(get("/api/tasks/{id}/events", taskA)
                            .param("sse_ticket", ticket1))
                    .andExpect(status().isUnauthorized());

            // 5. Ticket minted for Task A cannot be used on Task B (strict path binding -> 401)
            MvcResult tRes2 = mockMvc.perform(post("/api/tasks/{id}/sse-ticket", taskA)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + tokenA))
                    .andExpect(status().isOk())
                    .andReturn();
            String ticket2 = objectMapper.readTree(tRes2.getResponse().getContentAsString()).get("ticket").asText();

            mockMvc.perform(get("/api/tasks/{id}/events", taskB)
                            .param("sse_ticket", ticket2))
                    .andExpect(status().isUnauthorized());
        } finally {
            if (taskA != null) orchestrationService.cancelTask(taskA);
            if (taskB != null) orchestrationService.cancelTask(taskB);
        }
    }

    @Test
    void flywayV14WorkerCapabilitiesStaleReconciliationAndDeregisterWorkEndToEnd() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));
        Instant t0 = Instant.parse("2027-01-02T12:00:00Z");
        workerRegistryService.setClock(Clock.fixed(t0, ZoneOffset.UTC));

        // Register two specialized workers at t0
        mockMvc.perform(post("/internal/workers/heartbeat")
                        .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "workerId": "worker-java-v14",
                                  "hostname": "pod-java",
                                  "version": "0.1.0",
                                  "supportedModels": ["deepseek-chat"],
                                  "capabilities": ["treesitter", "java-17", "lsp-diagnostics"],
                                  "maxConcurrency": 4,
                                  "activeTasks": 1
                                }
                                """))
                .andExpect(status().isOk());

        mockMvc.perform(post("/internal/workers/heartbeat")
                        .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "workerId": "worker-zombie-v14",
                                  "hostname": "pod-zombie",
                                  "version": "0.1.0",
                                  "supportedModels": ["deepseek-reasoner"],
                                  "capabilities": ["python-3.13"],
                                  "maxConcurrency": 2,
                                  "activeTasks": 2
                                }
                                """))
                .andExpect(status().isOk());

        // Capability + healthy filter returns only worker-java-v14
        mockMvc.perform(get("/api/system/workers")
                        .param("capability", "java-17")
                        .param("onlyHealthy", "true")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalWorkers").value(1))
                .andExpect(jsonPath("$.workers[0].workerId").value("worker-java-v14"))
                .andExpect(jsonPath("$.workers[0].capabilities[1]").value("java-17"));

        // Advance clock by 4 minutes; only worker-java-v14 heartbeats -> worker-zombie-v14 becomes OFFLINE
        workerRegistryService.setClock(Clock.fixed(t0.plusSeconds(240), ZoneOffset.UTC));
        mockMvc.perform(post("/internal/workers/heartbeat")
                        .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"workerId": "worker-java-v14", "hostname": "pod-java", "maxConcurrency": 4, "activeTasks": 0}
                                """))
                .andExpect(status().isOk());

        // Reconcile with pruneOffline=true reaps worker-zombie-v14 and writes V4 audit
        mockMvc.perform(post("/api/system/workers/reconcile")
                        .param("staleAfterSeconds", "60")
                        .param("offlineAfterSeconds", "180")
                        .param("pruneOffline", "true")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.prunedWorkers").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.prunedWorkerIds", org.hamcrest.Matchers.hasItem("worker-zombie-v14")));

        // Admin manually deregisters worker-java-v14 -> 204 + audit log
        mockMvc.perform(delete("/api/system/workers/{id}", "worker-java-v14")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isNoContent());

        mockMvc.perform(get("/api/system/audit")
                        .param("action", "WORKER_DEREGISTERED")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));
    }

    @Test
    void capabilityAwareWorkerPlacementSelectsLeastLoadedAndOutboxHostCircuitIsolatesFailingTenants() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));

        try {
            // 1. Register two matching workers with different load + one saturated worker
            mockMvc.perform(post("/internal/workers/heartbeat")
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "workerId": "w-heavy-c36",
                                      "hostname": "pod-heavy",
                                      "supportedModels": ["deepseek-chat"],
                                      "capabilities": ["treesitter", "java-17"],
                                      "maxConcurrency": 4,
                                      "activeTasks": 3
                                    }
                                    """))
                    .andExpect(status().isOk());

            mockMvc.perform(post("/internal/workers/heartbeat")
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "workerId": "w-light-c36",
                                      "hostname": "pod-light",
                                      "supportedModels": ["deepseek-chat"],
                                      "capabilities": ["treesitter", "java-17", "lsp-diagnostics"],
                                      "maxConcurrency": 4,
                                      "activeTasks": 1
                                    }
                                    """))
                    .andExpect(status().isOk());

            mockMvc.perform(post("/internal/workers/heartbeat")
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "workerId": "w-full-c36",
                                      "hostname": "pod-full",
                                      "supportedModels": ["deepseek-chat"],
                                      "capabilities": ["treesitter", "java-17"],
                                      "maxConcurrency": 2,
                                      "activeTasks": 2
                                    }
                                    """))
                    .andExpect(status().isOk());

            // Least-loaded eligible worker w-light-c36 (25%) beats w-heavy-c36 (75%), while w-full-c36 is excluded!
            mockMvc.perform(post("/api/system/workers/match")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"requiredModel": "deepseek-chat", "requiredCapabilities": ["treesitter", "java-17"]}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.matched").value(true))
                    .andExpect(jsonPath("$.selectedWorkerId").value("w-light-c36"))
                    .andExpect(jsonPath("$.eligibleCount").value(2));

            // Unsatisfiable capability returns matched=false cleanly
            mockMvc.perform(post("/api/system/workers/match")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"requiredModel": "deepseek-chat", "requiredCapabilities": ["gpu-h100"]}
                                    """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.matched").value(false))
                    .andExpect(jsonPath("$.eligibleCount").value(0));

            // 2. Per-host Outbox Circuit Breaker trips for failing host without blocking healthy host!
            com.sun.net.httpserver.HttpServer healthySrv = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
            java.util.concurrent.atomic.AtomicInteger healthyHits = new java.util.concurrent.atomic.AtomicInteger(0);
            healthySrv.createContext("/ok", exchange -> {
                healthyHits.incrementAndGet();
                byte[] resp = "{\"ok\":true}".getBytes();
                exchange.sendResponseHeaders(200, resp.length);
                try (var os = exchange.getResponseBody()) { os.write(resp); }
            });
            healthySrv.start();

            com.sun.net.httpserver.HttpServer brokenSrv = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
            java.util.concurrent.atomic.AtomicInteger brokenHits = new java.util.concurrent.atomic.AtomicInteger(0);
            brokenSrv.createContext("/fail", exchange -> {
                brokenHits.incrementAndGet();
                byte[] resp = "bad gateway".getBytes();
                exchange.sendResponseHeaders(502, resp.length);
                try (var os = exchange.getResponseBody()) { os.write(resp); }
            });
            brokenSrv.start();

            java.util.List<Long> createdIds = new java.util.ArrayList<>();
            outboxRepository.deleteAll();
            outboxService.resetHostCircuit(null);
            try {
                int brokenPort = brokenSrv.getAddress().getPort();
                int healthyPort = healthySrv.getAddress().getPort();
                Instant base = Instant.now();
                // Seed 4 outbox rows to brokenSrv (3rd failure trips per-host circuit -> 4th is skipped immediately!)
                for (int i = 0; i < 4; i++) {
                    var row = new com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity();
                    row.setTaskId("task-cb-fail-" + i);
                    row.setEventType("TASK_FINISHED");
                    row.setTargetUrl("http://127.0.0.1:" + brokenPort + "/fail");
                    row.setPayloadJson("{\"task_id\":\"task-cb-fail-" + i + "\",\"tenant_id\":\"t-bad\"}");
                    row.setStatus(com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus.PENDING);
                    row.setRetryCount(0);
                    row.setMaxRetries(5);
                    row.setCreatedAt(base.minusSeconds(20 - i));
                    row.setNextRetryAt(base.minusSeconds(20 - i));
                    createdIds.add(outboxRepository.save(row).getId());
                }
                // Seed 1 outbox row to healthySrv -> MUST deliver cleanly despite brokenSrv circuit OPEN!
                var okRow = new com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity();
                okRow.setTaskId("task-cb-ok-1");
                okRow.setEventType("TASK_FINISHED");
                okRow.setTargetUrl("http://127.0.0.1:" + healthyPort + "/ok");
                okRow.setPayloadJson("{\"task_id\":\"task-cb-ok-1\",\"tenant_id\":\"t-good\"}");
                okRow.setStatus(com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus.PENDING);
                okRow.setRetryCount(0);
                okRow.setMaxRetries(5);
                okRow.setCreatedAt(base.minusSeconds(5));
                okRow.setNextRetryAt(base.minusSeconds(5));
                createdIds.add(outboxRepository.save(okRow).getId());

                int delivered = outboxService.dispatchDueBatch();
                assertThat(delivered).isGreaterThanOrEqualTo(1);
                assertThat(healthyHits.get()).isEqualTo(1);
                assertThat(brokenHits.get()).isEqualTo(3); // 4th broken row skipped by per-host circuit!
                assertThat(outboxService.getTotalHostCircuitSkips()).isGreaterThanOrEqualTo(1);

                mockMvc.perform(get("/api/system/outbox/host-health")
                                .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.totalHostCircuitSkips").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                        .andExpect(jsonPath("$.hosts[?(@.state == 'OPEN')]").isNotEmpty());

                mockMvc.perform(post("/api/system/outbox/host-health/reset")
                                .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                        .andExpect(status().isOk());
            } finally {
                healthySrv.stop(0);
                brokenSrv.stop(0);
                createdIds.forEach(outboxRepository::deleteById);
            }
        } finally {
            try { workerRegistryService.deregisterWorker("w-heavy-c36"); } catch (Exception ignored) {}
            try { workerRegistryService.deregisterWorker("w-light-c36"); } catch (Exception ignored) {}
            try { workerRegistryService.deregisterWorker("w-full-c36"); } catch (Exception ignored) {}
        }
    }

    @Test
    void flywayV15QueuedConfigParityExecutionEpochFencingDurableArtifactsAndScheduleIdempotency() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String ownerToken = jwtTokenService.issueToken("tenant-v15-owner", "alice", Set.of("USER"), Duration.ofMinutes(5));
        String otherToken = jwtTokenService.issueToken("tenant-v15-other", "mallory", Set.of("USER"), Duration.ofMinutes(5));
        String adminToken = jwtTokenService.issueToken("platform", "admin", Set.of("ADMIN"), Duration.ofMinutes(5));

        InMemoryCommandDispatcher memDisp = (InMemoryCommandDispatcher) commandDispatcher;
        String immTaskId = null;
        String queuedTaskId = null;
        String revokedTaskId = null;
        java.util.List<String> leasedFillers = new java.util.ArrayList<>();
        String schedId = null;
        try {
            // 1. P0 #3.2: Immediate vs Queued TaskCommand parity (same primaryModel & PolicyConfig!)
            String submitBody = """
                    {
                      "tenantId": "tenant-v15-owner",
                      "repoUrl": "https://github.com/pallets/click.git",
                      "problemStatement": "Fix Sentinel deepcopy preserving custom config",
                      "tokenBudget": 55000,
                      "primaryModel": "deepseek-reasoner",
                      "policy": {
                        "deny_patterns": ["rm -rf /", "curl http://evil"],
                        "require_approval_patterns": ["git push"],
                        "protected_paths": [".env", "secrets/"]
                      },
                      "queueIfPoolFull": true
                    }
                    """;
            MvcResult immRes = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(submitBody))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.status").value("RUNNING"))
                    .andExpect(jsonPath("$.requestedModel").value("deepseek-reasoner"))
                    .andReturn();
            immTaskId = objectMapper.readTree(immRes.getResponse().getContentAsString()).get("taskId").asText();

            // Exhaust ALL WarmSandboxPool slots so the next identical submission queues cleanly in PENDING
            int maxPoolSlots = sandboxPool.metrics().maxTotal();
            while (sandboxPool.metrics().activeLeaseCount() < maxPoolSlots && leasedFillers.size() < maxPoolSlots + 2) {
                leasedFillers.add(sandboxPool.borrow("filler-" + leasedFillers.size()).containerId());
            }
            assertThat(sandboxPool.hasAvailableCapacity()).isFalse();

            MvcResult qRes = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(submitBody))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.status").value("PENDING"))
                    .andExpect(jsonPath("$.requestedModel").value("deepseek-reasoner"))
                    .andReturn();
            queuedTaskId = objectMapper.readTree(qRes.getResponse().getContentAsString()).get("taskId").asText();

            // Also queue a task for a tenant that will get suspended before promotion
            String revToken = jwtTokenService.issueToken("tenant-v15-revoked", "carol", Set.of("USER"), Duration.ofMinutes(5));
            MvcResult revRes = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + revToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-v15-revoked",
                                      "problemStatement": "Queued before suspension",
                                      "tokenBudget": 10000,
                                      "queueIfPoolFull": true
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.status").value("PENDING"))
                    .andReturn();
            revokedTaskId = objectMapper.readTree(revRes.getResponse().getContentAsString()).get("taskId").asText();

            // Suspend tenant-v15-revoked while queued!
            tenantPolicyService.upsertPolicy("tenant-v15-revoked", new TenantPolicyService.UpsertPolicyCommand(
                    "FREE", false, 5, 100000L, 60, 10.0, null, null));

            // Release fillers and promote queue
            for (String cid : leasedFillers) {
                sandboxPool.release(cid, true);
            }
            leasedFillers.clear();
            orchestrationService.promoteQueuedPendingTasks();

            // Verify revoked tenant's queued task transitioned to FAILED (never dispatched!)
            AgentTaskEntity revAfter = orchestrationService.getTask(revokedTaskId);
            assertThat(revAfter.getStatus()).isEqualTo(TaskStatus.FAILED);
            assertThat(revAfter.getFailureReason()).contains("TENANT_SUSPENDED_WHILE_QUEUED");

            // Compare dispatched TaskCommands for immediate vs queued task -> IDENTICAL model, proxy, budget & policy!
            final String fidImm = immTaskId;
            final String fidQ = queuedTaskId;
            var cmdImm = memDisp.getDispatched().stream()
                    .filter(c -> fidImm.equals(c.taskId())).findFirst().orElseThrow();
            var cmdQ = memDisp.getDispatched().stream()
                    .filter(c -> fidQ.equals(c.taskId())).findFirst().orElseThrow();
            assertThat(cmdQ.llmConfig().primaryModel()).isEqualTo(cmdImm.llmConfig().primaryModel()).isEqualTo("deepseek-reasoner");
            assertThat(cmdQ.llmConfig().baseUrl()).isEqualTo(cmdImm.llmConfig().baseUrl());
            assertThat(cmdQ.limits().maxTotalTokens()).isEqualTo(cmdImm.limits().maxTotalTokens()).isEqualTo(55000);
            assertThat(cmdQ.policy().protectedPaths()).isEqualTo(cmdImm.policy().protectedPaths()).contains(".env", "secrets/");
            assertThat(cmdQ.policy().denyPatterns()).isEqualTo(cmdImm.policy().denyPatterns()).contains("curl http://evil");

            // 2. P0 #3.3 + #2.2: Execution-Epoch & Worker-ID Fencing + Takeover lastSeqId continuity
            MvcResult claimA = mockMvc.perform(post("/internal/tasks/{id}/claim", immTaskId)
                            .param("workerId", "worker-A")
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token"))
                    .andExpect(status().isOk())
                    .andReturn();
            long epochA = objectMapper.readTree(claimA.getResponse().getContentAsString()).get("executionEpoch").asLong();

            // Worker A writes seq_id=1 before crashing
            mockMvc.perform(post("/internal/events")
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochA))
                            .header("X-Craft-Worker-Id", "worker-A")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "schema_version": "1.0",
                                      "task_id": "%s",
                                      "seq_id": 1,
                                      "timestamp": "2027-01-02T11:59:00Z",
                                      "event_type": "THOUGHT",
                                      "step_count": 1,
                                      "execution_epoch": %d,
                                      "worker_id": "worker-A",
                                      "payload": {"text": "worker A step 1"}
                                    }
                                    """.formatted(immTaskId, epochA)))
                    .andExpect(status().isAccepted());

            // Worker B takes over -> receives epochB > epochA AND lastSeqId == 1
            MvcResult claimB = mockMvc.perform(post("/internal/tasks/{id}/claim", immTaskId)
                            .param("workerId", "worker-B")
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token"))
                    .andExpect(status().isOk())
                    .andReturn();
            var claimBJson = objectMapper.readTree(claimB.getResponse().getContentAsString());
            long epochB = claimBJson.get("executionEpoch").asLong();
            long lastSeqAfterTakeover = claimBJson.get("lastSeqId").asLong();
            assertThat(epochB).isGreaterThan(epochA);
            assertThat(lastSeqAfterTakeover).isEqualTo(1L);

            // Stale worker A rejected on HTTP events, Redis-style JSON-only events, missing-epoch events, wrong-worker events, and artifacts!
            mockMvc.perform(post("/internal/events")
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochA))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "schema_version": "1.0",
                                      "task_id": "%s",
                                      "seq_id": 2,
                                      "timestamp": "2027-01-02T12:00:00Z",
                                      "event_type": "TASK_FINISHED",
                                      "step_count": 2,
                                      "execution_epoch": %d,
                                      "worker_id": "worker-A",
                                      "payload": {"exit_status": "Submitted"}
                                    }
                                    """.formatted(immTaskId, epochA)))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.error").value("STALE_EXECUTION_EPOCH"));

            // Missing epoch on a worker-claimed task MUST also be rejected (409)!
            mockMvc.perform(post("/internal/events")
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "schema_version": "1.0",
                                      "task_id": "%s",
                                      "seq_id": 2,
                                      "timestamp": "2027-01-02T12:00:01Z",
                                      "event_type": "TASK_FAILED",
                                      "step_count": 2,
                                      "payload": {"reason": "unscoped legacy event"}
                                    }
                                    """.formatted(immTaskId)))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.error").value("STALE_EXECUTION_EPOCH"));

            // Same epochB but spoofed wrong workerId MUST be rejected (409)!
            mockMvc.perform(post("/internal/events")
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochB))
                            .header("X-Craft-Worker-Id", "worker-A")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "schema_version": "1.0",
                                      "task_id": "%s",
                                      "seq_id": 2,
                                      "timestamp": "2027-01-02T12:00:02Z",
                                      "event_type": "THOUGHT",
                                      "step_count": 2,
                                      "execution_epoch": %d,
                                      "worker_id": "worker-A",
                                      "payload": {"text": "wrong worker id"}
                                    }
                                    """.formatted(immTaskId, epochB)))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.error").value("STALE_EXECUTION_EPOCH"));

            // Direct service-level Redis path with stale execution_epoch inside AgentEvent MUST throw StaleExecutionEpochException!
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> orchestrationService.ingestEvent(
                    new com.patchcraft.runtime.common.contract.AgentEvent(
                            "1.0", fidImm, 2L, 2, com.patchcraft.runtime.common.contract.EventType.TASK_FINISHED,
                            Instant.now(), null, epochA, "worker-A", Map.of("exit_status", "Submitted")
                    )
            )).isInstanceOf(com.patchcraft.runtime.common.exception.StaleExecutionEpochException.class);
            assertThat(orchestrationService.getTask(immTaskId).getStatus()).isEqualTo(TaskStatus.RUNNING);

            mockMvc.perform(post("/internal/tasks/{id}/artifacts", immTaskId)
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochA))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"artifactType": "PATCH", "contentText": "stale diff"}
                                    """))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.error").value("STALE_EXECUTION_EPOCH"));

            // 3. P0 #3.5 + #2.4: Raw PATCH upload NEVER self-certifies verified=true; verification MUST bind to exact SHA-256!
            String patchText = "diff --git a/a.py b/a.py\n--- a/a.py\n+++ b/a.py\n@@ -1 +1 @@\n-x = 1\n+x = 2\n";
            MvcResult artRes = mockMvc.perform(post("/internal/tasks/{id}/artifacts", immTaskId)
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochB))
                            .header("X-Craft-Worker-Id", "worker-B")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(Map.of(
                                    "artifactType", "PATCH",
                                    "filename", "changes.patch",
                                    "contentText", patchText,
                                    "verified", true,
                                    "baseCommit", "abc1234"
                            ))))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.verified").value(false))
                    .andReturn();
            String expectedSha = objectMapper.readTree(artRes.getResponse().getContentAsString()).get("sha256Checksum").asText();

            // Mismatched patch_sha256 verification report MUST fail with 400!
            mockMvc.perform(post("/internal/tasks/{id}/artifacts", immTaskId)
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochB))
                            .header("X-Craft-Worker-Id", "worker-B")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(Map.of(
                                    "artifactType", "VERIFICATION_REPORT",
                                    "filename", "verification.json",
                                    "contentText", "{\"patch_sha256\":\"deadbeef\",\"exit_code\":0}",
                                    "verified", true,
                                    "baseCommit", "abc1234"
                            ))))
                    .andExpect(status().isBadRequest());

            // Valid verification report bound to exact expectedSha promotes BOTH report & PATCH to verified=true!
            mockMvc.perform(post("/internal/tasks/{id}/artifacts", immTaskId)
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochB))
                            .header("X-Craft-Worker-Id", "worker-B")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(Map.of(
                                    "artifactType", "VERIFICATION_REPORT",
                                    "filename", "verification.json",
                                    "contentText", "{\"patch_sha256\":\"" + expectedSha + "\",\"exit_code\":0}",
                                    "verified", true,
                                    "baseCommit", "abc1234",
                                    "targetPatchSha256", expectedSha
                            ))))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.verified").value(true));

            // Replacing PATCH with a different diff automatically invalidates the old VERIFICATION_REPORT!
            String patchTextV2 = "diff --git a/a.py b/a.py\n--- a/a.py\n+++ b/a.py\n@@ -1 +1 @@\n-x = 1\n+x = 3\n";
            MvcResult artResV2 = mockMvc.perform(post("/internal/tasks/{id}/artifacts", immTaskId)
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochB))
                            .header("X-Craft-Worker-Id", "worker-B")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(Map.of(
                                    "artifactType", "PATCH",
                                    "filename", "changes.patch",
                                    "contentText", patchTextV2,
                                    "baseCommit", "abc1234"
                            ))))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.verified").value(false))
                    .andReturn();
            String expectedShaV2 = objectMapper.readTree(artResV2.getResponse().getContentAsString()).get("sha256Checksum").asText();
            assertThat(expectedShaV2).isNotEqualTo(expectedSha);

            // Confirm old VERIFICATION_REPORT is now verified=false
            mockMvc.perform(get("/api/tasks/{id}/artifacts", immTaskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[?(@.artifactType=='VERIFICATION_REPORT')].verified").value(org.hamcrest.Matchers.contains(false)))
                    .andExpect(jsonPath("$[?(@.artifactType=='PATCH')].verified").value(org.hamcrest.Matchers.contains(false)));

            // Re-verify patchTextV2 cleanly so final deliverable is verified
            mockMvc.perform(post("/internal/tasks/{id}/artifacts", immTaskId)
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochB))
                            .header("X-Craft-Worker-Id", "worker-B")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(Map.of(
                                    "artifactType", "VERIFICATION_REPORT",
                                    "filename", "verification.json",
                                    "contentText", "{\"patch_sha256\":\"" + expectedShaV2 + "\",\"exit_code\":0}",
                                    "verified", true,
                                    "baseCommit", "abc1234",
                                    "targetPatchSha256", expectedShaV2
                            ))))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.verified").value(true));

            // Finish task using Worker B's valid seq_id = lastSeqAfterTakeover + 1 = 2 so sandbox container is recycled
            mockMvc.perform(post("/internal/events")
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochB))
                            .header("X-Craft-Worker-Id", "worker-B")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "schema_version": "1.0",
                                      "task_id": "%s",
                                      "seq_id": %d,
                                      "timestamp": "2027-01-02T12:01:00Z",
                                      "event_type": "TASK_FINISHED",
                                      "step_count": 2,
                                      "execution_epoch": %d,
                                      "worker_id": "worker-B",
                                      "payload": {"exit_status": "Submitted"}
                                    }
                                    """.formatted(immTaskId, lastSeqAfterTakeover + 1, epochB)))
                    .andExpect(status().isAccepted());

            // Cross-tenant download denied (403)
            mockMvc.perform(get("/api/tasks/{id}/artifacts/PATCH/download", immTaskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + otherToken))
                    .andExpect(status().isForbidden());

            // Owning tenant downloads verified patch with matching SHA-256 AFTER sandbox recycle!
            MvcResult dl = mockMvc.perform(get("/api/tasks/{id}/artifacts/PATCH/download", immTaskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken))
                    .andExpect(status().isOk())
                    .andReturn();
            assertThat(dl.getResponse().getHeader("X-Craft-Artifact-Sha256")).isEqualTo(expectedShaV2);
            assertThat(dl.getResponse().getContentAsString()).isEqualTo(patchTextV2);

            // V16 check: Task ended with VERIFIED repairVerdict & non-blank verdictReason, and containerId cleared!
            AgentTaskEntity completedTask = orchestrationService.getTask(immTaskId);
            assertThat(completedTask.getRepairVerdict()).isEqualTo(com.patchcraft.runtime.common.contract.RepairVerdict.VERIFIED);
            assertThat(completedTask.getVerdictReason()).isNotBlank();
            assertThat(completedTask.getContainerId()).isNull();

            // F18: Idempotent duplicate upload of exact same verified patch preserves verified=true!
            mockMvc.perform(post("/internal/tasks/{id}/artifacts", immTaskId)
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochB))
                            .header("X-Craft-Worker-Id", "worker-B")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(Map.of(
                                    "artifactType", "PATCH",
                                    "filename", "changes.patch",
                                    "contentText", patchTextV2,
                                    "baseCommit", "abc1234"
                            ))))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.verified").value(true));

            // §3.1 strict ownership: forged FUTURE epoch (epochB + 5) & missing workerId rejected with 409!
            mockMvc.perform(post("/internal/tasks/{id}/heartbeat", immTaskId)
                            .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                            .header("X-Craft-Execution-Epoch", String.valueOf(epochB + 5))
                            .header("X-Craft-Worker-Id", "worker-B"))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.error").value("STALE_EXECUTION_EPOCH"));

            // P0-1 + V16: STRICT_TESTS task without verification report MUST finish with repairVerdict=VERIFICATION_FAILED!
            MvcResult strictRes = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-v15-owner",
                                      "problemStatement": "Strict test policy task",
                                      "baseCommit": "deadbeef1234",
                                      "verificationMode": "STRICT_TESTS",
                                      "verifyCommand": "pytest -q tests/test_core.py"
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.baseCommit").value("deadbeef1234"))
                    .andExpect(jsonPath("$.verificationMode").value("STRICT_TESTS"))
                    .andReturn();
            String strictId = objectMapper.readTree(strictRes.getResponse().getContentAsString()).get("taskId").asText();
            try {
                // Finish without uploading verification report -> lifecycle COMPLETED, business verdict VERIFICATION_FAILED!
                mockMvc.perform(post("/internal/tasks/{id}/artifacts", strictId)
                                .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(objectMapper.writeValueAsString(Map.of(
                                        "artifactType", "PATCH",
                                        "contentText", patchTextV2,
                                        "baseCommit", "deadbeef1234"
                                ))))
                        .andExpect(status().isCreated())
                        .andExpect(jsonPath("$.verified").value(false));
                mockMvc.perform(post("/internal/events")
                                .header("X-Craft-Internal-Token", "craft-internal-dev-token")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("""
                                        {
                                          "schema_version": "1.0",
                                          "task_id": "%s",
                                          "seq_id": 1,
                                          "timestamp": "2027-01-02T12:05:00Z",
                                          "event_type": "TASK_FINISHED",
                                          "step_count": 1,
                                          "payload": {"exit_status": "Submitted"}
                                        }
                                        """.formatted(strictId)))
                        .andExpect(status().isAccepted());
                AgentTaskEntity strictAfter = orchestrationService.getTask(strictId);
                assertThat(strictAfter.getRepairVerdict())
                        .isEqualTo(com.patchcraft.runtime.common.contract.RepairVerdict.VERIFICATION_FAILED);
                assertThat(strictAfter.getVerdictReason()).contains("STRICT_TESTS");
            } finally {
                orchestrationService.cancelTask(strictId);
            }

            // F19: Transaction rollback during terminal/cancel transition MUST NOT release or wipe sandbox!
            AgentTaskEntity f19Task = orchestrationService.submitTask(
                    "tenant-v15-owner",
                    "https://github.com/example/f19",
                    "Verify post-commit sandbox release safety",
                    30000L, null, null, null, null, null
            );
            String f19Id = f19Task.getTaskId();
            String f19Container = f19Task.getContainerId();
            int activeBeforeRollback = sandboxPool.metrics().activeLeaseCount();
            assertThat(f19Container).isNotBlank();
            try {
                org.springframework.transaction.support.TransactionTemplate txTmp =
                        new org.springframework.transaction.support.TransactionTemplate(txManager);
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> txTmp.executeWithoutResult(st -> {
                    orchestrationService.cancelTask(f19Id);
                    throw new RuntimeException("Simulated DB commit failure after cancelTask");
                })).hasMessageContaining("Simulated DB commit failure");

                // After rollback: sandbox MUST still be leased & task still RUNNING with container intact!
                assertThat(sandboxPool.metrics().activeLeaseCount()).isEqualTo(activeBeforeRollback);
                AgentTaskEntity afterRollback = orchestrationService.getTask(f19Id);
                assertThat(afterRollback.getStatus()).isEqualTo(TaskStatus.RUNNING);
                assertThat(afterRollback.getContainerId()).isEqualTo(f19Container);
            } finally {
                orchestrationService.cancelTask(f19Id);
            }
            assertThat(sandboxPool.metrics().activeLeaseCount()).isLessThan(activeBeforeRollback);

            // 4. P1 #4.1: Deterministic schedule slot idempotency prevents duplicate task on crash/replay
            MvcResult sRes = mockMvc.perform(post("/api/schedules")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-v15-owner",
                                      "name": "idempotent-slot-check",
                                      "intervalSeconds": 300,
                                      "problemStatement": "Nightly audit"
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            schedId = objectMapper.readTree(sRes.getResponse().getContentAsString()).get("scheduleId").asText();
            Instant slot = Instant.parse("2027-01-03T00:00:00Z");
            var run1 = taskScheduleService.triggerScheduleSlot(schedId, slot);
            var run2 = taskScheduleService.triggerScheduleSlot(schedId, slot);
            assertThat(run2.taskId()).isEqualTo(run1.taskId());
            orchestrationService.cancelTask(run1.taskId());
        } finally {
            for (String cid : leasedFillers) {
                sandboxPool.release(cid, true);
            }
            if (immTaskId != null) orchestrationService.cancelTask(immTaskId);
            if (queuedTaskId != null) orchestrationService.cancelTask(queuedTaskId);
            if (revokedTaskId != null) orchestrationService.cancelTask(revokedTaskId);
            if (schedId != null) {
                try { taskScheduleService.deleteSchedule(schedId); } catch (Exception ignored) {}
            }
            try { tenantPolicyService.deletePolicy("tenant-v15-revoked"); } catch (Exception ignored) {}
        }
    }
}
