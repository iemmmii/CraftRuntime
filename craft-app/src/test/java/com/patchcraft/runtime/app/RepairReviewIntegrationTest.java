package com.patchcraft.runtime.app;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.app.security.JwtTokenService;
import com.patchcraft.runtime.app.security.TenantAuthFilter;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.service.RepairReviewService;
import com.patchcraft.runtime.orchestrator.service.TaskArtifactService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Integration tests for PROJECT_REVIEW §3.2 Repair Result Details & Human Review Workflow (Flyway V17):
 * - Unified result details DTO (changed files, churn, pre/post test evidence, uncovered risks)
 * - Cross-tenant IDOR protection (403)
 * - STRICT_TESTS unverified acceptance guard (409 UNVERIFIED_PATCH_BLOCKED)
 * - Stale-page / patch-changed SHA-256 version mismatch (409 PATCH_VERSION_MISMATCH) + review reset
 * - Request idempotency via Idempotency-Key
 * - Concurrent dual reviewers racing on the same patch -> exactly 1 succeeds, 1 receives 409 Conflict
 */
@SpringBootTest
@AutoConfigureMockMvc
class RepairReviewIntegrationTest {

    @Autowired private MockMvc mockMvc;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private JwtTokenService jwtTokenService;
    @Autowired private TenantAuthFilter tenantAuthFilter;
    @Autowired private TaskOrchestrationService orchestrationService;
    @Autowired private TaskArtifactService artifactService;
    @Autowired private RepairReviewService repairReviewService;

    @AfterEach
    void tearDown() {
        tenantAuthFilter.setSecurityEnabled(false);
    }

    @Test
    void fullRepairResultDetailsReviewLifecycleIdempotencyStaleVersionAndTenantIsolation() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String ownerToken = jwtTokenService.issueToken("tenant-rev-a", "alice", Set.of("USER"), Duration.ofMinutes(10));
        String otherToken = jwtTokenService.issueToken("tenant-rev-b", "eve", Set.of("USER"), Duration.ofMinutes(10));

        String taskId = null;
        try {
            MvcResult created = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-rev-a",
                                      "repoUrl": "https://github.com/example/order-service",
                                      "problemStatement": "Prevent duplicate order cancel double restock",
                                      "baseCommit": "base11112222",
                                      "verificationMode": "STRICT_TESTS",
                                      "verifyCommand": "java OrderCancelTest"
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            taskId = objectMapper.readTree(created.getResponse().getContentAsString()).get("taskId").asText();

            String patchV1 = """
                    diff --git a/src/OrderService.java b/src/OrderService.java
                    --- a/src/OrderService.java
                    +++ b/src/OrderService.java
                    @@ -10,2 +10,3 @@
                     public boolean cancel(String id) {
                    +    if (order.isCancelled()) return false;
                         restock(order);
                    """;
            var p1Meta = artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest("PATCH", "changes.patch", null, patchV1, false, "base11112222"),
                    null, null
            );
            String shaV1 = p1Meta.sha256Checksum();

            // 1. Cross-tenant IDOR on GET /result and POST /review -> 403 Forbidden
            mockMvc.perform(get("/api/tasks/{id}/result", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + otherToken))
                    .andExpect(status().isForbidden());
            mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + otherToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"decision": "ACCEPTED", "expectedPatchSha256": "%s"}
                                    """.formatted(shaV1)))
                    .andExpect(status().isForbidden());

            // 2. GET /result surfaces changedFiles, diff stats, and honest uncovered risks before verification
            mockMvc.perform(get("/api/tasks/{id}/result", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.taskId").value(taskId))
                    .andExpect(jsonPath("$.baseCommit").value("base11112222"))
                    .andExpect(jsonPath("$.patch.available").value(true))
                    .andExpect(jsonPath("$.patch.sha256Checksum").value(shaV1))
                    .andExpect(jsonPath("$.patch.changedFiles[0]").value("src/OrderService.java"))
                    .andExpect(jsonPath("$.patch.linesAdded").value(1))
                    .andExpect(jsonPath("$.verification.available").value(false))
                    .andExpect(jsonPath("$.uncoveredRisks.length()").value(org.hamcrest.Matchers.greaterThanOrEqualTo(2)))
                    .andExpect(jsonPath("$.reviewStatus").value("PENDING_REVIEW"));

            // 3. Cannot ACCEPT an unverified STRICT_TESTS patch without explicit override -> 409 UNVERIFIED_PATCH_BLOCKED
            mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"decision": "ACCEPTED", "expectedPatchSha256": "%s"}
                                    """.formatted(shaV1)))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.error").value("UNVERIFIED_PATCH_BLOCKED"));

            // 4. Reviewer requests CHANGES_REQUESTED without comment -> 400; with comment -> 201 (and idempotent on retry!)
            mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"decision": "CHANGES_REQUESTED", "expectedPatchSha256": "%s"}
                                    """.formatted(shaV1)))
                    .andExpect(status().isBadRequest());

            MvcResult rev1 = mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .header("Idempotency-Key", "rev-idem-001")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"decision": "CHANGES_REQUESTED", "expectedPatchSha256": "%s", "comment": "Must handle 16-thread concurrent cancel atomically"}
                                    """.formatted(shaV1)))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.decision").value("CHANGES_REQUESTED"))
                    .andReturn();
            String rev1Id = objectMapper.readTree(rev1.getResponse().getContentAsString()).get("reviewId").asText();

            // Duplicate submission with same Idempotency-Key returns identical reviewId!
            mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .header("Idempotency-Key", "rev-idem-001")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"decision": "CHANGES_REQUESTED", "expectedPatchSha256": "%s", "comment": "Must handle 16-thread concurrent cancel atomically"}
                                    """.formatted(shaV1)))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.reviewId").value(rev1Id));

            // 5. Patch updated to V2 (atomic CAS fix) -> resets reviewStatus to PENDING_REVIEW, and stale page submitting shaV1 gets 409!
            String patchV2 = """
                    diff --git a/src/OrderService.java b/src/OrderService.java
                    --- a/src/OrderService.java
                    +++ b/src/OrderService.java
                    @@ -10,2 +10,3 @@
                     public boolean cancel(String id) {
                    +    if (!order.compareAndSetCancelled()) return false;
                         restock(order);
                    """;
            var p2Meta = artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest("PATCH", "changes.patch", null, patchV2, false, "base11112222"),
                    null, null
            );
            String shaV2 = p2Meta.sha256Checksum();
            assertThat(orchestrationService.getTask(taskId).getReviewStatus()).isEqualTo("PENDING_REVIEW");

            // Bind verified report to V2
            artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest(
                            "VERIFICATION_REPORT", "verification.json", null,
                            "{\"patch_sha256\":\"" + shaV2 + "\",\"verified\":true,\"pre_test_exit_code\":1,\"post_test_exit_code\":0,\"regression_command\":\"java ConcurrencyTest\",\"regression_exit_code\":0}",
                            true, "base11112222", shaV2
                    ),
                    null, null
            );

            // Stale browser tab trying to accept old shaV1 -> strictly blocked with 409 PATCH_VERSION_MISMATCH!
            mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"decision": "ACCEPTED", "expectedPatchSha256": "%s"}
                                    """.formatted(shaV1)))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.error").value("PATCH_VERSION_MISMATCH"))
                    .andExpect(jsonPath("$.current_patch_sha256").value(shaV2));

            // Reviewer refreshes & accepts verified V2 -> 201 ACCEPTED + clean /result view with 0 uncovered risks!
            mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"decision": "ACCEPTED", "expectedPatchSha256": "%s", "comment": "Verified CAS fix & 16-thread pass"}
                                    """.formatted(shaV2)))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.decision").value("ACCEPTED"));

            mockMvc.perform(get("/api/tasks/{id}/result", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.reviewStatus").value("ACCEPTED"))
                    .andExpect(jsonPath("$.staleReview").value(false))
                    .andExpect(jsonPath("$.verification.preTestExitCode").value(1))
                    .andExpect(jsonPath("$.verification.postTestExitCode").value(0))
                    .andExpect(jsonPath("$.verification.regressionExitCode").value(0))
                    .andExpect(jsonPath("$.uncoveredRisks.length()").value(0))
                    .andExpect(jsonPath("$.reviewHistory.length()").value(2));
        } finally {
            if (taskId != null) orchestrationService.cancelTask(taskId);
        }
    }

    @Test
    void concurrentDualReviewersRacingToAcceptSamePatchAllowsExactlyOneWinner() throws Exception {
        AgentTaskEntity task = orchestrationService.submitTask(
                "tenant-rev-race", "https://github.com/example/race",
                "Race review test", 30000L, null, null, null, null, null,
                5, List.of("review-race"), false, 0, 600,
                "base9999", "OPTIONAL", null, null
        );
        String taskId = task.getTaskId();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            var pMeta = artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest("PATCH", "changes.patch", null, "diff --git a/x b/x\n+ok\n", false, "base9999"),
                    null, null
            );
            String sha = pMeta.sha256Checksum();

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<String>> futures = new ArrayList<>();
            for (String reviewer : List.of("reviewer-1", "reviewer-2")) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    go.await();
                    try {
                        repairReviewService.submitReviewDecision(
                                taskId,
                                new RepairReviewService.SubmitReviewCommand("ACCEPTED", sha, "LGTM by " + reviewer, false),
                                reviewer,
                                null
                        );
                        return "WIN";
                    } catch (Exception ex) {
                        return "CONFLICT:" + ex.getClass().getSimpleName();
                    }
                }));
            }
            ready.await();
            go.countDown();

            List<String> outcomes = new ArrayList<>();
            for (Future<String> f : futures) {
                outcomes.add(f.get());
            }
            long wins = outcomes.stream().filter("WIN"::equals).count();
            long conflicts = outcomes.stream().filter(s -> s.startsWith("CONFLICT:")).count();
            assertThat(wins).as("Exactly 1 reviewer wins concurrent accept race; outcomes=%s", outcomes).isEqualTo(1L);
            assertThat(conflicts).isEqualTo(1L);
        } finally {
            pool.shutdownNow();
            orchestrationService.cancelTask(taskId);
        }
    }
}
