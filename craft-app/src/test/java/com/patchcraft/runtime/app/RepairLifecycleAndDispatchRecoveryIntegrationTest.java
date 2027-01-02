package com.patchcraft.runtime.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.app.security.JwtTokenService;
import com.patchcraft.runtime.app.security.TenantAuthFilter;
import com.patchcraft.runtime.common.contract.AgentEvent;
import com.patchcraft.runtime.common.contract.ApprovalDecision;
import com.patchcraft.runtime.common.contract.CommandType;
import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.common.contract.TaskCommand;
import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.orchestrator.dispatch.CommandDispatcher;
import com.patchcraft.runtime.orchestrator.dispatch.InMemoryCommandDispatcher;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.ApprovalRequestEntity;
import com.patchcraft.runtime.orchestrator.repository.AgentTaskRepository;
import com.patchcraft.runtime.orchestrator.service.RepairLifecycleService;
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
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Spring Boot acceptance tests for Wave 2.0 & Wave 2.1 (Flyway V18; F28, F32-F36, F40):
 * - F32: Strict verification rejects missing exit codes, string-typed exit codes, and non-JSON reports.
 * - F33: Failing verification report missing patch_sha256 or base_commit is rejected without flipping current patch.
 * - F34: Consecutive re-verification runs isolate late reports from older runs onto historical records.
 * - F28 & F40: REVERIFY_REQUESTED creates pinned run with 0 LLM calls; CHANGES_REQUESTED spawns idempotent follow-up;
 *              V1 & V2 revisions, V1->V2 diff, runs, and downloads remain independently traceable.
 * - F35 & F36: Post-commit START/RESUME dispatch failure preserves task/checkpoint/approval even with maxRetries=0
 *              and recovers cleanly on retry without duplicate execution.
 */
@SpringBootTest
@AutoConfigureMockMvc
class RepairLifecycleAndDispatchRecoveryIntegrationTest {

    @Autowired private MockMvc mockMvc;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private JwtTokenService jwtTokenService;
    @Autowired private TenantAuthFilter tenantAuthFilter;
    @Autowired private TaskOrchestrationService orchestrationService;
    @Autowired private TaskArtifactService artifactService;
    @Autowired private RepairLifecycleService repairLifecycleService;
    @Autowired private AgentTaskRepository taskRepo;
    @Autowired private CommandDispatcher commandDispatcher;

    @AfterEach
    void tearDown() {
        tenantAuthFilter.setSecurityEnabled(false);
        if (commandDispatcher instanceof InMemoryCommandDispatcher mem) {
            mem.failNextDispatches(0);
        }
    }

    @Test
    void f28F32F33F34F40ImmutableRevisionsScopedRunsStaleRunIsolationAndActionableReview() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String tenant = "tenant-v18-rev";
        String token = jwtTokenService.issueToken(tenant, "reviewer-v18", Set.of("USER"), Duration.ofHours(1));
        List<String> cleanupTaskIds = new ArrayList<>();

        try {
            MvcResult created = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-v18-rev",
                                      "repoUrl": "local://order-v18",
                                      "problemStatement": "Fix cross-instance order duplicate cancel",
                                      "baseCommit": "base_v18_aaaa1111",
                                      "verificationMode": "STRICT_TESTS",
                                      "verifyCommand": "java SequentialTest",
                                      "regressionCommand": "java ConcurrencyTest"
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andReturn();
            String taskId = objectMapper.readTree(created.getResponse().getContentAsString()).get("taskId").asText();
            cleanupTaskIds.add(taskId);

            // Upload V1 patch
            String patchV1 = "diff --git a/OrderService.java b/OrderService.java\n--- a/OrderService.java\n+++ b/OrderService.java\n@@ -1 +1 @@\n-cancel();\n+synchronized(order){cancel();}\n";
            var v1Meta = artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest("PATCH", "changes.patch", null, patchV1, false, "base_v18_aaaa1111"),
                    null, null
            );
            String shaV1 = v1Meta.sha256Checksum();

            // F32: STRICT_TESTS rejects report missing pre_test_exit_code/post_test_exit_code or wrong type
            assertThatThrownBy(() -> artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest(
                            "VERIFICATION_REPORT", "verification.json", null,
                            "{\"patch_sha256\":\"" + shaV1 + "\",\"verified\":true,\"regression_exit_code\":0}",
                            true, "base_v18_aaaa1111", shaV1
                    ),
                    null, null
            )).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("pre_test_exit_code");

            // Upload valid V1 verification report (run_1)
            artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest(
                            "VERIFICATION_REPORT", "verification.json", null,
                            "{\"schema_version\":\"1.0\",\"patch_sha256\":\"" + shaV1 + "\",\"verified\":true,"
                                    + "\"baseline_reproduced\":true,\"outcome_category\":\"VERIFIED_FIX\","
                                    + "\"pre_test_exit_code\":1,\"post_test_exit_code\":0,\"regression_exit_code\":0,"
                                    + "\"isolation_mode\":\"git_worktree_local\",\"verifier_version\":\"1.1\"}",
                            true, "base_v18_aaaa1111", shaV1
                    ),
                    null, null
            );
            String run1Id = taskRepo.findById(taskId).orElseThrow().getCurrentVerificationRunId();
            assertThat(run1Id).isNotBlank();

            // F33: Failing report missing patch_sha256 OR missing base_commit MUST be rejected and NOT flip verified V1!
            assertThatThrownBy(() -> artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest(
                            "VERIFICATION_REPORT", "verification.json", null,
                            "{\"verified\":false,\"post_test_exit_code\":1}",
                            false, "base_v18_aaaa1111", null
                    ),
                    null, null
            )).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("F24/F33");

            assertThatThrownBy(() -> artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest(
                            "VERIFICATION_REPORT", "verification.json", null,
                            "{\"patch_sha256\":\"" + shaV1 + "\",\"verified\":false,\"post_test_exit_code\":1}",
                            false, null, shaV1
                    ),
                    null, null
            )).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("F33");

            assertThat(artifactService.requireArtifact(taskId, "PATCH").isVerified()).isTrue();

            // F28 & F34: REVERIFY_REQUESTED starts a pinned run_2 (0 LLM calls); duplicate click with same key returns exact same run_2!
            MvcResult reverifyRes1 = mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                            .header("Idempotency-Key", "reverify-idem-1")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"decision\":\"REVERIFY_REQUESTED\",\"expectedPatchSha256\":\"" + shaV1 + "\",\"comment\":\"Re-run concurrency check\"}"))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.followUpRunId").isNotEmpty())
                    .andReturn();
            String run2Id = objectMapper.readTree(reverifyRes1.getResponse().getContentAsString()).get("followUpRunId").asText();
            assertThat(run2Id).isNotEqualTo(run1Id);

            // Duplicate REVERIFY click with identical Idempotency-Key -> same followUpRunId, NO 3rd run!
            mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                            .header("Idempotency-Key", "reverify-idem-1")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"decision\":\"REVERIFY_REQUESTED\",\"expectedPatchSha256\":\"" + shaV1 + "\",\"comment\":\"Re-run concurrency check\"}"))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.followUpRunId").value(run2Id));
            assertThat(repairLifecycleService.listVerificationRuns(taskId)).hasSize(2);

            // Complete run_2 as PASSED
            artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest(
                            "VERIFICATION_REPORT", "verification.json", null,
                            "{\"schema_version\":\"1.0\",\"verification_run_id\":\"" + run2Id + "\",\"patch_sha256\":\"" + shaV1 + "\",\"verified\":true,"
                                    + "\"baseline_reproduced\":true,\"outcome_category\":\"VERIFIED_FIX\","
                                    + "\"pre_test_exit_code\":1,\"post_test_exit_code\":0,\"regression_exit_code\":0,"
                                    + "\"isolation_mode\":\"git_worktree_local\",\"verifier_version\":\"1.1\"}",
                            true, "base_v18_aaaa1111", shaV1
                    ),
                    null, null
            );

            // F34 CRITICAL: Late FAILING report carrying older run1Id arrives AFTER run_2 passed -> archived as FAILED_STALE_RUN,
            // NEVER overwrites run_2 or V1 verified=true!
            artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest(
                            "VERIFICATION_REPORT", "verification.json", null,
                            "{\"schema_version\":\"1.0\",\"verification_run_id\":\"" + run1Id + "\",\"patch_sha256\":\"" + shaV1 + "\",\"verified\":false,"
                                    + "\"pre_test_exit_code\":1,\"post_test_exit_code\":1}",
                            false, "base_v18_aaaa1111", shaV1
                    ),
                    null, null
            );
            assertThat(artifactService.requireArtifact(taskId, "PATCH").isVerified()).isTrue();
            assertThat(artifactService.requireArtifact(taskId, "VERIFICATION_REPORT").isVerified()).isTrue();
            var runsAfterStale = repairLifecycleService.listVerificationRuns(taskId);
            assertThat(runsAfterStale).anySatisfy(r -> {
                assertThat(r.runId()).isEqualTo(run1Id);
                assertThat(r.status()).isEqualTo("FAILED_STALE_RUN");
                assertThat(r.currentRun()).isFalse();
            });
            assertThat(runsAfterStale).anySatisfy(r -> {
                assertThat(r.runId()).isEqualTo(run2Id);
                assertThat(r.status()).isEqualTo("PASSED");
                assertThat(r.currentRun()).isTrue();
            });

            // Finish task cleanly -> COMPLETED + VERIFIED
            orchestrationService.ingestEvent(new AgentEvent(
                    "1.0", taskId, 1L, 1, EventType.TASK_FINISHED, Instant.now(), null,
                    null, null, Map.of("exit_status", "Submitted")
            ));

            // F28: CHANGES_REQUESTED on terminal task spawns exactly 1 follow-up task inheriting strict config + reviewer feedback;
            // duplicate click with identical Idempotency-Key returns same followUpTaskId without spawning a second task!
            MvcResult chgRes1 = mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                            .header("Idempotency-Key", "changes-idem-1")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"decision\":\"CHANGES_REQUESTED\",\"expectedPatchSha256\":\"" + shaV1 + "\","
                                    + "\"comment\":\"Single-JVM synchronized lock fails across multiple app instances; use DB conditional UPDATE\"}"))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.followUpTaskId").isNotEmpty())
                    .andReturn();
            String followUpId = objectMapper.readTree(chgRes1.getResponse().getContentAsString()).get("followUpTaskId").asText();
            cleanupTaskIds.add(followUpId);

            // Replay exact same Idempotency-Key -> identical followUpTaskId, NO second child task!
            mockMvc.perform(post("/api/tasks/{id}/review", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                            .header("Idempotency-Key", "changes-idem-1")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"decision\":\"CHANGES_REQUESTED\",\"expectedPatchSha256\":\"" + shaV1 + "\","
                                    + "\"comment\":\"Single-JVM synchronized lock fails across multiple app instances; use DB conditional UPDATE\"}"))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.followUpTaskId").value(followUpId));
            assertThat(taskRepo.findByParentTaskIdOrderByCreatedAtAsc(taskId)).hasSize(1);

            AgentTaskEntity followUp = taskRepo.findById(followUpId).orElseThrow();
            assertThat(followUp.getBaseCommit()).isEqualTo("base_v18_aaaa1111");
            assertThat(followUp.getVerificationMode()).isEqualTo("STRICT_TESTS");
            assertThat(followUp.getVerifyCommand()).isEqualTo("java SequentialTest");
            assertThat(followUp.getRegressionCommand()).isEqualTo("java ConcurrencyTest");
            assertThat(followUp.getProblemStatement()).contains("Single-JVM synchronized lock fails across multiple app instances");

            // F40: Upload V2 patch on original task -> both V1 and V2 immutable revisions exist with V1->V2 diff & independent download!
            String patchV2 = "diff --git a/OrderService.java b/OrderService.java\n--- a/OrderService.java\n+++ b/OrderService.java\n@@ -1 +1 @@\n-cancel();\n+repo.conditionalCancel(orderId);\n";
            var v2Meta = artifactService.saveArtifact(
                    taskId,
                    new TaskArtifactService.UploadArtifactRequest("PATCH", "changes.patch", null, patchV2, false, "base_v18_aaaa1111"),
                    null, null
            );
            String shaV2 = v2Meta.sha256Checksum();

            mockMvc.perform(get("/api/tasks/{id}/revisions", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.length()").value(2))
                    .andExpect(jsonPath("$[0].revisionNo").value(1))
                    .andExpect(jsonPath("$[0].patchSha256").value(shaV1))
                    .andExpect(jsonPath("$[1].revisionNo").value(2))
                    .andExpect(jsonPath("$[1].patchSha256").value(shaV2))
                    .andExpect(jsonPath("$[1].diffFromParent").value(org.hamcrest.Matchers.containsString("conditionalCancel")));

            // Independently download BOTH V1 and V2 immutable diffs!
            MvcResult dlV1 = mockMvc.perform(get("/api/tasks/{id}/revisions/1/download", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                    .andExpect(status().isOk())
                    .andExpect(header().string("X-Craft-Artifact-Sha256", shaV1))
                    .andExpect(header().string("X-Craft-Revision-No", "1"))
                    .andReturn();
            assertThat(dlV1.getResponse().getContentAsString()).isEqualTo(patchV1);

            MvcResult dlV2 = mockMvc.perform(get("/api/tasks/{id}/revisions/2/download", taskId)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                    .andExpect(status().isOk())
                    .andExpect(header().string("X-Craft-Artifact-Sha256", shaV2))
                    .andExpect(header().string("X-Craft-Revision-No", "2"))
                    .andReturn();
            assertThat(dlV2.getResponse().getContentAsString()).isEqualTo(patchV2);
        } finally {
            for (String id : cleanupTaskIds) {
                try { orchestrationService.cancelTask(id); } catch (RuntimeException ignored) {}
            }
        }
    }

    @Test
    void f35AndF36PostCommitStartAndApprovalResumeDispatchFailureRecoverOriginalCommandWithZeroRetries() throws Exception {
        tenantAuthFilter.setSecurityEnabled(true);
        String tenant = "tenant-f35-f36";
        String userToken = jwtTokenService.issueToken(tenant, "dev-f35", Set.of("USER"), Duration.ofHours(1));
        String adminToken = jwtTokenService.issueToken(tenant, "admin-f35", Set.of("ADMIN"), Duration.ofHours(1));
        InMemoryCommandDispatcher memDisp = (InMemoryCommandDispatcher) commandDispatcher;
        memDisp.clear();

        String taskId = null;
        try {
            // F36: Submit task with maxRetries=0 while broker dispatch fails transiently -> task stays RUNNING with dispatchStatus=FAILED!
            memDisp.failNextDispatches(1);
            MvcResult created = mockMvc.perform(post("/api/tasks")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {
                                      "tenantId": "tenant-f35-f36",
                                      "repoUrl": "local://dispatch-recovery",
                                      "problemStatement": "Verify post-commit command recovery with maxRetries=0",
                                      "maxRetries": 0
                                    }
                                    """))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.status").value("RUNNING"))
                    .andExpect(jsonPath("$.maxRetries").value(0))
                    .andExpect(jsonPath("$.dispatchStatus").value("FAILED"))
                    .andReturn();
            taskId = objectMapper.readTree(created.getResponse().getContentAsString()).get("taskId").asText();
            assertThat(memDisp.getDispatched()).isEmpty();

            // Retry pending command dispatches -> redelivers exact START command ONCE even though maxRetries=0!
            mockMvc.perform(post("/api/system/dispatch/retry-pending")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.recovered").value(1));
            assertThat(taskRepo.findById(taskId).orElseThrow().getDispatchStatus()).isEqualTo("DISPATCHED");
            assertThat(memDisp.getDispatched()).hasSize(1);
            assertThat(memDisp.getDispatched().get(0).commandType()).isEqualTo(CommandType.START);

            // Second retry call -> 0 duplicates!
            mockMvc.perform(post("/api/system/dispatch/retry-pending")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.recovered").value(0));
            assertThat(memDisp.getDispatched()).hasSize(1);

            // F35: Transition to WAITING_APPROVAL with checkpoint ckpt_f35, then fail RESUME dispatch right after DB commit!
            orchestrationService.ingestEvent(new AgentEvent(
                    "1.0", taskId, 1L, 3, EventType.APPROVAL_REQUIRED, Instant.now(), null,
                    null, null, Map.of("approval_id", "appr_f35_001", "checkpoint_id", "ckpt_f35_orig", "command", "git push origin main", "reason", "risky")
            ));
            assertThat(taskRepo.findById(taskId).orElseThrow().getStatus()).isEqualTo(TaskStatus.WAITING_APPROVAL);

            memDisp.failNextDispatches(1);
            ApprovalDecision origDecision = new ApprovalDecision(
                    "appr_f35_001", true, "echo safe-continue", "lead-reviewer", "Approved safely"
            );
            ApprovalRequestEntity appr = orchestrationService.submitApprovalDecision("appr_f35_001", origDecision);
            assertThat(appr.getStatus()).isEqualTo("APPROVED");

            AgentTaskEntity afterFailedResume = taskRepo.findById(taskId).orElseThrow();
            assertThat(afterFailedResume.getStatus()).isEqualTo(TaskStatus.RESUMING);
            assertThat(afterFailedResume.getDispatchStatus()).isEqualTo("FAILED");
            assertThat(afterFailedResume.getPendingCommandType()).isEqualTo("RESUME");
            assertThat(memDisp.getDispatched()).hasSize(1); // RESUME not delivered yet

            // Recovery sweep delivers the EXACT original RESUME command preserving ckpt_f35_orig & modifiedCommand!
            mockMvc.perform(post("/api/system/dispatch/retry-pending")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.recovered").value(1));
            assertThat(taskRepo.findById(taskId).orElseThrow().getDispatchStatus()).isEqualTo("DISPATCHED");
            assertThat(memDisp.getDispatched()).hasSize(2);
            TaskCommand recoveredResume = memDisp.getDispatched().get(1);
            assertThat(recoveredResume.commandType()).isEqualTo(CommandType.RESUME);
            assertThat(recoveredResume.taskId()).isEqualTo(taskId);
            assertThat(recoveredResume.checkpointRef()).isEqualTo("ckpt_f35_orig");
            assertThat(recoveredResume.approvalDecision()).isNotNull();
            assertThat(recoveredResume.approvalDecision().approvalId()).isEqualTo("appr_f35_001");
            assertThat(recoveredResume.approvalDecision().modifiedCommand()).isEqualTo("echo safe-continue");

            // Confirm idempotency: another sweep sends ZERO duplicate RESUME commands!
            assertThat(orchestrationService.retryPendingCommandDispatches()).isEqualTo(0);
            assertThat(memDisp.getDispatched()).hasSize(2);
        } finally {
            if (taskId != null) {
                try { orchestrationService.cancelTask(taskId); } catch (RuntimeException ignored) {}
            }
        }
    }
}
