package com.patchcraft.runtime.orchestrator.domain;

import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.common.contract.RepairVerdict;
import com.patchcraft.runtime.common.contract.VerificationConfig;
import com.patchcraft.runtime.orchestrator.entity.TaskArtifactEntity;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class RepairVerdictEvaluatorTest {

    private static TaskArtifactEntity artifact(String type, String content, boolean verified) {
        TaskArtifactEntity e = new TaskArtifactEntity();
        e.setArtifactType(type);
        e.setContentText(content);
        e.setSha256Checksum("abcdef1234567890");
        e.setVerified(verified);
        return e;
    }

    @Test
    void verifiedPatchWithBoundReportYieldsVerified() {
        String validStrictJson = "{\"schema_version\":\"1.0\",\"patch_sha256\":\"abcdef1234567890\",\"verified\":true,"
                + "\"baseline_reproduced\":true,\"outcome_category\":\"VERIFIED_FIX\","
                + "\"pre_test_exit_code\":1,\"post_test_exit_code\":0,\"isolation_mode\":\"git_worktree_local\",\"verifier_version\":\"1.1\"}";
        var res = RepairVerdictEvaluator.evaluate(
                VerificationConfig.MODE_STRICT_TESTS,
                Optional.of(artifact("PATCH", "diff --git a/x b/x\n+ok\n", true)),
                Optional.of(artifact("VERIFICATION_REPORT", validStrictJson, true)),
                EventType.TASK_FINISHED,
                Map.of("exit_status", "Submitted")
        );
        assertThat(res.verdict()).isEqualTo(RepairVerdict.VERIFIED);
    }

    @Test
    void strictModeRejectsMissingExitCodesWrongTypesOrNonJsonReportsF32() {
        // Missing pre_test_exit_code & post_test_exit_code under STRICT_TESTS -> VERIFICATION_FAILED (F32)
        var missingCodes = RepairVerdictEvaluator.evaluate(
                VerificationConfig.MODE_STRICT_TESTS,
                Optional.of(artifact("PATCH", "diff --git a/x b/x\n+ok\n", true)),
                Optional.of(artifact("VERIFICATION_REPORT", "{\"patch_sha256\":\"abcdef1234567890\",\"verified\":true}", true)),
                EventType.TASK_FINISHED,
                Map.of("exit_status", "Submitted")
        );
        assertThat(missingCodes.verdict()).isEqualTo(RepairVerdict.VERIFICATION_FAILED);
        assertThat(missingCodes.reason()).contains("pre_test_exit_code");

        // String-typed exit code ("0") under STRICT_TESTS -> VERIFICATION_FAILED (F32)
        var wrongType = RepairVerdictEvaluator.evaluate(
                VerificationConfig.MODE_STRICT_TESTS,
                Optional.of(artifact("PATCH", "diff --git a/x b/x\n+ok\n", true)),
                Optional.of(artifact("VERIFICATION_REPORT",
                        "{\"patch_sha256\":\"abcdef1234567890\",\"verified\":true,\"pre_test_exit_code\":1,\"post_test_exit_code\":\"0\"}", true)),
                EventType.TASK_FINISHED,
                Map.of("exit_status", "Submitted")
        );
        assertThat(wrongType.verdict()).isEqualTo(RepairVerdict.VERIFICATION_FAILED);
        assertThat(wrongType.reason()).contains("integer");

        // Non-JSON report under STRICT_TESTS -> VERIFICATION_FAILED (F32)
        var nonJson = RepairVerdictEvaluator.evaluate(
                VerificationConfig.MODE_STRICT_TESTS,
                Optional.of(artifact("PATCH", "diff --git a/x b/x\n+ok\n", true)),
                Optional.of(artifact("VERIFICATION_REPORT", "PASSED OK", true)),
                EventType.TASK_FINISHED,
                Map.of("exit_status", "Submitted")
        );
        assertThat(nonJson.verdict()).isEqualTo(RepairVerdict.VERIFICATION_FAILED);
        assertThat(nonJson.reason()).contains("JSON");
    }

    @Test
    void strictTaskWithUnverifiedPatchYieldsVerificationFailedNotVerified() {
        var res = RepairVerdictEvaluator.evaluate(
                VerificationConfig.MODE_STRICT_TESTS,
                Optional.of(artifact("PATCH", "diff --git a/x b/x\n+ok\n", false)),
                Optional.empty(),
                EventType.TASK_FINISHED,
                Map.of("exit_status", "Submitted")
        );
        assertThat(res.verdict()).isEqualTo(RepairVerdict.VERIFICATION_FAILED);
    }

    @Test
    void optionalTaskWithUnverifiedPatchYieldsSubmittedUnverified() {
        var res = RepairVerdictEvaluator.evaluate(
                VerificationConfig.MODE_OPTIONAL,
                Optional.of(artifact("PATCH", "diff --git a/x b/x\n+ok\n", false)),
                Optional.empty(),
                EventType.TASK_FINISHED,
                Map.of("exit_status", "Submitted")
        );
        assertThat(res.verdict()).isEqualTo(RepairVerdict.SUBMITTED_UNVERIFIED);
    }

    @Test
    void emptyDiffDistinguishesAlreadyResolvedWithEvidenceFromNoChanges() {
        var resolved = RepairVerdictEvaluator.evaluate(
                VerificationConfig.MODE_STRICT_TESTS,
                Optional.empty(),
                Optional.of(artifact("VERIFICATION_REPORT",
                        "{\"schema_version\":\"1.0\",\"verified\":true,\"already_resolved\":true,\"pre_test_exit_code\":0,\"outcome_category\":\"ALREADY_RESOLVED\"}", true)),
                EventType.TASK_FINISHED,
                Map.of("exit_status", "Submitted", "repair_verdict", "ALREADY_RESOLVED")
        );
        assertThat(resolved.verdict()).isEqualTo(RepairVerdict.ALREADY_RESOLVED);

        var noChanges = RepairVerdictEvaluator.evaluate(
                VerificationConfig.MODE_OPTIONAL,
                Optional.empty(),
                Optional.empty(),
                EventType.TASK_FINISHED,
                Map.of("exit_status", "Submitted")
        );
        assertThat(noChanges.verdict()).isEqualTo(RepairVerdict.NO_CHANGES);
    }

    @Test
    void exportOrUploadFailureYieldsArtifactFailed() {
        var res = RepairVerdictEvaluator.evaluate(
                VerificationConfig.MODE_STRICT_TESTS,
                Optional.empty(),
                Optional.empty(),
                EventType.TASK_FAILED,
                Map.of("exit_status", "ArtifactDeliveryFailed", "reason", "patch_upload_failed")
        );
        assertThat(res.verdict()).isEqualTo(RepairVerdict.ARTIFACT_FAILED);
    }
}
