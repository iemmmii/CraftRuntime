package com.patchcraft.runtime.orchestrator.domain;

import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.common.contract.RepairVerdict;
import com.patchcraft.runtime.common.contract.VerificationConfig;
import com.patchcraft.runtime.orchestrator.entity.TaskArtifactEntity;

import java.util.Map;
import java.util.Optional;

/**
 * Pure domain rule evaluator computing the authoritative business {@link RepairVerdict}
 * strictly from persisted artifacts, verification policy, and terminal event facts (PROJECT_REVIEW P0-1 & §3.1).
 */
public final class RepairVerdictEvaluator {
    private RepairVerdictEvaluator() {}

    public record VerdictDecision(RepairVerdict verdict, String reason) {}

    public static VerdictDecision evaluate(
            String verificationMode,
            Optional<TaskArtifactEntity> patchArtifact,
            Optional<TaskArtifactEntity> verificationReport,
            EventType terminalEventType,
            Map<String, Object> payload
    ) {
        String mode = VerificationConfig.normalizeMode(verificationMode);
        Map<String, Object> safePayload = payload != null ? payload : Map.of();
        String exitStatus = stringOf(safePayload.get("exit_status"));
        String reason = stringOf(safePayload.get("reason"));
        String declaredVerdict = stringOf(safePayload.get("repair_verdict"));

        boolean hasNonEmptyPatch = patchArtifact.isPresent()
                && patchArtifact.get().getContentText() != null
                && !patchArtifact.get().getContentText().isBlank();
        boolean patchVerified = hasNonEmptyPatch && patchArtifact.get().isVerified();
        boolean reportPresent = verificationReport.isPresent();
        boolean reportVerified = reportPresent && verificationReport.get().isVerified();

        // 1. Explicit export/upload artifact failure takes precedence
        if ("PatchExportFailed".equalsIgnoreCase(exitStatus)
                || "ArtifactDeliveryFailed".equalsIgnoreCase(exitStatus)
                || "DeliverableFailed".equalsIgnoreCase(exitStatus)
                || "patch_export_failed".equalsIgnoreCase(reason)
                || "patch_upload_failed".equalsIgnoreCase(reason)) {
            String msg = !reason.isBlank() ? reason : "Patch export or artifact upload failed";
            return new VerdictDecision(RepairVerdict.ARTIFACT_FAILED, msg);
        }

        // 2. Explicit verification failure or missing required verifier
        if ("VerificationFailed".equalsIgnoreCase(exitStatus)
                || "VerifierMissing".equalsIgnoreCase(exitStatus)
                || "independent_verification_failed".equalsIgnoreCase(reason)
                || "verifier_missing_for_strict_task".equalsIgnoreCase(reason)) {
            String detail = stringOf(safePayload.get("error"));
            String msg = !detail.isBlank() ? detail : (!reason.isBlank() ? reason : "Independent verification failed");
            return new VerdictDecision(RepairVerdict.VERIFICATION_FAILED, msg);
        }

        // 3. TASK_FAILED (non-artifact, non-verification failure)
        if (terminalEventType == EventType.TASK_FAILED) {
            if (reportPresent && !reportVerified) {
                return new VerdictDecision(RepairVerdict.VERIFICATION_FAILED, "Verification report recorded test failure");
            }
            if (hasNonEmptyPatch) {
                return new VerdictDecision(
                        RepairVerdict.VERIFICATION_FAILED,
                        "Task failed (" + (!exitStatus.isBlank() ? exitStatus : "TASK_FAILED") + ") with unverified candidate patch"
                );
            }
            return new VerdictDecision(
                    RepairVerdict.NO_CHANGES,
                    "Task failed before producing a valid patch (" + (!exitStatus.isBlank() ? exitStatus : "TASK_FAILED") + ")"
            );
        }

        // 4. TASK_FINISHED evaluation based on concrete persisted evidence
        if (hasNonEmptyPatch) {
            if (patchVerified && reportVerified) {
                return new VerdictDecision(
                        RepairVerdict.VERIFIED,
                        "Stored patch (" + shortSha(patchArtifact.get().getSha256Checksum()) + ") passed bound verification report"
                );
            }
            if (VerificationConfig.MODE_STRICT_TESTS.equals(mode)) {
                return new VerdictDecision(
                        RepairVerdict.VERIFICATION_FAILED,
                        "STRICT_TESTS policy requires a verified report bound to patch "
                                + shortSha(patchArtifact.get().getSha256Checksum())
                );
            }
            return new VerdictDecision(
                    RepairVerdict.SUBMITTED_UNVERIFIED,
                    "Patch stored (" + shortSha(patchArtifact.get().getSha256Checksum())
                            + ") without independent verification report (mode=OPTIONAL)"
            );
        }

        // 5. No patch produced: distinguish ALREADY_RESOLVED (backed by passing verification report) vs NO_CHANGES (F20)
        if ("ALREADY_RESOLVED".equalsIgnoreCase(declaredVerdict) && reportVerified) {
            return new VerdictDecision(
                    RepairVerdict.ALREADY_RESOLVED,
                    "Clean base_commit already satisfies target acceptance tests (verified report recorded)"
            );
        }
        if (VerificationConfig.MODE_STRICT_TESTS.equals(mode)) {
            return new VerdictDecision(
                    RepairVerdict.NO_CHANGES,
                    "No code changes produced and no passing baseline verification report proves issue is already resolved"
            );
        }
        return new VerdictDecision(
                RepairVerdict.NO_CHANGES,
                "Execution finished with empty diff and no verification evidence proving issue resolution"
        );
    }

    private static String stringOf(Object o) {
        return o == null ? "" : o.toString().trim();
    }

    private static String shortSha(String sha) {
        if (sha == null || sha.isBlank()) return "n/a";
        return sha.length() > 12 ? sha.substring(0, 12) : sha;
    }
}
