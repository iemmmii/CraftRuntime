package com.patchcraft.runtime.orchestrator.domain;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.common.contract.RepairVerdict;
import com.patchcraft.runtime.common.contract.VerificationConfig;
import com.patchcraft.runtime.orchestrator.entity.TaskArtifactEntity;

import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Pure domain rule evaluator computing the authoritative business {@link RepairVerdict}
 * strictly from persisted artifacts, verification policy, structured report evidence, and terminal event facts
 * (PROJECT_REVIEW P0-1 & §3.1; JAVA_AGENT_REVIEW §4.1 / ARCHITECTURE_REVIEW §1 P0 #3 / F23-F26).
 *
 * Python produces raw test execution evidence; Java is the single authoritative interpreter of whether
 * that evidence satisfies the task's business verification policy.
 */
public final class RepairVerdictEvaluator {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> NON_VERIFIED_OUTCOME_CATEGORIES = Set.of(
            "BASELINE_ALREADY_PASSING",
            "ENV_ERROR",
            "REGRESSION_FAILED",
            "COMMAND_REJECTED",
            "NO_CHANGES",
            "TARGET_TEST_FAILED",
            "APPLY_FAILED"
    );

    private RepairVerdictEvaluator() {}

    public record VerdictDecision(RepairVerdict verdict, String reason) {}

    public record EvidenceCheckResult(boolean valid, String failureReason) {
        public static EvidenceCheckResult ok() {
            return new EvidenceCheckResult(true, "");
        }

        public static EvidenceCheckResult fail(String reason) {
            return new EvidenceCheckResult(false, reason);
        }
    }

    public static VerdictDecision evaluate(
            String verificationMode,
            Optional<TaskArtifactEntity> patchArtifact,
            Optional<TaskArtifactEntity> verificationReport,
            EventType terminalEventType,
            Map<String, Object> payload
    ) {
        return evaluate(verificationMode, null, patchArtifact, verificationReport, terminalEventType, payload);
    }

    public static VerdictDecision evaluate(
            String verificationMode,
            String requiredRegressionCommand,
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
                EvidenceCheckResult evidenceCheck = validateReportEvidence(
                        verificationReport.get().getContentText(),
                        patchArtifact.get().getSha256Checksum(),
                        false,
                        requiredRegressionCommand
                );
                if (evidenceCheck.valid()) {
                    return new VerdictDecision(
                            RepairVerdict.VERIFIED,
                            "Stored patch (" + shortSha(patchArtifact.get().getSha256Checksum()) + ") passed bound verification report"
                    );
                }
                return new VerdictDecision(
                        RepairVerdict.VERIFICATION_FAILED,
                        evidenceCheck.failureReason()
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

        // 5. No patch produced: distinguish ALREADY_RESOLVED (backed by passing verification report incl. regression) vs NO_CHANGES (F20 & F26)
        if ("ALREADY_RESOLVED".equalsIgnoreCase(declaredVerdict) && reportVerified) {
            EvidenceCheckResult evidenceCheck = validateReportEvidence(
                    verificationReport.get().getContentText(),
                    null,
                    true,
                    requiredRegressionCommand
            );
            if (evidenceCheck.valid()) {
                return new VerdictDecision(
                        RepairVerdict.ALREADY_RESOLVED,
                        "Clean base_commit already satisfies target acceptance tests (verified report recorded)"
                );
            }
            return new VerdictDecision(RepairVerdict.VERIFICATION_FAILED, evidenceCheck.failureReason());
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

    /**
     * Independently inspects raw JSON evidence inside a VERIFICATION_REPORT so Java enforces strict
     * bug-fix semantics even if a client/worker claims `verified=true` (F25 & F26):
     * - Non-empty patch: rejects baseline-already-passing (`pre_test_exit_code == 0`), baseline env/timeout
     *   errors (`124`, `5`, `127`, `9009`, `ENV_ERROR`), `baseline_reproduced == false`, `post_test_exit_code != 0`,
     *   bound `patch_sha256` mismatch, and failed/missing mandatory regression execution.
     * - Empty patch (`alreadyResolvedPath == true`): requires `already_resolved == true` and passing mandatory regression.
     */
    public static EvidenceCheckResult validateReportEvidence(
            String reportJsonText,
            String expectedPatchSha256,
            boolean alreadyResolvedPath,
            String requiredRegressionCommand
    ) {
        if (reportJsonText == null || reportJsonText.isBlank()) {
            return EvidenceCheckResult.fail("Verification report body is empty");
        }
        JsonNode root;
        try {
            root = JSON.readTree(reportJsonText);
        } catch (Exception ex) {
            // Legacy non-JSON report cannot prove structured evidence when required regression is present
            if (requiredRegressionCommand != null && !requiredRegressionCommand.isBlank()) {
                return EvidenceCheckResult.fail("Non-JSON verification report lacks mandatory regression evidence");
            }
            return EvidenceCheckResult.ok();
        }
        if (!root.isObject()) {
            return EvidenceCheckResult.fail("Verification report JSON must be an object");
        }

        if (root.has("verified") && root.get("verified").isBoolean() && !root.get("verified").asBoolean()) {
            return EvidenceCheckResult.fail("Verification report body declares verified=false");
        }

        String outcomeCategory = root.path("outcome_category").asText("").trim().toUpperCase(Locale.ROOT);
        if (!outcomeCategory.isEmpty() && NON_VERIFIED_OUTCOME_CATEGORIES.contains(outcomeCategory)) {
            return EvidenceCheckResult.fail("Verification report outcome_category=" + outcomeCategory + " does not prove a valid fix");
        }

        if (!alreadyResolvedPath) {
            if (expectedPatchSha256 != null && !expectedPatchSha256.isBlank()) {
                String bodySha = extractPatchSha(root);
                if (bodySha != null && !bodySha.equalsIgnoreCase(expectedPatchSha256)) {
                    return EvidenceCheckResult.fail(
                            "Verification report patch_sha256 (" + shortSha(bodySha)
                                    + ") does not match current patch (" + shortSha(expectedPatchSha256) + ")"
                    );
                }
            }
            if (root.has("baseline_reproduced") && root.get("baseline_reproduced").isBoolean()
                    && !root.get("baseline_reproduced").asBoolean()) {
                return EvidenceCheckResult.fail("Baseline failure was not reproduced before applying patch (baseline_reproduced=false)");
            }
            if (root.has("pre_test_exit_code") && root.get("pre_test_exit_code").isNumber()) {
                int preRc = root.get("pre_test_exit_code").asInt();
                if (preRc == 0) {
                    return EvidenceCheckResult.fail(
                            "Baseline target test already exited 0 before applying patch; defect reproduction not proven (F25)"
                    );
                }
                if (preRc == 124 || preRc == 5 || preRc == 127 || preRc == 9009) {
                    return EvidenceCheckResult.fail(
                            "Baseline target test exited with environment/timeout code " + preRc + " (F25)"
                    );
                }
            }
            if (root.has("post_test_exit_code") && root.get("post_test_exit_code").isNumber()) {
                int postRc = root.get("post_test_exit_code").asInt();
                if (postRc != 0) {
                    return EvidenceCheckResult.fail("Post-patch target verification exited " + postRc);
                }
            }
        } else {
            boolean declaredAlready = root.path("already_resolved").asBoolean(false)
                    || "ALREADY_RESOLVED".equalsIgnoreCase(root.path("repair_verdict").asText(""));
            if (!declaredAlready) {
                return EvidenceCheckResult.fail("Report does not attest already_resolved=true for empty-diff resolution");
            }
            if (root.has("pre_test_exit_code") && root.get("pre_test_exit_code").isNumber()
                    && root.get("pre_test_exit_code").asInt() != 0) {
                return EvidenceCheckResult.fail("Baseline test did not exit 0 for ALREADY_RESOLVED");
            }
        }

        // Regression check: if report ran regression and it failed, ALWAYS reject; if task requires regression, require exit code 0!
        if (root.has("regression_exit_code") && root.get("regression_exit_code").isNumber()) {
            int regrRc = root.get("regression_exit_code").asInt();
            if (regrRc != 0) {
                return EvidenceCheckResult.fail("Regression test suite failed with exit code " + regrRc + " (F26)");
            }
        } else if (requiredRegressionCommand != null && !requiredRegressionCommand.isBlank()) {
            return EvidenceCheckResult.fail(
                    "Task requires regressionCommand ('" + requiredRegressionCommand + "') but report lacks regression_exit_code=0 (F26)"
            );
        }

        return EvidenceCheckResult.ok();
    }

    public static String extractPatchSha(JsonNode root) {
        if (root == null) return null;
        for (String key : new String[]{"patch_sha256", "patchSha256", "artifact_sha256"}) {
            if (root.hasNonNull(key) && !root.get(key).asText().isBlank()) {
                return root.get(key).asText().trim();
            }
        }
        return null;
    }

    private static String stringOf(Object o) {
        return o == null ? "" : o.toString().trim();
    }

    private static String shortSha(String sha) {
        if (sha == null || sha.isBlank()) return "n/a";
        return sha.length() > 12 ? sha.substring(0, 12) : sha;
    }
}
