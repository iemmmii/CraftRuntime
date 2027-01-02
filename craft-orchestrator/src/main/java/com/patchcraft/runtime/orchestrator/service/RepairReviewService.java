package com.patchcraft.runtime.orchestrator.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.common.contract.RepairVerdict;
import com.patchcraft.runtime.common.contract.VerificationConfig;
import com.patchcraft.runtime.common.exception.RepairReviewConflictException;
import com.patchcraft.runtime.orchestrator.domain.RepairVerdictEvaluator;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.RepairReviewEntity;
import com.patchcraft.runtime.orchestrator.entity.TaskArtifactEntity;
import com.patchcraft.runtime.orchestrator.repository.AgentTaskRepository;
import com.patchcraft.runtime.orchestrator.repository.RepairReviewRepository;
import com.patchcraft.runtime.orchestrator.repository.TaskArtifactRepository;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Repair Result Details & Human Review Workflow service (PROJECT_REVIEW §3.2).
 *
 * Enforces:
 * 1. Unified single-query view combining task verdict, parsed diff files/churn, pre/post test evidence,
 *    uncovered risk disclosures, and review history.
 * 2. Strict patch-version binding (`expectedPatchSha256` == stored PATCH SHA-256 -> else HTTP 409).
 * 3. Optimistic-lock & finalization guard across concurrent reviewers (HTTP 409 REVIEW_ALREADY_FINALIZED).
 * 4. Race-safe idempotency via `(task_id, idempotency_key)` unique constraint.
 */
@Service
public class RepairReviewService {
    public static final Set<String> ALLOWED_DECISIONS = Set.of(
            "ACCEPTED", "CHANGES_REQUESTED", "REVERIFY_REQUESTED"
    );
    private static final int MAX_DIFF_PREVIEW_CHARS = 8_000;

    public record ReviewEntryView(
            String reviewId,
            String patchSha256,
            String decision,
            String reviewerId,
            String comment,
            boolean unverifiedOverride,
            Instant createdAt
    ) {}

    public record VerificationEvidenceView(
            boolean available,
            boolean verified,
            String verifyCommand,
            String regressionCommand,
            Integer preTestExitCode,
            Integer postTestExitCode,
            Integer regressionExitCode,
            String verifierVersion,
            String environment,
            String error
    ) {}

    public record PatchSummaryView(
            boolean available,
            String sha256Checksum,
            String filename,
            long sizeBytes,
            boolean verified,
            String baseCommit,
            List<String> changedFiles,
            int linesAdded,
            int linesDeleted,
            String diffPreview
    ) {}

    public record RepairResultDetailsView(
            String taskId,
            String tenantId,
            String status,
            String problemStatement,
            String baseCommit,
            String verificationMode,
            String repairVerdict,
            String verdictReason,
            double costUsd,
            long tokenUsed,
            PatchSummaryView patch,
            VerificationEvidenceView verification,
            List<String> uncoveredRisks,
            String reviewStatus,
            String reviewedPatchSha256,
            String reviewedBy,
            Instant reviewedAt,
            boolean staleReview,
            List<ReviewEntryView> reviewHistory
    ) {}

    public record SubmitReviewCommand(
            String decision,
            String expectedPatchSha256,
            String comment,
            Boolean allowUnverifiedOverride
    ) {}

    private final AgentTaskRepository taskRepo;
    private final TaskArtifactRepository artifactRepo;
    private final RepairReviewRepository reviewRepo;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate requiresNewTx;
    private final TransactionTemplate readOnlyTx;

    public RepairReviewService(
            AgentTaskRepository taskRepo,
            TaskArtifactRepository artifactRepo,
            RepairReviewRepository reviewRepo,
            ObjectMapper objectMapper,
            PlatformTransactionManager txManager
    ) {
        this.taskRepo = taskRepo;
        this.artifactRepo = artifactRepo;
        this.reviewRepo = reviewRepo;
        this.objectMapper = objectMapper;
        this.requiresNewTx = new TransactionTemplate(txManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.readOnlyTx = new TransactionTemplate(txManager);
        this.readOnlyTx.setReadOnly(true);
    }

    @Transactional(readOnly = true)
    public RepairResultDetailsView getRepairResultDetails(String taskId) {
        AgentTaskEntity task = taskRepo.findById(taskId)
                .orElseThrow(() -> new NoSuchElementException("Task not found: " + taskId));

        Optional<TaskArtifactEntity> patchOpt = artifactRepo.findByTaskIdAndArtifactType(taskId, "PATCH");
        Optional<TaskArtifactEntity> verOpt = artifactRepo.findByTaskIdAndArtifactType(taskId, "VERIFICATION_REPORT");
        List<RepairReviewEntity> reviews = reviewRepo.findByTaskIdOrderByCreatedAtDesc(taskId);

        PatchSummaryView patchView = buildPatchSummary(patchOpt);
        VerificationEvidenceView verView = buildVerificationEvidence(task, verOpt);

        String currentPatchSha = patchOpt.map(TaskArtifactEntity::getSha256Checksum).orElse(null);
        boolean staleReview = task.getReviewedPatchSha256() != null
                && currentPatchSha != null
                && !task.getReviewedPatchSha256().equals(currentPatchSha);

        List<String> risks = computeUncoveredRisks(task, patchView, verView, staleReview);

        List<ReviewEntryView> history = reviews.stream()
                .map(r -> new ReviewEntryView(
                        r.getReviewId(),
                        r.getPatchSha256(),
                        r.getDecision(),
                        r.getReviewerId(),
                        r.getComment(),
                        r.isUnverifiedOverride(),
                        r.getCreatedAt()
                ))
                .toList();

        return new RepairResultDetailsView(
                task.getTaskId(),
                task.getTenantId(),
                task.getStatus().name(),
                task.getProblemStatement(),
                task.getBaseCommit(),
                task.getVerificationMode(),
                task.getRepairVerdict() != null ? task.getRepairVerdict().name() : null,
                task.getVerdictReason(),
                task.getCostUsd(),
                task.getTokenUsed(),
                patchView,
                verView,
                risks,
                task.getReviewStatus(),
                task.getReviewedPatchSha256(),
                task.getReviewedBy(),
                task.getReviewedAt(),
                staleReview,
                history
        );
    }

    /**
     * Submits a human review decision with strict patch-version binding, race-safe idempotency
     * outside any failed transaction (preventing Hibernate rollback-only contamination under concurrent
     * duplicate requests; ARCHITECTURE_REVIEW §3.3), and strict current-version verification gating (F23).
     */
    public ReviewEntryView submitReviewDecision(
            String taskId,
            SubmitReviewCommand cmd,
            String reviewerId,
            String idempotencyKey
    ) {
        if (cmd == null || cmd.decision() == null || cmd.decision().isBlank()) {
            throw new IllegalArgumentException("decision is required (ACCEPTED, CHANGES_REQUESTED, REVERIFY_REQUESTED)");
        }
        String normDecision = cmd.decision().trim().toUpperCase(Locale.ROOT);
        if (!ALLOWED_DECISIONS.contains(normDecision)) {
            throw new IllegalArgumentException("Unsupported decision '" + normDecision + "'; allowed: " + ALLOWED_DECISIONS);
        }
        if ("CHANGES_REQUESTED".equals(normDecision) && (cmd.comment() == null || cmd.comment().isBlank())) {
            throw new IllegalArgumentException("A non-blank comment explaining required changes is mandatory for CHANGES_REQUESTED");
        }
        String cleanReviewer = (reviewerId != null && !reviewerId.isBlank()) ? reviewerId.trim() : "reviewer";
        String cleanIdem = (idempotencyKey != null && !idempotencyKey.isBlank()) ? idempotencyKey.trim() : null;
        String expectedSha = cmd.expectedPatchSha256() != null ? cmd.expectedPatchSha256().trim() : "";

        if (cleanIdem != null) {
            Optional<RepairReviewEntity> existing = readOnlyTx.execute(
                    s -> reviewRepo.findByTaskIdAndIdempotencyKey(taskId, cleanIdem));
            if (existing != null && existing.isPresent()) {
                return resolveIdempotentExisting(taskId, existing.get(), normDecision, expectedSha);
            }
        }

        try {
            return requiresNewTx.execute(status -> executeReviewWriteInTx(
                    taskId, cmd, normDecision, cleanReviewer, cleanIdem, expectedSha
            ));
        } catch (DataIntegrityViolationException dupEx) {
            // Execute recovery lookup in a clean read-only transaction AFTER the failed write tx rolled back
            if (cleanIdem != null) {
                Optional<RepairReviewEntity> winner = readOnlyTx.execute(
                        s -> reviewRepo.findByTaskIdAndIdempotencyKey(taskId, cleanIdem));
                if (winner != null && winner.isPresent()) {
                    return resolveIdempotentExisting(taskId, winner.get(), normDecision, expectedSha);
                }
            }
            throw dupEx;
        }
    }

    private ReviewEntryView resolveIdempotentExisting(
            String taskId,
            RepairReviewEntity existing,
            String requestedDecision,
            String expectedPatchSha
    ) {
        boolean decisionMismatch = !existing.getDecision().equalsIgnoreCase(requestedDecision);
        boolean shaMismatch = !expectedPatchSha.isBlank()
                && !"NO_PATCH".equals(existing.getPatchSha256())
                && !existing.getPatchSha256().equalsIgnoreCase(expectedPatchSha);
        if (decisionMismatch || shaMismatch) {
            throw new RepairReviewConflictException(
                    "IDEMPOTENCY_CONFLICT",
                    taskId,
                    expectedPatchSha,
                    existing.getPatchSha256(),
                    "Idempotency-Key was already used with decision=" + existing.getDecision()
                            + " on patch " + shortSha(existing.getPatchSha256())
            );
        }
        return toView(existing);
    }

    private ReviewEntryView executeReviewWriteInTx(
            String taskId,
            SubmitReviewCommand cmd,
            String normDecision,
            String cleanReviewer,
            String cleanIdem,
            String expectedSha
    ) {
        AgentTaskEntity task = taskRepo.findById(taskId)
                .orElseThrow(() -> new NoSuchElementException("Task not found: " + taskId));

        Optional<TaskArtifactEntity> patchOpt = artifactRepo.findByTaskIdAndArtifactType(taskId, "PATCH");
        Optional<TaskArtifactEntity> verOpt = artifactRepo.findByTaskIdAndArtifactType(taskId, "VERIFICATION_REPORT");
        String currentPatchSha = patchOpt.map(TaskArtifactEntity::getSha256Checksum).orElse("");

        // Stale-page / patch-changed version guard: reviewer MUST decide on the exact latest patch SHA-256!
        if (patchOpt.isPresent()) {
            if (expectedSha.isBlank() || !expectedSha.equalsIgnoreCase(currentPatchSha)) {
                throw new RepairReviewConflictException(
                        "PATCH_VERSION_MISMATCH",
                        taskId,
                        expectedSha,
                        currentPatchSha,
                        "Patch has changed since page load; inspect latest patch SHA-256 (" + shortSha(currentPatchSha) + ") before submitting review."
                );
            }
        } else if (!expectedSha.isBlank()) {
            throw new RepairReviewConflictException(
                    "PATCH_VERSION_MISMATCH",
                    taskId,
                    expectedSha,
                    "",
                    "No PATCH artifact exists for task " + taskId
            );
        }

        // Concurrent dual-reviewer guard: once a patch version has already been ACCEPTED, block conflicting second decision
        if ("ACCEPTED".equals(task.getReviewStatus())
                && currentPatchSha.equalsIgnoreCase(task.getReviewedPatchSha256() != null ? task.getReviewedPatchSha256() : "")) {
            throw new RepairReviewConflictException(
                    "REVIEW_ALREADY_FINALIZED",
                    taskId,
                    expectedSha,
                    currentPatchSha,
                    "Patch " + shortSha(currentPatchSha) + " was already ACCEPTED by " + task.getReviewedBy()
            );
        }

        boolean unverifiedOverride = false;
        if ("ACCEPTED".equals(normDecision)) {
            boolean strict = VerificationConfig.MODE_STRICT_TESTS.equals(
                    VerificationConfig.normalizeMode(task.getVerificationMode()));
            if (strict) {
                boolean currentVersionVerified = isCurrentVersionVerified(task, patchOpt, verOpt, currentPatchSha);
                if (!currentVersionVerified) {
                    if (!Boolean.TRUE.equals(cmd.allowUnverifiedOverride())) {
                        throw new RepairReviewConflictException(
                                "UNVERIFIED_PATCH_BLOCKED",
                                taskId,
                                expectedSha,
                                currentPatchSha,
                                "Cannot ACCEPT a STRICT_TESTS task whose current patch (" + shortSha(currentPatchSha)
                                        + ") lacks passing bound verification evidence unless allowUnverifiedOverride=true."
                        );
                    }
                    unverifiedOverride = true;
                }
            }
        }

        RepairReviewEntity review = new RepairReviewEntity();
        review.setReviewId("rev_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12));
        review.setTaskId(taskId);
        review.setTenantId(task.getTenantId());
        review.setPatchSha256(currentPatchSha.isBlank() ? "NO_PATCH" : currentPatchSha);
        review.setDecision(normDecision);
        review.setReviewerId(cleanReviewer.length() > 128 ? cleanReviewer.substring(0, 128) : cleanReviewer);
        review.setComment(cmd.comment());
        review.setIdempotencyKey(cleanIdem);
        review.setUnverifiedOverride(unverifiedOverride);
        review.setCreatedAt(Instant.now());

        RepairReviewEntity savedReview = reviewRepo.saveAndFlush(review);

        // Mutate @Version-guarded AgentTaskEntity so two concurrent reviewers racing on the same task
        // trigger Hibernate OptimisticLockingFailureException (mapped to HTTP 409) instead of silent overwrite.
        task.setReviewStatus(normDecision);
        task.setReviewedPatchSha256(currentPatchSha.isBlank() ? null : currentPatchSha);
        task.setReviewedBy(review.getReviewerId());
        task.setReviewedAt(review.getCreatedAt());
        taskRepo.saveAndFlush(task);

        return toView(savedReview);
    }

    /**
     * F23: Strict acceptance MUST inspect the CURRENT patch and its bound VERIFICATION_REPORT directly,
     * never letting a stale task-level `repairVerdict=VERIFIED` from V1 carry over to an unverified V2.
     */
    private static boolean isCurrentVersionVerified(
            AgentTaskEntity task,
            Optional<TaskArtifactEntity> patchOpt,
            Optional<TaskArtifactEntity> verOpt,
            String currentPatchSha
    ) {
        if (patchOpt.isPresent()) {
            if (!patchOpt.get().isVerified() || verOpt.isEmpty() || !verOpt.get().isVerified()) {
                return false;
            }
            return RepairVerdictEvaluator.validateReportEvidence(
                    verOpt.get().getContentText(),
                    currentPatchSha,
                    false,
                    task.getRegressionCommand()
            ).valid();
        }
        // Empty-patch ALREADY_RESOLVED path requires verified report confirming baseline & mandatory regression
        if (task.getRepairVerdict() != RepairVerdict.ALREADY_RESOLVED || verOpt.isEmpty() || !verOpt.get().isVerified()) {
            return false;
        }
        return RepairVerdictEvaluator.validateReportEvidence(
                verOpt.get().getContentText(),
                null,
                true,
                task.getRegressionCommand()
        ).valid();
    }

    private PatchSummaryView buildPatchSummary(Optional<TaskArtifactEntity> patchOpt) {
        if (patchOpt.isEmpty()) {
            return new PatchSummaryView(false, null, null, 0L, false, null, List.of(), 0, 0, "");
        }
        TaskArtifactEntity p = patchOpt.get();
        String diff = p.getContentText() != null ? p.getContentText() : "";
        Set<String> files = new LinkedHashSet<>();
        int added = 0;
        int deleted = 0;
        for (String line : diff.split("\r?\n")) {
            if (line.startsWith("diff --git ")) {
                String[] parts = line.split(" ");
                if (parts.length >= 4) {
                    String bPath = parts[3].startsWith("b/") ? parts[3].substring(2) : parts[3];
                    files.add(bPath);
                }
            } else if (line.startsWith("+") && !line.startsWith("+++")) {
                added++;
            } else if (line.startsWith("-") && !line.startsWith("---")) {
                deleted++;
            }
        }
        String preview = diff.length() > MAX_DIFF_PREVIEW_CHARS
                ? diff.substring(0, MAX_DIFF_PREVIEW_CHARS) + "\n... [truncated]"
                : diff;
        return new PatchSummaryView(
                true,
                p.getSha256Checksum(),
                p.getFilename(),
                p.getSizeBytes(),
                p.isVerified(),
                p.getBaseCommit(),
                new ArrayList<>(files),
                added,
                deleted,
                preview
        );
    }

    private VerificationEvidenceView buildVerificationEvidence(
            AgentTaskEntity task,
            Optional<TaskArtifactEntity> verOpt
    ) {
        if (verOpt.isEmpty()) {
            return new VerificationEvidenceView(
                    false, false, task.getVerifyCommand(), task.getRegressionCommand(),
                    null, null, null, null, null, null
            );
        }
        TaskArtifactEntity v = verOpt.get();
        Integer preRc = null;
        Integer postRc = null;
        Integer regrRc = null;
        String verCmd = task.getVerifyCommand();
        String regrCmd = task.getRegressionCommand();
        String verVersion = null;
        String env = null;
        String err = null;
        try {
            JsonNode root = objectMapper.readTree(v.getContentText());
            if (root.has("pre_test_exit_code") && root.get("pre_test_exit_code").isNumber()) {
                preRc = root.get("pre_test_exit_code").asInt();
            }
            if (root.has("post_test_exit_code") && root.get("post_test_exit_code").isNumber()) {
                postRc = root.get("post_test_exit_code").asInt();
            }
            if (root.has("regression_exit_code") && root.get("regression_exit_code").isNumber()) {
                regrRc = root.get("regression_exit_code").asInt();
            }
            if (root.hasNonNull("verify_command") && !root.get("verify_command").asText().isBlank()) {
                verCmd = root.get("verify_command").asText();
            }
            if (root.hasNonNull("regression_command") && !root.get("regression_command").asText().isBlank()) {
                regrCmd = root.get("regression_command").asText();
            }
            if (root.hasNonNull("verifier_version")) verVersion = root.get("verifier_version").asText();
            if (root.hasNonNull("environment")) env = root.get("environment").asText();
            if (root.hasNonNull("error") && !root.get("error").asText().isBlank()) err = root.get("error").asText();
        } catch (Exception ignored) {}

        return new VerificationEvidenceView(
                true, v.isVerified(), verCmd, regrCmd, preRc, postRc, regrRc, verVersion, env, err
        );
    }

    private List<String> computeUncoveredRisks(
            AgentTaskEntity task,
            PatchSummaryView patch,
            VerificationEvidenceView ver,
            boolean staleReview
    ) {
        List<String> risks = new ArrayList<>();
        if (!patch.available() && task.getRepairVerdict() != RepairVerdict.ALREADY_RESOLVED) {
            risks.add("No downloadable PATCH artifact is stored for this task.");
        }
        if (!ver.available() || !ver.verified()) {
            risks.add("Independent clean-base verification has not passed for the current patch.");
        }
        if (ver.available() && ver.preTestExitCode() != null && ver.preTestExitCode() == 0
                && task.getRepairVerdict() != RepairVerdict.ALREADY_RESOLVED) {
            risks.add("Baseline test command exited 0 before applying the patch; failure reproduction was not proven.");
        }
        if (ver.regressionCommand() == null || ver.regressionCommand().isBlank()) {
            risks.add("No dedicated regression_command was executed beyond the targeted verify_command.");
        }
        if (staleReview) {
            risks.add("Patch artifact changed since the last human review; re-review of the latest SHA-256 is required.");
        }
        return risks;
    }

    private static ReviewEntryView toView(RepairReviewEntity r) {
        return new ReviewEntryView(
                r.getReviewId(),
                r.getPatchSha256(),
                r.getDecision(),
                r.getReviewerId(),
                r.getComment(),
                r.isUnverifiedOverride(),
                r.getCreatedAt()
        );
    }

    private static String shortSha(String sha) {
        if (sha == null || sha.isBlank()) return "none";
        return sha.length() > 12 ? sha.substring(0, 12) : sha;
    }
}
