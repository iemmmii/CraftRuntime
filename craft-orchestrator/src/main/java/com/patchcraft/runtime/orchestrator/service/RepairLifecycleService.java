package com.patchcraft.runtime.orchestrator.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.common.contract.VerificationConfig;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.RepairRevisionEntity;
import com.patchcraft.runtime.orchestrator.entity.VerificationRunEntity;
import com.patchcraft.runtime.orchestrator.repository.AgentTaskRepository;
import com.patchcraft.runtime.orchestrator.repository.RepairRevisionRepository;
import com.patchcraft.runtime.orchestrator.repository.VerificationRunRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Unified application use-case boundary for immutable repair revisions & scoped verification runs
 * (Flyway V18; WAVE1_REVIEW_AND_WAVE2_PLAN §3 D3 & §4 Wave 2.1; F28, F34, F40).
 *
 * Enforces:
 * 1. Every distinct candidate patch (patch_sha256, base_commit) gets an immutable numbered RepairRevision (V1, V2, ...).
 * 2. Re-uploading identical (patch_sha256, base_commit) is idempotent and reuses the existing revision.
 * 3. Every verification execution is tracked as a VerificationRun bound to (revisionId, patchSha256, baseCommit).
 * 4. F34: Consecutive re-verifications create distinct runs; late reports carrying an older runId archive
 *    safely to their historical VerificationRun and NEVER overwrite the active run or current revision verdict.
 */
@Service
public class RepairLifecycleService {
    private static final ObjectMapper JSON = new ObjectMapper();

    public record VerificationRunView(
            String runId,
            String taskId,
            String revisionId,
            String patchSha256,
            String baseCommit,
            String verificationMode,
            String verifyCommand,
            String regressionCommand,
            String status,
            boolean verified,
            String outcomeCategory,
            Boolean baselineReproduced,
            String isolationMode,
            Integer preTestExitCode,
            Integer postTestExitCode,
            Integer regressionExitCode,
            String triggerSource,
            boolean currentRun,
            Instant createdAt,
            Instant completedAt
    ) {}

    public record RepairRevisionView(
            String revisionId,
            String taskId,
            int revisionNo,
            String parentRevisionId,
            long executionEpoch,
            String baseCommit,
            String patchSha256,
            String filename,
            int sizeBytes,
            boolean verified,
            String currentVerificationRunId,
            String triggerReason,
            String diffFromParent,
            Instant createdAt,
            List<VerificationRunView> verificationRuns
    ) {}

    public record VerificationRecordOutcome(
            VerificationRunEntity run,
            boolean archivedStaleRun
    ) {}

    private final AgentTaskRepository taskRepo;
    private final RepairRevisionRepository revisionRepo;
    private final VerificationRunRepository runRepo;

    public RepairLifecycleService(
            AgentTaskRepository taskRepo,
            RepairRevisionRepository revisionRepo,
            VerificationRunRepository runRepo
    ) {
        this.taskRepo = taskRepo;
        this.revisionRepo = revisionRepo;
        this.runRepo = runRepo;
    }

    /**
     * Records an immutable RepairRevision when a PATCH artifact is persisted.
     * Re-uploading the identical (patchSha256, baseCommit) as the latest revision is idempotent.
     */
    @Transactional
    public RepairRevisionEntity recordPatchRevision(
            AgentTaskEntity task,
            String patchText,
            String filename,
            String patchSha256,
            String baseCommit,
            Long executionEpoch,
            String triggerReason
    ) {
        Optional<RepairRevisionEntity> latestOpt = revisionRepo.findTopByTaskIdOrderByRevisionNoDesc(task.getTaskId());
        if (latestOpt.isPresent()) {
            RepairRevisionEntity latest = latestOpt.get();
            if (patchSha256.equals(latest.getPatchSha256()) && Objects.equals(baseCommit, latest.getBaseCommit())) {
                if (!latest.getRevisionId().equals(task.getCurrentRevisionId())) {
                    task.setCurrentRevisionId(latest.getRevisionId());
                    taskRepo.save(task);
                }
                return latest;
            }
        }

        int nextNo = latestOpt.map(r -> r.getRevisionNo() + 1).orElse(1);
        String parentId = latestOpt.map(RepairRevisionEntity::getRevisionId).orElse(null);
        String diffFromParent = latestOpt.map(p -> computePatchDeltaSummary(p.getPatchText(), patchText)).orElse(null);

        // Supersede any active verification runs belonging to prior revisions
        for (VerificationRunEntity active : runRepo.findByTaskIdAndCurrentRunTrue(task.getTaskId())) {
            active.setCurrentRun(false);
            runRepo.save(active);
        }

        RepairRevisionEntity rev = new RepairRevisionEntity();
        rev.setRevisionId("revp_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12));
        rev.setTaskId(task.getTaskId());
        rev.setTenantId(task.getTenantId());
        rev.setRevisionNo(nextNo);
        rev.setParentRevisionId(parentId);
        rev.setExecutionEpoch(executionEpoch != null ? executionEpoch : task.getExecutionEpoch());
        rev.setBaseCommit(baseCommit);
        rev.setPatchSha256(patchSha256);
        rev.setFilename(filename);
        rev.setPatchText(patchText);
        rev.setDiffFromParent(diffFromParent);
        rev.setVerified(false);
        rev.setTriggerReason(triggerReason != null && !triggerReason.isBlank()
                ? triggerReason : (nextNo == 1 ? "INITIAL" : "PATCH_REPLACED"));
        rev.setCreatedAt(Instant.now());

        RepairRevisionEntity saved = revisionRepo.saveAndFlush(rev);
        task.setCurrentRevisionId(saved.getRevisionId());
        task.setCurrentVerificationRunId(null);
        taskRepo.save(task);
        return saved;
    }

    /**
     * Starts a fresh pinned VerificationRun on the current candidate revision (or clean baseline)
     * WITHOUT invoking any LLM or mutating patch code (F28 & F34).
     */
    @Transactional
    public VerificationRunEntity startReverificationRun(String taskId, String triggerSource) {
        AgentTaskEntity task = taskRepo.findById(taskId)
                .orElseThrow(() -> new NoSuchElementException("Task not found: " + taskId));

        Optional<RepairRevisionEntity> currentRevOpt = resolveCurrentRevision(task);
        for (VerificationRunEntity active : runRepo.findByTaskIdAndCurrentRunTrue(taskId)) {
            active.setCurrentRun(false);
            runRepo.save(active);
        }

        VerificationRunEntity run = new VerificationRunEntity();
        run.setRunId("vrun_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12));
        run.setTaskId(taskId);
        run.setTenantId(task.getTenantId());
        run.setRevisionId(currentRevOpt.map(RepairRevisionEntity::getRevisionId).orElse(null));
        run.setPatchSha256(currentRevOpt.map(RepairRevisionEntity::getPatchSha256).orElse(null));
        run.setBaseCommit(currentRevOpt.map(RepairRevisionEntity::getBaseCommit).orElse(task.getBaseCommit()));
        run.setVerificationMode(VerificationConfig.normalizeMode(task.getVerificationMode()));
        run.setVerifyCommand(task.getVerifyCommand());
        run.setRegressionCommand(task.getRegressionCommand());
        run.setStatus("PENDING");
        run.setVerified(false);
        run.setTriggerSource(triggerSource != null && !triggerSource.isBlank() ? triggerSource : "REVERIFY_REQUESTED");
        run.setCurrentRun(true);
        run.setCreatedAt(Instant.now());

        VerificationRunEntity saved = runRepo.saveAndFlush(run);
        task.setCurrentVerificationRunId(saved.getRunId());
        taskRepo.save(task);
        currentRevOpt.ifPresent(rev -> {
            rev.setCurrentVerificationRunId(saved.getRunId());
            revisionRepo.save(rev);
        });
        return saved;
    }

    /**
     * Records a verification report into its scoped VerificationRun.
     *
     * F34: If the report explicitly references an older `verification_run_id` that is no longer the
     * task's active run, the report is archived onto that historical run WITHOUT altering the current
     * run, current revision verified flag, or task verdict!
     */
    @Transactional
    public VerificationRecordOutcome recordVerificationResult(
            AgentTaskEntity task,
            String reportJsonText,
            String boundPatchSha,
            String baseCommit,
            boolean effectiveVerified
    ) {
        String explicitRunId = extractStringField(reportJsonText, "verification_run_id");
        Optional<RepairRevisionEntity> currentRevOpt = resolveCurrentRevision(task);
        Instant now = Instant.now();

        if (explicitRunId != null && !explicitRunId.isBlank()) {
            Optional<VerificationRunEntity> targetOpt = runRepo.findById(explicitRunId)
                    .filter(r -> task.getTaskId().equals(r.getTaskId()));
            if (targetOpt.isPresent()) {
                VerificationRunEntity target = targetOpt.get();
                boolean isStaleRun = !target.isCurrentRun()
                        || (task.getCurrentVerificationRunId() != null
                        && !explicitRunId.equals(task.getCurrentVerificationRunId()));
                populateRunFromReport(target, reportJsonText, effectiveVerified, now);
                if (isStaleRun) {
                    target.setStatus(effectiveVerified ? "PASSED_STALE_RUN" : "FAILED_STALE_RUN");
                    target.setCurrentRun(false);
                    VerificationRunEntity archived = runRepo.saveAndFlush(target);
                    return new VerificationRecordOutcome(archived, true);
                }
                VerificationRunEntity completed = runRepo.saveAndFlush(target);
                updateCurrentRevisionVerified(currentRevOpt, completed);
                return new VerificationRecordOutcome(completed, false);
            }
        }

        // No explicit stale runId: attach to current PENDING run if matching revision, else create a new current run
        VerificationRunEntity run = null;
        if (task.getCurrentVerificationRunId() != null) {
            Optional<VerificationRunEntity> curOpt = runRepo.findById(task.getCurrentVerificationRunId())
                    .filter(r -> "PENDING".equals(r.getStatus()));
            if (curOpt.isPresent()) {
                run = curOpt.get();
            }
        }

        if (run == null) {
            for (VerificationRunEntity active : runRepo.findByTaskIdAndCurrentRunTrue(task.getTaskId())) {
                active.setCurrentRun(false);
                runRepo.save(active);
            }
            run = new VerificationRunEntity();
            run.setRunId("vrun_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12));
            run.setTaskId(task.getTaskId());
            run.setTenantId(task.getTenantId());
            run.setRevisionId(currentRevOpt.map(RepairRevisionEntity::getRevisionId).orElse(null));
            run.setPatchSha256(boundPatchSha != null ? boundPatchSha : currentRevOpt.map(RepairRevisionEntity::getPatchSha256).orElse(null));
            run.setBaseCommit(baseCommit != null ? baseCommit : task.getBaseCommit());
            run.setVerificationMode(VerificationConfig.normalizeMode(task.getVerificationMode()));
            run.setVerifyCommand(task.getVerifyCommand());
            run.setRegressionCommand(task.getRegressionCommand());
            run.setTriggerSource("WORKER");
            run.setCurrentRun(true);
            run.setCreatedAt(now);
        }

        populateRunFromReport(run, reportJsonText, effectiveVerified, now);
        VerificationRunEntity saved = runRepo.saveAndFlush(run);
        task.setCurrentVerificationRunId(saved.getRunId());
        taskRepo.save(task);
        updateCurrentRevisionVerified(currentRevOpt, saved);
        return new VerificationRecordOutcome(saved, false);
    }

    @Transactional(readOnly = true)
    public List<RepairRevisionView> listRevisions(String taskId) {
        if (!taskRepo.existsById(taskId)) {
            throw new NoSuchElementException("Task not found: " + taskId);
        }
        List<RepairRevisionEntity> revisions = revisionRepo.findByTaskIdOrderByRevisionNoAsc(taskId);
        List<RepairRevisionView> out = new ArrayList<>(revisions.size());
        for (RepairRevisionEntity rev : revisions) {
            List<VerificationRunView> runs = runRepo.findByRevisionIdOrderByCreatedAtAsc(rev.getRevisionId())
                    .stream().map(RepairLifecycleService::toRunView).toList();
            out.add(new RepairRevisionView(
                    rev.getRevisionId(),
                    rev.getTaskId(),
                    rev.getRevisionNo(),
                    rev.getParentRevisionId(),
                    rev.getExecutionEpoch(),
                    rev.getBaseCommit(),
                    rev.getPatchSha256(),
                    rev.getFilename(),
                    rev.getPatchText() != null ? rev.getPatchText().length() : 0,
                    rev.isVerified(),
                    rev.getCurrentVerificationRunId(),
                    rev.getTriggerReason(),
                    rev.getDiffFromParent(),
                    rev.getCreatedAt(),
                    runs
            ));
        }
        return out;
    }

    @Transactional(readOnly = true)
    public RepairRevisionEntity requireRevision(String taskId, int revisionNo) {
        return revisionRepo.findByTaskIdAndRevisionNo(taskId, revisionNo)
                .orElseThrow(() -> new NoSuchElementException(
                        "Repair revision V" + revisionNo + " not found for task " + taskId));
    }

    @Transactional(readOnly = true)
    public List<VerificationRunView> listVerificationRuns(String taskId) {
        if (!taskRepo.existsById(taskId)) {
            throw new NoSuchElementException("Task not found: " + taskId);
        }
        return runRepo.findByTaskIdOrderByCreatedAtAsc(taskId).stream()
                .map(RepairLifecycleService::toRunView)
                .toList();
    }

    public static VerificationRunView toRunView(VerificationRunEntity r) {
        return new VerificationRunView(
                r.getRunId(),
                r.getTaskId(),
                r.getRevisionId(),
                r.getPatchSha256(),
                r.getBaseCommit(),
                r.getVerificationMode(),
                r.getVerifyCommand(),
                r.getRegressionCommand(),
                r.getStatus(),
                r.isVerified(),
                r.getOutcomeCategory(),
                r.getBaselineReproduced(),
                r.getIsolationMode(),
                r.getPreTestExitCode(),
                r.getPostTestExitCode(),
                r.getRegressionExitCode(),
                r.getTriggerSource(),
                r.isCurrentRun(),
                r.getCreatedAt(),
                r.getCompletedAt()
        );
    }

    private Optional<RepairRevisionEntity> resolveCurrentRevision(AgentTaskEntity task) {
        if (task.getCurrentRevisionId() != null) {
            Optional<RepairRevisionEntity> found = revisionRepo.findById(task.getCurrentRevisionId());
            if (found.isPresent()) {
                return found;
            }
        }
        return revisionRepo.findTopByTaskIdOrderByRevisionNoDesc(task.getTaskId());
    }

    private void updateCurrentRevisionVerified(Optional<RepairRevisionEntity> revOpt, VerificationRunEntity run) {
        revOpt.ifPresent(rev -> {
            rev.setVerified(run.isVerified());
            rev.setCurrentVerificationRunId(run.getRunId());
            revisionRepo.save(rev);
        });
    }

    private static void populateRunFromReport(
            VerificationRunEntity run,
            String reportJsonText,
            boolean effectiveVerified,
            Instant completedAt
    ) {
        run.setVerified(effectiveVerified);
        run.setStatus(effectiveVerified ? "PASSED" : "FAILED");
        run.setReportJson(reportJsonText);
        run.setCompletedAt(completedAt);
        try {
            JsonNode root = JSON.readTree(reportJsonText);
            if (root.isObject()) {
                if (root.hasNonNull("outcome_category")) {
                    run.setOutcomeCategory(root.get("outcome_category").asText());
                }
                if (root.has("baseline_reproduced") && root.get("baseline_reproduced").isBoolean()) {
                    run.setBaselineReproduced(root.get("baseline_reproduced").asBoolean());
                }
                if (root.hasNonNull("isolation_mode")) {
                    run.setIsolationMode(root.get("isolation_mode").asText());
                }
                if (root.has("pre_test_exit_code") && root.get("pre_test_exit_code").isIntegralNumber()) {
                    run.setPreTestExitCode(root.get("pre_test_exit_code").asInt());
                }
                if (root.has("post_test_exit_code") && root.get("post_test_exit_code").isIntegralNumber()) {
                    run.setPostTestExitCode(root.get("post_test_exit_code").asInt());
                }
                if (root.has("regression_exit_code") && root.get("regression_exit_code").isIntegralNumber()) {
                    run.setRegressionExitCode(root.get("regression_exit_code").asInt());
                }
            }
        } catch (Exception ignored) {}
    }

    public static String extractStringField(String jsonText, String field) {
        if (jsonText == null || jsonText.isBlank()) return null;
        try {
            JsonNode root = JSON.readTree(jsonText);
            if (root.isObject() && root.hasNonNull(field)) {
                String v = root.get(field).asText().trim();
                return v.isEmpty() ? null : v;
            }
        } catch (Exception ignored) {}
        return null;
    }

    /** Computes a readable line-level delta between two candidate unified patches (V1 -> V2). */
    public static String computePatchDeltaSummary(String prevPatch, String nextPatch) {
        Set<String> prevLines = new LinkedHashSet<>();
        if (prevPatch != null) {
            for (String line : prevPatch.split("\r?\n")) {
                if ((line.startsWith("+") && !line.startsWith("+++")) || (line.startsWith("-") && !line.startsWith("---"))) {
                    prevLines.add(line);
                }
            }
        }
        Set<String> nextLines = new LinkedHashSet<>();
        if (nextPatch != null) {
            for (String line : nextPatch.split("\r?\n")) {
                if ((line.startsWith("+") && !line.startsWith("+++")) || (line.startsWith("-") && !line.startsWith("---"))) {
                    nextLines.add(line);
                }
            }
        }
        StringBuilder sb = new StringBuilder();
        sb.append("--- V_prev\n+++ V_curr\n");
        for (String line : prevLines) {
            if (!nextLines.contains(line)) {
                sb.append("- ").append(line).append('\n');
            }
        }
        for (String line : nextLines) {
            if (!prevLines.contains(line)) {
                sb.append("+ ").append(line).append('\n');
            }
        }
        String res = sb.toString();
        return res.length() > 8_000 ? res.substring(0, 8_000) + "\n... [truncated]" : res;
    }
}
