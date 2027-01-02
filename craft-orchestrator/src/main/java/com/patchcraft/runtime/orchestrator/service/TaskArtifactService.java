package com.patchcraft.runtime.orchestrator.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.orchestrator.domain.ExecutionOwnershipPolicy;
import com.patchcraft.runtime.orchestrator.domain.RepairVerdictEvaluator;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.TaskArtifactEntity;
import com.patchcraft.runtime.orchestrator.repository.AgentTaskRepository;
import com.patchcraft.runtime.orchestrator.repository.TaskArtifactRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Durable task deliverable storage (`changes.patch`, `verification.json`, `summary.md`, `test-results.xml`).
 * Artifacts outlive WarmSandboxPool container recycling, carry canonical SHA-256 integrity digests,
 * enforce execution-epoch and worker-identity fencing on upload, bind verification strictly to the
 * stored patch SHA-256 (invalidating stale reports on patch replacement), and are tenant-isolated on download.
 */
@Service
public class TaskArtifactService {
    private static final Set<String> ALLOWED_TYPES = Set.of(
            "PATCH", "VERIFICATION_REPORT", "SUMMARY", "TEST_RESULTS"
    );
    private static final ObjectMapper JSON_MAPPER = new ObjectMapper();

    public record UploadArtifactRequest(
            String artifactType,
            String filename,
            String contentType,
            String contentText,
            Boolean verified,
            String baseCommit,
            String targetPatchSha256
    ) {
        public UploadArtifactRequest(
                String artifactType,
                String filename,
                String contentType,
                String contentText,
                Boolean verified,
                String baseCommit
        ) {
            this(artifactType, filename, contentType, contentText, verified, baseCommit, null);
        }
    }

    public record ArtifactMetadata(
            String artifactId,
            String taskId,
            String tenantId,
            String artifactType,
            String filename,
            String contentType,
            String sha256Checksum,
            long sizeBytes,
            boolean verified,
            String baseCommit,
            Instant createdAt
    ) {}

    private final TaskArtifactRepository artifactRepo;
    private final AgentTaskRepository taskRepo;
    private final RepairLifecycleService repairLifecycleService;

    public TaskArtifactService(
            TaskArtifactRepository artifactRepo,
            AgentTaskRepository taskRepo,
            RepairLifecycleService repairLifecycleService
    ) {
        this.artifactRepo = artifactRepo;
        this.taskRepo = taskRepo;
        this.repairLifecycleService = repairLifecycleService;
    }

    @Transactional
    public ArtifactMetadata saveArtifact(String taskId, UploadArtifactRequest req, Long suppliedEpoch) {
        return saveArtifact(taskId, req, suppliedEpoch, null);
    }

    @Transactional
    public ArtifactMetadata saveArtifact(
            String taskId,
            UploadArtifactRequest req,
            Long suppliedEpoch,
            String suppliedWorkerId
    ) {
        if (req == null || req.artifactType() == null || req.artifactType().isBlank()) {
            throw new IllegalArgumentException("artifactType is required");
        }
        String normType = req.artifactType().trim().toUpperCase(Locale.ROOT);
        if (!ALLOWED_TYPES.contains(normType)) {
            throw new IllegalArgumentException("Unsupported artifactType '" + normType + "'; allowed: " + ALLOWED_TYPES);
        }
        if (req.contentText() == null) {
            throw new IllegalArgumentException("contentText must not be null");
        }
        AgentTaskEntity task = taskRepo.findById(taskId)
                .orElseThrow(() -> new NoSuchElementException("Task not found: " + taskId));
        ExecutionOwnershipPolicy.enforce(task, suppliedEpoch, suppliedWorkerId, false);

        byte[] bytes = req.contentText().getBytes(StandardCharsets.UTF_8);
        String sha256 = computeSha256Hex(bytes);
        String filename = (req.filename() != null && !req.filename().isBlank())
                ? req.filename().trim()
                : defaultFilename(normType);
        String contentType = (req.contentType() != null && !req.contentType().isBlank())
                ? req.contentType().trim()
                : defaultContentType(normType);
        String normalizedBaseCommit = (req.baseCommit() != null && !req.baseCommit().isBlank())
                ? req.baseCommit().trim()
                : null;

        Optional<TaskArtifactEntity> existingOpt = artifactRepo.findByTaskIdAndArtifactType(taskId, normType);
        String previousSha = existingOpt.map(TaskArtifactEntity::getSha256Checksum).orElse(null);
        String previousBase = existingOpt.map(TaskArtifactEntity::getBaseCommit).orElse(null);

        boolean effectiveVerified = Boolean.TRUE.equals(req.verified());
        if ("PATCH".equals(normType)) {
            // F18: Identical duplicate upload (same sha256 & same baseCommit) is idempotent and preserves
            // an already-bound verification status; any new/changed patch starts unverified and invalidates stale reports,
            // task-level repairVerdict, and prior human review state in the SAME transaction (F23).
            boolean identicalDuplicate = existingOpt.isPresent()
                    && sha256.equals(previousSha)
                    && Objects.equals(normalizedBaseCommit, previousBase);
            if (identicalDuplicate) {
                effectiveVerified = existingOpt.get().isVerified();
            } else {
                effectiveVerified = false;
                if (existingOpt.isPresent()) {
                    artifactRepo.findByTaskIdAndArtifactType(taskId, "VERIFICATION_REPORT").ifPresent(rep -> {
                        rep.setVerified(false);
                        artifactRepo.save(rep);
                    });
                    // F23 (§3.1): Patch replacement MUST invalidate task-level repairVerdict AND prior review status
                    // atomically so V2 can never inherit V1's VERIFIED verdict or ACCEPTED review!
                    task.setRepairVerdict(null);
                    task.setVerdictReason("Patch replaced (" + shortSha(sha256) + "); pending fresh verification");
                    task.setReviewStatus("PENDING_REVIEW");
                    task.setReviewedPatchSha256(null);
                    task.setReviewedBy(null);
                    task.setReviewedAt(null);
                    taskRepo.save(task);
                }
            }
        } else if ("VERIFICATION_REPORT".equals(normType)) {
            Optional<TaskArtifactEntity> patchOpt = artifactRepo.findByTaskIdAndArtifactType(taskId, "PATCH");
            String boundSha = resolveBoundPatchSha(req);
            Boolean bodyVerified = resolveBodyVerifiedFlag(req.contentText());
            if (effectiveVerified && Boolean.FALSE.equals(bodyVerified)) {
                throw new IllegalArgumentException(
                        "Verification report content declares verified=false while request claimed verified=true");
            }

            // F24 & F33: Enforce identical patch_sha256 AND base_commit identity checks for BOTH
            // passing AND failing reports whenever a PATCH artifact exists! A failing report missing
            // patch_sha256 or carrying a stale/missing base_commit MUST NEVER flip or overwrite current patch.
            boolean strictTask = com.patchcraft.runtime.common.contract.VerificationConfig.MODE_STRICT_TESTS.equals(
                    com.patchcraft.runtime.common.contract.VerificationConfig.normalizeMode(task.getVerificationMode())
            );
            if (patchOpt.isPresent()) {
                String storedPatchSha = patchOpt.get().getSha256Checksum();
                if (boundSha == null || boundSha.isBlank() || !boundSha.equalsIgnoreCase(storedPatchSha)) {
                    throw new IllegalArgumentException(
                            "Stale or unbound verification report patch_sha256 mismatch: expected '" + storedPatchSha
                                    + "', got '" + boundSha + "' (F24/F33)");
                }
                String patchBase = patchOpt.get().getBaseCommit();
                if (patchBase != null && !patchBase.isBlank()) {
                    if (normalizedBaseCommit == null || !patchBase.equals(normalizedBaseCommit)) {
                        throw new IllegalArgumentException(
                                "Verification report base_commit missing or mismatch: expected '" + patchBase
                                        + "', got '" + normalizedBaseCommit + "' (F33)");
                    }
                }
            }

            // F34: Check whether report targets an older superseded VerificationRun BEFORE validating/mutating current state!
            String explicitRunId = RepairLifecycleService.extractStringField(req.contentText(), "verification_run_id");
            if (explicitRunId != null && task.getCurrentVerificationRunId() != null
                    && !explicitRunId.equals(task.getCurrentVerificationRunId())) {
                RepairLifecycleService.VerificationRecordOutcome staleOutcome = repairLifecycleService.recordVerificationResult(
                        task, req.contentText(), boundSha, normalizedBaseCommit, effectiveVerified
                );
                if (staleOutcome.archivedStaleRun()) {
                    // Historical run archived safely; DO NOT touch current VERIFICATION_REPORT, PATCH.verified, or task verdict!
                    return new ArtifactMetadata(
                            "stale_" + staleOutcome.run().getRunId(),
                            taskId,
                            task.getTenantId(),
                            normType,
                            filename,
                            contentType,
                            sha256,
                            bytes.length,
                            false,
                            normalizedBaseCommit,
                            Instant.now()
                    );
                }
            }

            if (effectiveVerified) {
                if (patchOpt.isPresent()) {
                    String storedPatchSha = patchOpt.get().getSha256Checksum();
                    // F25, F26 & F32: Independently validate JSON evidence before promoting patch to verified=true
                    RepairVerdictEvaluator.EvidenceCheckResult evidence = RepairVerdictEvaluator.validateReportEvidence(
                            req.contentText(), storedPatchSha, false, task.getRegressionCommand(), strictTask
                    );
                    if (!evidence.valid()) {
                        throw new IllegalArgumentException(
                                "Verification report evidence does not prove a valid fix: " + evidence.failureReason()
                        );
                    }
                    TaskArtifactEntity patchEntity = patchOpt.get();
                    patchEntity.setVerified(true);
                    artifactRepo.save(patchEntity);
                } else if (isAlreadyResolvedReport(req.contentText())) {
                    RepairVerdictEvaluator.EvidenceCheckResult evidence = RepairVerdictEvaluator.validateReportEvidence(
                            req.contentText(), null, true, task.getRegressionCommand(), strictTask
                    );
                    if (!evidence.valid()) {
                        throw new IllegalArgumentException(
                                "ALREADY_RESOLVED verification report evidence is incomplete: " + evidence.failureReason()
                        );
                    }
                } else {
                    throw new IllegalArgumentException(
                            "Cannot mark verification report as verified before a PATCH artifact is uploaded for task " + taskId);
                }
            } else if (patchOpt.isPresent()) {
                TaskArtifactEntity patchEntity = patchOpt.get();
                patchEntity.setVerified(false);
                artifactRepo.save(patchEntity);
                // Explicit verification failure on current patch invalidates any prior VERIFIED task verdict
                if (task.getRepairVerdict() == com.patchcraft.runtime.common.contract.RepairVerdict.VERIFIED) {
                    task.setRepairVerdict(com.patchcraft.runtime.common.contract.RepairVerdict.VERIFICATION_FAILED);
                    task.setVerdictReason("Verification report recorded failure for patch " + shortSha(patchEntity.getSha256Checksum()));
                    taskRepo.save(task);
                }
            }
            repairLifecycleService.recordVerificationResult(
                    task, req.contentText(), boundSha, normalizedBaseCommit, effectiveVerified
            );
        }

        TaskArtifactEntity entity = existingOpt.orElseGet(() -> {
            TaskArtifactEntity created = new TaskArtifactEntity();
            created.setArtifactId("art_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12));
            created.setTaskId(taskId);
            created.setTenantId(task.getTenantId());
            created.setArtifactType(normType);
            return created;
        });

        entity.setFilename(filename.length() > 128 ? filename.substring(0, 128) : filename);
        entity.setContentType(contentType.length() > 64 ? contentType.substring(0, 64) : contentType);
        entity.setContentText(req.contentText());
        entity.setSha256Checksum(sha256);
        entity.setSizeBytes(bytes.length);
        entity.setVerified(effectiveVerified);
        entity.setBaseCommit(normalizedBaseCommit);
        entity.setCreatedAt(Instant.now());

        TaskArtifactEntity saved = artifactRepo.save(entity);
        if ("PATCH".equals(normType)) {
            repairLifecycleService.recordPatchRevision(
                    task, req.contentText(), filename, sha256, normalizedBaseCommit, suppliedEpoch,
                    existingOpt.isPresent() ? "PATCH_REPLACED" : "INITIAL"
            );
        }
        return toMetadata(saved);
    }

    private static Boolean resolveBodyVerifiedFlag(String contentText) {
        try {
            JsonNode node = JSON_MAPPER.readTree(contentText);
            if (node.has("verified") && node.get("verified").isBoolean()) {
                return node.get("verified").asBoolean();
            }
        } catch (Exception ignored) {}
        return null;
    }

    private static boolean isAlreadyResolvedReport(String contentText) {
        try {
            JsonNode node = JSON_MAPPER.readTree(contentText);
            if (node.has("already_resolved") && node.get("already_resolved").asBoolean(false)) {
                return true;
            }
            String verdict = node.path("repair_verdict").asText("");
            return "ALREADY_RESOLVED".equalsIgnoreCase(verdict);
        } catch (Exception ignored) {
            return false;
        }
    }

    private static String resolveBoundPatchSha(UploadArtifactRequest req) {
        if (req.targetPatchSha256() != null && !req.targetPatchSha256().isBlank()) {
            return req.targetPatchSha256().trim();
        }
        try {
            JsonNode node = JSON_MAPPER.readTree(req.contentText());
            for (String key : List.of("patch_sha256", "patchSha256", "artifact_sha256")) {
                if (node.hasNonNull(key) && !node.get(key).asText().isBlank()) {
                    return node.get(key).asText().trim();
                }
            }
        } catch (Exception ignored) {
            // Non-JSON body without explicit targetPatchSha256
        }
        return null;
    }

    @Transactional(readOnly = true)
    public List<ArtifactMetadata> listArtifacts(String taskId) {
        if (!taskRepo.existsById(taskId)) {
            throw new NoSuchElementException("Task not found: " + taskId);
        }
        return artifactRepo.findByTaskIdOrderByCreatedAtAsc(taskId).stream()
                .map(TaskArtifactService::toMetadata)
                .toList();
    }

    @Transactional(readOnly = true)
    public TaskArtifactEntity requireArtifact(String taskId, String artifactType) {
        String normType = artifactType != null ? artifactType.trim().toUpperCase(Locale.ROOT) : "";
        return artifactRepo.findByTaskIdAndArtifactType(taskId, normType)
                .orElseThrow(() -> new NoSuchElementException(
                        "Artifact '" + normType + "' not found for task " + taskId));
    }

    public static String computeSha256Hex(byte[] bytes) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(bytes));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static String defaultFilename(String type) {
        return switch (type) {
            case "PATCH" -> "changes.patch";
            case "VERIFICATION_REPORT" -> "verification.json";
            case "SUMMARY" -> "summary.md";
            case "TEST_RESULTS" -> "test-results.xml";
            default -> "artifact.txt";
        };
    }

    private static String defaultContentType(String type) {
        return switch (type) {
            case "PATCH" -> "text/x-diff; charset=utf-8";
            case "VERIFICATION_REPORT" -> "application/json; charset=utf-8";
            case "SUMMARY" -> "text/markdown; charset=utf-8";
            case "TEST_RESULTS" -> "application/xml; charset=utf-8";
            default -> "text/plain; charset=utf-8";
        };
    }

    private static String shortSha(String sha) {
        if (sha == null || sha.isBlank()) return "none";
        return sha.length() > 12 ? sha.substring(0, 12) : sha;
    }

    private static ArtifactMetadata toMetadata(TaskArtifactEntity e) {
        return new ArtifactMetadata(
                e.getArtifactId(),
                e.getTaskId(),
                e.getTenantId(),
                e.getArtifactType(),
                e.getFilename(),
                e.getContentType(),
                e.getSha256Checksum(),
                e.getSizeBytes(),
                e.isVerified(),
                e.getBaseCommit(),
                e.getCreatedAt()
        );
    }
}
