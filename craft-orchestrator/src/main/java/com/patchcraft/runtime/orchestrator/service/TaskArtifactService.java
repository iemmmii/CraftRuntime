package com.patchcraft.runtime.orchestrator.service;

import com.patchcraft.runtime.common.exception.StaleExecutionEpochException;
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
import java.util.Set;
import java.util.UUID;

/**
 * Durable task deliverable storage (`changes.patch`, `verification.json`, `summary.md`, `test-results.xml`).
 * Artifacts outlive WarmSandboxPool container recycling, carry canonical SHA-256 integrity digests,
 * enforce execution-epoch fencing on upload, and are tenant-isolated on download.
 */
@Service
public class TaskArtifactService {
    private static final Set<String> ALLOWED_TYPES = Set.of(
            "PATCH", "VERIFICATION_REPORT", "SUMMARY", "TEST_RESULTS"
    );

    public record UploadArtifactRequest(
            String artifactType,
            String filename,
            String contentType,
            String contentText,
            Boolean verified,
            String baseCommit
    ) {}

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

    public TaskArtifactService(TaskArtifactRepository artifactRepo, AgentTaskRepository taskRepo) {
        this.artifactRepo = artifactRepo;
        this.taskRepo = taskRepo;
    }

    @Transactional
    public ArtifactMetadata saveArtifact(String taskId, UploadArtifactRequest req, Long suppliedEpoch) {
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
        if (suppliedEpoch != null && suppliedEpoch < task.getExecutionEpoch()) {
            throw new StaleExecutionEpochException(taskId, suppliedEpoch, task.getExecutionEpoch());
        }

        byte[] bytes = req.contentText().getBytes(StandardCharsets.UTF_8);
        String sha256 = computeSha256Hex(bytes);
        String filename = (req.filename() != null && !req.filename().isBlank())
                ? req.filename().trim()
                : defaultFilename(normType);
        String contentType = (req.contentType() != null && !req.contentType().isBlank())
                ? req.contentType().trim()
                : defaultContentType(normType);

        TaskArtifactEntity entity = artifactRepo.findByTaskIdAndArtifactType(taskId, normType).orElseGet(() -> {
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
        entity.setVerified(Boolean.TRUE.equals(req.verified()));
        entity.setBaseCommit(req.baseCommit() != null && !req.baseCommit().isBlank() ? req.baseCommit().trim() : null);
        entity.setCreatedAt(Instant.now());

        TaskArtifactEntity saved = artifactRepo.save(entity);
        return toMetadata(saved);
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
