package com.patchcraft.runtime.orchestrator.entity;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(
        name = "task_artifact",
        uniqueConstraints = @UniqueConstraint(name = "uk_artifact_task_type", columnNames = {"task_id", "artifact_type"}),
        indexes = @Index(name = "idx_artifact_task", columnList = "task_id, created_at")
)
public class TaskArtifactEntity {
    @Id
    @Column(name = "artifact_id", length = 64, nullable = false)
    private String artifactId;

    @Column(name = "task_id", length = 64, nullable = false)
    private String taskId;

    @Column(name = "tenant_id", length = 64, nullable = false)
    private String tenantId;

    @Column(name = "artifact_type", length = 32, nullable = false)
    private String artifactType;

    @Column(name = "filename", length = 128, nullable = false)
    private String filename;

    @Column(name = "content_type", length = 64, nullable = false)
    private String contentType;

    @Column(name = "content_text", nullable = false, columnDefinition = "TEXT")
    private String contentText;

    @Column(name = "sha256_checksum", length = 64, nullable = false)
    private String sha256Checksum;

    @Column(name = "size_bytes", nullable = false)
    private long sizeBytes;

    @Column(name = "verified", nullable = false)
    private boolean verified;

    @Column(name = "base_commit", length = 64)
    private String baseCommit;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    public String getArtifactId() { return artifactId; }
    public void setArtifactId(String artifactId) { this.artifactId = artifactId; }
    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    public String getArtifactType() { return artifactType; }
    public void setArtifactType(String artifactType) { this.artifactType = artifactType; }
    public String getFilename() { return filename; }
    public void setFilename(String filename) { this.filename = filename; }
    public String getContentType() { return contentType; }
    public void setContentType(String contentType) { this.contentType = contentType; }
    public String getContentText() { return contentText; }
    public void setContentText(String contentText) { this.contentText = contentText; }
    public String getSha256Checksum() { return sha256Checksum; }
    public void setSha256Checksum(String sha256Checksum) { this.sha256Checksum = sha256Checksum; }
    public long getSizeBytes() { return sizeBytes; }
    public void setSizeBytes(long sizeBytes) { this.sizeBytes = sizeBytes; }
    public boolean isVerified() { return verified; }
    public void setVerified(boolean verified) { this.verified = verified; }
    public String getBaseCommit() { return baseCommit; }
    public void setBaseCommit(String baseCommit) { this.baseCommit = baseCommit; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}
