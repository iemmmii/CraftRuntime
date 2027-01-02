package com.patchcraft.runtime.orchestrator.entity;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "repair_review", indexes = {
        @Index(name = "idx_review_task_created", columnList = "task_id, created_at")
})
public class RepairReviewEntity {
    @Id
    @Column(name = "review_id", length = 64)
    private String reviewId;

    @Column(name = "task_id", nullable = false, length = 64)
    private String taskId;

    @Column(name = "tenant_id", nullable = false, length = 64)
    private String tenantId;

    @Column(name = "patch_sha256", nullable = false, length = 64)
    private String patchSha256;

    @Column(name = "decision", nullable = false, length = 32)
    private String decision;

    @Column(name = "reviewer_id", nullable = false, length = 128)
    private String reviewerId;

    @Column(name = "comment", columnDefinition = "TEXT")
    private String comment;

    @Column(name = "idempotency_key", length = 128)
    private String idempotencyKey;

    @Column(name = "unverified_override", nullable = false)
    private boolean unverifiedOverride;

    @Column(name = "revision_id", length = 64)
    private String revisionId;

    @Column(name = "verification_run_id", length = 64)
    private String verificationRunId;

    @Column(name = "follow_up_task_id", length = 64)
    private String followUpTaskId;

    @Column(name = "follow_up_run_id", length = 64)
    private String followUpRunId;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @PrePersist
    void onCreate() {
        if (createdAt == null) {
            createdAt = Instant.now();
        }
    }

    public String getReviewId() { return reviewId; }
    public void setReviewId(String reviewId) { this.reviewId = reviewId; }
    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    public String getPatchSha256() { return patchSha256; }
    public void setPatchSha256(String patchSha256) { this.patchSha256 = patchSha256; }
    public String getDecision() { return decision; }
    public void setDecision(String decision) { this.decision = decision; }
    public String getReviewerId() { return reviewerId; }
    public void setReviewerId(String reviewerId) { this.reviewerId = reviewerId; }
    public String getComment() { return comment; }
    public void setComment(String comment) { this.comment = comment; }
    public String getIdempotencyKey() { return idempotencyKey; }
    public void setIdempotencyKey(String idempotencyKey) { this.idempotencyKey = idempotencyKey; }
    public boolean isUnverifiedOverride() { return unverifiedOverride; }
    public void setUnverifiedOverride(boolean unverifiedOverride) { this.unverifiedOverride = unverifiedOverride; }
    public String getRevisionId() { return revisionId; }
    public void setRevisionId(String revisionId) { this.revisionId = revisionId; }
    public String getVerificationRunId() { return verificationRunId; }
    public void setVerificationRunId(String verificationRunId) { this.verificationRunId = verificationRunId; }
    public String getFollowUpTaskId() { return followUpTaskId; }
    public void setFollowUpTaskId(String followUpTaskId) { this.followUpTaskId = followUpTaskId; }
    public String getFollowUpRunId() { return followUpRunId; }
    public void setFollowUpRunId(String followUpRunId) { this.followUpRunId = followUpRunId; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}
