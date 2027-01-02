package com.patchcraft.runtime.orchestrator.entity;

import jakarta.persistence.*;

import java.time.Instant;

/**
 * Immutable candidate patch revision (V1, V2, ...) linked to a task and parent revision (Flyway V18; F28, F40).
 * Every historical revision retains its full patch text, SHA-256, base_commit, and diff-from-parent
 * so reviewers can independently inspect, compare, and download V1 and V2 after sandbox recycling.
 */
@Entity
@Table(name = "repair_revision", uniqueConstraints = {
        @UniqueConstraint(name = "uk_revision_task_no", columnNames = {"task_id", "revision_no"})
})
public class RepairRevisionEntity {
    @Id
    @Column(name = "revision_id", length = 64)
    private String revisionId;

    @Column(name = "task_id", nullable = false, length = 64)
    private String taskId;

    @Column(name = "tenant_id", nullable = false, length = 64)
    private String tenantId;

    @Column(name = "revision_no", nullable = false)
    private int revisionNo;

    @Column(name = "parent_revision_id", length = 64)
    private String parentRevisionId;

    @Column(name = "execution_epoch", nullable = false)
    private long executionEpoch = 0L;

    @Column(name = "base_commit", length = 64)
    private String baseCommit;

    @Column(name = "patch_sha256", nullable = false, length = 64)
    private String patchSha256;

    @Column(name = "filename", nullable = false, length = 128)
    private String filename;

    @Column(name = "patch_text", nullable = false, columnDefinition = "TEXT")
    private String patchText;

    @Column(name = "diff_from_parent", columnDefinition = "TEXT")
    private String diffFromParent;

    @Column(name = "verified", nullable = false)
    private boolean verified = false;

    @Column(name = "current_verification_run_id", length = 64)
    private String currentVerificationRunId;

    @Column(name = "trigger_reason", nullable = false, length = 64)
    private String triggerReason = "INITIAL";

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @PrePersist
    void onCreate() {
        if (createdAt == null) createdAt = Instant.now();
    }

    public String getRevisionId() { return revisionId; }
    public void setRevisionId(String revisionId) { this.revisionId = revisionId; }
    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    public int getRevisionNo() { return revisionNo; }
    public void setRevisionNo(int revisionNo) { this.revisionNo = revisionNo; }
    public String getParentRevisionId() { return parentRevisionId; }
    public void setParentRevisionId(String parentRevisionId) { this.parentRevisionId = parentRevisionId; }
    public long getExecutionEpoch() { return executionEpoch; }
    public void setExecutionEpoch(long executionEpoch) { this.executionEpoch = executionEpoch; }
    public String getBaseCommit() { return baseCommit; }
    public void setBaseCommit(String baseCommit) { this.baseCommit = baseCommit; }
    public String getPatchSha256() { return patchSha256; }
    public void setPatchSha256(String patchSha256) { this.patchSha256 = patchSha256; }
    public String getFilename() { return filename; }
    public void setFilename(String filename) { this.filename = filename; }
    public String getPatchText() { return patchText; }
    public void setPatchText(String patchText) { this.patchText = patchText; }
    public String getDiffFromParent() { return diffFromParent; }
    public void setDiffFromParent(String diffFromParent) { this.diffFromParent = diffFromParent; }
    public boolean isVerified() { return verified; }
    public void setVerified(boolean verified) { this.verified = verified; }
    public String getCurrentVerificationRunId() { return currentVerificationRunId; }
    public void setCurrentVerificationRunId(String currentVerificationRunId) { this.currentVerificationRunId = currentVerificationRunId; }
    public String getTriggerReason() { return triggerReason; }
    public void setTriggerReason(String triggerReason) { this.triggerReason = triggerReason; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}
