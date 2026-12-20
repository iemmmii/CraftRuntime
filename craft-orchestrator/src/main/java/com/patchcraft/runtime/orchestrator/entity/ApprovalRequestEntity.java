package com.patchcraft.runtime.orchestrator.entity;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "approval_request", indexes = {
        @Index(name = "idx_approval_status", columnList = "status, created_at"),
        @Index(name = "idx_approval_task", columnList = "task_id")
})
public class ApprovalRequestEntity {
    @Id
    @Column(name = "approval_id", length = 64)
    private String approvalId;

    @Column(name = "task_id", nullable = false, length = 64)
    private String taskId;

    @Column(name = "checkpoint_id", nullable = false, length = 64)
    private String checkpointId;

    @Column(name = "tool_name", nullable = false, length = 64)
    private String toolName;

    @Column(name = "command_preview", nullable = false, columnDefinition = "TEXT")
    private String commandPreview;

    @Column(name = "risk_reason", nullable = false, length = 512)
    private String riskReason;

    @Column(name = "status", nullable = false, length = 32)
    private String status; // PENDING | APPROVED | REJECTED | EXPIRED

    @Column(name = "reviewer_id", length = 64)
    private String reviewerId;

    @Column(name = "decision_json", columnDefinition = "TEXT")
    private String decisionJson;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "decided_at")
    private Instant decidedAt;

    public String getApprovalId() { return approvalId; }
    public void setApprovalId(String approvalId) { this.approvalId = approvalId; }
    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }
    public String getCheckpointId() { return checkpointId; }
    public void setCheckpointId(String checkpointId) { this.checkpointId = checkpointId; }
    public String getToolName() { return toolName; }
    public void setToolName(String toolName) { this.toolName = toolName; }
    public String getCommandPreview() { return commandPreview; }
    public void setCommandPreview(String commandPreview) { this.commandPreview = commandPreview; }
    public String getRiskReason() { return riskReason; }
    public void setRiskReason(String riskReason) { this.riskReason = riskReason; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public String getReviewerId() { return reviewerId; }
    public void setReviewerId(String reviewerId) { this.reviewerId = reviewerId; }
    public String getDecisionJson() { return decisionJson; }
    public void setDecisionJson(String decisionJson) { this.decisionJson = decisionJson; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
    public Instant getDecidedAt() { return decidedAt; }
    public void setDecidedAt(Instant decidedAt) { this.decidedAt = decidedAt; }
}
