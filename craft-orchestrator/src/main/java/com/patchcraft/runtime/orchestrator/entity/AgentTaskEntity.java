package com.patchcraft.runtime.orchestrator.entity;

import com.patchcraft.runtime.common.contract.RepairVerdict;
import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.common.contract.VerificationConfig;
import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "agent_task", indexes = {
        @Index(name = "idx_task_tenant_created", columnList = "tenant_id, created_at"),
        @Index(name = "idx_task_status", columnList = "status")
})
public class AgentTaskEntity {
    @Id
    @Column(name = "task_id", length = 64)
    private String taskId;

    @Column(name = "tenant_id", nullable = false, length = 64)
    private String tenantId;

    @Column(name = "repo_url", length = 512)
    private String repoUrl;

    @Column(name = "callback_url", length = 512)
    private String callbackUrl;

    @Column(name = "idempotency_key", length = 128)
    private String idempotencyKey;

    @Column(name = "problem_statement", nullable = false, columnDefinition = "TEXT")
    private String problemStatement;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private TaskStatus status;

    @Version
    @Column(name = "version", nullable = false)
    private long version;

    @Column(name = "container_id", length = 128)
    private String containerId;

    @Column(name = "latest_checkpoint_id", length = 64)
    private String latestCheckpointId;

    @Column(name = "parent_task_id", length = 64)
    private String parentTaskId;

    @Column(name = "forked_from_checkpoint_id", length = 64)
    private String forkedFromCheckpointId;

    @Column(name = "token_budget", nullable = false)
    private long tokenBudget = 120_000L;

    @Column(name = "token_used", nullable = false)
    private long tokenUsed = 0L;

    @Column(name = "cost_usd", nullable = false)
    private double costUsd = 0.0;

    @Column(name = "last_seq_id", nullable = false)
    private long lastSeqId = 0L;

    @Column(name = "priority", nullable = false)
    private int priority = 5;

    @Column(name = "tags_csv", length = 256)
    private String tagsCsv;

    @Column(name = "max_retries", nullable = false)
    private int maxRetries = 0;

    @Column(name = "retry_count", nullable = false)
    private int retryCount = 0;

    @Column(name = "timeout_seconds", nullable = false)
    private int timeoutSeconds = 1800;

    @Column(name = "failure_reason", length = 512)
    private String failureReason;

    @Column(name = "requested_model", length = 128)
    private String requestedModel;

    @Column(name = "llm_base_url", length = 512)
    private String llmBaseUrl;

    @Column(name = "policy_json", columnDefinition = "TEXT")
    private String policyJson;

    @Column(name = "execution_epoch", nullable = false)
    private long executionEpoch = 0L;

    @Column(name = "active_worker_id", length = 64)
    private String activeWorkerId;

    @Column(name = "base_commit", length = 64)
    private String baseCommit;

    @Column(name = "verification_mode", nullable = false, length = 32)
    private String verificationMode = VerificationConfig.MODE_OPTIONAL;

    @Column(name = "verify_command", length = 512)
    private String verifyCommand;

    @Column(name = "regression_command", length = 512)
    private String regressionCommand;

    @Enumerated(EnumType.STRING)
    @Column(name = "repair_verdict", length = 32)
    private RepairVerdict repairVerdict;

    @Column(name = "verdict_reason", length = 512)
    private String verdictReason;

    @Column(name = "review_status", nullable = false, length = 32)
    private String reviewStatus = "PENDING_REVIEW";

    @Column(name = "reviewed_patch_sha256", length = 64)
    private String reviewedPatchSha256;

    @Column(name = "reviewed_by", length = 128)
    private String reviewedBy;

    @Column(name = "reviewed_at")
    private Instant reviewedAt;

    @Column(name = "current_revision_id", length = 64)
    private String currentRevisionId;

    @Column(name = "current_verification_run_id", length = 64)
    private String currentVerificationRunId;

    @Column(name = "pending_command_id", length = 64)
    private String pendingCommandId;

    @Column(name = "pending_command_type", length = 32)
    private String pendingCommandType;

    @Column(name = "pending_command_json", columnDefinition = "TEXT")
    private String pendingCommandJson;

    @Column(name = "dispatch_status", nullable = false, length = 32)
    private String dispatchStatus = "DISPATCHED";

    @Column(name = "dispatch_attempts", nullable = false)
    private int dispatchAttempts = 0;

    @Column(name = "last_dispatch_at")
    private Instant lastDispatchAt;

    @Column(name = "last_dispatch_error", length = 512)
    private String lastDispatchError;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        if (createdAt == null) createdAt = now;
        updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        updatedAt = Instant.now();
    }

    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    public String getRepoUrl() { return repoUrl; }
    public void setRepoUrl(String repoUrl) { this.repoUrl = repoUrl; }
    public String getCallbackUrl() { return callbackUrl; }
    public void setCallbackUrl(String callbackUrl) { this.callbackUrl = callbackUrl; }
    public String getIdempotencyKey() { return idempotencyKey; }
    public void setIdempotencyKey(String idempotencyKey) { this.idempotencyKey = idempotencyKey; }
    public String getProblemStatement() { return problemStatement; }
    public void setProblemStatement(String problemStatement) { this.problemStatement = problemStatement; }
    public TaskStatus getStatus() { return status; }
    public void setStatus(TaskStatus status) { this.status = status; }
    public long getVersion() { return version; }
    public void setVersion(long version) { this.version = version; }
    public String getContainerId() { return containerId; }
    public void setContainerId(String containerId) { this.containerId = containerId; }
    public String getLatestCheckpointId() { return latestCheckpointId; }
    public void setLatestCheckpointId(String latestCheckpointId) { this.latestCheckpointId = latestCheckpointId; }
    public String getParentTaskId() { return parentTaskId; }
    public void setParentTaskId(String parentTaskId) { this.parentTaskId = parentTaskId; }
    public String getForkedFromCheckpointId() { return forkedFromCheckpointId; }
    public void setForkedFromCheckpointId(String forkedFromCheckpointId) { this.forkedFromCheckpointId = forkedFromCheckpointId; }
    public long getTokenBudget() { return tokenBudget; }
    public void setTokenBudget(long tokenBudget) { this.tokenBudget = tokenBudget; }
    public long getTokenUsed() { return tokenUsed; }
    public void setTokenUsed(long tokenUsed) { this.tokenUsed = tokenUsed; }
    public double getCostUsd() { return costUsd; }
    public void setCostUsd(double costUsd) { this.costUsd = costUsd; }
    public long getLastSeqId() { return lastSeqId; }
    public void setLastSeqId(long lastSeqId) { this.lastSeqId = lastSeqId; }
    public int getPriority() { return priority; }
    public void setPriority(int priority) { this.priority = priority; }
    public String getTagsCsv() { return tagsCsv; }
    public void setTagsCsv(String tagsCsv) { this.tagsCsv = tagsCsv; }
    public int getMaxRetries() { return maxRetries; }
    public void setMaxRetries(int maxRetries) { this.maxRetries = maxRetries; }
    public int getRetryCount() { return retryCount; }
    public void setRetryCount(int retryCount) { this.retryCount = retryCount; }
    public int getTimeoutSeconds() { return timeoutSeconds; }
    public void setTimeoutSeconds(int timeoutSeconds) { this.timeoutSeconds = timeoutSeconds; }
    public String getFailureReason() { return failureReason; }
    public void setFailureReason(String failureReason) { this.failureReason = failureReason; }
    public String getRequestedModel() { return requestedModel; }
    public void setRequestedModel(String requestedModel) { this.requestedModel = requestedModel; }
    public String getLlmBaseUrl() { return llmBaseUrl; }
    public void setLlmBaseUrl(String llmBaseUrl) { this.llmBaseUrl = llmBaseUrl; }
    public String getPolicyJson() { return policyJson; }
    public void setPolicyJson(String policyJson) { this.policyJson = policyJson; }
    public long getExecutionEpoch() { return executionEpoch; }
    public void setExecutionEpoch(long executionEpoch) { this.executionEpoch = executionEpoch; }
    public String getActiveWorkerId() { return activeWorkerId; }
    public void setActiveWorkerId(String activeWorkerId) { this.activeWorkerId = activeWorkerId; }
    public String getBaseCommit() { return baseCommit; }
    public void setBaseCommit(String baseCommit) { this.baseCommit = baseCommit; }
    public String getVerificationMode() { return verificationMode; }
    public void setVerificationMode(String verificationMode) { this.verificationMode = verificationMode; }
    public String getVerifyCommand() { return verifyCommand; }
    public void setVerifyCommand(String verifyCommand) { this.verifyCommand = verifyCommand; }
    public String getRegressionCommand() { return regressionCommand; }
    public void setRegressionCommand(String regressionCommand) { this.regressionCommand = regressionCommand; }
    public RepairVerdict getRepairVerdict() { return repairVerdict; }
    public void setRepairVerdict(RepairVerdict repairVerdict) { this.repairVerdict = repairVerdict; }
    public String getVerdictReason() { return verdictReason; }
    public void setVerdictReason(String verdictReason) { this.verdictReason = verdictReason; }
    public String getReviewStatus() { return reviewStatus; }
    public void setReviewStatus(String reviewStatus) { this.reviewStatus = reviewStatus; }
    public String getReviewedPatchSha256() { return reviewedPatchSha256; }
    public void setReviewedPatchSha256(String reviewedPatchSha256) { this.reviewedPatchSha256 = reviewedPatchSha256; }
    public String getReviewedBy() { return reviewedBy; }
    public void setReviewedBy(String reviewedBy) { this.reviewedBy = reviewedBy; }
    public Instant getReviewedAt() { return reviewedAt; }
    public void setReviewedAt(Instant reviewedAt) { this.reviewedAt = reviewedAt; }
    public String getCurrentRevisionId() { return currentRevisionId; }
    public void setCurrentRevisionId(String currentRevisionId) { this.currentRevisionId = currentRevisionId; }
    public String getCurrentVerificationRunId() { return currentVerificationRunId; }
    public void setCurrentVerificationRunId(String currentVerificationRunId) { this.currentVerificationRunId = currentVerificationRunId; }
    public String getPendingCommandId() { return pendingCommandId; }
    public void setPendingCommandId(String pendingCommandId) { this.pendingCommandId = pendingCommandId; }
    public String getPendingCommandType() { return pendingCommandType; }
    public void setPendingCommandType(String pendingCommandType) { this.pendingCommandType = pendingCommandType; }
    public String getPendingCommandJson() { return pendingCommandJson; }
    public void setPendingCommandJson(String pendingCommandJson) { this.pendingCommandJson = pendingCommandJson; }
    public String getDispatchStatus() { return dispatchStatus; }
    public void setDispatchStatus(String dispatchStatus) { this.dispatchStatus = dispatchStatus; }
    public int getDispatchAttempts() { return dispatchAttempts; }
    public void setDispatchAttempts(int dispatchAttempts) { this.dispatchAttempts = dispatchAttempts; }
    public Instant getLastDispatchAt() { return lastDispatchAt; }
    public void setLastDispatchAt(Instant lastDispatchAt) { this.lastDispatchAt = lastDispatchAt; }
    public String getLastDispatchError() { return lastDispatchError; }
    public void setLastDispatchError(String lastDispatchError) { this.lastDispatchError = lastDispatchError; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
}
