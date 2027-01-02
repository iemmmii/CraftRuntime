package com.patchcraft.runtime.orchestrator.entity;

import jakarta.persistence.*;

import java.time.Instant;

/**
 * First-class verification run record bound to a specific task, repair revision (or baseline),
 * patch SHA-256, base_commit, and verification policy (Flyway V18; F34, F40).
 * Consecutive re-verifications on the same patch create distinct runs so late reports from an
 * older run archive cleanly without overwriting the active run's verdict.
 */
@Entity
@Table(name = "verification_run")
public class VerificationRunEntity {
    @Id
    @Column(name = "run_id", length = 64)
    private String runId;

    @Column(name = "task_id", nullable = false, length = 64)
    private String taskId;

    @Column(name = "tenant_id", nullable = false, length = 64)
    private String tenantId;

    @Column(name = "revision_id", length = 64)
    private String revisionId;

    @Column(name = "patch_sha256", length = 64)
    private String patchSha256;

    @Column(name = "base_commit", length = 64)
    private String baseCommit;

    @Column(name = "verification_mode", nullable = false, length = 32)
    private String verificationMode;

    @Column(name = "verify_command", length = 512)
    private String verifyCommand;

    @Column(name = "regression_command", length = 512)
    private String regressionCommand;

    @Column(name = "status", nullable = false, length = 32)
    private String status = "PENDING";

    @Column(name = "verified", nullable = false)
    private boolean verified = false;

    @Column(name = "outcome_category", length = 64)
    private String outcomeCategory;

    @Column(name = "baseline_reproduced")
    private Boolean baselineReproduced;

    @Column(name = "isolation_mode", length = 64)
    private String isolationMode;

    @Column(name = "pre_test_exit_code")
    private Integer preTestExitCode;

    @Column(name = "post_test_exit_code")
    private Integer postTestExitCode;

    @Column(name = "regression_exit_code")
    private Integer regressionExitCode;

    @Column(name = "report_json", columnDefinition = "TEXT")
    private String reportJson;

    @Column(name = "trigger_source", nullable = false, length = 64)
    private String triggerSource = "WORKER";

    @Column(name = "is_current_run", nullable = false)
    private boolean currentRun = true;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @PrePersist
    void onCreate() {
        if (createdAt == null) createdAt = Instant.now();
    }

    public String getRunId() { return runId; }
    public void setRunId(String runId) { this.runId = runId; }
    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    public String getRevisionId() { return revisionId; }
    public void setRevisionId(String revisionId) { this.revisionId = revisionId; }
    public String getPatchSha256() { return patchSha256; }
    public void setPatchSha256(String patchSha256) { this.patchSha256 = patchSha256; }
    public String getBaseCommit() { return baseCommit; }
    public void setBaseCommit(String baseCommit) { this.baseCommit = baseCommit; }
    public String getVerificationMode() { return verificationMode; }
    public void setVerificationMode(String verificationMode) { this.verificationMode = verificationMode; }
    public String getVerifyCommand() { return verifyCommand; }
    public void setVerifyCommand(String verifyCommand) { this.verifyCommand = verifyCommand; }
    public String getRegressionCommand() { return regressionCommand; }
    public void setRegressionCommand(String regressionCommand) { this.regressionCommand = regressionCommand; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public boolean isVerified() { return verified; }
    public void setVerified(boolean verified) { this.verified = verified; }
    public String getOutcomeCategory() { return outcomeCategory; }
    public void setOutcomeCategory(String outcomeCategory) { this.outcomeCategory = outcomeCategory; }
    public Boolean getBaselineReproduced() { return baselineReproduced; }
    public void setBaselineReproduced(Boolean baselineReproduced) { this.baselineReproduced = baselineReproduced; }
    public String getIsolationMode() { return isolationMode; }
    public void setIsolationMode(String isolationMode) { this.isolationMode = isolationMode; }
    public Integer getPreTestExitCode() { return preTestExitCode; }
    public void setPreTestExitCode(Integer preTestExitCode) { this.preTestExitCode = preTestExitCode; }
    public Integer getPostTestExitCode() { return postTestExitCode; }
    public void setPostTestExitCode(Integer postTestExitCode) { this.postTestExitCode = postTestExitCode; }
    public Integer getRegressionExitCode() { return regressionExitCode; }
    public void setRegressionExitCode(Integer regressionExitCode) { this.regressionExitCode = regressionExitCode; }
    public String getReportJson() { return reportJson; }
    public void setReportJson(String reportJson) { this.reportJson = reportJson; }
    public String getTriggerSource() { return triggerSource; }
    public void setTriggerSource(String triggerSource) { this.triggerSource = triggerSource; }
    public boolean isCurrentRun() { return currentRun; }
    public void setCurrentRun(boolean currentRun) { this.currentRun = currentRun; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
    public Instant getCompletedAt() { return completedAt; }
    public void setCompletedAt(Instant completedAt) { this.completedAt = completedAt; }
}
