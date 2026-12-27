package com.patchcraft.runtime.orchestrator.entity;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "tenant_policy")
public class TenantPolicyEntity {
    @Id
    @Column(name = "tenant_id", length = 64)
    private String tenantId;

    @Column(name = "plan_tier", nullable = false, length = 32)
    private String planTier = "STANDARD";

    @Column(name = "enabled", nullable = false)
    private boolean enabled = true;

    @Column(name = "max_active_tasks", nullable = false)
    private int maxActiveTasks = 64;

    @Column(name = "max_token_budget_per_task", nullable = false)
    private long maxTokenBudgetPerTask = 1_000_000L;

    @Column(name = "rpm_limit", nullable = false)
    private int rpmLimit = 60;

    @Column(name = "monthly_budget_usd", nullable = false)
    private double monthlyBudgetUsd = 0.0;

    @Column(name = "allowed_models_csv", columnDefinition = "TEXT")
    private String allowedModelsCsv;

    @Column(name = "webhook_signing_secret", length = 128)
    private String webhookSigningSecret;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @PrePersist
    @PreUpdate
    void touch() {
        updatedAt = Instant.now();
    }

    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    public String getPlanTier() { return planTier; }
    public void setPlanTier(String planTier) { this.planTier = planTier; }
    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public int getMaxActiveTasks() { return maxActiveTasks; }
    public void setMaxActiveTasks(int maxActiveTasks) { this.maxActiveTasks = maxActiveTasks; }
    public long getMaxTokenBudgetPerTask() { return maxTokenBudgetPerTask; }
    public void setMaxTokenBudgetPerTask(long maxTokenBudgetPerTask) { this.maxTokenBudgetPerTask = maxTokenBudgetPerTask; }
    public int getRpmLimit() { return rpmLimit; }
    public void setRpmLimit(int rpmLimit) { this.rpmLimit = rpmLimit; }
    public double getMonthlyBudgetUsd() { return monthlyBudgetUsd; }
    public void setMonthlyBudgetUsd(double monthlyBudgetUsd) { this.monthlyBudgetUsd = monthlyBudgetUsd; }
    public String getAllowedModelsCsv() { return allowedModelsCsv; }
    public void setAllowedModelsCsv(String allowedModelsCsv) { this.allowedModelsCsv = allowedModelsCsv; }
    public String getWebhookSigningSecret() { return webhookSigningSecret; }
    public void setWebhookSigningSecret(String webhookSigningSecret) { this.webhookSigningSecret = webhookSigningSecret; }
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
}
