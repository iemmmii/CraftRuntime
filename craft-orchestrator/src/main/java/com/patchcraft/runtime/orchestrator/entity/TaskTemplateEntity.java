package com.patchcraft.runtime.orchestrator.entity;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(
        name = "task_template",
        uniqueConstraints = @UniqueConstraint(name = "uk_template_tenant_name", columnNames = {"tenant_id", "name"}),
        indexes = @Index(name = "idx_template_tenant", columnList = "tenant_id")
)
public class TaskTemplateEntity {
    @Id
    @Column(name = "template_id", length = 64, nullable = false)
    private String templateId;

    @Column(name = "tenant_id", length = 64, nullable = false)
    private String tenantId;

    @Column(name = "name", length = 128, nullable = false)
    private String name;

    @Column(name = "description", length = 512)
    private String description;

    @Column(name = "repo_url", length = 512)
    private String repoUrl;

    @Column(name = "problem_template", nullable = false, columnDefinition = "TEXT")
    private String problemTemplate;

    @Column(name = "default_token_budget", nullable = false)
    private long defaultTokenBudget = 100_000L;

    @Column(name = "default_primary_model", length = 128)
    private String defaultPrimaryModel;

    @Column(name = "default_priority", nullable = false)
    private int defaultPriority = 5;

    @Column(name = "default_tags_csv", length = 512)
    private String defaultTagsCsv;

    @Column(name = "default_timeout_seconds")
    private Integer defaultTimeoutSeconds;

    @Column(name = "default_max_retries", nullable = false)
    private int defaultMaxRetries = 0;

    @Column(name = "created_by", length = 128)
    private String createdBy;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public String getTemplateId() { return templateId; }
    public void setTemplateId(String templateId) { this.templateId = templateId; }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    public String getRepoUrl() { return repoUrl; }
    public void setRepoUrl(String repoUrl) { this.repoUrl = repoUrl; }
    public String getProblemTemplate() { return problemTemplate; }
    public void setProblemTemplate(String problemTemplate) { this.problemTemplate = problemTemplate; }
    public long getDefaultTokenBudget() { return defaultTokenBudget; }
    public void setDefaultTokenBudget(long defaultTokenBudget) { this.defaultTokenBudget = defaultTokenBudget; }
    public String getDefaultPrimaryModel() { return defaultPrimaryModel; }
    public void setDefaultPrimaryModel(String defaultPrimaryModel) { this.defaultPrimaryModel = defaultPrimaryModel; }
    public int getDefaultPriority() { return defaultPriority; }
    public void setDefaultPriority(int defaultPriority) { this.defaultPriority = defaultPriority; }
    public String getDefaultTagsCsv() { return defaultTagsCsv; }
    public void setDefaultTagsCsv(String defaultTagsCsv) { this.defaultTagsCsv = defaultTagsCsv; }
    public Integer getDefaultTimeoutSeconds() { return defaultTimeoutSeconds; }
    public void setDefaultTimeoutSeconds(Integer defaultTimeoutSeconds) { this.defaultTimeoutSeconds = defaultTimeoutSeconds; }
    public int getDefaultMaxRetries() { return defaultMaxRetries; }
    public void setDefaultMaxRetries(int defaultMaxRetries) { this.defaultMaxRetries = defaultMaxRetries; }
    public String getCreatedBy() { return createdBy; }
    public void setCreatedBy(String createdBy) { this.createdBy = createdBy; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
}
