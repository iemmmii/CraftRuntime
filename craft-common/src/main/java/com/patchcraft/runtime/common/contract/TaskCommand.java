package com.patchcraft.runtime.common.contract;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;

/**
 * Matches contracts/task_command.schema.json (v1.0).
 */
public record TaskCommand(
        @JsonProperty("schema_version") String schemaVersion,
        @JsonProperty("command_type") CommandType commandType,
        @JsonProperty("task_id") String taskId,
        @JsonProperty("tenant_id") String tenantId,
        @JsonProperty("issued_at") Instant issuedAt,
        @JsonProperty("container_id") String containerId,
        @JsonProperty("repo_path") String repoPath,
        @JsonProperty("base_commit") String baseCommit,
        @JsonProperty("verification") VerificationConfig verification,
        @JsonProperty("problem_statement") String problemStatement,
        @JsonProperty("checkpoint_ref") String checkpointRef,
        @JsonProperty("approval_decision") ApprovalDecision approvalDecision,
        @JsonProperty("llm_config") LlmConfig llmConfig,
        @JsonProperty("limits") LimitsConfig limits,
        @JsonProperty("policy") PolicyConfig policy
) {
    public static TaskCommand start(
            String taskId,
            String tenantId,
            String containerId,
            String problemStatement,
            LlmConfig llmConfig,
            LimitsConfig limits,
            PolicyConfig policy
    ) {
        return start(taskId, tenantId, containerId, null, null, problemStatement, llmConfig, limits, policy);
    }

    public static TaskCommand start(
            String taskId,
            String tenantId,
            String containerId,
            String baseCommit,
            VerificationConfig verification,
            String problemStatement,
            LlmConfig llmConfig,
            LimitsConfig limits,
            PolicyConfig policy
    ) {
        return new TaskCommand(
                "1.0",
                CommandType.START,
                taskId,
                tenantId,
                Instant.now(),
                containerId,
                "/workspace",
                baseCommit,
                verification,
                problemStatement,
                null,
                null,
                llmConfig,
                limits != null ? limits : LimitsConfig.defaults(),
                policy != null ? policy : PolicyConfig.defaults()
        );
    }

    public static TaskCommand resume(
            String taskId,
            String tenantId,
            String containerId,
            String checkpointRef,
            ApprovalDecision decision,
            LlmConfig llmConfig,
            LimitsConfig limits,
            PolicyConfig policy
    ) {
        return resume(taskId, tenantId, containerId, null, null, checkpointRef, decision, llmConfig, limits, policy);
    }

    public static TaskCommand resume(
            String taskId,
            String tenantId,
            String containerId,
            String baseCommit,
            VerificationConfig verification,
            String checkpointRef,
            ApprovalDecision decision,
            LlmConfig llmConfig,
            LimitsConfig limits,
            PolicyConfig policy
    ) {
        return new TaskCommand(
                "1.0",
                CommandType.RESUME,
                taskId,
                tenantId,
                Instant.now(),
                containerId,
                "/workspace",
                baseCommit,
                verification,
                null,
                checkpointRef,
                decision,
                llmConfig,
                limits != null ? limits : LimitsConfig.defaults(),
                policy != null ? policy : PolicyConfig.defaults()
        );
    }

    public static TaskCommand cancel(String taskId, String tenantId) {
        return new TaskCommand(
                "1.0",
                CommandType.CANCEL,
                taskId,
                tenantId,
                Instant.now(),
                null,
                "/workspace",
                null,
                null,
                null,
                null,
                null,
                null,
                LimitsConfig.defaults(),
                PolicyConfig.defaults()
        );
    }
}
