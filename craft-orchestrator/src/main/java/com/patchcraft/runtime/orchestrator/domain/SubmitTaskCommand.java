package com.patchcraft.runtime.orchestrator.domain;

import com.patchcraft.runtime.common.contract.PolicyConfig;
import com.patchcraft.runtime.common.contract.VerificationConfig;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;

import java.util.ArrayList;
import java.util.List;

/**
 * Immutable canonical command for submitting a task across ALL entry points (single HTTP, batch HTTP,
 * manual retry, Watchdog auto-retry, Time-Travel fork, template launch, scheduled trigger, GitHub webhook).
 *
 * Eliminates positional parameter-overload drift where secondary entry points silently dropped
 * `baseCommit`, `verificationMode`, `verifyCommand`, `regressionCommand`, model, or policy settings
 * (JAVA_AGENT_REVIEW §3.2 / ARCHITECTURE_REVIEW §3.1 / F21-F22).
 */
public record SubmitTaskCommand(
        String tenantId,
        String repoUrl,
        String problemStatement,
        Long tokenBudget,
        String llmProxyBaseUrl,
        String primaryModel,
        PolicyConfig policy,
        String callbackUrl,
        String idempotencyKey,
        Integer priority,
        List<String> tags,
        boolean queueIfPoolFull,
        Integer maxRetries,
        Integer timeoutSeconds,
        String baseCommit,
        VerificationConfig verification
) {
    public SubmitTaskCommand {
        tags = tags == null ? List.of() : List.copyOf(tags);
        verification = verification == null ? VerificationConfig.optional() : verification;
    }

    public static Builder builder(String tenantId, String problemStatement) {
        return new Builder(tenantId, problemStatement);
    }

    /**
     * Pure inheritance rule for manual retry (`POST /api/tasks/{id}/retry`): preserves repository,
     * immutable `baseCommit`, `verification` policy & commands, LLM routing, policy, callback, SLA,
     * and tags (`+ retry`), applying only explicit user overrides.
     */
    public static SubmitTaskCommand forManualRetry(
            AgentTaskEntity orig,
            PolicyConfig origPolicy,
            Long overrideTokenBudget,
            String overrideInstruction
    ) {
        List<String> origTags = parseCsvTags(orig.getTagsCsv());
        if (!origTags.contains("retry") && origTags.size() < 8) {
            origTags.add("retry");
        }
        String problem = (overrideInstruction != null && !overrideInstruction.isBlank())
                ? (orig.getProblemStatement() + "\n\n[Retry Guidance] " + overrideInstruction.trim())
                : orig.getProblemStatement();
        long requestedBudget = (overrideTokenBudget != null && overrideTokenBudget > 0)
                ? overrideTokenBudget
                : orig.getTokenBudget();

        return new SubmitTaskCommand(
                orig.getTenantId(),
                orig.getRepoUrl(),
                problem,
                requestedBudget,
                orig.getLlmBaseUrl(),
                orig.getRequestedModel(),
                origPolicy,
                orig.getCallbackUrl(),
                null,
                orig.getPriority(),
                origTags,
                false,
                orig.getMaxRetries(),
                orig.getTimeoutSeconds(),
                orig.getBaseCommit(),
                extractVerification(orig)
        );
    }

    /**
     * Pure inheritance rule for Watchdog automatic retry (`recoverStaleActiveTasks`): preserves ALL
     * original execution and verification settings (including `llmBaseUrl`, `requestedModel`, `policy`,
     * `baseCommit`, `verificationMode`, `verifyCommand`, `regressionCommand`) while queueing safely on pool pressure.
     */
    public static SubmitTaskCommand forAutoRetry(AgentTaskEntity orig, PolicyConfig origPolicy) {
        List<String> autoTags = parseCsvTags(orig.getTagsCsv());
        if (!autoTags.contains("auto-retry") && autoTags.size() < 8) {
            autoTags.add("auto-retry");
        }
        return new SubmitTaskCommand(
                orig.getTenantId(),
                orig.getRepoUrl(),
                orig.getProblemStatement(),
                orig.getTokenBudget(),
                orig.getLlmBaseUrl(),
                orig.getRequestedModel(),
                origPolicy,
                orig.getCallbackUrl(),
                null,
                orig.getPriority(),
                autoTags,
                true,
                orig.getMaxRetries(),
                orig.getTimeoutSeconds(),
                orig.getBaseCommit(),
                extractVerification(orig)
        );
    }

    /**
     * Pure inheritance helper for Time-Travel fork (`forkFromCheckpoint`): ensures branched tasks
     * inherit immutable `baseCommit` and full `VerificationConfig` alongside model/policy/SLA settings.
     */
    public static void copyInheritedConfigForFork(
            AgentTaskEntity source,
            AgentTaskEntity target,
            String effectiveModel,
            String effectiveBaseUrl
    ) {
        target.setRequestedModel(effectiveModel);
        target.setLlmBaseUrl(effectiveBaseUrl);
        target.setPolicyJson(source.getPolicyJson());
        target.setCallbackUrl(source.getCallbackUrl());
        target.setPriority(source.getPriority());
        target.setTagsCsv(source.getTagsCsv());
        target.setMaxRetries(source.getMaxRetries());
        target.setTimeoutSeconds(source.getTimeoutSeconds());
        target.setBaseCommit(source.getBaseCommit());
        target.setVerificationMode(VerificationConfig.normalizeMode(source.getVerificationMode()));
        target.setVerifyCommand(source.getVerifyCommand());
        target.setRegressionCommand(source.getRegressionCommand());
    }

    public static VerificationConfig extractVerification(AgentTaskEntity entity) {
        return new VerificationConfig(
                VerificationConfig.normalizeMode(entity.getVerificationMode()),
                entity.getVerifyCommand(),
                entity.getRegressionCommand()
        );
    }

    public static List<String> parseCsvTags(String tagsCsv) {
        List<String> out = new ArrayList<>();
        if (tagsCsv == null || tagsCsv.isBlank()) {
            return out;
        }
        for (String tk : tagsCsv.split(",")) {
            String clean = tk.trim();
            if (!clean.isEmpty()) {
                out.add(clean);
            }
        }
        return out;
    }

    public static final class Builder {
        private final String tenantId;
        private final String problemStatement;
        private String repoUrl;
        private Long tokenBudget;
        private String llmProxyBaseUrl;
        private String primaryModel;
        private PolicyConfig policy;
        private String callbackUrl;
        private String idempotencyKey;
        private Integer priority;
        private List<String> tags = List.of();
        private boolean queueIfPoolFull;
        private Integer maxRetries;
        private Integer timeoutSeconds;
        private String baseCommit;
        private VerificationConfig verification = VerificationConfig.optional();

        private Builder(String tenantId, String problemStatement) {
            this.tenantId = tenantId;
            this.problemStatement = problemStatement;
        }

        public Builder repoUrl(String repoUrl) { this.repoUrl = repoUrl; return this; }
        public Builder tokenBudget(Long tokenBudget) { this.tokenBudget = tokenBudget; return this; }
        public Builder llmProxyBaseUrl(String llmProxyBaseUrl) { this.llmProxyBaseUrl = llmProxyBaseUrl; return this; }
        public Builder primaryModel(String primaryModel) { this.primaryModel = primaryModel; return this; }
        public Builder policy(PolicyConfig policy) { this.policy = policy; return this; }
        public Builder callbackUrl(String callbackUrl) { this.callbackUrl = callbackUrl; return this; }
        public Builder idempotencyKey(String idempotencyKey) { this.idempotencyKey = idempotencyKey; return this; }
        public Builder priority(Integer priority) { this.priority = priority; return this; }
        public Builder tags(List<String> tags) { this.tags = tags != null ? tags : List.of(); return this; }
        public Builder queueIfPoolFull(boolean queueIfPoolFull) { this.queueIfPoolFull = queueIfPoolFull; return this; }
        public Builder maxRetries(Integer maxRetries) { this.maxRetries = maxRetries; return this; }
        public Builder timeoutSeconds(Integer timeoutSeconds) { this.timeoutSeconds = timeoutSeconds; return this; }
        public Builder baseCommit(String baseCommit) { this.baseCommit = baseCommit; return this; }
        public Builder verification(VerificationConfig verification) {
            this.verification = verification != null ? verification : VerificationConfig.optional();
            return this;
        }
        public Builder verification(String mode, String verifyCommand, String regressionCommand) {
            this.verification = new VerificationConfig(mode, verifyCommand, regressionCommand);
            return this;
        }

        public SubmitTaskCommand build() {
            return new SubmitTaskCommand(
                    tenantId, repoUrl, problemStatement, tokenBudget,
                    llmProxyBaseUrl, primaryModel, policy, callbackUrl,
                    idempotencyKey, priority, tags, queueIfPoolFull,
                    maxRetries, timeoutSeconds, baseCommit, verification
            );
        }
    }
}
