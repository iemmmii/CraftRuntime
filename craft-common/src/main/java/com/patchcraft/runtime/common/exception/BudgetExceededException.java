package com.patchcraft.runtime.common.exception;

public class BudgetExceededException extends CraftRuntimeException {
    private final String taskId;
    private final long tokensUsed;
    private final long tokenBudget;

    public BudgetExceededException(String taskId, long tokensUsed, long tokenBudget) {
        super("Token budget exceeded for task " + taskId + ": used=" + tokensUsed + ", budget=" + tokenBudget);
        this.taskId = taskId;
        this.tokensUsed = tokensUsed;
        this.tokenBudget = tokenBudget;
    }

    public String getTaskId() {
        return taskId;
    }

    public long getTokensUsed() {
        return tokensUsed;
    }

    public long getTokenBudget() {
        return tokenBudget;
    }
}
