package com.patchcraft.runtime.gateway;

import com.patchcraft.runtime.common.exception.BudgetExceededException;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Atomic per-task token budget guard throwing BudgetExceededException (HTTP 402) when exhausted.
 */
public class TaskBudgetTracker {
    private final long defaultBudget;
    private final ConcurrentHashMap<String, Long> budgets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> usedTokens = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> cachedTokens = new ConcurrentHashMap<>();

    public TaskBudgetTracker(long defaultBudget) {
        this.defaultBudget = defaultBudget;
    }

    public void setBudget(String taskId, long tokenBudget) {
        if (taskId != null && !taskId.isBlank() && tokenBudget > 0) {
            budgets.put(taskId, tokenBudget);
        }
    }

    public void assertWithinBudget(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            return;
        }
        long budget = budgets.getOrDefault(taskId, defaultBudget);
        long used = usedTokens.computeIfAbsent(taskId, k -> new AtomicLong(0)).get();
        if (used >= budget) {
            throw new BudgetExceededException(taskId, used, budget);
        }
    }

    public long recordUsage(String taskId, long promptTokens, long completionTokens, long cached) {
        if (taskId == null || taskId.isBlank()) {
            return promptTokens + completionTokens;
        }
        if (cached > 0) {
            cachedTokens.computeIfAbsent(taskId, k -> new AtomicLong(0)).addAndGet(cached);
        }
        return usedTokens.computeIfAbsent(taskId, k -> new AtomicLong(0))
                .addAndGet(Math.max(0, promptTokens) + Math.max(0, completionTokens));
    }

    public long getUsedTokens(String taskId) {
        AtomicLong counter = usedTokens.get(taskId);
        return counter == null ? 0L : counter.get();
    }

    public long getCachedTokens(String taskId) {
        AtomicLong counter = cachedTokens.get(taskId);
        return counter == null ? 0L : counter.get();
    }
}
