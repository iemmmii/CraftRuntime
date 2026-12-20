package com.patchcraft.runtime.gateway;

import com.patchcraft.runtime.common.exception.BudgetExceededException;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Atomic per-task token budget guard throwing BudgetExceededException (HTTP 402) when exhausted.
 * Supports lazy persistence hydration via {@link BudgetHydrator} so hard 402 budget ceilings survive
 * control-plane restarts and multi-replica failovers without resetting counters to zero.
 */
public class TaskBudgetTracker {

    public record BudgetSnapshot(long tokenBudget, long tokensUsed) {}

    @FunctionalInterface
    public interface BudgetHydrator {
        Optional<BudgetSnapshot> load(String taskId);
    }

    private final long defaultBudget;
    private final BudgetHydrator hydrator;
    private final ConcurrentHashMap<String, Long> budgets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> usedTokens = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> cachedTokens = new ConcurrentHashMap<>();

    public TaskBudgetTracker(long defaultBudget) {
        this(defaultBudget, taskId -> Optional.empty());
    }

    public TaskBudgetTracker(long defaultBudget, BudgetHydrator hydrator) {
        this.defaultBudget = defaultBudget;
        this.hydrator = hydrator != null ? hydrator : (taskId -> Optional.empty());
    }

    public void setBudget(String taskId, long tokenBudget) {
        if (taskId != null && !taskId.isBlank() && tokenBudget > 0) {
            budgets.put(taskId, tokenBudget);
        }
    }

    public void evictTask(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            return;
        }
        budgets.remove(taskId);
        usedTokens.remove(taskId);
        cachedTokens.remove(taskId);
    }

    public boolean isTracked(String taskId) {
        return taskId != null && (budgets.containsKey(taskId) || usedTokens.containsKey(taskId));
    }

    public void assertWithinBudget(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            return;
        }
        AtomicLong counter = getOrHydrateCounter(taskId);
        long budget = budgets.getOrDefault(taskId, defaultBudget);
        long used = counter.get();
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
        return getOrHydrateCounter(taskId)
                .addAndGet(Math.max(0, promptTokens) + Math.max(0, completionTokens));
    }

    public long getUsedTokens(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            return 0L;
        }
        return getOrHydrateCounter(taskId).get();
    }

    public long getCachedTokens(String taskId) {
        AtomicLong counter = cachedTokens.get(taskId);
        return counter == null ? 0L : counter.get();
    }

    private AtomicLong getOrHydrateCounter(String taskId) {
        return usedTokens.computeIfAbsent(taskId, id -> {
            Optional<BudgetSnapshot> snapshot = hydrator.load(id);
            if (snapshot.isPresent()) {
                BudgetSnapshot snap = snapshot.get();
                if (snap.tokenBudget() > 0) {
                    budgets.putIfAbsent(id, snap.tokenBudget());
                }
                return new AtomicLong(Math.max(0L, snap.tokensUsed()));
            }
            return new AtomicLong(0L);
        });
    }
}
