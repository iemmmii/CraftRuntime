package com.patchcraft.runtime.orchestrator.service;

import java.util.Map;

public record TenantUsageSnapshot(
        String tenantId,
        String planTier,
        boolean enabled,
        long totalTasks,
        long activeTasks,
        int maxActiveTasks,
        double monthlyBudgetUsd,
        Map<String, Long> tasksByStatus,
        long totalTokensUsed,
        double totalCostUsd
) {}
