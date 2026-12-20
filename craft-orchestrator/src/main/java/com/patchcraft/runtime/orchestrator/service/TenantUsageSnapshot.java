package com.patchcraft.runtime.orchestrator.service;

import java.util.Map;

public record TenantUsageSnapshot(
        String tenantId,
        long totalTasks,
        long activeTasks,
        int maxActiveTasks,
        Map<String, Long> tasksByStatus,
        long totalTokensUsed,
        double totalCostUsd
) {}
