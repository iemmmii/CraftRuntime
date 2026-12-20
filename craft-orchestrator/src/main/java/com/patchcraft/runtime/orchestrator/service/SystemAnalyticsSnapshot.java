package com.patchcraft.runtime.orchestrator.service;

import com.patchcraft.runtime.sandbox.SandboxPoolMetrics;

import java.util.Map;

/**
 * Aggregated control-plane telemetry snapshot served by GET /api/system/analytics.
 */
public record SystemAnalyticsSnapshot(
        long totalTasks,
        Map<String, Long> tasksByStatus,
        long totalEvents,
        long totalTokensUsed,
        double totalCostUsd,
        Map<String, Long> outboxByStatus,
        SandboxPoolMetrics sandboxPool
) {}
