package com.patchcraft.runtime.orchestrator.service;

import com.patchcraft.runtime.orchestrator.entity.LlmUsageLedgerEntity;
import com.patchcraft.runtime.orchestrator.repository.LlmUsageLedgerRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Restart-safe LLM FinOps ledger persisting token counts, KV-Cache savings, model routing,
 * fallback ratios, and upstream latency percentiles across all /v1/chat/completions traffic.
 * Stores strictly metadata & usage counters (never raw prompts, completions, or API keys).
 */
@Service
public class LlmUsageLedgerService {
    private final LlmUsageLedgerRepository repo;

    public LlmUsageLedgerService(LlmUsageLedgerRepository repo) {
        this.repo = repo;
    }

    public record BucketBreakdown(
            long calls,
            long promptTokens,
            long completionTokens,
            long cachedTokens,
            double cacheHitRatePct,
            double costUsd,
            double cacheSavingsUsd
    ) {}

    public record FinOpsReport(
            String scope,
            long totalCalls,
            long totalPromptTokens,
            long totalCompletionTokens,
            long totalCachedTokens,
            double cacheHitRatePct,
            double totalCostUsd,
            double totalCacheSavingsUsd,
            long fallbackCalls,
            double fallbackRatePct,
            long avgLatencyMs,
            long p95LatencyMs,
            Map<String, BucketBreakdown> byModel,
            Map<String, BucketBreakdown> byRole
    ) {}

    @Transactional
    public LlmUsageLedgerEntity recordCall(
            String tenantId,
            String taskId,
            String agentRole,
            String requestedModel,
            String routedModel,
            long promptTokens,
            long completionTokens,
            long cachedTokens,
            double costUsd,
            double cacheSavingsUsd,
            long latencyMs,
            boolean usedFallback,
            String traceId
    ) {
        LlmUsageLedgerEntity row = new LlmUsageLedgerEntity();
        row.setTenantId(trimTo(tenantId == null || tenantId.isBlank() ? "default" : tenantId, 64));
        row.setTaskId(taskId != null && !taskId.isBlank() ? trimTo(taskId, 64) : null);
        row.setAgentRole(trimTo(agentRole == null || agentRole.isBlank() ? "executor" : agentRole.toLowerCase(), 32));
        row.setRequestedModel(trimTo(requestedModel == null || requestedModel.isBlank() ? routedModel : requestedModel, 128));
        row.setRoutedModel(trimTo(routedModel == null || routedModel.isBlank() ? "unknown" : routedModel, 128));
        row.setPromptTokens(Math.max(0L, promptTokens));
        row.setCompletionTokens(Math.max(0L, completionTokens));
        row.setCachedTokens(Math.min(Math.max(0L, cachedTokens), Math.max(0L, promptTokens)));
        row.setCostUsd(Math.max(0.0, costUsd));
        row.setCacheSavingsUsd(Math.max(0.0, cacheSavingsUsd));
        row.setLatencyMs(Math.max(0L, latencyMs));
        row.setUsedFallback(usedFallback);
        row.setTraceId(traceId != null && !traceId.isBlank() ? trimTo(traceId, 64) : null);
        row.setCreatedAt(Instant.now());
        return repo.save(row);
    }

    @Transactional(readOnly = true)
    public FinOpsReport getTenantReport(String tenantId) {
        return aggregate("tenant:" + tenantId, repo.findByTenantIdOrderByCreatedAtDesc(tenantId));
    }

    @Transactional(readOnly = true)
    public FinOpsReport getGlobalReport() {
        return aggregate("global", repo.findAll());
    }

    @Transactional(readOnly = true)
    public Map<String, FinOpsReport> getReportsByTenant() {
        Map<String, List<LlmUsageLedgerEntity>> grouped = new LinkedHashMap<>();
        for (LlmUsageLedgerEntity row : repo.findAll()) {
            grouped.computeIfAbsent(row.getTenantId(), k -> new ArrayList<>()).add(row);
        }
        Map<String, FinOpsReport> reports = new LinkedHashMap<>();
        for (Map.Entry<String, List<LlmUsageLedgerEntity>> e : grouped.entrySet()) {
            reports.put(e.getKey(), aggregate("tenant:" + e.getKey(), e.getValue()));
        }
        return reports;
    }

    private FinOpsReport aggregate(String scope, List<LlmUsageLedgerEntity> rows) {
        long totalCalls = rows.size();
        long prompt = 0L;
        long completion = 0L;
        long cached = 0L;
        double cost = 0.0;
        double savings = 0.0;
        long fallbacks = 0L;
        List<Long> latencies = new ArrayList<>(rows.size());

        Map<String, long[]> modelToks = new LinkedHashMap<>();
        Map<String, double[]> modelUsd = new LinkedHashMap<>();
        Map<String, long[]> roleToks = new LinkedHashMap<>();
        Map<String, double[]> roleUsd = new LinkedHashMap<>();

        for (LlmUsageLedgerEntity r : rows) {
            prompt += r.getPromptTokens();
            completion += r.getCompletionTokens();
            cached += r.getCachedTokens();
            cost += r.getCostUsd();
            savings += r.getCacheSavingsUsd();
            if (r.isUsedFallback()) {
                fallbacks++;
            }
            latencies.add(r.getLatencyMs());

            accumulate(modelToks, modelUsd, r.getRoutedModel(), r);
            accumulate(roleToks, roleUsd, r.getAgentRole(), r);
        }

        long avgLatency = 0L;
        long p95Latency = 0L;
        if (!latencies.isEmpty()) {
            Collections.sort(latencies);
            long sumLat = 0L;
            for (long l : latencies) {
                sumLat += l;
            }
            avgLatency = sumLat / latencies.size();
            int idx = (int) Math.ceil(0.95 * latencies.size()) - 1;
            p95Latency = latencies.get(Math.max(0, Math.min(idx, latencies.size() - 1)));
        }

        double cachePct = prompt > 0 ? round2(((double) cached / prompt) * 100.0) : 0.0;
        double fallbackPct = totalCalls > 0 ? round2(((double) fallbacks / totalCalls) * 100.0) : 0.0;

        return new FinOpsReport(
                scope,
                totalCalls,
                prompt,
                completion,
                cached,
                cachePct,
                round6(cost),
                round6(savings),
                fallbacks,
                fallbackPct,
                avgLatency,
                p95Latency,
                buildBreakdowns(modelToks, modelUsd),
                buildBreakdowns(roleToks, roleUsd)
        );
    }

    private static void accumulate(
            Map<String, long[]> toksMap,
            Map<String, double[]> usdMap,
            String key,
            LlmUsageLedgerEntity r
    ) {
        long[] t = toksMap.computeIfAbsent(key, k -> new long[4]);
        t[0] += 1L;
        t[1] += r.getPromptTokens();
        t[2] += r.getCompletionTokens();
        t[3] += r.getCachedTokens();
        double[] u = usdMap.computeIfAbsent(key, k -> new double[2]);
        u[0] += r.getCostUsd();
        u[1] += r.getCacheSavingsUsd();
    }

    private static Map<String, BucketBreakdown> buildBreakdowns(
            Map<String, long[]> toksMap,
            Map<String, double[]> usdMap
    ) {
        Map<String, BucketBreakdown> out = new LinkedHashMap<>();
        for (Map.Entry<String, long[]> e : toksMap.entrySet()) {
            long[] t = e.getValue();
            double[] u = usdMap.get(e.getKey());
            double pct = t[1] > 0 ? round2(((double) t[3] / t[1]) * 100.0) : 0.0;
            out.put(e.getKey(), new BucketBreakdown(t[0], t[1], t[2], t[3], pct, round6(u[0]), round6(u[1])));
        }
        return out;
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    private static double round6(double v) {
        return Math.round(v * 1_000_000.0) / 1_000_000.0;
    }

    private static String trimTo(String s, int maxLen) {
        String clean = s.trim();
        return clean.length() <= maxLen ? clean : clean.substring(0, maxLen);
    }
}
