package com.patchcraft.runtime.app.web;

import com.fasterxml.jackson.databind.JsonNode;
import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.common.exception.BudgetExceededException;
import com.patchcraft.runtime.common.exception.TenantSuspendedException;
import com.patchcraft.runtime.gateway.LlmGatewayProperties;
import com.patchcraft.runtime.gateway.LlmGatewayService;
import com.patchcraft.runtime.orchestrator.service.LlmUsageLedgerService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.orchestrator.service.TenantPolicyService;
import org.slf4j.MDC;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * OpenAI-Compatible transparent LLM proxy endpoint matching contracts/llm_proxy_contract.md.
 * Binds effective tenant identity to authenticated JWT principals when present to prevent
 * rate-limit bucket spoofing via forged X-Tenant-Id headers.
 */
@RestController
@RequestMapping("/v1")
public class LlmProxyController {
    private final LlmGatewayService gatewayService;
    private final LlmGatewayProperties gatewayProperties;
    private final TaskOrchestrationService orchestrationService;
    private final TenantPolicyService tenantPolicyService;
    private final LlmUsageLedgerService usageLedgerService;

    public LlmProxyController(
            LlmGatewayService gatewayService,
            LlmGatewayProperties gatewayProperties,
            TaskOrchestrationService orchestrationService,
            TenantPolicyService tenantPolicyService,
            LlmUsageLedgerService usageLedgerService
    ) {
        this.gatewayService = gatewayService;
        this.gatewayProperties = gatewayProperties;
        this.orchestrationService = orchestrationService;
        this.tenantPolicyService = tenantPolicyService;
        this.usageLedgerService = usageLedgerService;
    }

    @GetMapping("/models")
    public Map<String, Object> listModels() {
        List<Map<String, Object>> models = new ArrayList<>();
        String primary = gatewayProperties.getPrimaryModel();
        String fast = gatewayProperties.getFastModel();
        models.add(Map.of(
                "id", primary,
                "object", "model",
                "owned_by", "craft-runtime",
                "craft_role", "primary"
        ));
        if (fast != null && !fast.isBlank() && !fast.equals(primary)) {
            models.add(Map.of(
                    "id", fast,
                    "object", "model",
                    "owned_by", "craft-runtime",
                    "craft_role", "fast"
            ));
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("object", "list");
        body.put("data", models);
        return body;
    }

    @PostMapping("/chat/completions")
    public ResponseEntity<JsonNode> chatCompletions(
            @RequestHeader(value = "X-Task-Id", required = false) String taskId,
            @RequestHeader(value = "X-Tenant-Id", required = false, defaultValue = "default") String tenantId,
            @RequestHeader(value = "X-Agent-Role", required = false) String agentRole,
            @RequestHeader(value = "Authorization", required = false) String authHeader,
            @RequestBody Map<String, Object> body
    ) {
        // Anti-spoofing: non-admin JWT callers cannot impersonate another tenant's rate-limit bucket or task
        String effectiveTenantId = TenantContext.current()
                .filter(p -> !p.isAdmin())
                .map(p -> p.tenantId())
                .orElse(tenantId);
        if (taskId != null && !taskId.isBlank() && TenantContext.current().isPresent()) {
            TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        }

        TenantPolicyService.EffectiveTenantPolicy policy = tenantPolicyService.getEffectivePolicy(effectiveTenantId);
        if (!policy.enabled()) {
            throw new TenantSuspendedException(effectiveTenantId, "Tenant '" + effectiveTenantId + "' is suspended by policy");
        }
        String requestedModel = body.get("model") instanceof String s ? s : gatewayProperties.getPrimaryModel();
        if (!policy.isModelAllowed(requestedModel)) {
            throw new TenantContext.TenantAccessDeniedException(
                    "Model '" + requestedModel + "' is not permitted for tenant '" + effectiveTenantId + "'");
        }
        if (policy.monthlyBudgetUsd() > 0.0) {
            double spentUsd = orchestrationService.getTenantCumulativeCostUsd(effectiveTenantId);
            if (spentUsd >= policy.monthlyBudgetUsd()) {
                throw new BudgetExceededException(
                        taskId != null ? taskId : ("tenant:" + effectiveTenantId),
                        Math.round(spentUsd * 1_000_000L),
                        Math.round(policy.monthlyBudgetUsd() * 1_000_000L)
                );
            }
        }

        LlmGatewayService.ProxyResult result = gatewayService.proxyChatCompletion(
                taskId, effectiveTenantId, agentRole, authHeader, body, policy.rpmLimit());

        if (taskId != null && !taskId.isBlank()) {
            long totalTokens = result.promptTokens() + result.completionTokens();
            if (totalTokens > 0 || result.estimatedCostUsd() > 0.0) {
                orchestrationService.recordTokenUsage(taskId, totalTokens, result.estimatedCostUsd());
            }
        }
        usageLedgerService.recordCall(
                effectiveTenantId,
                taskId,
                agentRole,
                requestedModel,
                result.resolvedModel(),
                result.promptTokens(),
                result.completionTokens(),
                result.cachedTokens(),
                result.estimatedCostUsd(),
                result.cacheSavingsUsd(),
                result.latencyMs(),
                result.usedFallback(),
                MDC.get("traceId")
        );

        double cacheHitPct = result.promptTokens() > 0
                ? (result.cachedTokens() * 100.0) / result.promptTokens()
                : 0.0;
        return ResponseEntity.ok()
                .header("X-Craft-Routed-Model", result.resolvedModel())
                .header("X-Craft-Used-Fallback", String.valueOf(result.usedFallback()))
                .header("X-Craft-Estimated-Cost-Usd", String.format("%.6f", result.estimatedCostUsd()))
                .header("X-Craft-Cache-Hit-Pct", String.format("%.1f", cacheHitPct))
                .header("X-Craft-Latency-Ms", String.valueOf(result.latencyMs()))
                .body(result.responseBody());
    }
}
