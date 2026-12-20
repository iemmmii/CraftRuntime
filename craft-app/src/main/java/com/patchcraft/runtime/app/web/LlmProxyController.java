package com.patchcraft.runtime.app.web;

import com.fasterxml.jackson.databind.JsonNode;
import com.patchcraft.runtime.gateway.LlmGatewayService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * OpenAI-Compatible transparent LLM proxy endpoint matching contracts/llm_proxy_contract.md.
 */
@RestController
@RequestMapping("/v1")
public class LlmProxyController {
    private final LlmGatewayService gatewayService;
    private final TaskOrchestrationService orchestrationService;

    public LlmProxyController(LlmGatewayService gatewayService, TaskOrchestrationService orchestrationService) {
        this.gatewayService = gatewayService;
        this.orchestrationService = orchestrationService;
    }

    @PostMapping("/chat/completions")
    public ResponseEntity<JsonNode> chatCompletions(
            @RequestHeader(value = "X-Task-Id", required = false) String taskId,
            @RequestHeader(value = "X-Tenant-Id", required = false, defaultValue = "default") String tenantId,
            @RequestHeader(value = "X-Agent-Role", required = false) String agentRole,
            @RequestHeader(value = "Authorization", required = false) String authHeader,
            @RequestBody Map<String, Object> body
    ) {
        LlmGatewayService.ProxyResult result = gatewayService.proxyChatCompletion(
                taskId, tenantId, agentRole, authHeader, body);

        if (taskId != null && !taskId.isBlank()) {
            long totalTokens = result.promptTokens() + result.completionTokens();
            if (totalTokens > 0 || result.estimatedCostUsd() > 0.0) {
                orchestrationService.recordTokenUsage(taskId, totalTokens, result.estimatedCostUsd());
            }
        }

        return ResponseEntity.ok()
                .header("X-Craft-Routed-Model", result.resolvedModel())
                .header("X-Craft-Used-Fallback", String.valueOf(result.usedFallback()))
                .header("X-Craft-Estimated-Cost-Usd", String.format("%.6f", result.estimatedCostUsd()))
                .body(result.responseBody());
    }
}
