package com.patchcraft.runtime.app.web;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.common.exception.BudgetExceededException;
import com.patchcraft.runtime.common.exception.TenantSuspendedException;
import com.patchcraft.runtime.gateway.LlmGatewayProperties;
import com.patchcraft.runtime.gateway.LlmGatewayService;
import com.patchcraft.runtime.orchestrator.service.LlmUsageLedgerService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.orchestrator.service.TenantPolicyService;
import org.slf4j.MDC;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * OpenAI-Compatible transparent LLM proxy endpoint matching contracts/llm_proxy_contract.md.
 * Supports both standard JSON responses and OpenAI `stream: true` Server-Sent Events (`text/event-stream`)
 * while preserving Resilience4j Retry/CircuitBreaker fallback, exact 402 budget checks, and Flyway V8
 * FinOps ledger persistence.
 */
@RestController
@RequestMapping("/v1")
public class LlmProxyController {
    private static final int STREAM_CHUNK_CHARS = 48;

    private final LlmGatewayService gatewayService;
    private final LlmGatewayProperties gatewayProperties;
    private final TaskOrchestrationService orchestrationService;
    private final TenantPolicyService tenantPolicyService;
    private final LlmUsageLedgerService usageLedgerService;
    private final ObjectMapper objectMapper;

    public LlmProxyController(
            LlmGatewayService gatewayService,
            LlmGatewayProperties gatewayProperties,
            TaskOrchestrationService orchestrationService,
            TenantPolicyService tenantPolicyService,
            LlmUsageLedgerService usageLedgerService,
            ObjectMapper objectMapper
    ) {
        this.gatewayService = gatewayService;
        this.gatewayProperties = gatewayProperties;
        this.orchestrationService = orchestrationService;
        this.tenantPolicyService = tenantPolicyService;
        this.usageLedgerService = usageLedgerService;
        this.objectMapper = objectMapper;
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
    public ResponseEntity<?> chatCompletions(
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

        boolean streamRequested = Boolean.TRUE.equals(body.get("stream"));
        Map<String, Object> upstreamRequest = body;
        if (streamRequested) {
            // Buffer upstream JSON so Resilience4j retry/fallback and exact FinOps token accounting stay lossless
            upstreamRequest = new LinkedHashMap<>(body);
            upstreamRequest.put("stream", false);
            upstreamRequest.remove("stream_options");
        }

        LlmGatewayService.ProxyResult result = gatewayService.proxyChatCompletion(
                taskId, effectiveTenantId, agentRole, authHeader, upstreamRequest, policy.rpmLimit());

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
        ResponseEntity.BodyBuilder responseBuilder = ResponseEntity.ok()
                .header("X-Craft-Routed-Model", result.resolvedModel())
                .header("X-Craft-Used-Fallback", String.valueOf(result.usedFallback()))
                .header("X-Craft-Estimated-Cost-Usd", String.format("%.6f", result.estimatedCostUsd()))
                .header("X-Craft-Cache-Hit-Pct", String.format("%.1f", cacheHitPct))
                .header("X-Craft-Latency-Ms", String.valueOf(result.latencyMs()));
        if (result.rateLimitRequests() > 0) {
            responseBuilder.header("X-RateLimit-Limit-Requests", String.valueOf(result.rateLimitRequests()));
        }
        if (result.rateLimitRemaining() >= 0) {
            responseBuilder.header("X-RateLimit-Remaining-Requests", String.valueOf(result.rateLimitRemaining()));
        }

        if (streamRequested) {
            String ssePayload = formatCompletionAsOpenAiSse(result.responseBody(), result.resolvedModel());
            return responseBuilder
                    .contentType(MediaType.TEXT_EVENT_STREAM)
                    .cacheControl(CacheControl.noCache())
                    .header("X-Craft-Stream-Mode", "buffered-sse")
                    .body(ssePayload);
        }
        return responseBuilder.body(result.responseBody());
    }

    /**
     * Converts a standard OpenAI `chat.completion` JSON payload into spec-compliant
     * `text/event-stream` `chat.completion.chunk` frames terminated by `data: [DONE]`.
     */
    String formatCompletionAsOpenAiSse(JsonNode completion, String fallbackModel) {
        String id = completion != null && completion.path("id").isTextual()
                ? completion.path("id").asText()
                : "chatcmpl-craft-" + Instant.now().toEpochMilli();
        long created = completion != null && completion.path("created").isNumber()
                ? completion.path("created").asLong()
                : Instant.now().getEpochSecond();
        String model = completion != null && completion.path("model").isTextual()
                ? completion.path("model").asText()
                : fallbackModel;

        JsonNode choice = completion != null ? completion.path("choices").path(0) : null;
        JsonNode message = choice != null ? choice.path("message") : null;
        String finishReason = choice != null && choice.path("finish_reason").isTextual()
                ? choice.path("finish_reason").asText()
                : "stop";

        StringBuilder sse = new StringBuilder();
        // 1. Role announcement frame
        appendSseChunk(sse, id, created, model, Map.of("role", "assistant"), null, null);

        // 2. UTF-16 surrogate-safe content chunks
        if (message != null && message.path("content").isTextual()) {
            String content = message.path("content").asText();
            int len = content.length();
            int idx = 0;
            while (idx < len) {
                int end = Math.min(len, idx + STREAM_CHUNK_CHARS);
                if (end < len && Character.isHighSurrogate(content.charAt(end - 1))) {
                    end = Math.min(len, end + 1);
                }
                String slice = content.substring(idx, end);
                appendSseChunk(sse, id, created, model, Map.of("content", slice), null, null);
                idx = end;
            }
        }

        // 3. Tool calls delta frame (if assistant invoked native tools)
        if (message != null && message.path("tool_calls").isArray() && !message.path("tool_calls").isEmpty()) {
            List<Map<String, Object>> indexedCalls = new ArrayList<>();
            int tcIdx = 0;
            for (JsonNode tc : message.path("tool_calls")) {
                Map<String, Object> deltaCall = new LinkedHashMap<>();
                deltaCall.put("index", tcIdx++);
                if (tc.has("id")) {
                    deltaCall.put("id", tc.path("id").asText());
                }
                deltaCall.put("type", tc.path("type").asText("function"));
                if (tc.has("function")) {
                    deltaCall.put("function", tc.get("function"));
                }
                indexedCalls.add(deltaCall);
            }
            appendSseChunk(sse, id, created, model, Map.of("tool_calls", indexedCalls), null, null);
        }

        // 4. Final finish_reason + usage frame
        JsonNode usage = completion != null && completion.has("usage") && !completion.path("usage").isNull()
                ? completion.get("usage")
                : null;
        appendSseChunk(sse, id, created, model, Map.of(), finishReason, usage);

        // 5. OpenAI SSE terminator
        sse.append("data: [DONE]\n\n");
        return sse.toString();
    }

    private void appendSseChunk(
            StringBuilder sse,
            String id,
            long created,
            String model,
            Map<String, Object> delta,
            String finishReason,
            JsonNode usage
    ) {
        Map<String, Object> choiceObj = new LinkedHashMap<>();
        choiceObj.put("index", 0);
        choiceObj.put("delta", delta);
        choiceObj.put("finish_reason", finishReason);

        Map<String, Object> chunk = new LinkedHashMap<>();
        chunk.put("id", id);
        chunk.put("object", "chat.completion.chunk");
        chunk.put("created", created);
        chunk.put("model", model);
        chunk.put("choices", List.of(choiceObj));
        if (usage != null) {
            chunk.put("usage", usage);
        }
        try {
            sse.append("data: ").append(objectMapper.writeValueAsString(chunk)).append("\n\n");
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize OpenAI SSE chunk", e);
        }
    }
}
