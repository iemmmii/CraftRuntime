package com.patchcraft.runtime.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.client.HttpClientErrorException;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Transparent OpenAI-Compatible LLM Gateway enforcing:
 * 1. Per-tenant Token Bucket rate limiting (HTTP 429)
 * 2. Per-task atomic Token Budget enforcement (HTTP 402)
 * 3. Role-based model routing (X-Agent-Role: planner/executor vs subagent/compressor)
 * 4. Resilience4j CircuitBreaker + Retry + fallback upstream routing
 * 5. Micrometer/OpenTelemetry token & cache-hit observability counters
 */
public class LlmGatewayService {
    private static final Logger log = LoggerFactory.getLogger(LlmGatewayService.class);

    private final LlmGatewayProperties props;
    private final RoleBasedModelRouter router;
    private final TenantRateLimiter rateLimiter;
    private final TaskBudgetTracker budgetTracker;
    private final UpstreamLlmClient upstreamClient;
    private final CircuitBreaker primaryCircuitBreaker;
    private final Retry primaryRetry;
    private final Counter requestCounter;
    private final Counter fallbackCounter;
    private final Counter promptTokenCounter;
    private final Counter completionTokenCounter;
    private final Counter cachedTokenCounter;
    private final Timer upstreamLatencyTimer;

    public LlmGatewayService(
            LlmGatewayProperties props,
            RoleBasedModelRouter router,
            TenantRateLimiter rateLimiter,
            TaskBudgetTracker budgetTracker,
            UpstreamLlmClient upstreamClient,
            MeterRegistry meterRegistry
    ) {
        this.props = props;
        this.router = router;
        this.rateLimiter = rateLimiter;
        this.budgetTracker = budgetTracker;
        this.upstreamClient = upstreamClient;

        CircuitBreakerConfig cbCfg = CircuitBreakerConfig.custom()
                .failureRateThreshold(50.0f)
                .minimumNumberOfCalls(4)
                .slidingWindowSize(8)
                .waitDurationInOpenState(Duration.ofSeconds(30))
                .ignoreExceptions(HttpClientErrorException.class)
                .build();
        this.primaryCircuitBreaker = CircuitBreaker.of("craft-llm-primary", cbCfg);

        RetryConfig retryCfg = RetryConfig.custom()
                .maxAttempts(2)
                .waitDuration(Duration.ofMillis(100))
                .retryOnException(LlmGatewayService::isRetryableUpstreamError)
                .build();
        this.primaryRetry = Retry.of("craft-llm-retry", retryCfg);

        this.requestCounter = meterRegistry.counter("craft.llm.requests");
        this.fallbackCounter = meterRegistry.counter("craft.llm.fallbacks");
        this.promptTokenCounter = meterRegistry.counter("craft.llm.tokens.prompt");
        this.completionTokenCounter = meterRegistry.counter("craft.llm.tokens.completion");
        this.cachedTokenCounter = meterRegistry.counter("craft.llm.tokens.cached");
        this.upstreamLatencyTimer = Timer.builder("craft.llm.upstream.latency")
                .description("Upstream LLM chat completion round-trip latency")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);
    }

    public record GatewayHealthSnapshot(
            String circuitBreakerState,
            float failureRatePct,
            int bufferedCalls,
            long totalRequests,
            long totalFallbacks,
            boolean fallbackConfigured,
            String primaryModel,
            String fastModel
    ) {}

    public GatewayHealthSnapshot getGatewayHealth() {
        CircuitBreaker.Metrics cbMetrics = primaryCircuitBreaker.getMetrics();
        return new GatewayHealthSnapshot(
                primaryCircuitBreaker.getState().name(),
                cbMetrics.getFailureRate(),
                cbMetrics.getNumberOfBufferedCalls(),
                Math.round(requestCounter.count()),
                Math.round(fallbackCounter.count()),
                props.getFallbackBaseUrl() != null && !props.getFallbackBaseUrl().isBlank(),
                props.getPrimaryModel(),
                props.getFastModel()
        );
    }

    /**
     * Operator recovery hook: resets the primary Resilience4j circuit breaker to CLOSED and clears
     * its sliding window metrics after upstream outage recovery.
     */
    public GatewayHealthSnapshot resetCircuitBreaker() {
        primaryCircuitBreaker.reset();
        return getGatewayHealth();
    }

    public ProxyResult proxyChatCompletion(
            String taskId,
            String tenantId,
            String agentRole,
            String authHeader,
            Map<String, Object> rawRequestBody
    ) {
        return proxyChatCompletion(taskId, tenantId, agentRole, authHeader, rawRequestBody, null);
    }

    public ProxyResult proxyChatCompletion(
            String taskId,
            String tenantId,
            String agentRole,
            String authHeader,
            Map<String, Object> rawRequestBody,
            Integer tenantRpmOverride
    ) {
        requestCounter.increment();
        int rpmOverride = (tenantRpmOverride != null && tenantRpmOverride > 0) ? tenantRpmOverride : 0;
        TenantRateLimiter.RateLimitStatus rlStatus = rateLimiter.checkAndConsumeWithStatus(tenantId, rpmOverride);
        budgetTracker.assertWithinBudget(taskId);

        Map<String, Object> routedBody = new LinkedHashMap<>(rawRequestBody);
        String requestedModel = rawRequestBody.get("model") instanceof String s ? s : null;
        String resolvedModel = router.resolveModel(agentRole, requestedModel);
        routedBody.put("model", resolvedModel);

        String effectiveKey = resolveApiKey(authHeader);

        long startNs = System.nanoTime();
        JsonNode response;
        boolean usedFallback = false;
        try {
            Supplier<JsonNode> call = () -> upstreamClient.chatCompletions(props.getUpstreamBaseUrl(), effectiveKey, routedBody);
            Supplier<JsonNode> decorated = Retry.decorateSupplier(
                    primaryRetry,
                    CircuitBreaker.decorateSupplier(primaryCircuitBreaker, call)
            );
            response = decorated.get();
        } catch (RuntimeException primaryEx) {
            boolean shouldFallback = !(primaryEx instanceof HttpClientErrorException clientEx)
                    || clientEx.getStatusCode().value() == 429;
            if (shouldFallback && props.getFallbackBaseUrl() != null && !props.getFallbackBaseUrl().isBlank()) {
                log.warn("Primary LLM upstream failed for task {}, switching to fallback: {}", taskId, primaryEx.getMessage());
                fallbackCounter.increment();
                usedFallback = true;
                response = upstreamClient.chatCompletions(props.getFallbackBaseUrl(), effectiveKey, routedBody);
            } else {
                throw primaryEx;
            }
        }
        long elapsedNs = Math.max(0L, System.nanoTime() - startNs);
        upstreamLatencyTimer.record(Duration.ofNanos(elapsedNs));
        long latencyMs = elapsedNs / 1_000_000L;

        long promptTokens = 0;
        long completionTokens = 0;
        long cachedTokens = 0;
        if (response != null && response.has("usage")) {
            JsonNode usage = response.get("usage");
            promptTokens = usage.path("prompt_tokens").asLong(0);
            completionTokens = usage.path("completion_tokens").asLong(0);
            cachedTokens = usage.path("prompt_tokens_details").path("cached_tokens").asLong(0);
            if (cachedTokens == 0L) {
                // DeepSeek / OpenAI-compatible top-level prompt cache hit fallback
                cachedTokens = usage.path("prompt_cache_hit_tokens").asLong(0);
            }
            promptTokenCounter.increment(promptTokens);
            completionTokenCounter.increment(completionTokens);
            cachedTokenCounter.increment(cachedTokens);
            budgetTracker.recordUsage(taskId, promptTokens, completionTokens, cachedTokens);
        }

        double estimatedCostUsd = estimateCostUsd(promptTokens, completionTokens, cachedTokens);
        double cacheSavingsUsd = estimateCacheSavingsUsd(promptTokens, cachedTokens);
        return new ProxyResult(
                response,
                resolvedModel,
                usedFallback,
                promptTokens,
                completionTokens,
                cachedTokens,
                estimatedCostUsd,
                cacheSavingsUsd,
                latencyMs,
                rlStatus.limit(),
                rlStatus.remaining()
        );
    }

    public double estimateCacheSavingsUsd(long promptTokens, long cachedTokens) {
        long safeCached = Math.min(Math.max(0L, cachedTokens), Math.max(0L, promptTokens));
        double deltaPerMillion = Math.max(0.0, props.getUncachedPromptCostPerMillion() - props.getCachedPromptCostPerMillion());
        double saved = (safeCached / 1_000_000.0) * deltaPerMillion;
        return Math.round(saved * 1_000_000.0) / 1_000_000.0;
    }

    public double estimateCostUsd(long promptTokens, long completionTokens, long cachedTokens) {
        long safeCached = Math.min(Math.max(0L, cachedTokens), Math.max(0L, promptTokens));
        long uncachedPrompt = Math.max(0L, promptTokens - safeCached);
        double cost = (uncachedPrompt / 1_000_000.0) * props.getUncachedPromptCostPerMillion()
                + (safeCached / 1_000_000.0) * props.getCachedPromptCostPerMillion()
                + (Math.max(0L, completionTokens) / 1_000_000.0) * props.getCompletionCostPerMillion();
        return Math.round(cost * 1_000_000.0) / 1_000_000.0;
    }

    public CircuitBreaker.State getPrimaryCircuitState() {
        return primaryCircuitBreaker.getState();
    }

    private static boolean isRetryableUpstreamError(Throwable ex) {
        if (ex instanceof CallNotPermittedException) {
            // Circuit breaker is OPEN: short-circuit immediately to fallback without sleeping/retrying
            return false;
        }
        if (ex instanceof HttpClientErrorException clientEx) {
            // Only retry 429 rate limits; never retry 400/401/403/404 client errors
            return clientEx.getStatusCode().value() == 429;
        }
        return true;
    }

    private String resolveApiKey(String authHeader) {
        if (props.getApiKey() != null && !props.getApiKey().isBlank()) {
            return props.getApiKey();
        }
        if (authHeader != null && authHeader.startsWith("Bearer ")) {
            return authHeader.substring("Bearer ".length()).trim();
        }
        return "";
    }

    public record ProxyResult(
            JsonNode responseBody,
            String resolvedModel,
            boolean usedFallback,
            long promptTokens,
            long completionTokens,
            long cachedTokens,
            double estimatedCostUsd,
            double cacheSavingsUsd,
            long latencyMs,
            int rateLimitRequests,
            int rateLimitRemaining
    ) {
        public ProxyResult(
                JsonNode responseBody,
                String resolvedModel,
                boolean usedFallback,
                long promptTokens,
                long completionTokens,
                long cachedTokens,
                double estimatedCostUsd,
                double cacheSavingsUsd,
                long latencyMs
        ) {
            this(responseBody, resolvedModel, usedFallback, promptTokens, completionTokens, cachedTokens,
                    estimatedCostUsd, cacheSavingsUsd, latencyMs, -1, -1);
        }

        public ProxyResult(
                JsonNode responseBody,
                String resolvedModel,
                boolean usedFallback,
                long promptTokens,
                long completionTokens,
                long cachedTokens,
                double estimatedCostUsd
        ) {
            this(responseBody, resolvedModel, usedFallback, promptTokens, completionTokens, cachedTokens, estimatedCostUsd, 0.0, 0L);
        }
    }
}
