package com.patchcraft.runtime.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.common.exception.BudgetExceededException;
import com.patchcraft.runtime.common.exception.RateLimitExceededException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LlmGatewayChaosTest {

    private ObjectMapper mapper;
    private LlmGatewayProperties props;
    private AtomicInteger primaryCalls;
    private AtomicInteger fallbackCalls;
    private AtomicReference<RuntimeException> primaryFailure;
    private LlmGatewayService gateway;
    private TaskBudgetTracker budgetTracker;

    @BeforeEach
    void setUp() {
        mapper = new ObjectMapper();
        props = new LlmGatewayProperties();
        props.setUpstreamBaseUrl("https://primary.deepseek.test");
        props.setFallbackBaseUrl("https://fallback.llm.test");
        props.setPrimaryModel("deepseek-chat");
        props.setFastModel("deepseek-fast");

        primaryCalls = new AtomicInteger();
        fallbackCalls = new AtomicInteger();
        primaryFailure = new AtomicReference<>(null);

        UpstreamLlmClient client = (baseUrl, apiKey, requestBody) -> {
            if (baseUrl.contains("primary")) {
                primaryCalls.incrementAndGet();
                RuntimeException ex = primaryFailure.get();
                if (ex != null) {
                    throw ex;
                }
            } else {
                fallbackCalls.incrementAndGet();
            }
            return mapper.valueToTree(Map.of(
                    "id", "chatcmpl-chaos",
                    "model", requestBody.get("model"),
                    "choices", List.of(Map.of("index", 0, "message", Map.of("role", "assistant", "content", "ok"))),
                    "usage", Map.of(
                            "prompt_tokens", 300,
                            "completion_tokens", 100,
                            "prompt_tokens_details", Map.of("cached_tokens", 200)
                    )
            ));
        };

        budgetTracker = new TaskBudgetTracker(10_000L);
        Clock fixedClock = Clock.fixed(Instant.parse("2026-12-20T12:00:00Z"), ZoneOffset.UTC);
        gateway = new LlmGatewayService(
                props,
                new RoleBasedModelRouter(props),
                new TenantTokenBucketLimiter(20, fixedClock),
                budgetTracker,
                client,
                new SimpleMeterRegistry()
        );
    }

    @Test
    void non429ClientErrorIsNeverRetriedNeverFallsBackAndDoesNotOpenCircuitBreaker() {
        primaryFailure.set(HttpClientErrorException.create(
                HttpStatus.BAD_REQUEST, "Bad Request", null, null, null));

        // Fire 6 consecutive 400 Bad Request errors (exceeding circuit breaker minimumNumberOfCalls=4)
        for (int i = 0; i < 6; i++) {
            assertThatThrownBy(() -> gateway.proxyChatCompletion(
                    "task-400", "tenant-a", "executor", "Bearer k", Map.of("messages", List.of())))
                    .isInstanceOf(HttpClientErrorException.BadRequest.class);
        }

        // Exact 1 call per request (zero retries), zero fallback calls, and circuit stays CLOSED
        assertThat(primaryCalls.get()).isEqualTo(6);
        assertThat(fallbackCalls.get()).isZero();
        assertThat(gateway.getPrimaryCircuitState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void sustained503OutageOpensCircuitBreakerAndShortCircuitsToFallbackWithoutHammeringPrimary() {
        primaryFailure.set(HttpServerErrorException.create(
                HttpStatus.SERVICE_UNAVAILABLE, "Service Unavailable", null, null, null));

        // 2 requests × 2 retry attempts = 4 recorded circuit-breaker failures -> trips breaker to OPEN
        LlmGatewayService.ProxyResult r1 = gateway.proxyChatCompletion(
                "task-503", "tenant-a", "executor", "Bearer k", Map.of("messages", List.of()));
        LlmGatewayService.ProxyResult r2 = gateway.proxyChatCompletion(
                "task-503", "tenant-a", "executor", "Bearer k", Map.of("messages", List.of()));

        assertThat(r1.usedFallback()).isTrue();
        assertThat(r2.usedFallback()).isTrue();
        assertThat(gateway.getPrimaryCircuitState()).isEqualTo(CircuitBreaker.State.OPEN);

        int primaryCallsWhenOpened = primaryCalls.get();
        assertThat(primaryCallsWhenOpened).isEqualTo(4);

        // Next 5 requests MUST short-circuit immediately to fallback with ZERO additional calls to dead primary!
        for (int i = 0; i < 5; i++) {
            LlmGatewayService.ProxyResult res = gateway.proxyChatCompletion(
                    "task-503", "tenant-a", "compressor", "Bearer k", Map.of("messages", List.of()));
            assertThat(res.usedFallback()).isTrue();
            assertThat(res.resolvedModel()).isEqualTo("deepseek-fast");
        }

        assertThat(primaryCalls.get()).isEqualTo(primaryCallsWhenOpened);
        assertThat(fallbackCalls.get()).isEqualTo(7);
    }

    @Test
    void enforcesTenantTokenBucketRateLimitAndPerTaskBudgetExhaustion() {
        // Task budget tightly capped at 400 tokens -> 1st call succeeds (400 tokens), 2nd throws 402 BudgetExceededException
        budgetTracker.setBudget("task-budget", 400L);
        LlmGatewayService.ProxyResult ok = gateway.proxyChatCompletion(
                "task-budget", "tenant-ok", "executor", "Bearer k", Map.of("messages", List.of()));
        assertThat(ok.promptTokens() + ok.completionTokens()).isEqualTo(400L);

        assertThatThrownBy(() -> gateway.proxyChatCompletion(
                "task-budget", "tenant-ok", "executor", "Bearer k", Map.of("messages", List.of())))
                .isInstanceOf(BudgetExceededException.class);

        // Tenant rate limit = 20 RPM on fixed clock -> 20 calls succeed, 21st throws 429 RateLimitExceededException
        for (int i = 0; i < 20; i++) {
            gateway.proxyChatCompletion("task-rl-" + i, "tenant-burst", "executor", "Bearer k", Map.of("messages", List.of()));
        }
        assertThatThrownBy(() -> gateway.proxyChatCompletion(
                "task-rl-21", "tenant-burst", "executor", "Bearer k", Map.of("messages", List.of())))
                .isInstanceOf(RateLimitExceededException.class);
    }
}
