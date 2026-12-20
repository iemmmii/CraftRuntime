package com.patchcraft.runtime.app.config;

import com.patchcraft.runtime.gateway.LlmGatewayService;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus;
import com.patchcraft.runtime.orchestrator.repository.WebhookOutboxRepository;
import com.patchcraft.runtime.sandbox.SandboxPoolMetrics;
import com.patchcraft.runtime.sandbox.WarmSandboxPool;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Custom Spring Boot Actuator HealthIndicator for K8s readiness/observability probes.
 * Exposes live WarmSandboxPool saturation, Resilience4j LLM CircuitBreaker state, and Outbox DLQ depth.
 */
@Component("craftRuntime")
public class CraftRuntimeHealthIndicator implements HealthIndicator {
    private final WarmSandboxPool sandboxPool;
    private final LlmGatewayService gatewayService;
    private final WebhookOutboxRepository outboxRepo;
    private final DrainStateManager drainStateManager;

    public CraftRuntimeHealthIndicator(
            WarmSandboxPool sandboxPool,
            LlmGatewayService gatewayService,
            WebhookOutboxRepository outboxRepo,
            DrainStateManager drainStateManager
    ) {
        this.sandboxPool = sandboxPool;
        this.gatewayService = gatewayService;
        this.outboxRepo = outboxRepo;
        this.drainStateManager = drainStateManager;
    }

    @Override
    public Health health() {
        SandboxPoolMetrics pool = sandboxPool.metrics();
        LlmGatewayService.GatewayHealthSnapshot gw = gatewayService.getGatewayHealth();
        long deadLetters = outboxRepo.countByStatus(WebhookOutboxStatus.DEAD_LETTER);
        boolean draining = drainStateManager.isDraining();

        double utilizationPct = pool.maxTotal() > 0
                ? Math.round((pool.activeLeaseCount() * 1000.0) / pool.maxTotal()) / 10.0
                : 0.0;

        Map<String, Object> poolDetails = new LinkedHashMap<>();
        poolDetails.put("warmIdle", pool.warmIdleCount());
        poolDetails.put("activeLeases", pool.activeLeaseCount());
        poolDetails.put("maxTotal", pool.maxTotal());
        poolDetails.put("utilizationPct", utilizationPct);

        Map<String, Object> gwDetails = new LinkedHashMap<>();
        gwDetails.put("circuitBreakerState", gw.circuitBreakerState());
        gwDetails.put("totalRequests", gw.totalRequests());
        gwDetails.put("totalFallbacks", gw.totalFallbacks());
        gwDetails.put("fallbackConfigured", gw.fallbackConfigured());

        boolean degraded = "OPEN".equals(gw.circuitBreakerState()) && !gw.fallbackConfigured();
        Health.Builder builder = draining
                ? Health.outOfService()
                : (degraded ? Health.status("DEGRADED") : Health.up());
        return builder
                .withDetail("draining", draining)
                .withDetail("sandboxPool", poolDetails)
                .withDetail("llmGateway", gwDetails)
                .withDetail("outboxDeadLetters", deadLetters)
                .build();
    }
}
