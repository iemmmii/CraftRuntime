package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity;
import com.patchcraft.runtime.orchestrator.outbox.WebhookOutboxService;
import com.patchcraft.runtime.orchestrator.service.SystemAnalyticsSnapshot;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.registry.McpRegistryEntity;
import com.patchcraft.runtime.registry.McpRegistryService;
import com.patchcraft.runtime.sandbox.SandboxPoolMetrics;
import com.patchcraft.runtime.sandbox.WarmSandboxPool;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
public class RegistryAndMetricsController {
    private final McpRegistryService registryService;
    private final WarmSandboxPool sandboxPool;
    private final WebhookOutboxService outboxService;
    private final TaskOrchestrationService orchestrationService;

    public RegistryAndMetricsController(
            McpRegistryService registryService,
            WarmSandboxPool sandboxPool,
            WebhookOutboxService outboxService,
            TaskOrchestrationService orchestrationService
    ) {
        this.registryService = registryService;
        this.sandboxPool = sandboxPool;
        this.outboxService = outboxService;
        this.orchestrationService = orchestrationService;
    }

    @PostMapping(value = "/api/registry/mcp", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    public McpRegistryEntity registerMcp(@RequestBody String manifestJson) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to register global MCP manifests");
            }
        });
        return registryService.registerManifest(manifestJson);
    }

    @GetMapping("/api/registry/mcp")
    public List<McpRegistryEntity> listActiveMcp() {
        return registryService.listActiveManifests();
    }

    @GetMapping("/api/system/sandbox-pool")
    public SandboxPoolMetrics sandboxPoolMetrics() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect sandbox pool metrics");
            }
        });
        return sandboxPool.metrics();
    }

    @GetMapping("/api/system/outbox")
    public List<WebhookOutboxEntity> recentOutboxDeliveries() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect global webhook outbox");
            }
        });
        return outboxService.listRecent();
    }

    @PostMapping("/api/system/outbox/{outboxId}/replay")
    public WebhookOutboxEntity replayOutboxDeadLetter(@PathVariable Long outboxId) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to replay dead-letter outbox entries");
            }
        });
        return outboxService.replayDeadLetter(outboxId);
    }

    @GetMapping("/api/system/analytics")
    public SystemAnalyticsSnapshot systemAnalytics() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect system analytics");
            }
        });
        return orchestrationService.getSystemAnalytics();
    }

    @PostMapping("/api/system/watchdog/sweep")
    public Map<String, Object> triggerWatchdogSweep() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to trigger watchdog sweep");
            }
        });
        int staleTasks = orchestrationService.recoverStaleActiveTasks();
        int expiredApprovals = orchestrationService.expireStaleApprovals();
        int reapedContainers = sandboxPool.reapExpiredAndZombieContainers();
        return Map.of(
                "staleTasksRecovered", staleTasks,
                "expiredApprovalsCancelled", expiredApprovals,
                "containersReaped", reapedContainers
        );
    }
}
