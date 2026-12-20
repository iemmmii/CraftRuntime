package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity;
import com.patchcraft.runtime.orchestrator.outbox.WebhookOutboxService;
import com.patchcraft.runtime.registry.McpRegistryEntity;
import com.patchcraft.runtime.registry.McpRegistryService;
import com.patchcraft.runtime.sandbox.SandboxPoolMetrics;
import com.patchcraft.runtime.sandbox.WarmSandboxPool;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
public class RegistryAndMetricsController {
    private final McpRegistryService registryService;
    private final WarmSandboxPool sandboxPool;
    private final WebhookOutboxService outboxService;

    public RegistryAndMetricsController(
            McpRegistryService registryService,
            WarmSandboxPool sandboxPool,
            WebhookOutboxService outboxService
    ) {
        this.registryService = registryService;
        this.sandboxPool = sandboxPool;
        this.outboxService = outboxService;
    }

    @PostMapping(value = "/api/registry/mcp", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    public McpRegistryEntity registerMcp(@RequestBody String manifestJson) {
        return registryService.registerManifest(manifestJson);
    }

    @GetMapping("/api/registry/mcp")
    public List<McpRegistryEntity> listActiveMcp() {
        return registryService.listActiveManifests();
    }

    @GetMapping("/api/system/sandbox-pool")
    public SandboxPoolMetrics sandboxPoolMetrics() {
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
}
