package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.app.config.DrainStateManager;
import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.gateway.LlmGatewayProperties;
import com.patchcraft.runtime.gateway.LlmGatewayService;
import com.patchcraft.runtime.gateway.RoleBasedModelRouter;
import com.patchcraft.runtime.orchestrator.entity.AuditLogEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity;
import com.patchcraft.runtime.orchestrator.outbox.WebhookOutboxService;
import com.patchcraft.runtime.orchestrator.service.AuditLogService;
import com.patchcraft.runtime.orchestrator.service.LlmUsageLedgerService;
import com.patchcraft.runtime.orchestrator.service.SystemAnalyticsSnapshot;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.orchestrator.service.TelemetryMaintenanceService;
import com.patchcraft.runtime.orchestrator.service.TenantApiKeyService;
import com.patchcraft.runtime.orchestrator.service.TenantPolicyService;
import com.patchcraft.runtime.orchestrator.service.TenantQuotaAlertService;
import com.patchcraft.runtime.orchestrator.service.TenantUsageSnapshot;
import com.patchcraft.runtime.orchestrator.service.WorkerRegistryService;
import com.patchcraft.runtime.registry.McpRegistryEntity;
import com.patchcraft.runtime.registry.McpRegistryService;
import com.patchcraft.runtime.sandbox.SandboxPoolMetrics;
import com.patchcraft.runtime.sandbox.WarmSandboxPool;
import org.springframework.data.domain.Page;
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
    private final AuditLogService auditLogService;
    private final LlmGatewayService gatewayService;
    private final DrainStateManager drainStateManager;
    private final TenantPolicyService tenantPolicyService;
    private final TelemetryMaintenanceService telemetryService;
    private final TenantApiKeyService apiKeyService;
    private final LlmUsageLedgerService llmUsageLedgerService;
    private final TenantQuotaAlertService quotaAlertService;
    private final LlmGatewayProperties gatewayProperties;
    private final RoleBasedModelRouter modelRouter;
    private final WorkerRegistryService workerRegistryService;

    public RegistryAndMetricsController(
            McpRegistryService registryService,
            WarmSandboxPool sandboxPool,
            WebhookOutboxService outboxService,
            TaskOrchestrationService orchestrationService,
            AuditLogService auditLogService,
            LlmGatewayService gatewayService,
            DrainStateManager drainStateManager,
            TenantPolicyService tenantPolicyService,
            TelemetryMaintenanceService telemetryService,
            TenantApiKeyService apiKeyService,
            LlmUsageLedgerService llmUsageLedgerService,
            TenantQuotaAlertService quotaAlertService,
            LlmGatewayProperties gatewayProperties,
            RoleBasedModelRouter modelRouter,
            WorkerRegistryService workerRegistryService
    ) {
        this.registryService = registryService;
        this.sandboxPool = sandboxPool;
        this.outboxService = outboxService;
        this.orchestrationService = orchestrationService;
        this.auditLogService = auditLogService;
        this.gatewayService = gatewayService;
        this.drainStateManager = drainStateManager;
        this.tenantPolicyService = tenantPolicyService;
        this.telemetryService = telemetryService;
        this.apiKeyService = apiKeyService;
        this.llmUsageLedgerService = llmUsageLedgerService;
        this.quotaAlertService = quotaAlertService;
        this.gatewayProperties = gatewayProperties;
        this.modelRouter = modelRouter;
        this.workerRegistryService = workerRegistryService;
    }

    @PostMapping(value = "/api/registry/mcp", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    public McpRegistryEntity registerMcp(@RequestBody String manifestJson) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to register global MCP manifests");
            }
        });
        McpRegistryEntity saved = registryService.registerManifest(manifestJson);
        auditLogService.record(
                "system",
                TenantContext.currentActor(),
                "MCP_REGISTERED",
                saved.getServerName() + "@" + saved.getVersion(),
                Map.of("tool_count", saved.getToolCount(), "sha256", saved.getSha256Checksum())
        );
        return saved;
    }

    @GetMapping("/api/registry/mcp")
    public List<McpRegistryEntity> listActiveMcp() {
        return registryService.listActiveManifests();
    }

    @GetMapping("/api/registry/mcp/search")
    public List<McpRegistryEntity> searchActiveMcp(@RequestParam(required = false) String q) {
        return registryService.searchActiveManifests(q);
    }

    @GetMapping("/api/registry/mcp/{serverName}")
    public List<McpRegistryEntity> listMcpVersions(@PathVariable String serverName) {
        return registryService.listVersions(serverName);
    }

    @PostMapping("/api/registry/mcp/{id}/deactivate")
    public McpRegistryEntity deactivateMcp(@PathVariable Long id) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to deactivate global MCP manifests");
            }
        });
        McpRegistryEntity updated = registryService.deactivateManifest(id);
        auditLogService.record(
                "system",
                TenantContext.currentActor(),
                "MCP_DEACTIVATED",
                updated.getServerName() + "@" + updated.getVersion(),
                Map.of("id", updated.getId(), "enabled", updated.isEnabled())
        );
        return updated;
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

    @GetMapping("/api/system/workers")
    public WorkerRegistryService.WorkerFleetSnapshot workerFleet(
            @RequestParam(defaultValue = "60") long staleAfterSeconds,
            @RequestParam(required = false) String capability,
            @RequestParam(required = false) String model,
            @RequestParam(defaultValue = "false") boolean onlyHealthy
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect worker fleet");
            }
        });
        return workerRegistryService.getFleetSnapshot(staleAfterSeconds, capability, model, onlyHealthy);
    }

    @PostMapping("/api/system/workers/{workerId}/drain")
    public WorkerRegistryService.WorkerNodeView setWorkerDrain(
            @PathVariable String workerId,
            @RequestParam(defaultValue = "true") boolean enabled
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to toggle worker drain");
            }
        });
        WorkerRegistryService.WorkerNodeView updated = workerRegistryService.setWorkerDraining(workerId, enabled);
        auditLogService.record(
                "system",
                TenantContext.currentActor(),
                "WORKER_DRAIN_CHANGED",
                workerId,
                Map.of("draining", enabled, "status", updated.status())
        );
        return updated;
    }

    @PostMapping("/api/system/workers/reconcile")
    public WorkerRegistryService.WorkerReconcileReport reconcileWorkerFleet(
            @RequestParam(defaultValue = "60") long staleAfterSeconds,
            @RequestParam(defaultValue = "180") long offlineAfterSeconds,
            @RequestParam(defaultValue = "false") boolean pruneOffline
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to reconcile worker fleet");
            }
        });
        WorkerRegistryService.WorkerReconcileReport report =
                workerRegistryService.reconcileStaleWorkers(staleAfterSeconds, offlineAfterSeconds, pruneOffline);
        auditLogService.record(
                "system",
                TenantContext.currentActor(),
                "WORKER_FLEET_RECONCILED",
                "fleet",
                Map.of(
                        "online", report.onlineWorkers(),
                        "stale", report.staleWorkers(),
                        "offline", report.offlineWorkers(),
                        "pruned", report.prunedWorkers(),
                        "prune_offline", pruneOffline
                )
        );
        return report;
    }

    @PostMapping("/api/system/workers/match")
    public WorkerRegistryService.WorkerPlacementDecision matchBestWorker(
            @RequestBody(required = false) WorkerRegistryService.WorkerMatchRequest req
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to query worker placement");
            }
        });
        return workerRegistryService.selectBestWorker(req);
    }

    @DeleteMapping("/api/system/workers/{workerId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deregisterWorker(@PathVariable String workerId) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to deregister worker");
            }
        });
        workerRegistryService.deregisterWorker(workerId);
        auditLogService.record(
                "system",
                TenantContext.currentActor(),
                "WORKER_DEREGISTERED",
                workerId,
                Map.of()
        );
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

    @GetMapping("/api/system/outbox/summary")
    public WebhookOutboxService.OutboxSummary outboxSummary() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect outbox summary");
            }
        });
        return outboxService.getOutboxSummary();
    }

    @GetMapping("/api/system/outbox/host-health")
    public Map<String, Object> outboxHostHealth() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect outbox host health");
            }
        });
        return Map.of(
                "totalHostCircuitSkips", outboxService.getTotalHostCircuitSkips(),
                "hosts", outboxService.getHostCircuitHealth()
        );
    }

    @PostMapping("/api/system/outbox/host-health/reset")
    public Map<String, Object> resetOutboxHostHealth(@RequestParam(required = false) String hostKey) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to reset outbox host circuit");
            }
        });
        outboxService.resetHostCircuit(hostKey);
        return Map.of(
                "resetTarget", hostKey != null && !hostKey.isBlank() ? hostKey : "ALL",
                "hosts", outboxService.getHostCircuitHealth()
        );
    }

    @GetMapping("/api/system/events/search")
    public Page<com.patchcraft.runtime.orchestrator.entity.AgentEventEntity> searchSystemEvents(
            @RequestParam(required = false) com.patchcraft.runtime.common.contract.EventType eventType,
            @RequestParam(required = false) String taskId,
            @RequestParam(required = false) String traceId,
            @RequestParam(required = false) Integer sinceMinutes,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to search global events");
            }
        });
        return orchestrationService.searchSystemEvents(eventType, taskId, traceId, sinceMinutes, page, size);
    }

    @GetMapping("/api/system/plan-tiers")
    public List<TenantPolicyService.PlanTierPreset> listPlanTierPresets() {
        return tenantPolicyService.listPlanTierPresets();
    }

    @PostMapping("/api/system/outbox/{outboxId}/replay")
    public WebhookOutboxEntity replayOutboxDeadLetter(@PathVariable Long outboxId) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to replay dead-letter outbox entries");
            }
        });
        WebhookOutboxEntity replayed = outboxService.replayDeadLetter(outboxId);
        auditLogService.record(
                "system",
                TenantContext.currentActor(),
                "OUTBOX_REPLAYED",
                String.valueOf(outboxId),
                Map.of("task_id", replayed.getTaskId(), "status", replayed.getStatus().name())
        );
        return replayed;
    }

    public record TestWebhookRequest(String tenantId, String targetUrl) {}

    @PostMapping("/api/system/outbox/test-webhook")
    public WebhookOutboxService.WebhookTestResult testWebhook(@RequestBody TestWebhookRequest req) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to test outbound webhooks");
            }
        });
        if (req == null || req.targetUrl() == null || req.targetUrl().isBlank()) {
            throw new IllegalArgumentException("targetUrl is required");
        }
        WebhookOutboxService.WebhookTestResult res = outboxService.testWebhookDelivery(req.tenantId(), req.targetUrl());
        auditLogService.record(
                req.tenantId() != null && !req.tenantId().isBlank() ? req.tenantId().trim() : "system",
                TenantContext.currentActor(),
                "WEBHOOK_TESTED",
                res.targetUrl(),
                Map.of(
                        "delivered", res.delivered(),
                        "latency_ms", res.latencyMs(),
                        "custom_secret", res.signedWithCustomSecret()
                )
        );
        return res;
    }

    @PostMapping("/api/system/outbox/replay-all-dead-letters")
    public WebhookOutboxService.BatchReplayResult replayAllOutboxDeadLetters(
            @RequestParam(defaultValue = "50") int limit
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to batch replay dead-letter outbox entries");
            }
        });
        WebhookOutboxService.BatchReplayResult res = outboxService.replayAllDeadLetters(limit);
        auditLogService.record(
                "system",
                TenantContext.currentActor(),
                "OUTBOX_BATCH_REPLAYED",
                "dead_letters",
                Map.of("replayed_count", res.replayedCount(), "limit", limit)
        );
        return res;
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

    @GetMapping("/api/system/queue")
    public TaskOrchestrationService.QueueStatusSnapshot queueStatus() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect priority waiting queue");
            }
        });
        return orchestrationService.getQueueStatus();
    }

    @PostMapping("/api/system/queue/promote")
    public Map<String, Object> triggerQueuePromotion() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to trigger queue promotion");
            }
        });
        int promoted = orchestrationService.promoteQueuedPendingTasks();
        var status = orchestrationService.getQueueStatus();
        auditLogService.record(
                "system",
                TenantContext.currentActor(),
                "QUEUE_PROMOTED",
                "cluster",
                Map.of("promoted_count", promoted, "remaining_queued", status.queuedCount())
        );
        return Map.of("promotedCount", promoted, "queueStatus", status);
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
        Map<String, Object> summary = Map.of(
                "staleTasksRecovered", staleTasks,
                "expiredApprovalsCancelled", expiredApprovals,
                "containersReaped", reapedContainers
        );
        auditLogService.record("system", TenantContext.currentActor(), "WATCHDOG_SWEEP", "cluster", summary);
        return summary;
    }

    @GetMapping("/api/tenants/{tenantId}/usage")
    public TenantUsageSnapshot tenantUsage(@PathVariable String tenantId) {
        TenantContext.assertTenantAccess(tenantId);
        return orchestrationService.getTenantUsage(tenantId);
    }

    @GetMapping("/api/tenants/{tenantId}/quota-alerts")
    public TenantQuotaAlertService.TenantQuotaAlertReport tenantQuotaAlerts(@PathVariable String tenantId) {
        TenantContext.assertTenantAccess(tenantId);
        return quotaAlertService.evaluateTenant(tenantId);
    }

    @GetMapping("/api/tenants/{tenantId}/outbox")
    public List<WebhookOutboxEntity> tenantOutboxDeliveries(@PathVariable String tenantId) {
        TenantContext.assertTenantAccess(tenantId);
        List<String> taskIds = orchestrationService.listTasks(tenantId).stream()
                .map(com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity::getTaskId)
                .toList();
        return outboxService.listForTasks(taskIds);
    }

    @PostMapping("/api/tenants/{tenantId}/webhook-secret/rotate")
    public TenantPolicyService.RotatedWebhookSecret rotateTenantWebhookSecret(@PathVariable String tenantId) {
        TenantContext.assertTenantAccess(tenantId);
        TenantPolicyService.RotatedWebhookSecret rotated = tenantPolicyService.rotateWebhookSecret(tenantId);
        // Never write plaintext secret into audit logs!
        auditLogService.record(
                rotated.tenantId(),
                TenantContext.currentActor(),
                "WEBHOOK_SECRET_ROTATED",
                rotated.tenantId(),
                Map.of("secret_prefix", rotated.secretPrefix())
        );
        return rotated;
    }

    @GetMapping("/api/system/alerts")
    public TenantQuotaAlertService.SystemOperationalAlertReport systemOperationalAlerts() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect global operational alerts");
            }
        });
        return quotaAlertService.evaluateSystem(
                drainStateManager.isDraining(),
                gatewayService.getGatewayHealth().circuitBreakerState()
        );
    }

    public record AdmissionCheckRequest(Long tokenBudget, String primaryModel, Boolean queueIfPoolFull) {}

    @PostMapping("/api/tenants/{tenantId}/admission-check")
    public TaskOrchestrationService.AdmissionCheckResult checkTenantAdmission(
            @PathVariable String tenantId,
            @RequestBody(required = false) AdmissionCheckRequest req
    ) {
        TenantContext.assertTenantAccess(tenantId);
        return orchestrationService.simulateTaskAdmission(
                tenantId,
                req != null ? req.tokenBudget() : null,
                req != null ? req.primaryModel() : null,
                req != null && Boolean.TRUE.equals(req.queueIfPoolFull()),
                drainStateManager.isDraining()
        );
    }

    @GetMapping("/api/tenants/{tenantId}/llm-usage")
    public LlmUsageLedgerService.FinOpsReport tenantLlmUsage(@PathVariable String tenantId) {
        TenantContext.assertTenantAccess(tenantId);
        return llmUsageLedgerService.getTenantReport(tenantId);
    }

    @GetMapping("/api/tenants/{tenantId}/finops/by-tag")
    public List<TelemetryMaintenanceService.TagFinOpsEntry> tenantFinOpsByTag(@PathVariable String tenantId) {
        TenantContext.assertTenantAccess(tenantId);
        return telemetryService.getTenantCostByTag(tenantId);
    }

    @GetMapping("/api/tenants/{tenantId}/sla-scorecard")
    public TelemetryMaintenanceService.SlaScorecard tenantSlaScorecard(@PathVariable String tenantId) {
        TenantContext.assertTenantAccess(tenantId);
        return telemetryService.buildSlaScorecard(tenantId);
    }

    @GetMapping("/api/system/sla-scorecard")
    public TelemetryMaintenanceService.SlaScorecard clusterSlaScorecard() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect cluster SLA scorecard");
            }
        });
        return telemetryService.buildSlaScorecard(null);
    }

    @GetMapping("/api/system/llm-usage")
    public LlmUsageLedgerService.FinOpsReport globalLlmUsage() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect global LLM FinOps usage");
            }
        });
        return llmUsageLedgerService.getGlobalReport();
    }

    @GetMapping("/api/system/tenants/leaderboard")
    public List<TaskOrchestrationService.TenantLeaderboardEntry> tenantFinOpsLeaderboard(
            @RequestParam(defaultValue = "cost") String sortBy,
            @RequestParam(defaultValue = "20") int limit
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect tenant FinOps leaderboard");
            }
        });
        return orchestrationService.getTenantLeaderboard(sortBy, limit, llmUsageLedgerService.getReportsByTenant());
    }

    @GetMapping("/api/system/audit")
    public Page<AuditLogEntity> searchAuditLogs(
            @RequestParam(required = false) String tenantId,
            @RequestParam(required = false) String action,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect global audit logs");
            }
        });
        return auditLogService.search(tenantId, action, page, size);
    }

    @GetMapping("/api/system/audit/summary")
    public AuditLogService.AuditSummary auditSummary() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect global audit summary");
            }
        });
        return auditLogService.getSummary();
    }

    @GetMapping(value = "/api/system/audit/export", produces = "application/x-ndjson")
    public org.springframework.http.ResponseEntity<String> exportAuditNdjson(
            @RequestParam(required = false) String tenantId,
            @RequestParam(required = false) String action,
            @RequestParam(defaultValue = "500") int limit
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to export global audit logs");
            }
        });
        AuditLogService.AuditExportBundle bundle = auditLogService.exportNdjson(tenantId, action, limit);
        return org.springframework.http.ResponseEntity.ok()
                .header("X-Craft-Audit-Sha256", bundle.sha256Digest())
                .header("X-Craft-Audit-Count", String.valueOf(bundle.recordCount()))
                .contentType(MediaType.parseMediaType("application/x-ndjson"))
                .body(bundle.ndjsonBody());
    }

    public record GatewayRoutingTable(
            String primaryModel,
            String fastModel,
            Map<String, String> roleRouting,
            String upstreamBaseUrl,
            boolean fallbackConfigured,
            int defaultTenantRpm,
            long defaultTaskTokenBudget,
            double uncachedPromptCostPerMillion,
            double cachedPromptCostPerMillion,
            double completionCostPerMillion
    ) {}

    public record RoutePreviewRequest(String tenantId, String agentRole, String requestedModel) {}

    public record RoutePreviewResult(
            String tenantId,
            String agentRole,
            String requestedModel,
            String routedModel,
            boolean tenantEnabled,
            boolean modelAllowed,
            int effectiveRpmLimit,
            String decision,
            String reason
    ) {}

    @GetMapping("/api/system/gateway/routing-table")
    public GatewayRoutingTable gatewayRoutingTable() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect gateway routing table");
            }
        });
        Map<String, String> roles = new java.util.LinkedHashMap<>();
        roles.put("planner", gatewayProperties.getPrimaryModel());
        roles.put("executor", gatewayProperties.getPrimaryModel());
        roles.put("compressor", gatewayProperties.getFastModel());
        roles.put("subagent", gatewayProperties.getFastModel());
        return new GatewayRoutingTable(
                gatewayProperties.getPrimaryModel(),
                gatewayProperties.getFastModel(),
                roles,
                gatewayProperties.getUpstreamBaseUrl(),
                gatewayProperties.getFallbackBaseUrl() != null && !gatewayProperties.getFallbackBaseUrl().isBlank(),
                gatewayProperties.getTenantRequestsPerMinute(),
                gatewayProperties.getDefaultTaskTokenBudget(),
                gatewayProperties.getUncachedPromptCostPerMillion(),
                gatewayProperties.getCachedPromptCostPerMillion(),
                gatewayProperties.getCompletionCostPerMillion()
        );
    }

    @PostMapping("/api/system/gateway/route-preview")
    public RoutePreviewResult previewGatewayRoute(@RequestBody(required = false) RoutePreviewRequest req) {
        String tid = (req != null && req.tenantId() != null && !req.tenantId().isBlank())
                ? req.tenantId().trim() : "default";
        TenantContext.assertTenantAccess(tid);
        String role = req != null ? req.agentRole() : null;
        String reqModel = req != null ? req.requestedModel() : null;
        String routed = modelRouter.resolveModel(role, reqModel);
        TenantPolicyService.EffectiveTenantPolicy pol = tenantPolicyService.getEffectivePolicy(tid);
        boolean enabled = pol.enabled();
        boolean allowed = enabled && pol.isModelAllowed(routed);
        String decision = !enabled ? "DENY_SUSPENDED" : (allowed ? "ALLOW" : "DENY_MODEL_POLICY");
        String reason = !enabled
                ? "Tenant '" + tid + "' is suspended"
                : (allowed ? "Routed via role '" + (role != null ? role : "default") + "' to " + routed
                        : "Model '" + routed + "' is not in tenant allowedModels policy");
        return new RoutePreviewResult(tid, role, reqModel, routed, enabled, allowed, pol.rpmLimit(), decision, reason);
    }

    @GetMapping("/api/system/gateway-health")
    public LlmGatewayService.GatewayHealthSnapshot gatewayHealth() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect LLM gateway health");
            }
        });
        return gatewayService.getGatewayHealth();
    }

    @PostMapping("/api/system/gateway/circuit-breaker/reset")
    public LlmGatewayService.GatewayHealthSnapshot resetGatewayCircuitBreaker() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to reset LLM gateway circuit breaker");
            }
        });
        LlmGatewayService.GatewayHealthSnapshot snap = gatewayService.resetCircuitBreaker();
        auditLogService.record(
                "system",
                TenantContext.currentActor(),
                "GATEWAY_CB_RESET",
                "craft-llm-primary",
                Map.of("state", snap.circuitBreakerState(), "total_requests", snap.totalRequests())
        );
        return snap;
    }

    @PostMapping("/api/system/drain")
    public Map<String, Object> setDrainMode(@RequestParam(defaultValue = "true") boolean enabled) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to toggle drain mode");
            }
        });
        drainStateManager.setDraining(enabled);
        Map<String, Object> res = Map.of(
                "draining", drainStateManager.isDraining(),
                "activeSandboxes", sandboxPool.metrics().activeLeaseCount()
        );
        auditLogService.record("system", TenantContext.currentActor(), "DRAIN_STATE_CHANGED", "node", res);
        return res;
    }

    @PutMapping("/api/system/tenants/{tenantId}/policy")
    public TenantPolicyService.EffectiveTenantPolicy upsertTenantPolicy(
            @PathVariable String tenantId,
            @RequestBody TenantPolicyService.UpsertPolicyCommand cmd
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to update tenant governance policy");
            }
        });
        TenantPolicyService.EffectiveTenantPolicy updated = tenantPolicyService.upsertPolicy(tenantId, cmd);
        auditLogService.record(
                tenantId,
                TenantContext.currentActor(),
                "TENANT_POLICY_UPDATED",
                tenantId,
                Map.of(
                        "plan_tier", updated.planTier(),
                        "enabled", updated.enabled(),
                        "max_active_tasks", updated.maxActiveTasks(),
                        "monthly_budget_usd", updated.monthlyBudgetUsd()
                )
        );
        return updated;
    }

    @GetMapping("/api/system/tenants/{tenantId}/policy")
    public TenantPolicyService.EffectiveTenantPolicy getTenantPolicy(@PathVariable String tenantId) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to inspect tenant governance policy");
            }
        });
        return tenantPolicyService.getEffectivePolicy(tenantId);
    }

    @GetMapping("/api/system/tenants/policies")
    public List<TenantPolicyService.EffectiveTenantPolicy> listTenantPolicies() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to list tenant governance policies");
            }
        });
        return tenantPolicyService.listCustomPolicies();
    }

    @DeleteMapping("/api/system/tenants/{tenantId}/policy")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteTenantPolicy(@PathVariable String tenantId) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to delete tenant governance policy");
            }
        });
        tenantPolicyService.deletePolicy(tenantId);
        auditLogService.record(tenantId, TenantContext.currentActor(), "TENANT_POLICY_DELETED", tenantId, Map.of());
    }

    @PostMapping("/api/system/maintenance/purge-old-events")
    public TelemetryMaintenanceService.RetentionPurgeReport purgeExpiredTelemetry(
            @RequestParam(defaultValue = "30") int retentionDays,
            @RequestParam(defaultValue = "true") boolean dryRun
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to purge expired telemetry");
            }
        });
        TelemetryMaintenanceService.RetentionPurgeReport report = telemetryService.purgeExpiredTerminalTelemetry(retentionDays, dryRun);
        auditLogService.record(
                "system",
                TenantContext.currentActor(),
                "TELEMETRY_RETENTION_PURGE",
                "cluster",
                Map.of(
                        "dry_run", report.dryRun(),
                        "retention_days", report.retentionDays(),
                        "eligible_tasks", report.eligibleTerminalTasks(),
                        "events_affected", report.eventsAffected(),
                        "checkpoints_affected", report.checkpointsAffected()
                )
        );
        return report;
    }

    @PostMapping("/api/system/tenants/{tenantId}/api-keys")
    @ResponseStatus(HttpStatus.CREATED)
    public TenantApiKeyService.IssuedApiKey issueTenantApiKey(
            @PathVariable String tenantId,
            @RequestBody(required = false) TenantApiKeyService.IssueApiKeyRequest req
    ) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to issue tenant API keys");
            }
        });
        TenantApiKeyService.IssuedApiKey issued = apiKeyService.issueKey(tenantId, req);
        // Never log the plaintext apiKey secret into audit logs!
        auditLogService.record(
                tenantId,
                TenantContext.currentActor(),
                "API_KEY_ISSUED",
                issued.keyId(),
                Map.of("name", issued.name(), "key_prefix", issued.keyPrefix(), "roles", issued.roles())
        );
        return issued;
    }

    @GetMapping("/api/system/tenants/{tenantId}/api-keys")
    public List<TenantApiKeyService.ApiKeyMetadata> listTenantApiKeys(@PathVariable String tenantId) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to list tenant API keys");
            }
        });
        return apiKeyService.listKeysForTenant(tenantId);
    }

    @DeleteMapping("/api/system/api-keys/{keyId}")
    public TenantApiKeyService.ApiKeyMetadata revokeTenantApiKey(@PathVariable String keyId) {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to revoke tenant API keys");
            }
        });
        TenantApiKeyService.ApiKeyMetadata revoked = apiKeyService.revokeKey(keyId);
        auditLogService.record(
                revoked.tenantId(),
                TenantContext.currentActor(),
                "API_KEY_REVOKED",
                revoked.keyId(),
                Map.of("key_prefix", revoked.keyPrefix())
        );
        return revoked;
    }

    /** Admin trigger to redeliver pending/failed post-commit START/RESUME commands (D2; F35-F36). */
    @PostMapping("/api/system/dispatch/retry-pending")
    public Map<String, Object> retryPendingCommandDispatches() {
        TenantContext.current().ifPresent(principal -> {
            if (!principal.isAdmin()) {
                throw new TenantContext.TenantAccessDeniedException("Admin role required to retry pending command dispatches");
            }
        });
        int recovered = orchestrationService.retryPendingCommandDispatches();
        return Map.of("recovered", recovered);
    }
}
