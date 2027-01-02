package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.app.config.DrainStateManager;
import com.patchcraft.runtime.app.security.JwtTokenService;
import com.patchcraft.runtime.app.security.SseTicketService;
import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.common.contract.PolicyConfig;
import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.common.contract.VerificationConfig;
import com.patchcraft.runtime.orchestrator.domain.SubmitTaskCommand;
import com.patchcraft.runtime.gateway.TaskBudgetTracker;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity;
import com.patchcraft.runtime.orchestrator.outbox.WebhookOutboxService;
import com.patchcraft.runtime.orchestrator.service.AuditLogService;
import com.patchcraft.runtime.orchestrator.service.CheckpointSummary;
import com.patchcraft.runtime.orchestrator.service.RepairLifecycleService;
import com.patchcraft.runtime.orchestrator.service.RepairReviewService;
import com.patchcraft.runtime.orchestrator.service.TaskArtifactService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.orchestrator.service.TaskTemplateService;
import com.patchcraft.runtime.orchestrator.service.TelemetryMaintenanceService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.data.domain.Page;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/tasks")
public class TaskController {
    private final TaskOrchestrationService orchestrationService;
    private final TaskBudgetTracker budgetTracker;
    private final WebhookOutboxService outboxService;
    private final AuditLogService auditLogService;
    private final DrainStateManager drainStateManager;
    private final TelemetryMaintenanceService telemetryService;
    private final TaskTemplateService templateService;
    private final SseTicketService sseTicketService;
    private final TaskArtifactService artifactService;
    private final RepairReviewService repairReviewService;
    private final RepairLifecycleService repairLifecycleService;

    public TaskController(
            TaskOrchestrationService orchestrationService,
            TaskBudgetTracker budgetTracker,
            WebhookOutboxService outboxService,
            AuditLogService auditLogService,
            DrainStateManager drainStateManager,
            TelemetryMaintenanceService telemetryService,
            TaskTemplateService templateService,
            SseTicketService sseTicketService,
            TaskArtifactService artifactService,
            RepairReviewService repairReviewService,
            RepairLifecycleService repairLifecycleService
    ) {
        this.orchestrationService = orchestrationService;
        this.budgetTracker = budgetTracker;
        this.outboxService = outboxService;
        this.auditLogService = auditLogService;
        this.drainStateManager = drainStateManager;
        this.telemetryService = telemetryService;
        this.templateService = templateService;
        this.sseTicketService = sseTicketService;
        this.artifactService = artifactService;
        this.repairReviewService = repairReviewService;
        this.repairLifecycleService = repairLifecycleService;
    }

    public record SubmitTaskRequest(
            @NotBlank String tenantId,
            String repoUrl,
            @NotBlank String problemStatement,
            Long tokenBudget,
            String primaryModel,
            PolicyConfig policy,
            String callbackUrl,
            Integer priority,
            List<String> tags,
            Boolean queueIfPoolFull,
            Integer maxRetries,
            Integer timeoutSeconds,
            String baseCommit,
            String verificationMode,
            String verifyCommand,
            String regressionCommand
    ) {}

    public record ForkTaskRequest(
            @NotBlank String checkpointId,
            String overrideInstruction
    ) {}

    public record RetryTaskRequest(
            Long tokenBudget,
            String overrideInstruction
    ) {}

    public record BatchCancelRequest(
            List<String> taskIds,
            String tag
    ) {}

    public record UpdateTaskMetadataRequest(
            Integer priority,
            List<String> tags
    ) {}

    public record BatchSubmitRequest(
            List<SubmitTaskRequest> tasks,
            Boolean continueOnError
    ) {}

    public record BatchSubmitItemResult(
            int index,
            boolean ok,
            String taskId,
            String status,
            String error
    ) {}

    public record BatchSubmitResult(
            int requestedCount,
            int submittedCount,
            int failedCount,
            List<BatchSubmitItemResult> results
    ) {}

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public AgentTaskEntity submitTask(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody SubmitTaskRequest req
    ) {
        TenantContext.assertTenantAccess(req.tenantId());
        if (drainStateManager.isDraining()) {
            throw new DrainStateManager.NodeDrainingException("CraftRuntime node is draining for rolling upgrade");
        }
        AgentTaskEntity task = orchestrationService.submitTask(toSubmitTaskCommand(req, idempotencyKey));
        budgetTracker.setBudget(task.getTaskId(), task.getTokenBudget());
        auditLogService.record(
                task.getTenantId(),
                TenantContext.currentActor(),
                "TASK_SUBMITTED",
                task.getTaskId(),
                Map.of("token_budget", task.getTokenBudget(), "status", task.getStatus().name())
        );
        return task;
    }

    /** Single canonical DTO -> SubmitTaskCommand mapper shared by single & batch submission (F21). */
    static SubmitTaskCommand toSubmitTaskCommand(SubmitTaskRequest req, String idempotencyKey) {
        return SubmitTaskCommand.builder(req.tenantId(), req.problemStatement())
                .repoUrl(req.repoUrl())
                .tokenBudget(req.tokenBudget())
                .primaryModel(req.primaryModel())
                .policy(req.policy())
                .callbackUrl(req.callbackUrl())
                .idempotencyKey(idempotencyKey)
                .priority(req.priority())
                .tags(req.tags())
                .queueIfPoolFull(Boolean.TRUE.equals(req.queueIfPoolFull()))
                .maxRetries(req.maxRetries())
                .timeoutSeconds(req.timeoutSeconds())
                .baseCommit(req.baseCommit())
                .verification(new VerificationConfig(
                        req.verificationMode(), req.verifyCommand(), req.regressionCommand()))
                .build();
    }

    @GetMapping
    public List<AgentTaskEntity> listTasks(@RequestParam(required = false) String tenantId) {
        String effectiveTenantId = TenantContext.current()
                .filter(p -> !p.isAdmin())
                .map(p -> p.tenantId())
                .orElse(tenantId);
        return orchestrationService.listTasks(effectiveTenantId);
    }

    @GetMapping("/search")
    public Page<AgentTaskEntity> searchTasks(
            @RequestParam(required = false) String tenantId,
            @RequestParam(required = false) TaskStatus status,
            @RequestParam(required = false) String q,
            @RequestParam(required = false) String tag,
            @RequestParam(defaultValue = "false") boolean sortByPriority,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size
    ) {
        String effectiveTenantId = TenantContext.current()
                .filter(p -> !p.isAdmin())
                .map(p -> p.tenantId())
                .orElse(tenantId);
        return orchestrationService.searchTasks(effectiveTenantId, status, q, tag, sortByPriority, page, size);
    }

    @GetMapping("/{taskId}")
    public AgentTaskEntity getTask(@PathVariable String taskId) {
        AgentTaskEntity task = orchestrationService.getTask(taskId);
        TenantContext.assertTenantAccess(task.getTenantId());
        return task;
    }

    @GetMapping("/{taskId}/events/history")
    public List<AgentEventEntity> listEventHistory(
            @PathVariable String taskId,
            @RequestParam(defaultValue = "0") long afterSeqId,
            @RequestParam(required = false) EventType eventType
    ) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        return orchestrationService.getEventsAfter(taskId, afterSeqId, eventType);
    }

    @GetMapping(value = "/{taskId}/events/export", produces = "application/x-ndjson")
    public org.springframework.http.ResponseEntity<String> exportEventsNdjson(@PathVariable String taskId) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        List<AgentEventEntity> events = orchestrationService.getEventsAfter(taskId, 0L);
        StringBuilder sb = new StringBuilder();
        for (AgentEventEntity e : events) {
            if (e.getPayloadJson() != null && !e.getPayloadJson().isBlank()) {
                sb.append(e.getPayloadJson().replace("\r", "").replace("\n", " ").trim()).append('\n');
            }
        }
        String safeFile = taskId.replaceAll("[^A-Za-z0-9._-]", "_") + ".events.jsonl";
        return org.springframework.http.ResponseEntity.ok()
                .contentType(MediaType.parseMediaType("application/x-ndjson"))
                .header(org.springframework.http.HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + safeFile + "\"")
                .body(sb.toString());
    }

    @GetMapping("/{taskId}/artifacts")
    public List<TaskArtifactService.ArtifactMetadata> listTaskArtifacts(@PathVariable String taskId) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        return artifactService.listArtifacts(taskId);
    }

    @GetMapping("/{taskId}/artifacts/{artifactType}/download")
    public org.springframework.http.ResponseEntity<String> downloadTaskArtifact(
            @PathVariable String taskId,
            @PathVariable String artifactType
    ) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        var art = artifactService.requireArtifact(taskId, artifactType);
        String safeFile = art.getFilename().replaceAll("[^A-Za-z0-9._-]", "_");
        return org.springframework.http.ResponseEntity.ok()
                .header("X-Craft-Artifact-Sha256", art.getSha256Checksum())
                .header("X-Craft-Artifact-Verified", String.valueOf(art.isVerified()))
                .header(org.springframework.http.HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + safeFile + "\"")
                .contentType(MediaType.parseMediaType(art.getContentType()))
                .body(art.getContentText());
    }

    @GetMapping("/{taskId}/lineage")
    public TaskOrchestrationService.TaskLineageGraph getTaskLineage(@PathVariable String taskId) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        return orchestrationService.getTaskLineage(taskId);
    }

    @PostMapping("/{taskId}/sse-ticket")
    public SseTicketService.SseTicket issueSseTicket(@PathVariable String taskId) {
        AgentTaskEntity task = orchestrationService.getTask(taskId);
        TenantContext.assertTenantAccess(task.getTenantId());
        JwtTokenService.JwtPrincipal principal = TenantContext.current()
                .orElseGet(() -> new JwtTokenService.JwtPrincipal(
                        task.getTenantId(), "dev-console", java.util.Set.of("USER"), null));
        return sseTicketService.issueTicket(taskId, principal);
    }

    @GetMapping(value = "/{taskId}/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamEvents(
            @PathVariable String taskId,
            @RequestHeader(value = "Last-Event-ID", required = false) String lastEventIdHeader,
            @RequestParam(value = "afterSeqId", defaultValue = "0") long afterSeqIdParam
    ) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        long afterSeqId = afterSeqIdParam;
        if (lastEventIdHeader != null && !lastEventIdHeader.isBlank()) {
            try {
                afterSeqId = Long.parseLong(lastEventIdHeader.trim());
            } catch (NumberFormatException ignored) {
                // fallback to query param
            }
        }
        return orchestrationService.streamTaskEvents(taskId, afterSeqId);
    }

    @PostMapping("/{taskId}/fork")
    @ResponseStatus(HttpStatus.CREATED)
    public AgentTaskEntity forkFromCheckpoint(@PathVariable String taskId, @Valid @RequestBody ForkTaskRequest req) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        if (drainStateManager.isDraining()) {
            throw new DrainStateManager.NodeDrainingException("CraftRuntime node is draining for rolling upgrade");
        }
        AgentTaskEntity forked = orchestrationService.forkFromCheckpoint(
                taskId, req.checkpointId(), req.overrideInstruction());
        budgetTracker.setBudget(forked.getTaskId(), forked.getTokenBudget());
        auditLogService.record(
                forked.getTenantId(),
                TenantContext.currentActor(),
                "TASK_FORKED",
                forked.getTaskId(),
                Map.of("parent_task_id", taskId, "checkpoint_id", req.checkpointId())
        );
        return forked;
    }

    @PostMapping("/batch-cancel")
    public TaskOrchestrationService.BatchCancelResult batchCancelTasks(@RequestBody BatchCancelRequest req) {
        String callerTenantId = TenantContext.current().map(p -> p.tenantId()).orElse(null);
        boolean isAdmin = TenantContext.current().map(p -> p.isAdmin()).orElse(true);
        TaskOrchestrationService.BatchCancelResult result = orchestrationService.batchCancelTasks(
                callerTenantId,
                isAdmin,
                req.taskIds(),
                req.tag()
        );
        auditLogService.record(
                callerTenantId != null ? callerTenantId : "system",
                TenantContext.currentActor(),
                "TASKS_BATCH_CANCELLED",
                req.tag() != null ? ("tag:" + req.tag()) : "explicit_ids",
                Map.of(
                        "requested", result.requestedCount(),
                        "cancelled", result.cancelledCount(),
                        "skipped_terminal", result.skippedTerminalCount(),
                        "forbidden", result.forbiddenCount()
                )
        );
        return result;
    }

    @PostMapping("/{taskId}/retry")
    @ResponseStatus(HttpStatus.CREATED)
    public AgentTaskEntity retryTask(
            @PathVariable String taskId,
            @RequestBody(required = false) RetryTaskRequest req
    ) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        if (drainStateManager.isDraining()) {
            throw new DrainStateManager.NodeDrainingException("CraftRuntime node is draining for rolling upgrade");
        }
        AgentTaskEntity retried = orchestrationService.retryTask(
                taskId,
                req != null ? req.tokenBudget() : null,
                req != null ? req.overrideInstruction() : null
        );
        budgetTracker.setBudget(retried.getTaskId(), retried.getTokenBudget());
        auditLogService.record(
                retried.getTenantId(),
                TenantContext.currentActor(),
                "TASK_RETRIED",
                retried.getTaskId(),
                Map.of("parent_task_id", taskId, "priority", retried.getPriority())
        );
        return retried;
    }

    @PostMapping("/batch")
    public BatchSubmitResult submitTaskBatch(@RequestBody BatchSubmitRequest req) {
        if (drainStateManager.isDraining()) {
            throw new DrainStateManager.NodeDrainingException("CraftRuntime node is draining for rolling upgrade");
        }
        if (req == null || req.tasks() == null || req.tasks().isEmpty()) {
            throw new IllegalArgumentException("Batch submission requires a non-empty 'tasks' list");
        }
        if (req.tasks().size() > 25) {
            throw new IllegalArgumentException("Batch submission supports at most 25 tasks per request");
        }
        boolean continueOnError = !Boolean.FALSE.equals(req.continueOnError());
        List<BatchSubmitItemResult> items = new java.util.ArrayList<>();
        int okCount = 0;
        int failCount = 0;
        for (int i = 0; i < req.tasks().size(); i++) {
            SubmitTaskRequest item = req.tasks().get(i);
            try {
                if (item == null || item.tenantId() == null || item.tenantId().isBlank()
                        || item.problemStatement() == null || item.problemStatement().isBlank()) {
                    throw new IllegalArgumentException("Each batch item requires non-blank tenantId and problemStatement");
                }
                TenantContext.assertTenantAccess(item.tenantId());
                AgentTaskEntity created = orchestrationService.submitTask(toSubmitTaskCommand(item, null));
                budgetTracker.setBudget(created.getTaskId(), created.getTokenBudget());
                items.add(new BatchSubmitItemResult(i, true, created.getTaskId(), created.getStatus().name(), null));
                okCount++;
            } catch (RuntimeException ex) {
                if (!continueOnError) {
                    throw ex;
                }
                items.add(new BatchSubmitItemResult(i, false, null, null, ex.getMessage()));
                failCount++;
            }
        }
        auditLogService.record(
                TenantContext.current().map(p -> p.tenantId()).orElse("system"),
                TenantContext.currentActor(),
                "TASKS_BATCH_SUBMITTED",
                "batch:" + req.tasks().size(),
                Map.of("requested", req.tasks().size(), "submitted", okCount, "failed", failCount)
        );
        return new BatchSubmitResult(req.tasks().size(), okCount, failCount, items);
    }

    @PatchMapping("/{taskId}/metadata")
    public AgentTaskEntity updateTaskMetadata(
            @PathVariable String taskId,
            @RequestBody UpdateTaskMetadataRequest req
    ) {
        AgentTaskEntity existing = orchestrationService.getTask(taskId);
        TenantContext.assertTenantAccess(existing.getTenantId());
        AgentTaskEntity updated = orchestrationService.updateTaskMetadata(
                taskId,
                req != null ? req.priority() : null,
                req != null ? req.tags() : null
        );
        auditLogService.record(
                updated.getTenantId(),
                TenantContext.currentActor(),
                "TASK_METADATA_UPDATED",
                taskId,
                Map.of("priority", updated.getPriority(), "tags", updated.getTagsCsv() != null ? updated.getTagsCsv() : "")
        );
        return updated;
    }

    @PostMapping("/{taskId}/cancel")
    public AgentTaskEntity cancelTask(@PathVariable String taskId) {
        AgentTaskEntity existing = orchestrationService.getTask(taskId);
        TenantContext.assertTenantAccess(existing.getTenantId());
        AgentTaskEntity cancelled = orchestrationService.cancelTask(taskId);
        auditLogService.record(
                cancelled.getTenantId(),
                TenantContext.currentActor(),
                "TASK_CANCELLED",
                cancelled.getTaskId(),
                Map.of("status", cancelled.getStatus().name())
        );
        return cancelled;
    }

    @GetMapping("/{taskId}/outbox")
    public List<WebhookOutboxEntity> listTaskOutbox(@PathVariable String taskId) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        return outboxService.listForTask(taskId);
    }

    @GetMapping("/{taskId}/checkpoints")
    public List<CheckpointSummary> listTaskCheckpoints(@PathVariable String taskId) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        return orchestrationService.listCheckpointSummaries(taskId);
    }

    @GetMapping("/{taskId}/bundle")
    public TelemetryMaintenanceService.TaskForensicBundle exportTaskBundle(@PathVariable String taskId) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        return telemetryService.exportTaskBundle(taskId);
    }

    @GetMapping("/{taskId}/report")
    public TelemetryMaintenanceService.TaskExecutionReport taskExecutionReport(@PathVariable String taskId) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        return telemetryService.buildTaskReport(taskId);
    }

    /**
     * Unified repair result details view combining task verdict, parsed diff files/churn,
     * pre/post verification evidence, uncovered risk disclosures, and review history (PROJECT_REVIEW §3.2).
     */
    @GetMapping("/{taskId}/result")
    public RepairReviewService.RepairResultDetailsView getRepairResultDetails(@PathVariable String taskId) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        return repairReviewService.getRepairResultDetails(taskId);
    }

    public record SubmitReviewRequest(
            @NotBlank String decision,
            String expectedPatchSha256,
            String comment,
            Boolean allowUnverifiedOverride,
            Boolean spawnFollowUp
    ) {}

    /**
     * Version-pinned, idempotent, optimistic-locked human review decision on a repair deliverable (§3.2, F28).
     */
    @PostMapping("/{taskId}/review")
    @ResponseStatus(HttpStatus.CREATED)
    public RepairReviewService.ReviewEntryView submitRepairReview(
            @PathVariable String taskId,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody SubmitReviewRequest req
    ) {
        AgentTaskEntity task = orchestrationService.getTask(taskId);
        TenantContext.assertTenantAccess(task.getTenantId());
        String reviewer = TenantContext.currentActor();
        RepairReviewService.ReviewEntryView saved = repairReviewService.submitReviewDecision(
                taskId,
                new RepairReviewService.SubmitReviewCommand(
                        req.decision(),
                        req.expectedPatchSha256(),
                        req.comment(),
                        req.allowUnverifiedOverride(),
                        req.spawnFollowUp()
                ),
                reviewer,
                idempotencyKey
        );
        auditLogService.record(
                task.getTenantId(),
                reviewer,
                "REPAIR_REVIEW_DECIDED",
                taskId,
                Map.of(
                        "review_id", saved.reviewId(),
                        "decision", saved.decision(),
                        "patch_sha256", saved.patchSha256(),
                        "unverified_override", saved.unverifiedOverride()
                )
        );
        return saved;
    }

    /** Lists all immutable candidate patch revisions (V1, V2, ...) with V1->V2 deltas and scoped runs (F40). */
    @GetMapping("/{taskId}/revisions")
    public List<RepairLifecycleService.RepairRevisionView> listRepairRevisions(@PathVariable String taskId) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        return repairLifecycleService.listRevisions(taskId);
    }

    /** Downloads the exact immutable unified diff for a specific historical revision V1, V2, ... (F40). */
    @GetMapping("/{taskId}/revisions/{revisionNo}/download")
    public org.springframework.http.ResponseEntity<String> downloadRepairRevision(
            @PathVariable String taskId,
            @PathVariable int revisionNo
    ) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        var rev = repairLifecycleService.requireRevision(taskId, revisionNo);
        return org.springframework.http.ResponseEntity.ok()
                .header("X-Craft-Artifact-Sha256", rev.getPatchSha256())
                .header("X-Craft-Revision-No", String.valueOf(rev.getRevisionNo()))
                .header("X-Craft-Revision-Id", rev.getRevisionId())
                .header(org.springframework.http.HttpHeaders.CONTENT_DISPOSITION,
                        "attachment; filename=\"v" + rev.getRevisionNo() + "_" + rev.getFilename() + "\"")
                .contentType(org.springframework.http.MediaType.parseMediaType("text/x-diff; charset=utf-8"))
                .body(rev.getPatchText());
    }

    /** Lists all scoped verification runs (active + archived stale runs) for audit traceability (F34). */
    @GetMapping("/{taskId}/verification-runs")
    public List<RepairLifecycleService.VerificationRunView> listVerificationRuns(@PathVariable String taskId) {
        TenantContext.assertTenantAccess(orchestrationService.getTask(taskId).getTenantId());
        return repairLifecycleService.listVerificationRuns(taskId);
    }

    public record SaveTaskAsTemplateRequest(String name, String description, Boolean globalShared) {}

    @PostMapping("/{taskId}/save-as-template")
    @ResponseStatus(HttpStatus.CREATED)
    public TaskTemplateService.TemplateView saveTaskAsTemplate(
            @PathVariable String taskId,
            @RequestBody SaveTaskAsTemplateRequest req
    ) {
        AgentTaskEntity task = orchestrationService.getTask(taskId);
        TenantContext.assertTenantAccess(task.getTenantId());
        if (req == null || req.name() == null || req.name().isBlank()) {
            throw new IllegalArgumentException("Template name is required");
        }
        String targetTenant = task.getTenantId();
        if (Boolean.TRUE.equals(req.globalShared())) {
            TenantContext.current().ifPresent(principal -> {
                if (!principal.isAdmin()) {
                    throw new TenantContext.TenantAccessDeniedException("Admin role required to save global '*' templates");
                }
            });
            targetTenant = TaskTemplateService.GLOBAL_TENANT;
        }
        List<String> tags = templateService.parseTags(task.getTagsCsv());
        TaskTemplateService.TemplateView saved = templateService.saveTemplate(
                new TaskTemplateService.SaveTemplateCommand(
                        targetTenant,
                        req.name().trim(),
                        req.description() != null ? req.description() : ("Cloned from task " + taskId),
                        task.getRepoUrl(),
                        task.getProblemStatement(),
                        task.getTokenBudget(),
                        null,
                        task.getPriority(),
                        tags,
                        task.getTimeoutSeconds(),
                        task.getMaxRetries()
                ),
                TenantContext.currentActor()
        );
        auditLogService.record(
                saved.tenantId(),
                TenantContext.currentActor(),
                "TEMPLATE_CLONED_FROM_TASK",
                saved.templateId(),
                Map.of("source_task_id", taskId, "name", saved.name())
        );
        return saved;
    }
}
