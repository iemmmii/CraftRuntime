package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.app.config.DrainStateManager;
import com.patchcraft.runtime.app.security.JwtTokenService;
import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.gateway.TaskBudgetTracker;
import com.patchcraft.runtime.orchestrator.domain.SubmitTaskCommand;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.TaskTemplateEntity;
import com.patchcraft.runtime.orchestrator.service.AuditLogService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.orchestrator.service.TaskTemplateService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/templates")
public class TaskTemplateController {
    private final TaskTemplateService templateService;
    private final TaskOrchestrationService orchestrationService;
    private final TaskBudgetTracker budgetTracker;
    private final AuditLogService auditLogService;
    private final DrainStateManager drainStateManager;

    public TaskTemplateController(
            TaskTemplateService templateService,
            TaskOrchestrationService orchestrationService,
            TaskBudgetTracker budgetTracker,
            AuditLogService auditLogService,
            DrainStateManager drainStateManager
    ) {
        this.templateService = templateService;
        this.orchestrationService = orchestrationService;
        this.budgetTracker = budgetTracker;
        this.auditLogService = auditLogService;
        this.drainStateManager = drainStateManager;
    }

    public record LaunchTemplateRequest(
            String tenantId,
            Map<String, String> variables,
            String repoUrlOverride,
            Long tokenBudgetOverride,
            String primaryModelOverride,
            Integer priorityOverride,
            List<String> extraTags,
            String callbackUrl,
            Boolean queueIfPoolFull
    ) {}

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public TaskTemplateService.TemplateView saveTemplate(@RequestBody TaskTemplateService.SaveTemplateCommand cmd) {
        String targetTenant = (cmd != null && cmd.tenantId() != null && !cmd.tenantId().isBlank())
                ? cmd.tenantId().trim()
                : TenantContext.current().map(JwtTokenService.JwtPrincipal::tenantId).orElse("default");
        if (TaskTemplateService.GLOBAL_TENANT.equals(targetTenant)) {
            TenantContext.current().ifPresent(principal -> {
                if (!principal.isAdmin()) {
                    throw new TenantContext.TenantAccessDeniedException("Admin role required to publish global '*' templates");
                }
            });
        } else {
            TenantContext.assertTenantAccess(targetTenant);
        }
        TaskTemplateService.SaveTemplateCommand normalized = new TaskTemplateService.SaveTemplateCommand(
                targetTenant,
                cmd != null ? cmd.name() : null,
                cmd != null ? cmd.description() : null,
                cmd != null ? cmd.repoUrl() : null,
                cmd != null ? cmd.problemTemplate() : null,
                cmd != null ? cmd.defaultTokenBudget() : null,
                cmd != null ? cmd.defaultPrimaryModel() : null,
                cmd != null ? cmd.defaultPriority() : null,
                cmd != null ? cmd.defaultTags() : null,
                cmd != null ? cmd.defaultTimeoutSeconds() : null,
                cmd != null ? cmd.defaultMaxRetries() : null
        );
        TaskTemplateService.TemplateView saved = templateService.saveTemplate(normalized, TenantContext.currentActor());
        auditLogService.record(
                saved.tenantId(),
                TenantContext.currentActor(),
                "TEMPLATE_SAVED",
                saved.templateId(),
                Map.of("name", saved.name(), "global_shared", saved.globalShared(), "vars", saved.requiredVariables())
        );
        return saved;
    }

    @GetMapping
    public List<TaskTemplateService.TemplateView> listTemplates(@RequestParam(required = false) String tenantId) {
        boolean isAdmin = TenantContext.current().map(JwtTokenService.JwtPrincipal::isAdmin).orElse(true);
        if (tenantId != null && !tenantId.isBlank()) {
            TenantContext.assertTenantAccess(tenantId);
            return templateService.listTemplates(tenantId, false);
        }
        String effectiveTenant = TenantContext.current().map(JwtTokenService.JwtPrincipal::tenantId).orElse(null);
        return templateService.listTemplates(effectiveTenant, isAdmin && effectiveTenant == null);
    }

    @DeleteMapping("/{templateId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteTemplate(@PathVariable String templateId) {
        TaskTemplateEntity existing = templateService.requireTemplate(templateId);
        if (TaskTemplateService.GLOBAL_TENANT.equals(existing.getTenantId())) {
            TenantContext.current().ifPresent(principal -> {
                if (!principal.isAdmin()) {
                    throw new TenantContext.TenantAccessDeniedException("Admin role required to delete global '*' templates");
                }
            });
        } else {
            TenantContext.assertTenantAccess(existing.getTenantId());
        }
        templateService.deleteTemplate(templateId);
        auditLogService.record(
                existing.getTenantId(),
                TenantContext.currentActor(),
                "TEMPLATE_DELETED",
                templateId,
                Map.of("name", existing.getName())
        );
    }

    @PostMapping("/{templateId}/launch")
    @ResponseStatus(HttpStatus.CREATED)
    public AgentTaskEntity launchFromTemplate(
            @PathVariable String templateId,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestBody(required = false) LaunchTemplateRequest req
    ) {
        TaskTemplateEntity tpl = templateService.requireTemplate(templateId);
        String targetTenant = (req != null && req.tenantId() != null && !req.tenantId().isBlank())
                ? req.tenantId().trim()
                : TenantContext.current().map(JwtTokenService.JwtPrincipal::tenantId)
                        .orElse(TaskTemplateService.GLOBAL_TENANT.equals(tpl.getTenantId()) ? "default" : tpl.getTenantId());

        TenantContext.assertTenantAccess(targetTenant);
        if (!TaskTemplateService.GLOBAL_TENANT.equals(tpl.getTenantId()) && !tpl.getTenantId().equals(targetTenant)) {
            boolean isAdmin = TenantContext.current().map(JwtTokenService.JwtPrincipal::isAdmin).orElse(false);
            if (!isAdmin) {
                throw new TenantContext.TenantAccessDeniedException(
                        "Template " + templateId + " belongs to another tenant");
            }
        }
        if (drainStateManager.isDraining()) {
            throw new DrainStateManager.NodeDrainingException("CraftRuntime node is draining for rolling upgrade");
        }

        String renderedProblem = TaskTemplateService.renderProblemStatement(
                tpl.getProblemTemplate(),
                req != null ? req.variables() : Map.of()
        );
        String repoUrl = (req != null && req.repoUrlOverride() != null && !req.repoUrlOverride().isBlank())
                ? req.repoUrlOverride().trim() : tpl.getRepoUrl();
        long tokenBudget = (req != null && req.tokenBudgetOverride() != null)
                ? req.tokenBudgetOverride() : tpl.getDefaultTokenBudget();
        String primaryModel = (req != null && req.primaryModelOverride() != null && !req.primaryModelOverride().isBlank())
                ? req.primaryModelOverride().trim() : tpl.getDefaultPrimaryModel();
        int priority = (req != null && req.priorityOverride() != null)
                ? req.priorityOverride() : tpl.getDefaultPriority();

        List<String> mergedTags = new ArrayList<>(templateService.parseTags(tpl.getDefaultTagsCsv()));
        String slug = tpl.getName().toLowerCase(java.util.Locale.ROOT).replaceAll("[^a-z0-9_.-]+", "-");
        if (!slug.isBlank()) {
            String tplTag = "tpl-" + slug;
            mergedTags.add(tplTag.length() > 24 ? tplTag.substring(0, 24) : tplTag);
        }
        if (req != null && req.extraTags() != null) {
            mergedTags.addAll(req.extraTags());
        }

        AgentTaskEntity task = orchestrationService.submitTask(
                SubmitTaskCommand.builder(targetTenant, renderedProblem)
                        .repoUrl(repoUrl)
                        .tokenBudget(tokenBudget)
                        .primaryModel(primaryModel)
                        .callbackUrl(req != null ? req.callbackUrl() : null)
                        .idempotencyKey(idempotencyKey)
                        .priority(priority)
                        .tags(mergedTags)
                        .queueIfPoolFull(req != null && Boolean.TRUE.equals(req.queueIfPoolFull()))
                        .maxRetries(tpl.getDefaultMaxRetries())
                        .timeoutSeconds(tpl.getDefaultTimeoutSeconds())
                        .build()
        );
        budgetTracker.setBudget(task.getTaskId(), task.getTokenBudget());
        auditLogService.record(
                task.getTenantId(),
                TenantContext.currentActor(),
                "TEMPLATE_LAUNCHED",
                task.getTaskId(),
                Map.of("template_id", tpl.getTemplateId(), "template_name", tpl.getName(), "priority", task.getPriority())
        );
        return task;
    }
}
