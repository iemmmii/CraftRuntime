package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.app.config.DrainStateManager;
import com.patchcraft.runtime.app.security.JwtTokenService;
import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.gateway.TaskBudgetTracker;
import com.patchcraft.runtime.orchestrator.entity.TaskScheduleEntity;
import com.patchcraft.runtime.orchestrator.service.AuditLogService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.orchestrator.service.TaskScheduleService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/schedules")
public class TaskScheduleController {
    private final TaskScheduleService scheduleService;
    private final TaskOrchestrationService orchestrationService;
    private final TaskBudgetTracker budgetTracker;
    private final AuditLogService auditLogService;
    private final DrainStateManager drainStateManager;

    public TaskScheduleController(
            TaskScheduleService scheduleService,
            TaskOrchestrationService orchestrationService,
            TaskBudgetTracker budgetTracker,
            AuditLogService auditLogService,
            DrainStateManager drainStateManager
    ) {
        this.scheduleService = scheduleService;
        this.orchestrationService = orchestrationService;
        this.budgetTracker = budgetTracker;
        this.auditLogService = auditLogService;
        this.drainStateManager = drainStateManager;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public TaskScheduleEntity saveSchedule(@RequestBody TaskScheduleService.SaveScheduleCommand cmd) {
        String targetTenant = (cmd != null && cmd.tenantId() != null && !cmd.tenantId().isBlank())
                ? cmd.tenantId().trim()
                : TenantContext.current().map(JwtTokenService.JwtPrincipal::tenantId).orElse("default");
        TenantContext.assertTenantAccess(targetTenant);

        TaskScheduleService.SaveScheduleCommand normalized = new TaskScheduleService.SaveScheduleCommand(
                targetTenant,
                cmd != null ? cmd.name() : null,
                cmd != null ? cmd.templateId() : null,
                cmd != null ? cmd.repoUrl() : null,
                cmd != null ? cmd.problemStatement() : null,
                cmd != null ? cmd.variables() : null,
                cmd != null ? cmd.intervalSeconds() : null,
                cmd != null ? cmd.priority() : null,
                cmd != null ? cmd.tags() : null,
                cmd != null ? cmd.enabled() : null
        );
        TaskScheduleEntity saved = scheduleService.saveSchedule(normalized, TenantContext.currentActor());
        auditLogService.record(
                saved.getTenantId(),
                TenantContext.currentActor(),
                "SCHEDULE_SAVED",
                saved.getScheduleId(),
                Map.of("name", saved.getName(), "interval_seconds", saved.getIntervalSeconds(), "enabled", saved.isEnabled())
        );
        return saved;
    }

    @GetMapping
    public List<TaskScheduleEntity> listSchedules(@RequestParam(required = false) String tenantId) {
        boolean isAdmin = TenantContext.current().map(JwtTokenService.JwtPrincipal::isAdmin).orElse(true);
        if (tenantId != null && !tenantId.isBlank()) {
            TenantContext.assertTenantAccess(tenantId);
            return scheduleService.listSchedules(tenantId, false);
        }
        String effectiveTenant = TenantContext.current().map(JwtTokenService.JwtPrincipal::tenantId).orElse(null);
        return scheduleService.listSchedules(effectiveTenant, isAdmin && effectiveTenant == null);
    }

    @PatchMapping("/{scheduleId}/toggle")
    public TaskScheduleEntity toggleSchedule(
            @PathVariable String scheduleId,
            @RequestParam boolean enabled
    ) {
        TaskScheduleEntity existing = scheduleService.requireSchedule(scheduleId);
        TenantContext.assertTenantAccess(existing.getTenantId());
        TaskScheduleEntity updated = scheduleService.setEnabled(scheduleId, enabled);
        auditLogService.record(
                updated.getTenantId(),
                TenantContext.currentActor(),
                "SCHEDULE_TOGGLED",
                scheduleId,
                Map.of("enabled", enabled)
        );
        return updated;
    }

    @PostMapping("/{scheduleId}/trigger")
    @ResponseStatus(HttpStatus.CREATED)
    public TaskScheduleService.ScheduleTriggerResult triggerSchedule(@PathVariable String scheduleId) {
        TaskScheduleEntity existing = scheduleService.requireSchedule(scheduleId);
        TenantContext.assertTenantAccess(existing.getTenantId());
        if (drainStateManager.isDraining()) {
            throw new DrainStateManager.NodeDrainingException("CraftRuntime node is draining for rolling upgrade");
        }
        TaskScheduleService.ScheduleTriggerResult res = scheduleService.triggerNow(scheduleId);
        var task = orchestrationService.getTask(res.taskId());
        budgetTracker.setBudget(task.getTaskId(), task.getTokenBudget());
        auditLogService.record(
                existing.getTenantId(),
                TenantContext.currentActor(),
                "SCHEDULE_TRIGGERED",
                scheduleId,
                Map.of("task_id", res.taskId(), "run_count", res.runCount())
        );
        return res;
    }

    @DeleteMapping("/{scheduleId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteSchedule(@PathVariable String scheduleId) {
        TaskScheduleEntity existing = scheduleService.requireSchedule(scheduleId);
        TenantContext.assertTenantAccess(existing.getTenantId());
        scheduleService.deleteSchedule(scheduleId);
        auditLogService.record(
                existing.getTenantId(),
                TenantContext.currentActor(),
                "SCHEDULE_DELETED",
                scheduleId,
                Map.of("name", existing.getName())
        );
    }
}
