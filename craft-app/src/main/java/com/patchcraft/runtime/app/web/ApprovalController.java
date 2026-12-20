package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.common.contract.ApprovalDecision;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.ApprovalRequestEntity;
import com.patchcraft.runtime.orchestrator.service.AuditLogService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/approvals")
public class ApprovalController {
    private final TaskOrchestrationService orchestrationService;
    private final AuditLogService auditLogService;

    public ApprovalController(TaskOrchestrationService orchestrationService, AuditLogService auditLogService) {
        this.orchestrationService = orchestrationService;
        this.auditLogService = auditLogService;
    }

    @GetMapping("/pending")
    public List<ApprovalRequestEntity> listPending() {
        return TenantContext.current()
                .filter(p -> !p.isAdmin())
                .map(p -> orchestrationService.listPendingApprovalsForTenant(p.tenantId()))
                .orElseGet(orchestrationService::listPendingApprovals);
    }

    @PostMapping("/{approvalId}/decision")
    public ApprovalRequestEntity decide(
            @PathVariable String approvalId,
            @Valid @RequestBody ApprovalDecision decision
    ) {
        ApprovalRequestEntity existing = orchestrationService.getApproval(approvalId);
        AgentTaskEntity ownerTask = orchestrationService.getTask(existing.getTaskId());
        TenantContext.assertTenantAccess(ownerTask.getTenantId());

        ApprovalDecision normalized = new ApprovalDecision(
                approvalId,
                decision.approved(),
                decision.modifiedCommand(),
                decision.comment(),
                decision.reviewerId()
        );
        ApprovalRequestEntity updated = orchestrationService.submitApprovalDecision(approvalId, normalized);
        auditLogService.record(
                ownerTask.getTenantId(),
                decision.reviewerId() != null && !decision.reviewerId().isBlank()
                        ? decision.reviewerId() : TenantContext.currentActor(),
                "APPROVAL_DECIDED",
                approvalId,
                Map.of("task_id", ownerTask.getTaskId(), "approved", decision.approved())
        );
        return updated;
    }
}
