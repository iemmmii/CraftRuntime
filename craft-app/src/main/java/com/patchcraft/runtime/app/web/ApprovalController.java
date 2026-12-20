package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.common.contract.ApprovalDecision;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.ApprovalRequestEntity;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/approvals")
public class ApprovalController {
    private final TaskOrchestrationService orchestrationService;

    public ApprovalController(TaskOrchestrationService orchestrationService) {
        this.orchestrationService = orchestrationService;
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
        return orchestrationService.submitApprovalDecision(approvalId, normalized);
    }
}
