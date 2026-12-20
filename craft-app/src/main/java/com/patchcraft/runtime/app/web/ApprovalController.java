package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.common.contract.ApprovalDecision;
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
        return orchestrationService.listPendingApprovals();
    }

    @PostMapping("/{approvalId}/decision")
    public ApprovalRequestEntity decide(
            @PathVariable String approvalId,
            @Valid @RequestBody ApprovalDecision decision
    ) {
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
