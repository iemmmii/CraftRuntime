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

    public record ApprovalSummary(
            int pendingCount,
            long oldestPendingAgeSeconds,
            Map<String, Long> pendingByTenant
    ) {}

    public record BatchApprovalDecisionRequest(
            List<String> approvalIds,
            boolean approved,
            String comment,
            String reviewerId
    ) {}

    public record BatchApprovalItemResult(
            String approvalId,
            boolean ok,
            String status,
            String error
    ) {}

    public record BatchApprovalDecisionResult(
            int requestedCount,
            int decidedCount,
            int failedCount,
            List<BatchApprovalItemResult> results
    ) {}

    @GetMapping("/summary")
    public ApprovalSummary summary() {
        List<ApprovalRequestEntity> pending = listPending();
        long oldestSec = 0L;
        java.time.Instant now = java.time.Instant.now();
        Map<String, Long> byTenant = new java.util.LinkedHashMap<>();
        for (ApprovalRequestEntity a : pending) {
            if (a.getCreatedAt() != null) {
                long age = Math.max(0L, java.time.Duration.between(a.getCreatedAt(), now).getSeconds());
                if (age > oldestSec) oldestSec = age;
            }
            try {
                String tid = orchestrationService.getTask(a.getTaskId()).getTenantId();
                byTenant.put(tid, byTenant.getOrDefault(tid, 0L) + 1L);
            } catch (Exception ignored) {
                // Skip orphaned task references gracefully
            }
        }
        return new ApprovalSummary(pending.size(), oldestSec, byTenant);
    }

    @PostMapping("/batch-decision")
    public BatchApprovalDecisionResult batchDecide(@RequestBody BatchApprovalDecisionRequest req) {
        if (req == null || req.approvalIds() == null || req.approvalIds().isEmpty()) {
            throw new IllegalArgumentException("approvalIds must be a non-empty list");
        }
        if (req.approvalIds().size() > 25) {
            throw new IllegalArgumentException("Batch approval supports at most 25 approvalIds per request");
        }
        String actor = (req.reviewerId() != null && !req.reviewerId().isBlank())
                ? req.reviewerId().trim() : TenantContext.currentActor();
        List<BatchApprovalItemResult> results = new java.util.ArrayList<>();
        int ok = 0;
        int failed = 0;
        for (String aid : req.approvalIds()) {
            try {
                ApprovalRequestEntity existing = orchestrationService.getApproval(aid);
                AgentTaskEntity ownerTask = orchestrationService.getTask(existing.getTaskId());
                TenantContext.assertTenantAccess(ownerTask.getTenantId());
                ApprovalDecision d = new ApprovalDecision(aid, req.approved(), null, req.comment(), actor);
                ApprovalRequestEntity updated = orchestrationService.submitApprovalDecision(aid, d);
                results.add(new BatchApprovalItemResult(aid, true, updated.getStatus(), null));
                ok++;
            } catch (RuntimeException ex) {
                results.add(new BatchApprovalItemResult(aid, false, null, ex.getMessage()));
                failed++;
            }
        }
        auditLogService.record(
                TenantContext.current().map(p -> p.tenantId()).orElse("system"),
                actor,
                "APPROVALS_BATCH_DECIDED",
                "batch:" + req.approvalIds().size(),
                Map.of("approved", req.approved(), "decided", ok, "failed", failed)
        );
        return new BatchApprovalDecisionResult(req.approvalIds().size(), ok, failed, results);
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
