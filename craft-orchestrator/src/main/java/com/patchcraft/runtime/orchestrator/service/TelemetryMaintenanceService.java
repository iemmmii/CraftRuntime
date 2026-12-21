package com.patchcraft.runtime.orchestrator.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.common.exception.CraftRuntimeException;
import com.patchcraft.runtime.orchestrator.entity.*;
import com.patchcraft.runtime.orchestrator.repository.*;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Provides tamper-evident forensic task bundle exports and safe terminal-task telemetry retention
 * (pruning aged event/checkpoint payloads while preserving billing summaries and immutable audit logs).
 */
@Service
public class TelemetryMaintenanceService {
    private static final List<TaskStatus> TERMINAL_STATUSES = List.of(
            TaskStatus.COMPLETED,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED
    );

    private final AgentTaskRepository taskRepo;
    private final AgentEventRepository eventRepo;
    private final AgentCheckpointRepository checkpointRepo;
    private final ApprovalRequestRepository approvalRepo;
    private final WebhookOutboxRepository outboxRepo;
    private final AuditLogRepository auditRepo;
    private final ObjectMapper objectMapper;
    private Clock clock = Clock.systemUTC();

    public TelemetryMaintenanceService(
            AgentTaskRepository taskRepo,
            AgentEventRepository eventRepo,
            AgentCheckpointRepository checkpointRepo,
            ApprovalRequestRepository approvalRepo,
            WebhookOutboxRepository outboxRepo,
            AuditLogRepository auditRepo,
            ObjectMapper objectMapper
    ) {
        this.taskRepo = taskRepo;
        this.eventRepo = eventRepo;
        this.checkpointRepo = checkpointRepo;
        this.approvalRepo = approvalRepo;
        this.outboxRepo = outboxRepo;
        this.auditRepo = auditRepo;
        this.objectMapper = objectMapper;
    }

    public void setClock(Clock clock) {
        this.clock = clock;
    }

    public record TaskForensicBundle(
            String schemaVersion,
            Instant exportedAt,
            AgentTaskEntity task,
            List<CheckpointSummary> checkpoints,
            List<AgentEventEntity> events,
            List<ApprovalRequestEntity> approvals,
            List<WebhookOutboxEntity> outboxDeliveries,
            List<AuditLogEntity> auditTrail,
            String sha256Checksum
    ) {}

    public record RetentionPurgeReport(
            boolean dryRun,
            int retentionDays,
            Instant cutoff,
            int eligibleTerminalTasks,
            long eventsAffected,
            long checkpointsAffected
    ) {}

    @Transactional(readOnly = true)
    public TaskForensicBundle exportTaskBundle(String taskId) {
        AgentTaskEntity task = taskRepo.findById(taskId)
                .orElseThrow(() -> new CraftRuntimeException("Task not found: " + taskId));
        List<CheckpointSummary> checkpoints = checkpointRepo.findByTaskIdOrderByCreatedAtAsc(taskId).stream()
                .map(c -> new CheckpointSummary(
                        c.getCheckpointId(),
                        c.getParentCheckpointId(),
                        c.getStepCount(),
                        c.getSeqId(),
                        c.getStatus(),
                        c.getCreatedAt()
                ))
                .toList();
        List<AgentEventEntity> events = eventRepo.findByTaskIdOrderBySeqIdAsc(taskId);
        List<ApprovalRequestEntity> approvals = approvalRepo.findByTaskIdOrderByCreatedAtDesc(taskId);
        List<WebhookOutboxEntity> outbox = outboxRepo.findByTaskIdOrderByCreatedAtAsc(taskId);
        List<AuditLogEntity> audits = auditRepo.findByResourceIdOrderByCreatedAtAsc(taskId);

        String checksum = computeCanonicalChecksum(task, checkpoints, events, approvals);
        return new TaskForensicBundle(
                "1.0",
                clock.instant(),
                task,
                checkpoints,
                events,
                approvals,
                outbox,
                audits,
                checksum
        );
    }

    @Transactional
    public RetentionPurgeReport purgeExpiredTerminalTelemetry(int retentionDays, boolean dryRun) {
        if (retentionDays < 0 || retentionDays > 3650) {
            throw new IllegalArgumentException("retentionDays must be between 0 and 3650");
        }
        Instant cutoff = clock.instant().minus(Duration.ofDays(retentionDays));
        List<AgentTaskEntity> expiredTerminal = taskRepo.findByStatusInAndUpdatedAtBefore(TERMINAL_STATUSES, cutoff);
        if (expiredTerminal.isEmpty()) {
            return new RetentionPurgeReport(dryRun, retentionDays, cutoff, 0, 0L, 0L);
        }

        List<String> taskIds = expiredTerminal.stream().map(AgentTaskEntity::getTaskId).toList();
        long eventCount = 0L;
        long ckptCount = 0L;
        final int batchSize = 500;
        for (int i = 0; i < taskIds.size(); i += batchSize) {
            List<String> batch = taskIds.subList(i, Math.min(taskIds.size(), i + batchSize));
            long batchEvents = eventRepo.countByTaskIdIn(batch);
            long batchCkpts = checkpointRepo.countByTaskIdIn(batch);
            eventCount += batchEvents;
            ckptCount += batchCkpts;
            if (!dryRun) {
                if (batchEvents > 0) {
                    eventRepo.deleteByTaskIdIn(batch);
                }
                if (batchCkpts > 0) {
                    checkpointRepo.deleteByTaskIdIn(batch);
                }
            }
        }
        return new RetentionPurgeReport(dryRun, retentionDays, cutoff, taskIds.size(), eventCount, ckptCount);
    }

    private String computeCanonicalChecksum(
            AgentTaskEntity task,
            List<CheckpointSummary> checkpoints,
            List<AgentEventEntity> events,
            List<ApprovalRequestEntity> approvals
    ) {
        try {
            Map<String, Object> canonical = new LinkedHashMap<>();
            canonical.put("taskId", task.getTaskId());
            canonical.put("tenantId", task.getTenantId());
            canonical.put("status", task.getStatus().name());
            canonical.put("tokenUsed", task.getTokenUsed());
            canonical.put("eventSeqIds", events.stream().map(AgentEventEntity::getSeqId).toList());
            canonical.put("checkpointIds", checkpoints.stream().map(CheckpointSummary::checkpointId).toList());
            canonical.put("approvalIds", approvals.stream().map(ApprovalRequestEntity::getApprovalId).toList());
            byte[] bytes = objectMapper.writeValueAsBytes(canonical);
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(bytes);
            return HexFormat.of().formatHex(digest);
        } catch (Exception e) {
            throw new CraftRuntimeException("Failed to compute bundle SHA-256 checksum", e);
        }
    }
}
