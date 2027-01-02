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
    private final LlmUsageLedgerRepository llmLedgerRepo;
    private final ObjectMapper objectMapper;
    private Clock clock = Clock.systemUTC();

    public TelemetryMaintenanceService(
            AgentTaskRepository taskRepo,
            AgentEventRepository eventRepo,
            AgentCheckpointRepository checkpointRepo,
            ApprovalRequestRepository approvalRepo,
            WebhookOutboxRepository outboxRepo,
            AuditLogRepository auditRepo,
            LlmUsageLedgerRepository llmLedgerRepo,
            ObjectMapper objectMapper
    ) {
        this.taskRepo = taskRepo;
        this.eventRepo = eventRepo;
        this.checkpointRepo = checkpointRepo;
        this.approvalRepo = approvalRepo;
        this.outboxRepo = outboxRepo;
        this.auditRepo = auditRepo;
        this.llmLedgerRepo = llmLedgerRepo;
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

    public record TaskExecutionReport(
            String taskId,
            String tenantId,
            String status,
            int priority,
            List<String> tags,
            String failureReason,
            long durationMs,
            Instant createdAt,
            Instant updatedAt,
            long tokenUsed,
            long tokenBudget,
            double tokenUtilizationPct,
            double totalCostUsd,
            int totalEvents,
            Map<String, Long> eventCounts,
            int checkpointCount,
            int approvalCount,
            int outboxDeliveryCount,
            int outboxDeliveredCount,
            int llmCallCount,
            long llmPromptTokens,
            long llmCachedTokens,
            double llmCacheHitPct,
            double llmCacheSavingsUsd,
            long llmAvgLatencyMs,
            int llmFallbackCount,
            int retryCount,
            int maxRetries,
            String parentTaskId,
            int childTaskCount
    ) {}

    public record TagFinOpsEntry(
            String tag,
            long taskCount,
            long completedCount,
            double successRatePct,
            long totalTokens,
            double totalCostUsd,
            long avgDurationMs
    ) {}

    @Transactional(readOnly = true)
    public List<TagFinOpsEntry> getTenantCostByTag(String tenantId) {
        String clean = tenantId == null || tenantId.isBlank() ? "default" : tenantId.trim();
        List<AgentTaskEntity> tasks = taskRepo.findByTenantIdOrderByCreatedAtDesc(clean);
        record Acc(long tasks, long completed, long tokens, double cost, long durSum) {}
        Map<String, Acc> agg = new LinkedHashMap<>();
        for (AgentTaskEntity t : tasks) {
            List<String> tags = (t.getTagsCsv() == null || t.getTagsCsv().isBlank())
                    ? List.of("untagged")
                    : java.util.Arrays.stream(t.getTagsCsv().split(","))
                            .map(String::trim)
                            .filter(s -> !s.isBlank())
                            .toList();
            if (tags.isEmpty()) tags = List.of("untagged");
            long dur = (t.getCreatedAt() != null && t.getUpdatedAt() != null)
                    ? Math.max(0L, Duration.between(t.getCreatedAt(), t.getUpdatedAt()).toMillis()) : 0L;
            long comp = t.getStatus() == TaskStatus.COMPLETED ? 1L : 0L;
            for (String tg : tags) {
                Acc cur = agg.getOrDefault(tg, new Acc(0L, 0L, 0L, 0.0, 0L));
                agg.put(tg, new Acc(
                        cur.tasks() + 1L,
                        cur.completed() + comp,
                        cur.tokens() + t.getTokenUsed(),
                        cur.cost() + t.getCostUsd(),
                        cur.durSum() + dur
                ));
            }
        }
        return agg.entrySet().stream()
                .map(e -> {
                    Acc a = e.getValue();
                    double succPct = a.tasks() > 0 ? Math.round(((double) a.completed() / a.tasks()) * 10_000.0) / 100.0 : 0.0;
                    double costR = Math.round(a.cost() * 1_000_000.0) / 1_000_000.0;
                    long avgDur = a.tasks() > 0 ? Math.round((double) a.durSum() / a.tasks()) : 0L;
                    return new TagFinOpsEntry(e.getKey(), a.tasks(), a.completed(), succPct, a.tokens(), costR, avgDur);
                })
                .sorted(java.util.Comparator.comparingDouble(TagFinOpsEntry::totalCostUsd).reversed()
                        .thenComparing(java.util.Comparator.comparingLong(TagFinOpsEntry::taskCount).reversed()))
                .toList();
    }

    public record SlaScorecard(
            String scope,
            long totalTasks,
            long terminalTasks,
            long completedTasks,
            long failedTasks,
            long timeoutFailures,
            long autoRetriedTasks,
            double completionRatePct,
            double timeoutRatePct,
            long avgDurationMs,
            long p95DurationMs,
            double outboxSuccessRatePct,
            double llmCacheHitPct,
            String slaGrade
    ) {}

    @Transactional(readOnly = true)
    public SlaScorecard buildSlaScorecard(String tenantIdOrNull) {
        String scope = (tenantIdOrNull == null || tenantIdOrNull.isBlank()) ? "cluster" : tenantIdOrNull.trim();
        List<AgentTaskEntity> tasks = "cluster".equals(scope)
                ? taskRepo.findAll()
                : taskRepo.findByTenantIdOrderByCreatedAtDesc(scope);

        long completed = 0L;
        long failed = 0L;
        long cancelled = 0L;
        long timeouts = 0L;
        long autoRetried = 0L;
        List<Long> durations = new java.util.ArrayList<>();
        List<String> taskIds = new java.util.ArrayList<>(tasks.size());
        for (AgentTaskEntity t : tasks) {
            taskIds.add(t.getTaskId());
            if (t.getRetryCount() > 0) autoRetried++;
            if (t.getStatus() == TaskStatus.COMPLETED) completed++;
            else if (t.getStatus() == TaskStatus.FAILED) {
                failed++;
                if ("WATCHDOG_STALE_TASK_TIMEOUT".equals(t.getFailureReason())) timeouts++;
            } else if (t.getStatus() == TaskStatus.CANCELLED) cancelled++;
            if (t.getStatus().isTerminal() && t.getCreatedAt() != null && t.getUpdatedAt() != null) {
                durations.add(Math.max(0L, Duration.between(t.getCreatedAt(), t.getUpdatedAt()).toMillis()));
            }
        }
        long terminal = completed + failed + cancelled;
        long decided = completed + failed;
        double compPct = decided > 0 ? Math.round(((double) completed / decided) * 10_000.0) / 100.0 : 100.0;
        double toPct = decided > 0 ? Math.round(((double) timeouts / decided) * 10_000.0) / 100.0 : 0.0;

        long avgDur = 0L;
        long p95Dur = 0L;
        if (!durations.isEmpty()) {
            java.util.Collections.sort(durations);
            long sum = 0L;
            for (long d : durations) sum += d;
            avgDur = Math.round((double) sum / durations.size());
            int idx95 = Math.min(durations.size() - 1, (int) Math.ceil(durations.size() * 0.95) - 1);
            p95Dur = durations.get(Math.max(0, idx95));
        }

        List<WebhookOutboxEntity> outboxRows = "cluster".equals(scope)
                ? outboxRepo.findAll()
                : (taskIds.isEmpty() ? List.of() : outboxRepo.findTop50ByTaskIdInOrderByCreatedAtDesc(taskIds));
        long obDeliv = outboxRows.stream().filter(o -> o.getStatus() == WebhookOutboxStatus.DELIVERED).count();
        long obDead = outboxRows.stream().filter(o -> o.getStatus() == WebhookOutboxStatus.DEAD_LETTER).count();
        double obRate = (obDeliv + obDead) > 0
                ? Math.round(((double) obDeliv / (obDeliv + obDead)) * 10_000.0) / 100.0
                : 100.0;

        List<LlmUsageLedgerEntity> ledger = "cluster".equals(scope)
                ? llmLedgerRepo.findAll()
                : llmLedgerRepo.findByTenantIdOrderByCreatedAtDesc(scope);
        long pTok = 0L;
        long cTok = 0L;
        for (LlmUsageLedgerEntity row : ledger) {
            pTok += Math.max(0L, row.getPromptTokens());
            cTok += Math.max(0L, row.getCachedTokens());
        }
        double cachePct = pTok > 0 ? Math.round(((double) cTok / pTok) * 10_000.0) / 100.0 : 0.0;

        String grade;
        if (decided == 0 && obDeliv + obDead == 0) {
            grade = "N/A";
        } else {
            double score = compPct * 0.65 + obRate * 0.25 + (100.0 - toPct) * 0.10;
            if (score >= 90.0) grade = "A";
            else if (score >= 80.0) grade = "B";
            else if (score >= 65.0) grade = "C";
            else if (score >= 50.0) grade = "D";
            else grade = "F";
        }

        return new SlaScorecard(
                scope,
                tasks.size(),
                terminal,
                completed,
                failed,
                timeouts,
                autoRetried,
                compPct,
                toPct,
                avgDur,
                p95Dur,
                obRate,
                cachePct,
                grade
        );
    }

    @Transactional(readOnly = true)
    public TaskExecutionReport buildTaskReport(String taskId) {
        AgentTaskEntity task = taskRepo.findById(taskId)
                .orElseThrow(() -> new java.util.NoSuchElementException("Task not found: " + taskId));
        List<AgentEventEntity> events = eventRepo.findByTaskIdOrderBySeqIdAsc(taskId);
        List<AgentCheckpointEntity> checkpoints = checkpointRepo.findByTaskIdOrderByCreatedAtAsc(taskId);
        List<ApprovalRequestEntity> approvals = approvalRepo.findByTaskIdOrderByCreatedAtDesc(taskId);
        List<WebhookOutboxEntity> outbox = outboxRepo.findByTaskIdOrderByCreatedAtAsc(taskId);
        List<LlmUsageLedgerEntity> llmCalls = llmLedgerRepo.findByTaskIdOrderByCreatedAtAsc(taskId);
        int childCount = taskRepo.findByParentTaskIdOrderByCreatedAtAsc(taskId).size();

        Map<String, Long> evCounts = new LinkedHashMap<>();
        for (AgentEventEntity e : events) {
            String k = e.getEventType().name();
            evCounts.put(k, evCounts.getOrDefault(k, 0L) + 1L);
        }

        int deliveredOutbox = (int) outbox.stream()
                .filter(o -> o.getStatus() == WebhookOutboxStatus.DELIVERED)
                .count();

        long llmPrompt = 0L;
        long llmCached = 0L;
        double llmSavings = 0.0;
        double llmLedgerCost = 0.0;
        long llmLatencySum = 0L;
        int llmFallbacks = 0;
        for (LlmUsageLedgerEntity row : llmCalls) {
            llmPrompt += Math.max(0L, row.getPromptTokens());
            llmCached += Math.max(0L, row.getCachedTokens());
            llmSavings += Math.max(0.0, row.getCacheSavingsUsd());
            llmLedgerCost += Math.max(0.0, row.getCostUsd());
            llmLatencySum += Math.max(0L, row.getLatencyMs());
            if (row.isUsedFallback()) {
                llmFallbacks++;
            }
        }
        double cacheHitPct = llmPrompt > 0 ? Math.round(((double) llmCached / llmPrompt) * 10_000.0) / 100.0 : 0.0;
        long avgLatency = llmCalls.isEmpty() ? 0L : Math.round((double) llmLatencySum / llmCalls.size());
        double effectiveCost = Math.round(Math.max(task.getCostUsd(), llmLedgerCost) * 1_000_000.0) / 1_000_000.0;
        double savingsRounded = Math.round(llmSavings * 1_000_000.0) / 1_000_000.0;

        long durationMs = (task.getCreatedAt() != null && task.getUpdatedAt() != null)
                ? Math.max(0L, Duration.between(task.getCreatedAt(), task.getUpdatedAt()).toMillis())
                : 0L;
        double tokUtilPct = task.getTokenBudget() > 0
                ? Math.round(((double) task.getTokenUsed() / task.getTokenBudget()) * 10_000.0) / 100.0
                : 0.0;
        List<String> parsedTags = task.getTagsCsv() == null || task.getTagsCsv().isBlank()
                ? List.of()
                : java.util.Arrays.stream(task.getTagsCsv().split(","))
                        .map(String::trim)
                        .filter(s -> !s.isBlank())
                        .toList();

        return new TaskExecutionReport(
                task.getTaskId(),
                task.getTenantId(),
                task.getStatus().name(),
                task.getPriority(),
                parsedTags,
                task.getFailureReason(),
                durationMs,
                task.getCreatedAt(),
                task.getUpdatedAt(),
                task.getTokenUsed(),
                task.getTokenBudget(),
                tokUtilPct,
                effectiveCost,
                events.size(),
                evCounts,
                checkpoints.size(),
                approvals.size(),
                outbox.size(),
                deliveredOutbox,
                llmCalls.size(),
                llmPrompt,
                llmCached,
                cacheHitPct,
                savingsRounded,
                avgLatency,
                llmFallbacks,
                task.getRetryCount(),
                task.getMaxRetries(),
                task.getParentTaskId(),
                childCount
        );
    }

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
