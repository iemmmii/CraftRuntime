package com.patchcraft.runtime.orchestrator.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.orchestrator.domain.SubmitTaskCommand;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.TaskScheduleEntity;
import com.patchcraft.runtime.orchestrator.entity.TaskTemplateEntity;
import com.patchcraft.runtime.orchestrator.lock.DistributedLeaseLock;
import com.patchcraft.runtime.orchestrator.repository.TaskScheduleRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

/**
 * Persistent recurring task scheduler backed by Flyway V12 (`task_schedule`).
 * Uses `DistributedLeaseLock` so only 1 replica triggers due schedules per tick across K8s pods.
 */
@Service
public class TaskScheduleService {
    private static final Logger log = LoggerFactory.getLogger(TaskScheduleService.class);
    private static final String LEADER_LOCK_KEY = "craft:leader:task-scheduler";

    public record SaveScheduleCommand(
            String tenantId,
            String name,
            String templateId,
            String repoUrl,
            String problemStatement,
            Map<String, String> variables,
            Integer intervalSeconds,
            Integer priority,
            List<String> tags,
            Boolean enabled
    ) {}

    public record ScheduleTriggerResult(
            String scheduleId,
            String taskId,
            String taskStatus,
            long runCount,
            Instant nextRunAt
    ) {}

    private final TaskScheduleRepository scheduleRepo;
    private final TaskTemplateService templateService;
    private final TaskOrchestrationService orchestrationService;
    private final DistributedLeaseLock leaseLock;
    private final ObjectMapper objectMapper;
    private Clock clock = Clock.systemUTC();

    public TaskScheduleService(
            TaskScheduleRepository scheduleRepo,
            TaskTemplateService templateService,
            TaskOrchestrationService orchestrationService,
            DistributedLeaseLock leaseLock,
            ObjectMapper objectMapper
    ) {
        this.scheduleRepo = scheduleRepo;
        this.templateService = templateService;
        this.orchestrationService = orchestrationService;
        this.leaseLock = leaseLock;
        this.objectMapper = objectMapper;
    }

    public void setClock(Clock clock) {
        this.clock = clock;
    }

    @Transactional
    public TaskScheduleEntity saveSchedule(SaveScheduleCommand cmd, String actor) {
        if (cmd == null) {
            throw new IllegalArgumentException("Schedule payload is required");
        }
        String tenantId = cmd.tenantId() == null || cmd.tenantId().isBlank() ? "default" : cmd.tenantId().trim();
        String name = cmd.name() == null ? "" : cmd.name().trim();
        if (name.isBlank() || name.length() > 128) {
            throw new IllegalArgumentException("Schedule name must be 1..128 characters");
        }
        String templateId = cmd.templateId() != null && !cmd.templateId().isBlank() ? cmd.templateId().trim() : null;
        String problem = cmd.problemStatement() != null && !cmd.problemStatement().isBlank() ? cmd.problemStatement().trim() : null;
        if (templateId == null && problem == null) {
            throw new IllegalArgumentException("Either templateId or problemStatement is required");
        }
        if (templateId != null) {
            TaskTemplateEntity tpl = templateService.requireTemplate(templateId);
            // Pre-validate template variables if provided
            TaskTemplateService.renderProblemStatement(tpl.getProblemTemplate(), cmd.variables());
        }
        int interval = cmd.intervalSeconds() != null ? cmd.intervalSeconds() : 3600;
        if (interval < 60 || interval > 30 * 86400) {
            throw new IllegalArgumentException("intervalSeconds must be between 60 and 2592000");
        }
        int priority = cmd.priority() != null ? cmd.priority() : 5;
        if (priority < 1 || priority > 10) {
            throw new IllegalArgumentException("priority must be between 1 and 10");
        }

        Instant now = clock.instant();
        TaskScheduleEntity entity = scheduleRepo.findByTenantIdAndName(tenantId, name).orElseGet(() -> {
            TaskScheduleEntity created = new TaskScheduleEntity();
            created.setScheduleId("sched_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12));
            created.setTenantId(tenantId);
            created.setName(name);
            created.setCreatedBy(actor);
            created.setCreatedAt(now);
            return created;
        });

        entity.setTemplateId(templateId);
        entity.setRepoUrl(cmd.repoUrl() != null && !cmd.repoUrl().isBlank() ? cmd.repoUrl().trim() : null);
        entity.setProblemStatement(problem);
        entity.setVariablesJson(serializeVariables(cmd.variables()));
        entity.setIntervalSeconds(interval);
        entity.setPriority(priority);
        entity.setTagsCsv(normalizeTagsCsv(cmd.tags()));
        entity.setEnabled(cmd.enabled() == null || Boolean.TRUE.equals(cmd.enabled()));
        entity.setNextRunAt(now.plusSeconds(interval));
        entity.setUpdatedAt(now);
        return scheduleRepo.save(entity);
    }

    public List<TaskScheduleEntity> listSchedules(String tenantId, boolean allForAdmin) {
        if (allForAdmin && (tenantId == null || tenantId.isBlank())) {
            return scheduleRepo.findAllByOrderByUpdatedAtDesc();
        }
        String clean = tenantId == null || tenantId.isBlank() ? "default" : tenantId.trim();
        return scheduleRepo.findByTenantIdOrderByUpdatedAtDesc(clean);
    }

    public TaskScheduleEntity requireSchedule(String scheduleId) {
        return scheduleRepo.findById(scheduleId)
                .orElseThrow(() -> new NoSuchElementException("Task schedule not found: " + scheduleId));
    }

    @Transactional
    public TaskScheduleEntity setEnabled(String scheduleId, boolean enabled) {
        TaskScheduleEntity e = requireSchedule(scheduleId);
        e.setEnabled(enabled);
        Instant now = clock.instant();
        if (enabled && (e.getNextRunAt() == null || e.getNextRunAt().isBefore(now))) {
            e.setNextRunAt(now.plusSeconds(e.getIntervalSeconds()));
        }
        e.setUpdatedAt(now);
        return scheduleRepo.save(e);
    }

    @Transactional
    public void deleteSchedule(String scheduleId) {
        scheduleRepo.delete(requireSchedule(scheduleId));
    }

    /**
     * Triggers one schedule immediately (outside DB transaction while borrowing sandbox capacity)
     * and advances nextRunAt / runCount / lastTaskId cleanly.
     */
    public ScheduleTriggerResult triggerNow(String scheduleId) {
        return triggerScheduleInternal(scheduleId, null);
    }

    /**
     * Triggers a schedule slot with optional deterministic idempotency key (`sched:<id>:<dueEpochSec>`),
     * preventing duplicate task creation if a pod crashes after submitTask() before updating nextRunAt
     * or if a leader lease expires mid-batch.
     */
    public ScheduleTriggerResult triggerScheduleSlot(String scheduleId, Instant scheduledFor) {
        String idemKey = "sched:" + scheduleId + ":" + (scheduledFor != null ? scheduledFor.getEpochSecond() : clock.instant().getEpochSecond());
        return triggerScheduleInternal(scheduleId, idemKey);
    }

    private ScheduleTriggerResult triggerScheduleInternal(String scheduleId, String idempotencyKey) {
        TaskScheduleEntity sched = requireSchedule(scheduleId);
        String resolvedRepo = sched.getRepoUrl();
        String resolvedProblem = sched.getProblemStatement();
        long tokenBudget = 100_000L;
        String primaryModel = null;
        int maxRetries = 0;
        Integer timeoutSec = null;
        List<String> tags = new ArrayList<>();
        tags.add("scheduled");

        if (sched.getTemplateId() != null && !sched.getTemplateId().isBlank()) {
            TaskTemplateEntity tpl = templateService.requireTemplate(sched.getTemplateId());
            Map<String, String> vars = deserializeVariables(sched.getVariablesJson());
            resolvedProblem = TaskTemplateService.renderProblemStatement(tpl.getProblemTemplate(), vars);
            if (resolvedRepo == null || resolvedRepo.isBlank()) {
                resolvedRepo = tpl.getRepoUrl();
            }
            tokenBudget = tpl.getDefaultTokenBudget();
            primaryModel = tpl.getDefaultPrimaryModel();
            maxRetries = tpl.getDefaultMaxRetries();
            timeoutSec = tpl.getDefaultTimeoutSeconds();
            tags.addAll(templateService.parseTags(tpl.getDefaultTagsCsv()));
        }
        if (sched.getTagsCsv() != null && !sched.getTagsCsv().isBlank()) {
            for (String p : sched.getTagsCsv().split(",")) {
                String t = p.trim();
                if (!t.isBlank()) tags.add(t);
            }
        }

        AgentTaskEntity submitted = orchestrationService.submitTask(
                SubmitTaskCommand.builder(sched.getTenantId(), resolvedProblem)
                        .repoUrl(resolvedRepo)
                        .tokenBudget(tokenBudget)
                        .primaryModel(primaryModel)
                        .idempotencyKey(idempotencyKey)
                        .priority(sched.getPriority())
                        .tags(tags)
                        .queueIfPoolFull(true)
                        .maxRetries(maxRetries)
                        .timeoutSeconds(timeoutSec)
                        .build()
        );

        Instant now = clock.instant();
        Instant nextRun = now.plusSeconds(sched.getIntervalSeconds());
        sched.setLastRunAt(now);
        sched.setNextRunAt(nextRun);
        sched.setLastTaskId(submitted.getTaskId());
        sched.setRunCount(sched.getRunCount() + 1L);
        sched.setUpdatedAt(now);
        scheduleRepo.save(sched);

        return new ScheduleTriggerResult(
                sched.getScheduleId(),
                submitted.getTaskId(),
                submitted.getStatus().name(),
                sched.getRunCount(),
                nextRun
        );
    }

    @Scheduled(fixedDelayString = "${craft.scheduler.poll-ms:30000}")
    public int pollDueSchedules() {
        String token = leaseLock.tryAcquire(LEADER_LOCK_KEY, Duration.ofSeconds(25)).orElse(null);
        if (token == null) {
            return 0;
        }
        int fired = 0;
        try {
            List<TaskScheduleEntity> due = scheduleRepo
                    .findByEnabledTrueAndNextRunAtLessThanEqualOrderByNextRunAtAsc(clock.instant());
            for (TaskScheduleEntity s : due) {
                try {
                    triggerScheduleSlot(s.getScheduleId(), s.getNextRunAt());
                    fired++;
                } catch (Exception ex) {
                    log.warn("Scheduled trigger failed for schedule {}: {}", s.getScheduleId(), ex.getMessage());
                }
            }
        } finally {
            leaseLock.release(LEADER_LOCK_KEY, token);
        }
        return fired;
    }

    private String serializeVariables(Map<String, String> vars) {
        if (vars == null || vars.isEmpty()) return null;
        try {
            return objectMapper.writeValueAsString(vars);
        } catch (Exception ex) {
            throw new IllegalArgumentException("Invalid schedule variables map", ex);
        }
    }

    private Map<String, String> deserializeVariables(String json) {
        if (json == null || json.isBlank()) return Map.of();
        try {
            return objectMapper.readValue(json, new TypeReference<>() {});
        } catch (Exception ex) {
            return Map.of();
        }
    }

    private static String normalizeTagsCsv(List<String> tags) {
        if (tags == null || tags.isEmpty()) return null;
        LinkedHashSet<String> clean = new LinkedHashSet<>();
        for (String t : tags) {
            if (t == null) continue;
            String norm = t.trim().toLowerCase(Locale.ROOT);
            if (!norm.isBlank() && norm.matches("^[a-z0-9][a-z0-9_.-]{0,23}$")) {
                clean.add(norm);
            }
        }
        return clean.isEmpty() ? null : "," + String.join(",", clean) + ",";
    }
}
