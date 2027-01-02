package com.patchcraft.runtime.orchestrator.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.beans.factory.annotation.Value;
import com.patchcraft.runtime.common.contract.*;
import com.patchcraft.runtime.common.exception.BudgetExceededException;
import com.patchcraft.runtime.common.exception.CraftRuntimeException;
import com.patchcraft.runtime.common.exception.IllegalStateTransitionException;
import com.patchcraft.runtime.common.exception.RateLimitExceededException;
import com.patchcraft.runtime.common.exception.StaleExecutionEpochException;
import com.patchcraft.runtime.common.exception.TenantSuspendedException;
import com.patchcraft.runtime.orchestrator.dispatch.CommandDispatcher;
import com.patchcraft.runtime.orchestrator.domain.ExecutionOwnershipPolicy;
import com.patchcraft.runtime.orchestrator.domain.RepairVerdictEvaluator;
import com.patchcraft.runtime.orchestrator.domain.SubmitTaskCommand;
import com.patchcraft.runtime.orchestrator.lock.DistributedLeaseLock;
import com.patchcraft.runtime.orchestrator.entity.AgentCheckpointEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.ApprovalRequestEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus;
import com.patchcraft.runtime.orchestrator.outbox.WebhookOutboxService;
import com.patchcraft.runtime.orchestrator.repository.AgentCheckpointRepository;
import com.patchcraft.runtime.orchestrator.repository.AgentEventRepository;
import com.patchcraft.runtime.orchestrator.repository.AgentTaskRepository;
import com.patchcraft.runtime.orchestrator.repository.ApprovalRequestRepository;
import com.patchcraft.runtime.orchestrator.repository.TaskArtifactRepository;
import com.patchcraft.runtime.orchestrator.repository.WebhookOutboxRepository;
import com.patchcraft.runtime.orchestrator.sse.SseEventBroadcaster;
import com.patchcraft.runtime.orchestrator.state.TaskStateMachine;
import com.patchcraft.runtime.sandbox.SandboxLease;
import com.patchcraft.runtime.sandbox.WarmSandboxPool;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
public class TaskOrchestrationService {
    private static final List<TaskStatus> ACTIVE_STATUSES = List.of(
            TaskStatus.PENDING,
            TaskStatus.ALLOCATING,
            TaskStatus.RUNNING,
            TaskStatus.WAITING_APPROVAL,
            TaskStatus.RESUMING
    );
    private static final List<TaskStatus> WATCHDOG_RECOVERABLE_STATUSES = List.of(
            TaskStatus.ALLOCATING,
            TaskStatus.RUNNING,
            TaskStatus.RESUMING
    );

    private final AgentTaskRepository taskRepo;
    private final AgentEventRepository eventRepo;
    private final AgentCheckpointRepository checkpointRepo;
    private final ApprovalRequestRepository approvalRepo;
    private final WebhookOutboxRepository outboxRepo;
    private final TaskArtifactRepository artifactRepo;
    private final WarmSandboxPool sandboxPool;
    private final CommandDispatcher commandDispatcher;
    private final SseEventBroadcaster sseBroadcaster;
    private final WebhookOutboxService webhookOutboxService;
    private final TenantPolicyService tenantPolicyService;
    private final DistributedLeaseLock leaseLock;
    private final ObjectMapper objectMapper;
    private final ApplicationEventPublisher eventPublisher;
    private final TransactionTemplate requiresNewTx;
    private final TransactionTemplate readOnlyTx;
    private final String defaultProxyBaseUrl;
    private final String defaultPrimaryModel;
    private final String defaultFastModel;
    private volatile int maxActiveTasksPerTenant;
    private volatile long staleTaskTimeoutMinutes;
    private Clock clock = Clock.systemUTC();

    public TaskOrchestrationService(
            AgentTaskRepository taskRepo,
            AgentEventRepository eventRepo,
            AgentCheckpointRepository checkpointRepo,
            ApprovalRequestRepository approvalRepo,
            WebhookOutboxRepository outboxRepo,
            TaskArtifactRepository artifactRepo,
            WarmSandboxPool sandboxPool,
            CommandDispatcher commandDispatcher,
            SseEventBroadcaster sseBroadcaster,
            WebhookOutboxService webhookOutboxService,
            TenantPolicyService tenantPolicyService,
            DistributedLeaseLock leaseLock,
            ObjectMapper objectMapper,
            ApplicationEventPublisher eventPublisher,
            PlatformTransactionManager txManager,
            @Value("${craft.llm-gateway.public-base-url:http://localhost:8080/v1}") String defaultProxyBaseUrl,
            @Value("${craft.llm-gateway.primary-model:deepseek/deepseek-chat}") String defaultPrimaryModel,
            @Value("${craft.llm-gateway.fast-model:deepseek/deepseek-chat}") String defaultFastModel,
            @Value("${craft.tenant.max-active-tasks:64}") int maxActiveTasksPerTenant,
            @Value("${craft.task.stale-timeout-minutes:30}") long staleTaskTimeoutMinutes
    ) {
        this.taskRepo = taskRepo;
        this.eventRepo = eventRepo;
        this.checkpointRepo = checkpointRepo;
        this.approvalRepo = approvalRepo;
        this.outboxRepo = outboxRepo;
        this.artifactRepo = artifactRepo;
        this.sandboxPool = sandboxPool;
        this.commandDispatcher = commandDispatcher;
        this.sseBroadcaster = sseBroadcaster;
        this.webhookOutboxService = webhookOutboxService;
        this.tenantPolicyService = tenantPolicyService;
        this.leaseLock = leaseLock;
        this.objectMapper = objectMapper;
        this.eventPublisher = eventPublisher;
        this.requiresNewTx = new TransactionTemplate(txManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.readOnlyTx = new TransactionTemplate(txManager);
        this.readOnlyTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.readOnlyTx.setReadOnly(true);
        this.defaultProxyBaseUrl = defaultProxyBaseUrl;
        this.defaultPrimaryModel = defaultPrimaryModel;
        this.defaultFastModel = defaultFastModel;
        this.maxActiveTasksPerTenant = Math.max(1, maxActiveTasksPerTenant);
        this.staleTaskTimeoutMinutes = Math.max(1L, staleTaskTimeoutMinutes);
    }

    public void setMaxActiveTasksPerTenant(int maxActiveTasksPerTenant) {
        this.maxActiveTasksPerTenant = Math.max(1, maxActiveTasksPerTenant);
        this.tenantPolicyService.setDefaultMaxActiveTasks(this.maxActiveTasksPerTenant);
    }

    public int getMaxActiveTasksPerTenant() {
        return maxActiveTasksPerTenant;
    }

    public void setClock(Clock clock) {
        this.clock = clock;
    }

    public AgentTaskEntity submitTask(
            String tenantId,
            String repoUrl,
            String problemStatement,
            Long tokenBudget,
            String llmProxyBaseUrl,
            String primaryModel,
            PolicyConfig policy
    ) {
        return submitTask(tenantId, repoUrl, problemStatement, tokenBudget, llmProxyBaseUrl, primaryModel, policy, null, null);
    }

    public AgentTaskEntity submitTask(
            String tenantId,
            String repoUrl,
            String problemStatement,
            Long tokenBudget,
            String llmProxyBaseUrl,
            String primaryModel,
            PolicyConfig policy,
            String callbackUrl
    ) {
        return submitTask(tenantId, repoUrl, problemStatement, tokenBudget, llmProxyBaseUrl, primaryModel, policy, callbackUrl, null);
    }

    /**
     * Race-safe idempotent task submission:
     * 1. Claims `(tenant_id, idempotency_key)` in a short REQUIRES_NEW transaction BEFORE borrowing a sandbox
     *    or holding a DB connection across Docker CLI I/O.
     * 2. Concurrent duplicate submissions with the same Idempotency-Key recover cleanly from SQL unique
     *    constraint violation without allocating duplicate containers or dispatching duplicate commands.
     */
    public AgentTaskEntity submitTask(
            String tenantId,
            String repoUrl,
            String problemStatement,
            Long tokenBudget,
            String llmProxyBaseUrl,
            String primaryModel,
            PolicyConfig policy,
            String callbackUrl,
            String idempotencyKey
    ) {
        return submitTask(tenantId, repoUrl, problemStatement, tokenBudget, llmProxyBaseUrl, primaryModel, policy, callbackUrl, idempotencyKey, null, null);
    }

    public AgentTaskEntity submitTask(
            String tenantId,
            String repoUrl,
            String problemStatement,
            Long tokenBudget,
            String llmProxyBaseUrl,
            String primaryModel,
            PolicyConfig policy,
            String callbackUrl,
            String idempotencyKey,
            Integer priority,
            List<String> tags
    ) {
        return submitTask(
                tenantId, repoUrl, problemStatement, tokenBudget, llmProxyBaseUrl,
                primaryModel, policy, callbackUrl, idempotencyKey, priority, tags, false
        );
    }

    public AgentTaskEntity submitTask(
            String tenantId,
            String repoUrl,
            String problemStatement,
            Long tokenBudget,
            String llmProxyBaseUrl,
            String primaryModel,
            PolicyConfig policy,
            String callbackUrl,
            String idempotencyKey,
            Integer priority,
            List<String> tags,
            boolean queueIfPoolFull
    ) {
        return submitTask(
                tenantId, repoUrl, problemStatement, tokenBudget, llmProxyBaseUrl,
                primaryModel, policy, callbackUrl, idempotencyKey, priority, tags,
                queueIfPoolFull, null, null
        );
    }

    public AgentTaskEntity submitTask(
            String tenantId,
            String repoUrl,
            String problemStatement,
            Long tokenBudget,
            String llmProxyBaseUrl,
            String primaryModel,
            PolicyConfig policy,
            String callbackUrl,
            String idempotencyKey,
            Integer priority,
            List<String> tags,
            boolean queueIfPoolFull,
            Integer maxRetries,
            Integer timeoutSeconds
    ) {
        return submitTask(
                tenantId, repoUrl, problemStatement, tokenBudget, llmProxyBaseUrl,
                primaryModel, policy, callbackUrl, idempotencyKey, priority, tags,
                queueIfPoolFull, maxRetries, timeoutSeconds, null, null, null, null
        );
    }

    public AgentTaskEntity submitTask(
            String tenantId,
            String repoUrl,
            String problemStatement,
            Long tokenBudget,
            String llmProxyBaseUrl,
            String primaryModel,
            PolicyConfig policy,
            String callbackUrl,
            String idempotencyKey,
            Integer priority,
            List<String> tags,
            boolean queueIfPoolFull,
            Integer maxRetries,
            Integer timeoutSeconds,
            String baseCommit,
            String verificationMode,
            String verifyCommand,
            String regressionCommand
    ) {
        return submitTask(new SubmitTaskCommand(
                tenantId,
                repoUrl,
                problemStatement,
                tokenBudget,
                llmProxyBaseUrl,
                primaryModel,
                policy,
                callbackUrl,
                idempotencyKey,
                priority,
                tags,
                queueIfPoolFull,
                maxRetries,
                timeoutSeconds,
                baseCommit,
                new VerificationConfig(verificationMode, verifyCommand, regressionCommand)
        ));
    }

    /**
     * Canonical single submission entry point consuming immutable {@link SubmitTaskCommand}.
     * All external/internal callers (single, batch, manual retry, Watchdog auto-retry, templates,
     * schedules, webhooks) converge here so defaults, governance, and verification policies are uniform (F21-F22).
     */
    public AgentTaskEntity submitTask(SubmitTaskCommand cmd) {
        if (cmd == null) {
            throw new IllegalArgumentException("SubmitTaskCommand must not be null");
        }
        String tenantId = cmd.tenantId();
        String repoUrl = cmd.repoUrl();
        String problemStatement = cmd.problemStatement();
        Long tokenBudget = cmd.tokenBudget();
        String llmProxyBaseUrl = cmd.llmProxyBaseUrl();
        String primaryModel = cmd.primaryModel();
        PolicyConfig policy = cmd.policy();
        String callbackUrl = cmd.callbackUrl();
        String idempotencyKey = cmd.idempotencyKey();
        Integer priority = cmd.priority();
        List<String> tags = cmd.tags();
        boolean queueIfPoolFull = cmd.queueIfPoolFull();
        Integer maxRetries = cmd.maxRetries();
        Integer timeoutSeconds = cmd.timeoutSeconds();
        String baseCommit = cmd.baseCommit();
        VerificationConfig rawVer = cmd.verification() != null ? cmd.verification() : VerificationConfig.optional();

        String cleanCallback = (callbackUrl != null && !callbackUrl.isBlank()) ? callbackUrl.trim() : null;
        if (cleanCallback != null) {
            webhookOutboxService.validateCallbackUrl(cleanCallback);
        }

        int effectivePriority = priority == null ? 5 : priority;
        if (effectivePriority < 1 || effectivePriority > 10) {
            throw new IllegalArgumentException("priority must be between 1 (highest) and 10 (lowest)");
        }
        int effectiveMaxRetries = maxRetries == null ? 0 : maxRetries;
        if (effectiveMaxRetries < 0 || effectiveMaxRetries > 3) {
            throw new IllegalArgumentException("maxRetries must be between 0 and 3");
        }
        int effectiveTimeoutSeconds = timeoutSeconds == null ? 1800 : timeoutSeconds;
        if (effectiveTimeoutSeconds < 60 || effectiveTimeoutSeconds > 7200) {
            throw new IllegalArgumentException("timeoutSeconds must be between 60 and 7200");
        }
        String normalizedTagsCsv = normalizeTagsCsv(tags);
        String cleanBaseCommit = (baseCommit != null && !baseCommit.isBlank()) ? baseCommit.trim() : null;
        VerificationConfig validatedVer = VerificationConfig.validateAndNormalize(
                rawVer.mode(), rawVer.verifyCommand(), rawVer.regressionCommand()
        );
        String normVerMode = validatedVer.mode();
        String cleanVerifyCmd = validatedVer.verifyCommand();
        String cleanRegrCmd = validatedVer.regressionCommand();

        String cleanIdem = (idempotencyKey != null && !idempotencyKey.isBlank()) ? idempotencyKey.trim() : null;
        if (cleanIdem != null) {
            Optional<AgentTaskEntity> existing = readOnlyTx.execute(
                    s -> taskRepo.findByTenantIdAndIdempotencyKey(tenantId, cleanIdem));
            if (existing != null && existing.isPresent()) {
                return existing.get();
            }
        }

        String taskId = "task_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String resolvedPrimaryModel = (primaryModel != null && !primaryModel.isBlank()) ? primaryModel.trim() : defaultPrimaryModel;
        String resolvedProxyBaseUrl = (llmProxyBaseUrl != null && !llmProxyBaseUrl.isBlank()) ? llmProxyBaseUrl.trim() : defaultProxyBaseUrl;
        String serializedPolicyJson = toJson(policy != null ? policy : PolicyConfig.defaults());
        long[] effectiveBudgetHolder = new long[1];
        AgentTaskEntity claimed;
        try {
            claimed = requiresNewTx.execute(status -> {
                long approvedBudget = enforceTenantGovernance(tenantId, tokenBudget, resolvedPrimaryModel);
                effectiveBudgetHolder[0] = approvedBudget;
                AgentTaskEntity t = new AgentTaskEntity();
                t.setTaskId(taskId);
                t.setTenantId(tenantId);
                t.setRepoUrl(repoUrl);
                t.setCallbackUrl(cleanCallback);
                t.setIdempotencyKey(cleanIdem);
                t.setProblemStatement(problemStatement);
                t.setStatus(TaskStatus.PENDING);
                t.setTokenBudget(approvedBudget);
                t.setPriority(effectivePriority);
                t.setTagsCsv(normalizedTagsCsv);
                t.setMaxRetries(effectiveMaxRetries);
                t.setRetryCount(0);
                t.setTimeoutSeconds(effectiveTimeoutSeconds);
                t.setRequestedModel(resolvedPrimaryModel);
                t.setLlmBaseUrl(resolvedProxyBaseUrl);
                t.setPolicyJson(serializedPolicyJson);
                t.setExecutionEpoch(0L);
                t.setBaseCommit(cleanBaseCommit);
                t.setVerificationMode(normVerMode);
                t.setVerifyCommand(cleanVerifyCmd);
                t.setRegressionCommand(cleanRegrCmd);
                return taskRepo.saveAndFlush(t);
            });
        } catch (DataIntegrityViolationException dupEx) {
            if (cleanIdem != null) {
                Optional<AgentTaskEntity> winner = readOnlyTx.execute(
                        s -> taskRepo.findByTenantIdAndIdempotencyKey(tenantId, cleanIdem));
                if (winner != null && winner.isPresent()) {
                    return winner.get();
                }
            }
            throw dupEx;
        }

        if (queueIfPoolFull && !sandboxPool.hasAvailableCapacity()) {
            // Backpressure admission: persist task cleanly in PENDING priority queue instead of failing fast
            return claimed;
        }

        // Borrow sandbox container strictly outside DB transaction so HikariCP connections never stall on Docker I/O
        SandboxLease lease;
        try {
            lease = sandboxPool.borrow(taskId);
        } catch (com.patchcraft.runtime.common.exception.SandboxPoolExhaustedException exhaustedEx) {
            if (queueIfPoolFull) {
                return claimed;
            }
            markTaskFailedOutOfTx(taskId);
            throw exhaustedEx;
        } catch (RuntimeException borrowEx) {
            markTaskFailedOutOfTx(taskId);
            throw borrowEx;
        }

        record PreparedStart(AgentTaskEntity task, TaskCommand command) {}

        PreparedStart preparedStart = requiresNewTx.execute(status -> {
            AgentTaskEntity t = requireTask(taskId);
            transition(t, TaskStatus.ALLOCATING);
            t.setContainerId(lease.containerId());
            t.setExecutionEpoch(t.getExecutionEpoch() + 1L);
            transition(t, TaskStatus.RUNNING);
            TaskCommand startCmd = buildStartCommand(t, lease.containerId());
            t.setPendingCommandId("cmd_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12));
            t.setPendingCommandType(CommandType.START.name());
            t.setPendingCommandJson(toJson(startCmd));
            t.setDispatchStatus("PENDING");
            t.setDispatchAttempts(0);
            t.setLastDispatchError(null);
            return new PreparedStart(taskRepo.saveAndFlush(t), startCmd);
        });

        AgentTaskEntity effectiveTask = preparedStart != null ? preparedStart.task() : claimed;
        TaskCommand startCmd = preparedStart != null ? preparedStart.command() : buildStartCommand(effectiveTask, lease.containerId());
        return dispatchCommandWithRecoveryTracking(effectiveTask, startCmd);
    }

    /**
     * Dispatches a committed START/RESUME command strictly AFTER DB commit and records outcome (`DISPATCHED` vs `FAILED`).
     * On transient broker/Redis outage, preserves original task state, checkpoint, approval decision, and serialized
     * command JSON so {@link #retryPendingCommandDispatches()} reliably redelivers the exact original command even when
     * `maxRetries == 0` (D2; F35-F36).
     */
    private AgentTaskEntity dispatchCommandWithRecoveryTracking(AgentTaskEntity task, TaskCommand cmd) {
        Instant attemptAt = clock.instant();
        try {
            commandDispatcher.dispatch(cmd);
            return requiresNewTx.execute(status -> {
                AgentTaskEntity fresh = requireTask(task.getTaskId());
                fresh.setDispatchStatus("DISPATCHED");
                fresh.setDispatchAttempts(fresh.getDispatchAttempts() + 1);
                fresh.setLastDispatchAt(attemptAt);
                fresh.setLastDispatchError(null);
                return taskRepo.saveAndFlush(fresh);
            });
        } catch (RuntimeException dispatchEx) {
            String errMsg = truncate(dispatchEx.getMessage() != null ? dispatchEx.getMessage() : dispatchEx.getClass().getSimpleName(), 500);
            return requiresNewTx.execute(status -> {
                AgentTaskEntity fresh = requireTask(task.getTaskId());
                fresh.setDispatchStatus("FAILED");
                fresh.setDispatchAttempts(fresh.getDispatchAttempts() + 1);
                fresh.setLastDispatchAt(attemptAt);
                fresh.setLastDispatchError(errMsg);
                return taskRepo.saveAndFlush(fresh);
            });
        }
    }

    @Scheduled(fixedDelayString = "${craft.dispatch.retry-interval-ms:15000}")
    public void scheduledRetryPendingCommandDispatches() {
        leaseLock.runWithLease(
                "craft:lock:command-dispatch-retry",
                Duration.ofSeconds(12),
                this::retryPendingCommandDispatches
        );
    }

    /**
     * Leader-elected & admin-callable recovery sweep redelivering exact persisted START/RESUME commands whose
     * post-commit dispatch failed or crashed mid-flight, preserving original checkpoint & approval decision even when
     * `maxRetries == 0` (F35-F36). Once `DISPATCHED`, commands are never re-sent.
     */
    public int retryPendingCommandDispatches() {
        List<AgentTaskEntity> pending = readOnlyTx.execute(
                s -> taskRepo.findByDispatchStatusInAndStatusInAndDispatchAttemptsLessThan(
                        List.of("PENDING", "FAILED"),
                        List.of(TaskStatus.RUNNING, TaskStatus.RESUMING),
                        5
                ));
        if (pending == null || pending.isEmpty()) {
            return 0;
        }
        int recovered = 0;
        for (AgentTaskEntity candidate : pending) {
            if (candidate.getPendingCommandJson() == null || candidate.getPendingCommandJson().isBlank()) {
                continue;
            }
            TaskCommand cmd;
            try {
                cmd = objectMapper.readValue(candidate.getPendingCommandJson(), TaskCommand.class);
            } catch (Exception parseEx) {
                requiresNewTx.executeWithoutResult(status -> {
                    AgentTaskEntity fresh = requireTask(candidate.getTaskId());
                    fresh.setDispatchStatus("FAILED");
                    fresh.setDispatchAttempts(5);
                    fresh.setLastDispatchError("Corrupt pending_command_json: " + truncate(parseEx.getMessage(), 300));
                    taskRepo.saveAndFlush(fresh);
                });
                continue;
            }
            AgentTaskEntity after = dispatchCommandWithRecoveryTracking(candidate, cmd);
            if (after != null && "DISPATCHED".equals(after.getDispatchStatus())) {
                recovered++;
            }
        }
        return recovered;
    }

    public record ExecutionLease(String taskId, String workerId, long executionEpoch, String status, long lastSeqId) {}

    /**
     * Grants exclusive execution ownership to `workerId` by atomically advancing the task's
     * monotonic fencing epoch (`execution_epoch + 1`) and returning `lastSeqId` so a taking-over
     * worker continues strictly above prior sequence numbers without colliding on `(task_id, seq_id)`.
     * Any resurrected worker carrying an older/missing epoch or mismatched workerId is fenced out
     * with HTTP 409 STALE_EXECUTION_EPOCH on subsequent events, checkpoints, and artifacts.
     */
    @Transactional
    public ExecutionLease claimTaskExecution(String taskId, String workerId) {
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId is required to claim task execution");
        }
        AgentTaskEntity task = requireTask(taskId);
        if (task.getStatus().isTerminal()) {
            throw new IllegalStateTransitionException(taskId, task.getStatus(), TaskStatus.RUNNING);
        }
        long nextEpoch = task.getExecutionEpoch() + 1L;
        task.setExecutionEpoch(nextEpoch);
        task.setActiveWorkerId(workerId.trim().length() > 64 ? workerId.trim().substring(0, 64) : workerId.trim());
        taskRepo.saveAndFlush(task);
        return new ExecutionLease(
                task.getTaskId(),
                task.getActiveWorkerId(),
                nextEpoch,
                task.getStatus().name(),
                task.getLastSeqId()
        );
    }

    /**
     * Enforces distributed worker fencing for managed tasks. Once a worker has claimed execution ownership
     * (`activeWorkerId != null`), all subsequent events, checkpoints, and artifacts MUST supply a non-null
     * `executionEpoch >= task.executionEpoch` and (if supplied) matching `workerId`.
     */
    public static void enforceExecutionOwnership(AgentTaskEntity task, Long suppliedEpoch, String suppliedWorkerId) {
        ExecutionOwnershipPolicy.enforce(task, suppliedEpoch, suppliedWorkerId, false);
    }

    public AgentEventEntity ingestEvent(AgentEvent event) {
        return ingestEvent(event, null, null);
    }

    public AgentEventEntity ingestEvent(AgentEvent event, Long suppliedEpoch) {
        return ingestEvent(event, suppliedEpoch, null);
    }

    /**
     * Race-proof idempotent Event Sourcing ingestion with strict execution-epoch and worker-identity fencing.
     */
    public AgentEventEntity ingestEvent(AgentEvent event, Long suppliedEpoch, String suppliedWorkerId) {
        final int maxAttempts = 6;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                IngestOutcome outcome = requiresNewTx.execute(
                        status -> persistEventInTx(event, suppliedEpoch, suppliedWorkerId));
                if (outcome != null && outcome.newlyPersisted()) {
                    sseBroadcaster.broadcast(outcome.entity());
                    if (outcome.terminalStatus() != null) {
                        eventPublisher.publishEvent(new TaskTerminalEvent(event.taskId(), outcome.terminalStatus()));
                    }
                }
                return outcome != null ? outcome.entity() : null;
            } catch (DataIntegrityViolationException dupEx) {
                Optional<AgentEventEntity> winner = readOnlyTx.execute(
                        status -> eventRepo.findByTaskIdAndSeqId(event.taskId(), event.seqId()));
                if (winner != null && winner.isPresent()) {
                    return winner.get();
                }
                if (attempt == maxAttempts) {
                    throw dupEx;
                }
                try {
                    Thread.sleep(10L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw dupEx;
                }
            } catch (ConcurrencyFailureException concEx) {
                if (attempt == maxAttempts) {
                    throw concEx;
                }
                try {
                    Thread.sleep(10L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw concEx;
                }
            }
        }
        throw new CraftRuntimeException("Failed to ingest event after retries: " + event.taskId() + "#" + event.seqId());
    }

    private record IngestOutcome(AgentEventEntity entity, boolean newlyPersisted, TaskStatus terminalStatus) {}

    private IngestOutcome persistEventInTx(AgentEvent event, Long suppliedEpoch, String suppliedWorkerId) {
        AgentTaskEntity task = requireTask(event.taskId());
        Long effectiveEpoch = suppliedEpoch != null ? suppliedEpoch : event.executionEpoch();
        String effectiveWorker = (suppliedWorkerId != null && !suppliedWorkerId.isBlank())
                ? suppliedWorkerId
                : event.workerId();
        enforceExecutionOwnership(task, effectiveEpoch, effectiveWorker);

        Optional<AgentEventEntity> existing = eventRepo.findByTaskIdAndSeqId(event.taskId(), event.seqId());
        if (existing.isPresent()) {
            return new IngestOutcome(existing.get(), false, null);
        }

        AgentEventEntity entity = new AgentEventEntity();
        entity.setTaskId(event.taskId());
        entity.setSeqId(event.seqId());
        entity.setStepCount(event.stepCount());
        entity.setEventType(event.eventType());
        entity.setTraceId(event.traceId());
        entity.setPayloadJson(toJson(event));
        entity.setCreatedAt(event.timestamp() != null ? event.timestamp() : Instant.now());
        AgentEventEntity saved = eventRepo.saveAndFlush(entity);

        Map<String, Object> payload = event.payload() != null ? event.payload() : Map.of();
        boolean requiresEntitySave = false;
        switch (event.eventType()) {
            case TASK_STARTED -> {
                if (task.getStatus() == TaskStatus.RESUMING || task.getStatus() == TaskStatus.ALLOCATING) {
                    transition(task, TaskStatus.RUNNING);
                    requiresEntitySave = true;
                }
            }
            case CHECKPOINT_SAVED -> {
                Object ckptId = payload.get("checkpoint_id");
                if (ckptId != null) {
                    task.setLatestCheckpointId(ckptId.toString());
                    requiresEntitySave = true;
                }
            }
            case APPROVAL_REQUIRED -> {
                if (task.getStatus() == TaskStatus.CANCELLED) {
                    // Absorb late in-flight worker event after user cancellation without resurrecting approval
                    break;
                }
                transition(task, TaskStatus.WAITING_APPROVAL);
                requiresEntitySave = true;
                String approvalId = String.valueOf(payload.getOrDefault("approval_id", "appr_" + UUID.randomUUID().toString().substring(0, 8)));
                if (!approvalRepo.existsById(approvalId)) {
                    ApprovalRequestEntity req = new ApprovalRequestEntity();
                    req.setApprovalId(approvalId);
                    req.setTaskId(task.getTaskId());
                    req.setCheckpointId(String.valueOf(payload.getOrDefault("checkpoint_id", task.getLatestCheckpointId())));
                    req.setToolName(String.valueOf(payload.getOrDefault("tool_name", "bash")));
                    req.setCommandPreview(String.valueOf(payload.getOrDefault("command", "")));
                    req.setRiskReason(String.valueOf(payload.getOrDefault("risk_reason", "High-risk command")));
                    req.setStatus("PENDING");
                    req.setCreatedAt(Instant.now());
                    approvalRepo.save(req);
                }
            }
            case TASK_FINISHED -> {
                applyMetricsFromPayload(task, payload);
                if (task.getStatus() == TaskStatus.CANCELLED) {
                    break;
                }
                if (task.getBaseCommit() == null && payload.get("base_commit") != null) {
                    String bc = payload.get("base_commit").toString().trim();
                    if (!bc.isBlank()) {
                        task.setBaseCommit(bc.length() > 64 ? bc.substring(0, 64) : bc);
                    }
                }
                RepairVerdictEvaluator.VerdictDecision decision = RepairVerdictEvaluator.evaluate(
                        task.getVerificationMode(),
                        task.getRegressionCommand(),
                        artifactRepo.findByTaskIdAndArtifactType(task.getTaskId(), "PATCH"),
                        artifactRepo.findByTaskIdAndArtifactType(task.getTaskId(), "VERIFICATION_REPORT"),
                        EventType.TASK_FINISHED,
                        payload
                );
                task.setRepairVerdict(decision.verdict());
                task.setVerdictReason(truncate(decision.reason(), 500));
                transition(task, TaskStatus.COMPLETED);
                requiresEntitySave = true;
                releaseTaskSandbox(task, true);
                Map<String, Object> outboxPayload = new java.util.LinkedHashMap<>(payload);
                outboxPayload.put("repair_verdict", decision.verdict().name());
                outboxPayload.put("verdict_reason", task.getVerdictReason());
                webhookOutboxService.enqueueWithinTransaction(task, EventType.TASK_FINISHED.name(), outboxPayload);
            }
            case TASK_FAILED -> {
                applyMetricsFromPayload(task, payload);
                if (!task.getStatus().isTerminal()) {
                    RepairVerdictEvaluator.VerdictDecision decision = RepairVerdictEvaluator.evaluate(
                            task.getVerificationMode(),
                            task.getRegressionCommand(),
                            artifactRepo.findByTaskIdAndArtifactType(task.getTaskId(), "PATCH"),
                            artifactRepo.findByTaskIdAndArtifactType(task.getTaskId(), "VERIFICATION_REPORT"),
                            EventType.TASK_FAILED,
                            payload
                    );
                    task.setRepairVerdict(decision.verdict());
                    task.setVerdictReason(truncate(decision.reason(), 500));
                    transition(task, TaskStatus.FAILED);
                    Object reasonObj = payload.get("reason");
                    if (reasonObj == null) {
                        reasonObj = payload.get("exit_status");
                    }
                    if (reasonObj != null) {
                        task.setFailureReason(truncate(reasonObj.toString(), 500));
                    }
                    requiresEntitySave = true;
                    releaseTaskSandbox(task, false);
                    Map<String, Object> outboxPayload = new java.util.LinkedHashMap<>(payload);
                    outboxPayload.put("repair_verdict", decision.verdict().name());
                    outboxPayload.put("verdict_reason", task.getVerdictReason());
                    webhookOutboxService.enqueueWithinTransaction(task, EventType.TASK_FAILED.name(), outboxPayload);
                }
            }
            default -> {
                // High-frequency telemetry events advance last_seq_id atomically without bumping @Version
            }
        }

        if (requiresEntitySave) {
            if (event.seqId() > task.getLastSeqId()) {
                task.setLastSeqId(event.seqId());
            }
            taskRepo.saveAndFlush(task);
        } else {
            taskRepo.advanceLastSeqId(task.getTaskId(), event.seqId(), clock.instant());
        }
        TaskStatus terminalStatus = task.getStatus().isTerminal() ? task.getStatus() : null;
        return new IngestOutcome(saved, true, terminalStatus);
    }

    @Transactional
    public AgentCheckpointEntity saveCheckpointJson(String taskId, String rawCheckpointJson) {
        return saveCheckpointJson(taskId, rawCheckpointJson, null, null);
    }

    @Transactional
    public AgentCheckpointEntity saveCheckpointJson(String taskId, String rawCheckpointJson, Long suppliedEpoch) {
        return saveCheckpointJson(taskId, rawCheckpointJson, suppliedEpoch, null);
    }

    @Transactional
    public AgentCheckpointEntity saveCheckpointJson(
            String taskId,
            String rawCheckpointJson,
            Long suppliedEpoch,
            String suppliedWorkerId
    ) {
        AgentTaskEntity task = requireTask(taskId);
        enforceExecutionOwnership(task, suppliedEpoch, suppliedWorkerId);
        try {
            JsonNode root = objectMapper.readTree(rawCheckpointJson);
            String checkpointId = root.path("checkpoint_id").asText();
            if (checkpointId.isBlank()) {
                throw new IllegalArgumentException("checkpoint_id is required");
            }
            AgentCheckpointEntity entity = new AgentCheckpointEntity();
            entity.setCheckpointId(checkpointId);
            entity.setTaskId(taskId);
            entity.setParentCheckpointId(root.path("parent_checkpoint_id").isNull() ? null : root.path("parent_checkpoint_id").asText(null));
            entity.setStepCount(root.path("step_count").asInt(0));
            entity.setSeqId(root.path("seq_id").asLong(0));
            entity.setStatus(root.path("status").asText("RUNNING"));
            entity.setStateJson(rawCheckpointJson);
            entity.setCreatedAt(Instant.now());
            return checkpointRepo.save(entity);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid checkpoint JSON payload", e);
        }
    }

    @Transactional(readOnly = true)
    public Optional<AgentCheckpointEntity> loadCheckpoint(String taskId, String checkpointId) {
        return checkpointRepo.findById(checkpointId).filter(c -> c.getTaskId().equals(taskId));
    }

    @Transactional(readOnly = true)
    public Optional<AgentCheckpointEntity> loadLatestCheckpoint(String taskId) {
        return checkpointRepo.findTopByTaskIdOrderByCreatedAtDesc(taskId);
    }

    @Transactional(readOnly = true)
    public List<String> listCheckpointIds(String taskId) {
        return checkpointRepo.findByTaskIdOrderByCreatedAtAsc(taskId)
                .stream().map(AgentCheckpointEntity::getCheckpointId).toList();
    }

    @Transactional(readOnly = true)
    public List<CheckpointSummary> listCheckpointSummaries(String taskId) {
        requireTask(taskId);
        return checkpointRepo.findByTaskIdOrderByCreatedAtAsc(taskId)
                .stream()
                .map(c -> new CheckpointSummary(
                        c.getCheckpointId(),
                        c.getParentCheckpointId(),
                        c.getStepCount(),
                        c.getSeqId(),
                        c.getStatus(),
                        c.getCreatedAt()
                ))
                .toList();
    }

    /**
     * Human-in-the-Loop approval endpoint: validates WAITING_APPROVAL state, persists audit decision,
     * transitions WAITING_APPROVAL -> RESUMING inside an isolated DB transaction, and dispatches the
     * RESUME TaskCommand strictly AFTER DB commit so workers never observe uncommitted state or receive
     * phantom commands on rollback (ARCHITECTURE_REVIEW §3.3).
     */
    public ApprovalRequestEntity submitApprovalDecision(String approvalId, ApprovalDecision decision) {
        record CommittedApproval(ApprovalRequestEntity request, AgentTaskEntity task, TaskCommand resumeCommand) {}

        CommittedApproval committed = requiresNewTx.execute(status -> {
            ApprovalRequestEntity req = approvalRepo.findById(approvalId)
                    .orElseThrow(() -> new CraftRuntimeException("Approval request not found: " + approvalId));
            if (!"PENDING".equals(req.getStatus())) {
                throw new CraftRuntimeException("Approval " + approvalId + " already decided with status " + req.getStatus());
            }

            AgentTaskEntity task = requireTask(req.getTaskId());
            TaskStateMachine.assertTransition(task.getTaskId(), task.getStatus(), TaskStatus.RESUMING);

            req.setStatus(Boolean.TRUE.equals(decision.approved()) ? "APPROVED" : "REJECTED");
            req.setReviewerId(decision.reviewerId());
            req.setDecisionJson(toJson(decision));
            req.setDecidedAt(Instant.now());
            ApprovalRequestEntity savedReq = approvalRepo.saveAndFlush(req);

            transition(task, TaskStatus.RESUMING);
            task.setExecutionEpoch(task.getExecutionEpoch() + 1L);
            TaskCommand resumeCmd = buildResumeCommand(task, task.getContainerId(), savedReq.getCheckpointId(), decision);
            task.setPendingCommandId("cmd_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12));
            task.setPendingCommandType(CommandType.RESUME.name());
            task.setPendingCommandJson(toJson(resumeCmd));
            task.setDispatchStatus("PENDING");
            task.setDispatchAttempts(0);
            task.setLastDispatchError(null);
            AgentTaskEntity savedTask = taskRepo.saveAndFlush(task);

            return new CommittedApproval(savedReq, savedTask, resumeCmd);
        });

        dispatchCommandWithRecoveryTracking(committed.task(), committed.resumeCommand());
        return committed.request();
    }

    /**
     * Time-Travel replay: creates a branched child task starting from an existing checkpoint snapshot.
     * Borrows sandbox strictly OUTSIDE DB transactions and releases it if command dispatch fails.
     */
    public AgentTaskEntity forkFromCheckpoint(String sourceTaskId, String checkpointId, String overrideInstruction) {
        String forkedTaskId = "task_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String newCkptId = "ckpt_fork_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);

        AgentTaskEntity prepared = requiresNewTx.execute(status -> {
            AgentTaskEntity sourceTask = requireTask(sourceTaskId);
            String effectiveModel = sourceTask.getRequestedModel() != null ? sourceTask.getRequestedModel() : defaultPrimaryModel;
            long approvedForkBudget = enforceTenantGovernance(
                    sourceTask.getTenantId(),
                    Math.min(sourceTask.getTokenBudget(), tenantPolicyService.getEffectivePolicy(sourceTask.getTenantId()).maxTokenBudgetPerTask()),
                    effectiveModel
            );
            AgentCheckpointEntity sourceCkpt = loadCheckpoint(sourceTaskId, checkpointId)
                    .orElseThrow(() -> new CraftRuntimeException("Checkpoint not found: " + checkpointId));

            AgentTaskEntity forked = new AgentTaskEntity();
            forked.setTaskId(forkedTaskId);
            forked.setTenantId(sourceTask.getTenantId());
            forked.setRepoUrl(sourceTask.getRepoUrl());
            forked.setProblemStatement(overrideInstruction != null && !overrideInstruction.isBlank()
                    ? overrideInstruction : sourceTask.getProblemStatement());
            forked.setStatus(TaskStatus.PENDING);
            forked.setParentTaskId(sourceTaskId);
            forked.setForkedFromCheckpointId(checkpointId);
            forked.setTokenBudget(approvedForkBudget);
            SubmitTaskCommand.copyInheritedConfigForFork(
                    sourceTask,
                    forked,
                    effectiveModel,
                    sourceTask.getLlmBaseUrl() != null ? sourceTask.getLlmBaseUrl() : defaultProxyBaseUrl
            );
            forked.setExecutionEpoch(0L);
            taskRepo.save(forked);

            String rewrittenStateJson = rewriteCheckpointForFork(
                    sourceCkpt.getStateJson(),
                    forkedTaskId,
                    newCkptId,
                    sourceCkpt.getCheckpointId(),
                    overrideInstruction
            );
            AgentCheckpointEntity cloned = new AgentCheckpointEntity();
            cloned.setCheckpointId(newCkptId);
            cloned.setTaskId(forkedTaskId);
            cloned.setParentCheckpointId(sourceCkpt.getCheckpointId());
            cloned.setStepCount(sourceCkpt.getStepCount());
            cloned.setSeqId(0L);
            cloned.setStatus("RUNNING");
            cloned.setStateJson(rewrittenStateJson);
            cloned.setCreatedAt(Instant.now());
            checkpointRepo.save(cloned);
            return forked;
        });

        SandboxLease lease;
        try {
            lease = sandboxPool.borrow(forkedTaskId);
        } catch (RuntimeException borrowEx) {
            markTaskFailedOutOfTx(forkedTaskId);
            throw borrowEx;
        }

        AgentTaskEntity runningFork = requiresNewTx.execute(status -> {
            AgentTaskEntity t = requireTask(forkedTaskId);
            transition(t, TaskStatus.ALLOCATING);
            t.setContainerId(lease.containerId());
            t.setLatestCheckpointId(newCkptId);
            t.setExecutionEpoch(t.getExecutionEpoch() + 1L);
            transition(t, TaskStatus.RUNNING);
            return taskRepo.saveAndFlush(t);
        });

        AgentTaskEntity effectiveFork = runningFork != null ? runningFork : prepared;
        TaskCommand resumeCmd = buildResumeCommand(effectiveFork, lease.containerId(), newCkptId, null);
        try {
            commandDispatcher.dispatch(resumeCmd);
        } catch (RuntimeException dispatchEx) {
            sandboxPool.release(lease.containerId(), false);
            markTaskFailedOutOfTx(forkedTaskId);
            throw dispatchEx;
        }
        return effectiveFork;
    }

    private void markTaskFailedOutOfTx(String taskId) {
        requiresNewTx.executeWithoutResult(status -> taskRepo.findById(taskId).ifPresent(t -> {
            if (!t.getStatus().isTerminal()) {
                transition(t, TaskStatus.FAILED);
                taskRepo.save(t);
                eventPublisher.publishEvent(new TaskTerminalEvent(taskId, TaskStatus.FAILED));
            }
        }));
    }

    @Transactional
    public AgentTaskEntity cancelTask(String taskId) {
        AgentTaskEntity task = requireTask(taskId);
        if (!task.getStatus().isTerminal()) {
            transition(task, TaskStatus.CANCELLED);
            releaseTaskSandbox(task, false);
            taskRepo.save(task);
            commandDispatcher.dispatch(TaskCommand.cancel(taskId, task.getTenantId()));
            eventPublisher.publishEvent(new TaskTerminalEvent(taskId, TaskStatus.CANCELLED));
        }
        return task;
    }

    /**
     * Cluster leader-elected scheduled sweep for stale PENDING HITL approvals:
     * acquires `DistributedLeaseLock` so only 1 replica executes DB scans per interval,
     * and wraps execution in `requiresNewTx` to avoid Spring @Transactional self-invocation pitfalls.
     */
    @Scheduled(fixedDelayString = "${craft.approval.sweep-interval-ms:60000}")
    public void scheduledExpireStaleApprovals() {
        leaseLock.runWithLease(
                "craft:lock:approval-expiry",
                Duration.ofSeconds(45),
                () -> requiresNewTx.execute(s -> expireStaleApprovalsOlderThan(Duration.ofMinutes(30)))
        );
    }

    @Transactional
    public int expireStaleApprovals() {
        return expireStaleApprovalsOlderThan(Duration.ofMinutes(30));
    }

    @Transactional
    public int expireStaleApprovalsOlderThan(Duration timeout) {
        Instant cutoff = clock.instant().minus(timeout);
        List<ApprovalRequestEntity> pending = approvalRepo.findByStatusOrderByCreatedAtAsc("PENDING");
        int expiredCount = 0;
        for (ApprovalRequestEntity req : pending) {
            if (req.getCreatedAt().isBefore(cutoff)) {
                req.setStatus("EXPIRED");
                req.setDecidedAt(clock.instant());
                approvalRepo.save(req);

                taskRepo.findById(req.getTaskId()).ifPresent(task -> {
                    if (task.getStatus() == TaskStatus.WAITING_APPROVAL) {
                        transition(task, TaskStatus.CANCELLED);
                        releaseTaskSandbox(task, false);
                        taskRepo.save(task);
                        commandDispatcher.dispatch(TaskCommand.cancel(task.getTaskId(), task.getTenantId()));
                        eventPublisher.publishEvent(new TaskTerminalEvent(task.getTaskId(), TaskStatus.CANCELLED));
                    }
                });
                expiredCount++;
            }
        }
        return expiredCount;
    }

    @Transactional(readOnly = true)
    public SseEmitter streamTaskEvents(String taskId, long lastEventId) {
        requireTask(taskId);
        return sseBroadcaster.subscribe(
                taskId,
                lastEventId,
                () -> eventRepo.findByTaskIdAndSeqIdGreaterThanOrderBySeqIdAsc(taskId, lastEventId)
        );
    }

    @Transactional(readOnly = true)
    public List<AgentEventEntity> getEventsAfter(String taskId, long afterSeqId) {
        return getEventsAfter(taskId, afterSeqId, null);
    }

    @Transactional(readOnly = true)
    public List<AgentEventEntity> getEventsAfter(String taskId, long afterSeqId, EventType eventType) {
        requireTask(taskId);
        if (eventType != null) {
            return eventRepo.findByTaskIdAndEventTypeAndSeqIdGreaterThanOrderBySeqIdAsc(taskId, eventType, afterSeqId);
        }
        return eventRepo.findByTaskIdAndSeqIdGreaterThanOrderBySeqIdAsc(taskId, afterSeqId);
    }

    public record TaskLineageNode(
            String taskId,
            String parentTaskId,
            String forkedFromCheckpointId,
            String relation,
            TaskStatus status,
            int priority,
            int retryCount,
            double costUsd,
            Instant createdAt
    ) {}

    public record TaskLineageGraph(
            String rootTaskId,
            String requestedTaskId,
            int totalNodes,
            List<TaskLineageNode> nodes
    ) {}

    /**
     * Traverses upward (cycle-guarded, depth<=32) to the lineage root and BFS-expands all
     * descendant Time-Travel forks, manual retries, and watchdog auto-retries.
     */
    @Transactional(readOnly = true)
    public TaskLineageGraph getTaskLineage(String taskId) {
        AgentTaskEntity current = requireTask(taskId);
        java.util.Set<String> visitedUp = new LinkedHashSet<>();
        AgentTaskEntity root = current;
        int hops = 0;
        while (root.getParentTaskId() != null && !root.getParentTaskId().isBlank() && hops < 32) {
            visitedUp.add(root.getTaskId());
            if (visitedUp.contains(root.getParentTaskId())) {
                break;
            }
            Optional<AgentTaskEntity> parentOpt = taskRepo.findById(root.getParentTaskId());
            if (parentOpt.isEmpty()) {
                break;
            }
            root = parentOpt.get();
            hops++;
        }

        List<TaskLineageNode> nodes = new ArrayList<>();
        java.util.ArrayDeque<AgentTaskEntity> queue = new java.util.ArrayDeque<>();
        java.util.Set<String> seen = new LinkedHashSet<>();
        queue.add(root);
        seen.add(root.getTaskId());

        while (!queue.isEmpty() && nodes.size() < 100) {
            AgentTaskEntity node = queue.poll();
            String relation = "ROOT";
            if (node.getParentTaskId() != null && !node.getParentTaskId().isBlank()) {
                if (node.getForkedFromCheckpointId() != null && !node.getForkedFromCheckpointId().isBlank()) {
                    relation = "FORK";
                } else if (node.getTagsCsv() != null && node.getTagsCsv().contains(",auto-retry,")) {
                    relation = "AUTO_RETRY";
                } else {
                    relation = "RETRY";
                }
            }
            nodes.add(new TaskLineageNode(
                    node.getTaskId(),
                    node.getParentTaskId(),
                    node.getForkedFromCheckpointId(),
                    relation,
                    node.getStatus(),
                    node.getPriority(),
                    node.getRetryCount(),
                    node.getCostUsd(),
                    node.getCreatedAt()
            ));
            for (AgentTaskEntity child : taskRepo.findByParentTaskIdOrderByCreatedAtAsc(node.getTaskId())) {
                if (seen.add(child.getTaskId())) {
                    queue.add(child);
                }
            }
        }
        return new TaskLineageGraph(root.getTaskId(), taskId, nodes.size(), nodes);
    }

    /**
     * Dynamically updates priority (for non-terminal tasks, enabling live queue escalation)
     * and/or validated tags on an existing task.
     */
    @Transactional
    public AgentTaskEntity updateTaskMetadata(String taskId, Integer priority, List<String> tags) {
        AgentTaskEntity task = requireTask(taskId);
        if (priority != null) {
            if (priority < 1 || priority > 10) {
                throw new IllegalArgumentException("priority must be between 1 (highest) and 10 (lowest)");
            }
            if (task.getStatus().isTerminal()) {
                throw new IllegalArgumentException(
                        "Cannot change priority on terminal task (status=" + task.getStatus() + ")");
            }
            task.setPriority(priority);
        }
        if (tags != null) {
            task.setTagsCsv(normalizeTagsCsv(tags));
        }
        return taskRepo.saveAndFlush(task);
    }

    @Transactional(readOnly = true)
    public Page<AgentEventEntity> searchSystemEvents(
            EventType eventType,
            String taskId,
            String traceId,
            Integer sinceMinutes,
            int page,
            int size
    ) {
        String cleanTask = (taskId != null && !taskId.isBlank()) ? taskId.trim() : null;
        String cleanTrace = (traceId != null && !traceId.isBlank()) ? traceId.trim() : null;
        Instant since = (sinceMinutes != null && sinceMinutes > 0)
                ? clock.instant().minus(Duration.ofMinutes(sinceMinutes))
                : null;
        int safePage = Math.max(0, page);
        int safeSize = Math.min(100, Math.max(1, size));
        return eventRepo.searchSystemEvents(
                eventType,
                cleanTask,
                cleanTrace,
                since,
                PageRequest.of(safePage, safeSize, Sort.by(Sort.Direction.DESC, "createdAt", "id"))
        );
    }

    @Transactional(readOnly = true)
    public AgentTaskEntity getTask(String taskId) {
        return requireTask(taskId);
    }

    @Transactional(readOnly = true)
    public List<AgentTaskEntity> listTasks(String tenantId) {
        return tenantId == null || tenantId.isBlank()
                ? taskRepo.findAll()
                : taskRepo.findByTenantIdOrderByCreatedAtDesc(tenantId);
    }

    @Transactional(readOnly = true)
    public Page<AgentTaskEntity> searchTasks(String tenantId, TaskStatus status, String query, int page, int size) {
        return searchTasks(tenantId, status, query, null, false, page, size);
    }

    @Transactional(readOnly = true)
    public Page<AgentTaskEntity> searchTasks(
            String tenantId,
            TaskStatus status,
            String query,
            String tag,
            boolean sortByPriority,
            int page,
            int size
    ) {
        String cleanTenant = (tenantId != null && !tenantId.isBlank()) ? tenantId.trim() : null;
        String cleanQuery = (query != null && !query.isBlank()) ? query.trim() : null;
        String cleanTag = (tag != null && !tag.isBlank()) ? tag.trim().toLowerCase(java.util.Locale.ROOT) : null;
        if (cleanTag != null && !cleanTag.matches("^[a-z0-9][a-z0-9_.-]{0,23}$")) {
            throw new IllegalArgumentException("Invalid tag filter '" + cleanTag + "'; wildcards are not permitted");
        }
        int safePage = Math.max(0, page);
        int safeSize = Math.min(100, Math.max(1, size));
        Sort sort = sortByPriority
                ? Sort.by(Sort.Order.asc("priority"), Sort.Order.desc("createdAt"))
                : Sort.by(Sort.Direction.DESC, "createdAt");
        return taskRepo.searchTasks(
                cleanTenant,
                status,
                cleanTag,
                cleanQuery,
                PageRequest.of(safePage, safeSize, sort)
        );
    }

    private static String normalizeTagsCsv(List<String> tags) {
        if (tags == null || tags.isEmpty()) {
            return null;
        }
        List<String> clean = tags.stream()
                .filter(t -> t != null && !t.isBlank())
                .map(t -> t.trim().toLowerCase(java.util.Locale.ROOT))
                .peek(t -> {
                    if (!t.matches("^[a-z0-9][a-z0-9_.-]{0,23}$")) {
                        throw new IllegalArgumentException("Invalid task tag '" + t + "'; use 1..24 chars matching [a-z0-9_.-]");
                    }
                })
                .distinct()
                .limit(8)
                .toList();
        return clean.isEmpty() ? null : ("," + String.join(",", clean) + ",");
    }

    @Transactional(readOnly = true)
    public List<ApprovalRequestEntity> listPendingApprovals() {
        return approvalRepo.findByStatusOrderByCreatedAtAsc("PENDING");
    }

    /**
     * Batch-loads owning tasks in a single IN query to avoid N+1 database round-trips
     * when filtering pending approvals for a specific tenant.
     */
    @Transactional(readOnly = true)
    public List<ApprovalRequestEntity> listPendingApprovalsForTenant(String tenantId) {
        List<ApprovalRequestEntity> pending = approvalRepo.findByStatusOrderByCreatedAtAsc("PENDING");
        if (pending.isEmpty()) {
            return List.of();
        }
        List<String> taskIds = pending.stream().map(ApprovalRequestEntity::getTaskId).distinct().toList();
        Map<String, String> taskTenantMap = new LinkedHashMap<>();
        for (AgentTaskEntity t : taskRepo.findAllById(taskIds)) {
            taskTenantMap.put(t.getTaskId(), t.getTenantId());
        }
        return pending.stream()
                .filter(req -> tenantId.equals(taskTenantMap.get(req.getTaskId())))
                .toList();
    }

    @Transactional(readOnly = true)
    public ApprovalRequestEntity getApproval(String approvalId) {
        return approvalRepo.findById(approvalId)
                .orElseThrow(() -> new CraftRuntimeException("Approval request not found: " + approvalId));
    }

    private String rewriteCheckpointForFork(
            String sourceStateJson,
            String forkedTaskId,
            String newCheckpointId,
            String parentCheckpointId,
            String overrideInstruction
    ) {
        try {
            JsonNode parsed = objectMapper.readTree(sourceStateJson);
            if (!(parsed instanceof ObjectNode node)) {
                throw new IllegalArgumentException("Source checkpoint JSON is not an object");
            }
            node.put("task_id", forkedTaskId);
            node.put("checkpoint_id", newCheckpointId);
            node.put("parent_checkpoint_id", parentCheckpointId);
            node.put("seq_id", 0);
            node.put("status", "RUNNING");
            node.put("created_at", Instant.now().toString());
            node.putNull("pending_approval");

            // Drop any terminal exit message or dangling unexecuted assistant tool_call from WAITING_APPROVAL
            if (node.get("messages") instanceof ArrayNode messages && !messages.isEmpty()) {
                JsonNode last = messages.get(messages.size() - 1);
                String lastRole = last.path("role").asText("");
                if ("exit".equals(lastRole) || ("assistant".equals(lastRole) && last.has("extra") && last.path("extra").has("actions"))) {
                    messages.remove(messages.size() - 1);
                }
                if (overrideInstruction != null && !overrideInstruction.isBlank()) {
                    ObjectNode userGuidance = objectMapper.createObjectNode();
                    userGuidance.put("role", "user");
                    userGuidance.put("content", "[Time-Travel Fork Instruction] " + overrideInstruction);
                    messages.add(userGuidance);
                }
            }
            return objectMapper.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Failed to rewrite checkpoint JSON for fork", e);
        }
    }

    @Transactional
    public void recordHeartbeat(String taskId) {
        recordHeartbeat(taskId, null, null);
    }

    @Transactional
    public void recordHeartbeat(String taskId, Long suppliedEpoch, String suppliedWorkerId) {
        if (taskId == null || taskId.isBlank()) {
            return;
        }
        AgentTaskEntity task = requireTask(taskId);
        if (suppliedEpoch != null || (suppliedWorkerId != null && !suppliedWorkerId.isBlank())) {
            ExecutionOwnershipPolicy.enforce(task, suppliedEpoch, suppliedWorkerId, true);
        }
        taskRepo.touchHeartbeat(taskId, clock.instant());
    }

    @Transactional
    public void recordTokenUsage(String taskId, long additionalTokens, double additionalCostUsd) {
        if (taskId == null || taskId.isBlank()) {
            return;
        }
        taskRepo.incrementTokenUsage(
                taskId,
                Math.max(0L, additionalTokens),
                Math.max(0.0, additionalCostUsd),
                clock.instant()
        );
    }

    public record TenantLeaderboardEntry(
            String tenantId,
            String planTier,
            long totalTasks,
            long completedTasks,
            long failedTasks,
            long retriedTasks,
            double completionRatePct,
            long totalTokensUsed,
            double totalCostUsd,
            long llmCalls,
            double cacheHitRatePct,
            double cacheSavingsUsd,
            long p95LlmLatencyMs
    ) {}

    /**
     * Multi-tenant FinOps & reliability chargeback leaderboard combining database-aggregated task
     * lifecycle metrics (zero full-table findAll hydration; ARCHITECTURE_REVIEW §3.4) with Flyway V8
     * LLM FinOps ledger reports.
     */
    @Transactional(readOnly = true)
    public List<TenantLeaderboardEntry> getTenantLeaderboard(
            String sortBy,
            int limit,
            Map<String, LlmUsageLedgerService.FinOpsReport> finOpsByTenant
    ) {
        int safeLimit = Math.min(100, Math.max(1, limit));
        Map<String, AgentTaskRepository.TenantTaskAggregate> aggByTenant = new LinkedHashMap<>();
        for (AgentTaskRepository.TenantTaskAggregate agg : taskRepo.aggregateTaskStatsByTenant()) {
            aggByTenant.put(agg.getTenantId(), agg);
        }
        java.util.Set<String> allTenants = new LinkedHashSet<>(aggByTenant.keySet());
        if (finOpsByTenant != null) {
            allTenants.addAll(finOpsByTenant.keySet());
        }

        List<TenantLeaderboardEntry> rows = new ArrayList<>(allTenants.size());
        for (String tid : allTenants) {
            AgentTaskRepository.TenantTaskAggregate agg = aggByTenant.get(tid);
            long totalTasks = agg != null ? agg.getTotalTasks() : 0L;
            long completed = agg != null ? agg.getCompletedTasks() : 0L;
            long failed = agg != null ? agg.getFailedTasks() : 0L;
            long retried = agg != null ? agg.getRetriedTasks() : 0L;
            long tokens = agg != null ? agg.getTotalTokensUsed() : 0L;
            double taskCost = agg != null ? agg.getTotalCostUsd() : 0.0;
            LlmUsageLedgerService.FinOpsReport fin = finOpsByTenant != null ? finOpsByTenant.get(tid) : null;
            double effectiveCost = Math.max(taskCost, fin != null ? fin.totalCostUsd() : 0.0);
            long effectiveTokens = Math.max(tokens, fin != null ? (fin.totalPromptTokens() + fin.totalCompletionTokens()) : 0L);
            long terminal = completed + failed;
            double compRate = terminal > 0 ? Math.round((completed * 10000.0) / terminal) / 100.0 : 0.0;
            String tier = tenantPolicyService.getEffectivePolicy(tid).planTier();
            rows.add(new TenantLeaderboardEntry(
                    tid,
                    tier,
                    totalTasks,
                    completed,
                    failed,
                    retried,
                    compRate,
                    effectiveTokens,
                    Math.round(effectiveCost * 1_000_000.0) / 1_000_000.0,
                    fin != null ? fin.totalCalls() : 0L,
                    fin != null ? fin.cacheHitRatePct() : 0.0,
                    fin != null ? fin.totalCacheSavingsUsd() : 0.0,
                    fin != null ? fin.p95LatencyMs() : 0L
            ));
        }

        String key = sortBy == null ? "cost" : sortBy.trim().toLowerCase(java.util.Locale.ROOT);
        rows.sort((a, b) -> switch (key) {
            case "tasks" -> Long.compare(b.totalTasks(), a.totalTasks());
            case "cachehit", "cache_hit" -> Double.compare(b.cacheHitRatePct(), a.cacheHitRatePct());
            default -> Double.compare(b.totalCostUsd(), a.totalCostUsd());
        });
        return rows.size() <= safeLimit ? rows : rows.subList(0, safeLimit);
    }

    @Transactional(readOnly = true)
    public SystemAnalyticsSnapshot getSystemAnalytics() {
        Map<String, Long> tasksByStatus = new LinkedHashMap<>();
        for (TaskStatus st : TaskStatus.values()) {
            tasksByStatus.put(st.name(), taskRepo.countByStatus(st));
        }
        Map<String, Long> outboxByStatus = new LinkedHashMap<>();
        for (WebhookOutboxStatus st : WebhookOutboxStatus.values()) {
            outboxByStatus.put(st.name(), outboxRepo.countByStatus(st));
        }
        return new SystemAnalyticsSnapshot(
                taskRepo.count(),
                tasksByStatus,
                eventRepo.count(),
                taskRepo.sumTotalTokensUsed(),
                taskRepo.sumTotalCostUsd(),
                outboxByStatus,
                sandboxPool.metrics()
        );
    }

    @Transactional(readOnly = true)
    public double getTenantCumulativeCostUsd(String tenantId) {
        return taskRepo.sumCostUsdByTenantId(tenantId);
    }

    /**
     * Retries a terminal (`FAILED` or `CANCELLED`) task as a new child task linked via `parentTaskId`,
     * preserving tenant, repo, callback URL, priority, and tags while allocating a fresh sandbox.
     */
    public AgentTaskEntity retryTask(String originalTaskId, Long overrideTokenBudget, String overrideInstruction) {
        AgentTaskEntity orig = readOnlyTx.execute(s -> requireTask(originalTaskId));
        if (orig == null) {
            throw new IllegalArgumentException("Task not found: " + originalTaskId);
        }
        if (orig.getStatus() != TaskStatus.FAILED && orig.getStatus() != TaskStatus.CANCELLED) {
            throw new IllegalArgumentException(
                    "Only FAILED or CANCELLED tasks can be retried (current status=" + orig.getStatus() + ")");
        }
        SubmitTaskCommand retryCmd = SubmitTaskCommand.forManualRetry(
                orig,
                deserializePolicy(orig.getPolicyJson()),
                overrideTokenBudget,
                overrideInstruction
        );
        AgentTaskEntity created = submitTask(retryCmd);
        return requiresNewTx.execute(status -> {
            AgentTaskEntity fresh = requireTask(created.getTaskId());
            fresh.setParentTaskId(orig.getTaskId());
            fresh.setRetryCount(orig.getRetryCount() + 1);
            return taskRepo.saveAndFlush(fresh);
        });
    }

    public record BatchCancelResult(
            int requestedCount,
            int cancelledCount,
            int skippedTerminalCount,
            int forbiddenCount,
            List<String> cancelledTaskIds
    ) {}

    public BatchCancelResult batchCancelTasks(String callerTenantId, boolean isAdmin, List<String> taskIds, String tag) {
        List<AgentTaskEntity> targets = new ArrayList<>();
        if (taskIds != null && !taskIds.isEmpty()) {
            if (taskIds.size() > 50) {
                throw new IllegalArgumentException("batchCancel supports at most 50 taskIds per request");
            }
            for (String id : new LinkedHashSet<>(taskIds)) {
                if (id != null && !id.isBlank()) {
                    taskRepo.findById(id.trim()).ifPresent(targets::add);
                }
            }
        } else if (tag != null && !tag.isBlank()) {
            String normalizedTag = tag.trim().toLowerCase();
            if (!normalizedTag.matches("^[a-z0-9][a-z0-9_.-]{0,23}$")) {
                throw new IllegalArgumentException("Invalid tag filter '" + tag + "'");
            }
            String tenantScope = isAdmin ? null : callerTenantId;
            Page<AgentTaskEntity> matched = taskRepo.searchTasks(
                    tenantScope,
                    null,
                    normalizedTag,
                    null,
                    PageRequest.of(0, 50, Sort.by(Sort.Direction.DESC, "createdAt"))
            );
            targets.addAll(matched.getContent());
        } else {
            throw new IllegalArgumentException("Provide either non-empty taskIds or a tag filter");
        }

        List<String> cancelledIds = new ArrayList<>();
        int skippedTerminal = 0;
        int forbidden = 0;
        for (AgentTaskEntity t : targets) {
            if (!isAdmin && callerTenantId != null && !callerTenantId.equals(t.getTenantId())) {
                forbidden++;
                continue;
            }
            if (t.getStatus().isTerminal()) {
                skippedTerminal++;
                continue;
            }
            cancelTask(t.getTaskId());
            cancelledIds.add(t.getTaskId());
        }
        return new BatchCancelResult(targets.size(), cancelledIds.size(), skippedTerminal, forbidden, cancelledIds);
    }

    @Transactional(readOnly = true)
    public TenantUsageSnapshot getTenantUsage(String tenantId) {
        TenantPolicyService.EffectiveTenantPolicy policy = tenantPolicyService.getEffectivePolicy(tenantId);
        Map<String, Long> tasksByStatus = new LinkedHashMap<>();
        for (TaskStatus st : TaskStatus.values()) {
            tasksByStatus.put(st.name(), taskRepo.countByTenantIdAndStatus(tenantId, st));
        }
        double totalCost = taskRepo.sumCostUsdByTenantId(tenantId);
        double burnPct = policy.monthlyBudgetUsd() > 0.0
                ? Math.round((totalCost / policy.monthlyBudgetUsd()) * 10000.0) / 100.0
                : 0.0;
        long completed = tasksByStatus.getOrDefault(TaskStatus.COMPLETED.name(), 0L);
        long failed = tasksByStatus.getOrDefault(TaskStatus.FAILED.name(), 0L);
        long cancelled = tasksByStatus.getOrDefault(TaskStatus.CANCELLED.name(), 0L);
        long terminalTotal = completed + failed + cancelled;
        double completionRatePct = terminalTotal > 0
                ? Math.round(((double) completed / terminalTotal) * 10000.0) / 100.0
                : 0.0;

        List<AgentTaskEntity> tenantTasks = taskRepo.findByTenantIdOrderByCreatedAtDesc(tenantId);
        List<Long> terminalDurationsMs = new ArrayList<>();
        Map<String, Long> tagFreq = new LinkedHashMap<>();
        for (AgentTaskEntity t : tenantTasks) {
            if (t.getStatus().isTerminal() && t.getCreatedAt() != null && t.getUpdatedAt() != null) {
                long ms = Math.max(0L, Duration.between(t.getCreatedAt(), t.getUpdatedAt()).toMillis());
                terminalDurationsMs.add(ms);
            }
            String rawTags = t.getTagsCsv();
            if (rawTags != null && !rawTags.isBlank()) {
                for (String tagItem : rawTags.split(",")) {
                    String cleanTag = tagItem.trim();
                    if (!cleanTag.isEmpty()) {
                        tagFreq.merge(cleanTag, 1L, Long::sum);
                    }
                }
            }
        }
        long avgDurationMs = 0L;
        long p95DurationMs = 0L;
        if (!terminalDurationsMs.isEmpty()) {
            Collections.sort(terminalDurationsMs);
            long sum = 0L;
            for (long d : terminalDurationsMs) {
                sum += d;
            }
            avgDurationMs = sum / terminalDurationsMs.size();
            int p95Idx = (int) Math.ceil(0.95 * terminalDurationsMs.size()) - 1;
            p95DurationMs = terminalDurationsMs.get(Math.max(0, Math.min(p95Idx, terminalDurationsMs.size() - 1)));
        }
        Map<String, Long> topTags = new LinkedHashMap<>();
        tagFreq.entrySet().stream()
                .sorted((a, b) -> Long.compare(b.getValue(), a.getValue()))
                .limit(10)
                .forEach(e -> topTags.put(e.getKey(), e.getValue()));

        return new TenantUsageSnapshot(
                tenantId,
                policy.planTier(),
                policy.enabled(),
                taskRepo.countByTenantId(tenantId),
                taskRepo.countByTenantIdAndStatusIn(tenantId, ACTIVE_STATUSES),
                policy.maxActiveTasks(),
                policy.monthlyBudgetUsd(),
                tasksByStatus,
                taskRepo.sumTokensUsedByTenantId(tenantId),
                totalCost,
                burnPct,
                completionRatePct,
                avgDurationMs,
                p95DurationMs,
                topTags
        );
    }

    public record AdmissionCheckResult(
            String decision,
            int httpStatus,
            String reason,
            String planTier,
            long activeTasks,
            int maxActiveTasks,
            long approvedTokenBudget,
            double tenantMonthlyCostUsd,
            double monthlyBudgetUsd,
            boolean poolHasCapacity
    ) {}

    /**
     * Side-effect-free admission pre-flight simulator evaluating drain mode, tenant policy
     * (suspension, model whitelist, concurrency quota, monthly USD cap, per-task token cap),
     * and warm sandbox pool capacity without mutating DB state or borrowing containers.
     */
    @Transactional(readOnly = true)
    public AdmissionCheckResult simulateTaskAdmission(
            String tenantId,
            Long requestedTokenBudget,
            String primaryModel,
            boolean queueIfPoolFull,
            boolean nodeDraining
    ) {
        TenantPolicyService.EffectiveTenantPolicy policy = tenantPolicyService.getEffectivePolicy(tenantId);
        long activeCount = taskRepo.countByTenantIdAndStatusIn(tenantId, ACTIVE_STATUSES);
        double spentUsd = taskRepo.sumCostUsdByTenantId(tenantId);
        boolean poolHasCap = sandboxPool.hasAvailableCapacity();
        long candidateBudget = (requestedTokenBudget != null && requestedTokenBudget > 0)
                ? requestedTokenBudget
                : Math.min(120_000L, policy.maxTokenBudgetPerTask());
        String resolvedModel = (primaryModel != null && !primaryModel.isBlank()) ? primaryModel : defaultPrimaryModel;

        if (nodeDraining) {
            return new AdmissionCheckResult("REJECTED", 503, "NODE_DRAINING", policy.planTier(),
                    activeCount, policy.maxActiveTasks(), 0L, spentUsd, policy.monthlyBudgetUsd(), poolHasCap);
        }
        if (!policy.enabled()) {
            return new AdmissionCheckResult("REJECTED", 403, "TENANT_SUSPENDED", policy.planTier(),
                    activeCount, policy.maxActiveTasks(), 0L, spentUsd, policy.monthlyBudgetUsd(), poolHasCap);
        }
        if (!policy.isModelAllowed(resolvedModel)) {
            return new AdmissionCheckResult("REJECTED", 403, "MODEL_NOT_ALLOWED", policy.planTier(),
                    activeCount, policy.maxActiveTasks(), 0L, spentUsd, policy.monthlyBudgetUsd(), poolHasCap);
        }
        if (activeCount >= policy.maxActiveTasks()) {
            return new AdmissionCheckResult("REJECTED", 429, "TENANT_CONCURRENCY_QUOTA_EXCEEDED", policy.planTier(),
                    activeCount, policy.maxActiveTasks(), 0L, spentUsd, policy.monthlyBudgetUsd(), poolHasCap);
        }
        if (policy.monthlyBudgetUsd() > 0.0 && spentUsd >= policy.monthlyBudgetUsd()) {
            return new AdmissionCheckResult("REJECTED", 402, "MONTHLY_BUDGET_EXCEEDED", policy.planTier(),
                    activeCount, policy.maxActiveTasks(), 0L, spentUsd, policy.monthlyBudgetUsd(), poolHasCap);
        }
        if (requestedTokenBudget != null && requestedTokenBudget > policy.maxTokenBudgetPerTask()) {
            return new AdmissionCheckResult("REJECTED", 400, "TOKEN_BUDGET_EXCEEDS_POLICY_CAP", policy.planTier(),
                    activeCount, policy.maxActiveTasks(), 0L, spentUsd, policy.monthlyBudgetUsd(), poolHasCap);
        }
        if (!poolHasCap) {
            return queueIfPoolFull
                    ? new AdmissionCheckResult("QUEUED_PENDING", 202, "POOL_FULL_WILL_QUEUE", policy.planTier(),
                            activeCount, policy.maxActiveTasks(), candidateBudget, spentUsd, policy.monthlyBudgetUsd(), false)
                    : new AdmissionCheckResult("REJECTED", 503, "SANDBOX_POOL_EXHAUSTED", policy.planTier(),
                            activeCount, policy.maxActiveTasks(), 0L, spentUsd, policy.monthlyBudgetUsd(), false);
        }
        return new AdmissionCheckResult("ADMITTED_IMMEDIATELY", 200, "OK", policy.planTier(),
                activeCount, policy.maxActiveTasks(), candidateBudget, spentUsd, policy.monthlyBudgetUsd(), true);
    }

    private long enforceTenantGovernance(String tenantId, Long requestedTokenBudget, String primaryModel) {
        TenantPolicyService.EffectiveTenantPolicy policy = tenantPolicyService.getEffectivePolicy(tenantId);
        if (!policy.enabled()) {
            throw new TenantSuspendedException(tenantId, "Tenant '" + tenantId + "' is suspended by dynamic policy");
        }
        if (primaryModel != null && !primaryModel.isBlank() && !policy.isModelAllowed(primaryModel)) {
            throw new TenantSuspendedException(
                    tenantId,
                    "Model '" + primaryModel + "' is not allowed for tenant '" + tenantId + "' (tier=" + policy.planTier() + ")"
            );
        }
        long activeCount = taskRepo.countByTenantIdAndStatusIn(tenantId, ACTIVE_STATUSES);
        if (activeCount >= policy.maxActiveTasks()) {
            throw new RateLimitExceededException(
                    "Tenant '" + tenantId + "' exceeded max concurrent active tasks (" + policy.maxActiveTasks() + ")",
                    10
            );
        }
        if (policy.monthlyBudgetUsd() > 0.0) {
            double spentUsd = taskRepo.sumCostUsdByTenantId(tenantId);
            if (spentUsd >= policy.monthlyBudgetUsd()) {
                throw new BudgetExceededException(
                        "tenant:" + tenantId,
                        Math.round(spentUsd * 1_000_000L),
                        Math.round(policy.monthlyBudgetUsd() * 1_000_000L)
                );
            }
        }
        if (requestedTokenBudget != null && requestedTokenBudget > 0) {
            if (requestedTokenBudget > policy.maxTokenBudgetPerTask()) {
                throw new IllegalArgumentException(
                        "Requested tokenBudget (" + requestedTokenBudget + ") exceeds tenant policy limit (" + policy.maxTokenBudgetPerTask() + ")"
                );
            }
            return requestedTokenBudget;
        }
        return Math.min(120_000L, policy.maxTokenBudgetPerTask());
    }

    public record QueuedTaskBrief(
            String taskId,
            String tenantId,
            int priority,
            String tagsCsv,
            Instant createdAt
    ) {}

    public record QueueStatusSnapshot(
            long queuedCount,
            Map<Integer, Long> queuedByPriority,
            int poolActive,
            int poolWarmIdle,
            int poolMaxTotal,
            List<QueuedTaskBrief> topQueuedTasks
    ) {}

    @Transactional(readOnly = true)
    public QueueStatusSnapshot getQueueStatus() {
        List<AgentTaskEntity> pending = taskRepo.findByStatusOrderByPriorityAscCreatedAtAsc(TaskStatus.PENDING);
        Map<Integer, Long> byPriority = new LinkedHashMap<>();
        List<QueuedTaskBrief> top = new ArrayList<>();
        for (AgentTaskEntity t : pending) {
            byPriority.merge(t.getPriority(), 1L, Long::sum);
            if (top.size() < 20) {
                top.add(new QueuedTaskBrief(
                        t.getTaskId(), t.getTenantId(), t.getPriority(), t.getTagsCsv(), t.getCreatedAt()));
            }
        }
        var poolMetrics = sandboxPool.metrics();
        return new QueueStatusSnapshot(
                pending.size(),
                byPriority,
                poolMetrics.activeLeaseCount(),
                poolMetrics.warmIdleCount(),
                poolMetrics.maxTotal(),
                top
        );
    }

    /**
     * Cluster leader-elected scheduled promotion of queued PENDING tasks ordered by
     * priority ASC (1=highest) then createdAt ASC (Flyway V7 idx_task_status_priority).
     */
    @Scheduled(fixedDelayString = "${craft.queue.promoter-interval-ms:5000}")
    public void scheduledPromoteQueuedTasks() {
        leaseLock.runWithLease(
                "craft:lock:priority-queue-promoter",
                Duration.ofSeconds(15),
                this::promoteQueuedPendingTasks
        );
    }

    /**
     * Promotes queued PENDING tasks into RUNNING in strict priority order while sandbox pool capacity permits.
     * Borrows sandboxes outside DB transactions and recycles cleanly if a task was concurrently cancelled or claimed.
     */
    public int promoteQueuedPendingTasks() {
        List<AgentTaskEntity> candidates = readOnlyTx.execute(
                s -> taskRepo.findByStatusOrderByPriorityAscCreatedAtAsc(TaskStatus.PENDING));
        if (candidates == null || candidates.isEmpty()) {
            return 0;
        }
        int promoted = 0;
        for (AgentTaskEntity candidate : candidates) {
            if (!sandboxPool.hasAvailableCapacity()) {
                break;
            }
            SandboxLease lease;
            try {
                lease = sandboxPool.borrow(candidate.getTaskId());
            } catch (com.patchcraft.runtime.common.exception.SandboxPoolExhaustedException exhausted) {
                break;
            }

            AgentTaskEntity activated;
            try {
                activated = requiresNewTx.execute(status -> {
                    Optional<AgentTaskEntity> freshOpt = taskRepo.findById(candidate.getTaskId());
                    if (freshOpt.isEmpty() || freshOpt.get().getStatus() != TaskStatus.PENDING) {
                        return null;
                    }
                    AgentTaskEntity fresh = freshOpt.get();
                    // Re-validate current tenant governance policy on dequeue (P0 #3.2)
                    if (tenantPolicyService != null) {
                        TenantPolicyService.EffectiveTenantPolicy curPol =
                                tenantPolicyService.getEffectivePolicy(fresh.getTenantId());
                        String effModel = fresh.getRequestedModel() != null ? fresh.getRequestedModel() : defaultPrimaryModel;
                        if (!curPol.enabled()) {
                            transition(fresh, TaskStatus.FAILED);
                            fresh.setFailureReason("TENANT_SUSPENDED_WHILE_QUEUED: tenant " + fresh.getTenantId() + " is disabled");
                            taskRepo.saveAndFlush(fresh);
                            return null;
                        }
                        if (!curPol.isModelAllowed(effModel)) {
                            transition(fresh, TaskStatus.FAILED);
                            fresh.setFailureReason("MODEL_REVOKED_WHILE_QUEUED: model " + effModel + " is no longer allowed");
                            taskRepo.saveAndFlush(fresh);
                            return null;
                        }
                    }
                    transition(fresh, TaskStatus.ALLOCATING);
                    fresh.setContainerId(lease.containerId());
                    fresh.setExecutionEpoch(fresh.getExecutionEpoch() + 1L);
                    transition(fresh, TaskStatus.RUNNING);
                    return taskRepo.saveAndFlush(fresh);
                });
            } catch (ConcurrencyFailureException conflict) {
                sandboxPool.release(lease.containerId(), true);
                continue;
            } catch (RuntimeException txEx) {
                sandboxPool.release(lease.containerId(), true);
                throw txEx;
            }

            if (activated == null) {
                // Task was cancelled, claimed concurrently, or rejected by updated tenant policy; recycle container cleanly
                sandboxPool.release(lease.containerId(), true);
                continue;
            }

            TaskCommand cmd = buildStartCommand(activated, lease.containerId());
            try {
                commandDispatcher.dispatch(cmd);
            } catch (RuntimeException dispatchEx) {
                sandboxPool.release(lease.containerId(), false);
                markTaskFailedOutOfTx(activated.getTaskId());
                throw dispatchEx;
            }
            promoted++;
        }
        return promoted;
    }

    private VerificationConfig buildVerificationConfig(AgentTaskEntity task) {
        String mode = VerificationConfig.normalizeMode(task.getVerificationMode());
        if (VerificationConfig.MODE_OPTIONAL.equals(mode)
                && (task.getVerifyCommand() == null || task.getVerifyCommand().isBlank())
                && (task.getRegressionCommand() == null || task.getRegressionCommand().isBlank())) {
            return null;
        }
        return new VerificationConfig(mode, task.getVerifyCommand(), task.getRegressionCommand());
    }

    private TaskCommand buildStartCommand(AgentTaskEntity task, String containerId) {
        LlmConfig llmConfig = new LlmConfig(
                task.getLlmBaseUrl() != null && !task.getLlmBaseUrl().isBlank() ? task.getLlmBaseUrl() : defaultProxyBaseUrl,
                "internal-scoped-token",
                task.getRequestedModel() != null && !task.getRequestedModel().isBlank() ? task.getRequestedModel() : defaultPrimaryModel,
                defaultFastModel
        );
        return TaskCommand.start(
                task.getTaskId(),
                task.getTenantId(),
                containerId,
                task.getBaseCommit(),
                buildVerificationConfig(task),
                task.getProblemStatement(),
                llmConfig,
                new LimitsConfig(40, (int) Math.min(Integer.MAX_VALUE, task.getTokenBudget()), 3.0, 60),
                deserializePolicy(task.getPolicyJson())
        );
    }

    private TaskCommand buildResumeCommand(
            AgentTaskEntity task,
            String containerId,
            String checkpointId,
            ApprovalDecision decision
    ) {
        LlmConfig llmConfig = new LlmConfig(
                task.getLlmBaseUrl() != null && !task.getLlmBaseUrl().isBlank() ? task.getLlmBaseUrl() : defaultProxyBaseUrl,
                "internal-scoped-token",
                task.getRequestedModel() != null && !task.getRequestedModel().isBlank() ? task.getRequestedModel() : defaultPrimaryModel,
                defaultFastModel
        );
        return TaskCommand.resume(
                task.getTaskId(),
                task.getTenantId(),
                containerId,
                task.getBaseCommit(),
                buildVerificationConfig(task),
                checkpointId,
                decision,
                llmConfig,
                new LimitsConfig(40, (int) Math.min(Integer.MAX_VALUE, task.getTokenBudget()), 3.0, 60),
                deserializePolicy(task.getPolicyJson())
        );
    }

    private PolicyConfig deserializePolicy(String policyJson) {
        if (policyJson == null || policyJson.isBlank()) {
            return PolicyConfig.defaults();
        }
        try {
            return objectMapper.readValue(policyJson, PolicyConfig.class);
        } catch (Exception ex) {
            return PolicyConfig.defaults();
        }
    }

    /**
     * Cluster leader-elected scheduled sweep for Stuck-Task OOM Watchdog so multi-pod clusters
     * avoid thundering-herd DB polling while preserving automatic failover on leader crash.
     */
    @Scheduled(fixedDelayString = "${craft.task.watchdog-interval-ms:60000}")
    public void scheduledRecoverStaleActiveTasks() {
        leaseLock.runWithLease(
                "craft:lock:stale-task-watchdog",
                Duration.ofSeconds(45),
                this::recoverStaleActiveTasks
        );
    }

    /**
     * Stuck-Task OOM Watchdog: reaps active tasks (`ALLOCATING`, `RUNNING`, `RESUMING`) whose worker
     * went silent beyond their per-task SLA `timeoutSeconds` (bounded by `staleTaskTimeoutMinutes`),
     * destroys their sandbox container (no recycling), records `failureReason`, enqueues an atomic
     * `TASK_FAILED` outbox callback, and automatically spawns a linked retry child when `retryCount < maxRetries`.
     */
    public int recoverStaleActiveTasks() {
        Instant now = clock.instant();
        long globalTimeoutSec = Math.max(60L, staleTaskTimeoutMinutes * 60L);
        List<AgentTaskEntity> active = readOnlyTx.execute(
                s -> taskRepo.findByStatusIn(WATCHDOG_RECOVERABLE_STATUSES));
        if (active == null || active.isEmpty()) {
            return 0;
        }
        int recovered = 0;
        for (AgentTaskEntity candidate : active) {
            long effectiveTimeoutSec = Math.min(globalTimeoutSec, Math.max(60L, candidate.getTimeoutSeconds()));
            Instant taskCutoff = now.minusSeconds(effectiveTimeoutSec);
            if (!candidate.getUpdatedAt().isBefore(taskCutoff)) {
                continue;
            }
            AgentTaskEntity reapedEntity;
            try {
                reapedEntity = requiresNewTx.execute(status -> {
                    Optional<AgentTaskEntity> freshOpt = taskRepo.findById(candidate.getTaskId());
                    if (freshOpt.isEmpty()) {
                        return null;
                    }
                    AgentTaskEntity fresh = freshOpt.get();
                    long freshTimeoutSec = Math.min(globalTimeoutSec, Math.max(60L, fresh.getTimeoutSeconds()));
                    if (!WATCHDOG_RECOVERABLE_STATUSES.contains(fresh.getStatus())
                            || !fresh.getUpdatedAt().isBefore(now.minusSeconds(freshTimeoutSec))) {
                        return null;
                    }
                    transition(fresh, TaskStatus.FAILED);
                    fresh.setFailureReason("WATCHDOG_STALE_TASK_TIMEOUT");
                    taskRepo.saveAndFlush(fresh);
                    webhookOutboxService.enqueueWithinTransaction(
                            fresh,
                            "TASK_FAILED",
                            Map.of(
                                    "reason", "WATCHDOG_STALE_TASK_TIMEOUT",
                                    "timeout_seconds", freshTimeoutSec,
                                    "will_auto_retry", fresh.getRetryCount() < fresh.getMaxRetries()
                            )
                    );
                    return fresh;
                });
            } catch (ConcurrencyFailureException ignored) {
                // Another replica concurrently updated or recovered this task; skip safely and continue sweep
                continue;
            }
            if (reapedEntity != null) {
                releaseTaskSandbox(candidate, false);
                eventPublisher.publishEvent(new TaskTerminalEvent(candidate.getTaskId(), TaskStatus.FAILED));
                recovered++;

                if (reapedEntity.getRetryCount() < reapedEntity.getMaxRetries()) {
                    try {
                        SubmitTaskCommand autoRetryCmd = SubmitTaskCommand.forAutoRetry(
                                reapedEntity,
                                deserializePolicy(reapedEntity.getPolicyJson())
                        );
                        AgentTaskEntity child = submitTask(autoRetryCmd);
                        requiresNewTx.executeWithoutResult(status -> {
                            AgentTaskEntity freshChild = requireTask(child.getTaskId());
                            freshChild.setParentTaskId(reapedEntity.getTaskId());
                            freshChild.setRetryCount(reapedEntity.getRetryCount() + 1);
                            taskRepo.saveAndFlush(freshChild);
                        });
                    } catch (RuntimeException ignoredAutoRetry) {
                        // Tenant suspended / over monthly budget: fail gracefully without aborting watchdog sweep
                    }
                }
            }
        }
        return recovered;
    }

    private void transition(AgentTaskEntity task, TaskStatus target) {
        TaskStateMachine.assertTransition(task.getTaskId(), task.getStatus(), target);
        task.setStatus(target);
    }

    /**
     * Transaction-safe, idempotent sandbox release (§3.1 & F19):
     * Clears `task.containerId` so repeat terminal/cancel events never release a container later re-leased
     * to another task, and defers the destructive Docker reset/remove strictly to `afterCommit()` when
     * invoked inside an active DB transaction so a DB rollback never leaves an already-wiped workspace.
     */
    private void releaseTaskSandbox(AgentTaskEntity task, boolean recycle) {
        String cid = task.getContainerId();
        if (cid == null || cid.isBlank()) {
            return;
        }
        task.setContainerId(null);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    sandboxPool.release(cid, recycle);
                }
            });
        } else {
            sandboxPool.release(cid, recycle);
        }
    }

    private static String truncate(String s, int maxLen) {
        if (s == null) return null;
        return s.length() > maxLen ? s.substring(0, maxLen) : s;
    }

    @SuppressWarnings("unchecked")
    private void applyMetricsFromPayload(AgentTaskEntity task, Map<String, Object> payload) {
        Object metricsObj = payload.get("metrics");
        if (metricsObj instanceof Map<?, ?> m) {
            Object prompt = m.get("prompt_tokens");
            Object comp = m.get("completion_tokens");
            Object cost = m.get("cost_usd");
            long totalTokens = (prompt instanceof Number p ? p.longValue() : 0L)
                    + (comp instanceof Number c ? c.longValue() : 0L);
            if (totalTokens > task.getTokenUsed()) {
                task.setTokenUsed(totalTokens);
            }
            if (cost instanceof Number costNum && costNum.doubleValue() > task.getCostUsd()) {
                task.setCostUsd(costNum.doubleValue());
            }
        }
    }

    private AgentTaskEntity requireTask(String taskId) {
        return taskRepo.findById(taskId)
                .orElseThrow(() -> new CraftRuntimeException("Task not found: " + taskId));
    }

    private String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("JSON serialization failed", e);
        }
    }
}
