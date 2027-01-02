package com.patchcraft.runtime.orchestrator.domain;

import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.common.exception.StaleExecutionEpochException;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;

/**
 * Pure domain policy governing distributed worker execution ownership (PROJECT_REVIEW §3.1).
 *
 * Rules:
 * 1. Once a distributed worker claims execution ownership (`activeWorkerId != null`), every
 *    event, checkpoint, artifact upload, and task heartbeat MUST present:
 *      - `suppliedEpoch != null && suppliedEpoch == task.executionEpoch` (rejects stale `<` AND forged future `>` epochs)
 *      - `suppliedWorkerId != null && !suppliedWorkerId.isBlank() && activeWorkerId.equals(suppliedWorkerId)`
 * 2. When `rejectTerminalMutation` is true and the task is already terminal (`COMPLETED`/`FAILED`/`CANCELLED`),
 *    stale/late worker mutations are rejected rather than modifying terminal evidence.
 * 3. For unclaimed legacy/standalone tasks (`activeWorkerId == null`), explicitly supplied stale epochs
 *    (`< currentEpoch`) are still rejected while allowing omitted headers for non-worker local runs.
 */
public final class ExecutionOwnershipPolicy {
    private ExecutionOwnershipPolicy() {}

    public static void enforce(
            AgentTaskEntity task,
            Long suppliedEpoch,
            String suppliedWorkerId,
            boolean rejectTerminalMutation
    ) {
        enforce(
                task.getTaskId(),
                task.getStatus(),
                task.getExecutionEpoch(),
                task.getActiveWorkerId(),
                suppliedEpoch,
                suppliedWorkerId,
                rejectTerminalMutation
        );
    }

    public static void enforce(
            String taskId,
            TaskStatus status,
            long currentEpoch,
            String activeWorkerId,
            Long suppliedEpoch,
            String suppliedWorkerId,
            boolean rejectTerminalMutation
    ) {
        boolean claimedByWorker = activeWorkerId != null && !activeWorkerId.isBlank();
        if (claimedByWorker) {
            if (suppliedEpoch == null) {
                throw new StaleExecutionEpochException(taskId, -1L, currentEpoch);
            }
            if (suppliedEpoch != currentEpoch) {
                throw new StaleExecutionEpochException(taskId, suppliedEpoch, currentEpoch);
            }
            if (suppliedWorkerId == null || suppliedWorkerId.isBlank()
                    || !activeWorkerId.equals(suppliedWorkerId.trim())) {
                throw new StaleExecutionEpochException(taskId, suppliedEpoch, currentEpoch);
            }
            if (rejectTerminalMutation && status != null && status.isTerminal()) {
                throw new StaleExecutionEpochException(taskId, suppliedEpoch, currentEpoch);
            }
            return;
        }
        if (suppliedEpoch != null && suppliedEpoch < currentEpoch) {
            throw new StaleExecutionEpochException(taskId, suppliedEpoch, currentEpoch);
        }
    }
}
