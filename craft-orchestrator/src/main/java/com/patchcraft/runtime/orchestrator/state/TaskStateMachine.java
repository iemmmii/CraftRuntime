package com.patchcraft.runtime.orchestrator.state;

import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.common.exception.IllegalStateTransitionException;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Strict finite state machine enforcing legal task lifecycle transitions.
 */
public final class TaskStateMachine {
    private static final Map<TaskStatus, Set<TaskStatus>> ALLOWED = new EnumMap<>(TaskStatus.class);

    static {
        ALLOWED.put(TaskStatus.PENDING, EnumSet.of(TaskStatus.ALLOCATING, TaskStatus.CANCELLED, TaskStatus.FAILED));
        ALLOWED.put(TaskStatus.ALLOCATING, EnumSet.of(TaskStatus.RUNNING, TaskStatus.FAILED, TaskStatus.CANCELLED));
        ALLOWED.put(TaskStatus.RUNNING, EnumSet.of(
                TaskStatus.WAITING_APPROVAL, TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED));
        ALLOWED.put(TaskStatus.WAITING_APPROVAL, EnumSet.of(
                TaskStatus.RESUMING, TaskStatus.CANCELLED, TaskStatus.FAILED));
        ALLOWED.put(TaskStatus.RESUMING, EnumSet.of(
                TaskStatus.RUNNING, TaskStatus.WAITING_APPROVAL, TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED));
        ALLOWED.put(TaskStatus.COMPLETED, EnumSet.noneOf(TaskStatus.class));
        ALLOWED.put(TaskStatus.FAILED, EnumSet.noneOf(TaskStatus.class));
        ALLOWED.put(TaskStatus.CANCELLED, EnumSet.noneOf(TaskStatus.class));
    }

    private TaskStateMachine() {}

    public static boolean canTransition(TaskStatus from, TaskStatus to) {
        if (from == to) {
            return true;
        }
        return ALLOWED.getOrDefault(from, EnumSet.noneOf(TaskStatus.class)).contains(to);
    }

    public static void assertTransition(String taskId, TaskStatus from, TaskStatus to) {
        if (!canTransition(from, to)) {
            throw new IllegalStateTransitionException(taskId, from, to);
        }
    }
}
