package com.patchcraft.runtime.common.exception;

import com.patchcraft.runtime.common.contract.TaskStatus;

public class IllegalStateTransitionException extends CraftRuntimeException {
    private final TaskStatus from;
    private final TaskStatus to;

    public IllegalStateTransitionException(String taskId, TaskStatus from, TaskStatus to) {
        super("Illegal state transition for task " + taskId + ": " + from + " -> " + to);
        this.from = from;
        this.to = to;
    }

    public TaskStatus getFrom() {
        return from;
    }

    public TaskStatus getTo() {
        return to;
    }
}
