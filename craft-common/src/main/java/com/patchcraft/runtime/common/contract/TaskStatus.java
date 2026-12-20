package com.patchcraft.runtime.common.contract;

public enum TaskStatus {
    PENDING,
    ALLOCATING,
    RUNNING,
    WAITING_APPROVAL,
    RESUMING,
    COMPLETED,
    FAILED,
    CANCELLED;

    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED || this == CANCELLED;
    }
}
