package com.patchcraft.runtime.common.exception;

/**
 * Thrown when a stale/resurrected worker attempts to mutate task state (events, checkpoints,
 * or deliverable artifacts) using an outdated monotonic execution fencing epoch.
 */
public class StaleExecutionEpochException extends CraftRuntimeException {
    private final String taskId;
    private final long suppliedEpoch;
    private final long currentEpoch;

    public StaleExecutionEpochException(String taskId, long suppliedEpoch, long currentEpoch) {
        super("Stale execution epoch for task " + taskId
                + ": supplied=" + suppliedEpoch + ", current=" + currentEpoch);
        this.taskId = taskId;
        this.suppliedEpoch = suppliedEpoch;
        this.currentEpoch = currentEpoch;
    }

    public String getTaskId() { return taskId; }
    public long getSuppliedEpoch() { return suppliedEpoch; }
    public long getCurrentEpoch() { return currentEpoch; }
}
