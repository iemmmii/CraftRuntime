package com.patchcraft.runtime.common.exception;

/**
 * Thrown with HTTP 409 Conflict when a repair review decision conflicts with current patch version,
 * concurrent reviewer finalization, or unverified strict-policy constraints (PROJECT_REVIEW §3.2).
 */
public class RepairReviewConflictException extends CraftRuntimeException {
    private final String errorCode;
    private final String taskId;
    private final String expectedPatchSha256;
    private final String currentPatchSha256;

    public RepairReviewConflictException(
            String errorCode,
            String taskId,
            String expectedPatchSha256,
            String currentPatchSha256,
            String message
    ) {
        super(message);
        this.errorCode = errorCode;
        this.taskId = taskId;
        this.expectedPatchSha256 = expectedPatchSha256;
        this.currentPatchSha256 = currentPatchSha256;
    }

    public String getErrorCode() { return errorCode; }
    public String getTaskId() { return taskId; }
    public String getExpectedPatchSha256() { return expectedPatchSha256; }
    public String getCurrentPatchSha256() { return currentPatchSha256; }
}
