package com.patchcraft.runtime.common.contract;

/**
 * Business-level repair conclusion computed independently of lifecycle status (`COMPLETED` / `FAILED`),
 * separating "execution ended" from "patch delivered" and "verified bug fix" (PROJECT_REVIEW P0-1).
 */
public enum RepairVerdict {
    /** Reproducible failure on base_commit + target & required regression tests passed on stored patch SHA-256. */
    VERIFIED,
    /** Patch persisted cleanly, but required/independent verification evidence was not run or not required. */
    SUBMITTED_UNVERIFIED,
    /** Clean base_commit already satisfied explicit acceptance tests (supported by test evidence). */
    ALREADY_RESOLVED,
    /** Agent produced no code modifications and no test evidence proving the problem is already resolved. */
    NO_CHANGES,
    /** Independent verification ran and failed, or a STRICT_TESTS task lacked required verification evidence. */
    VERIFICATION_FAILED,
    /** Patch export or artifact persistence failed before task completion. */
    ARTIFACT_FAILED
}
