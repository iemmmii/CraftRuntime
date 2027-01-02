package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.app.config.DrainStateManager;
import com.patchcraft.runtime.app.security.TenantContext;
import com.patchcraft.runtime.common.exception.*;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.client.HttpClientErrorException;

import java.util.Map;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(BudgetExceededException.class)
    public ResponseEntity<Map<String, Object>> handleBudgetExceeded(BudgetExceededException ex) {
        return ResponseEntity.status(HttpStatus.PAYMENT_REQUIRED).body(Map.of(
                "error", "BUDGET_EXCEEDED",
                "message", ex.getMessage(),
                "task_id", ex.getTaskId(),
                "tokens_used", ex.getTokensUsed(),
                "token_budget", ex.getTokenBudget()
        ));
    }

    @ExceptionHandler(RateLimitExceededException.class)
    public ResponseEntity<Map<String, Object>> handleRateLimit(RateLimitExceededException ex) {
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .header("Retry-After", String.valueOf(ex.getRetryAfterSeconds()))
                .body(Map.of(
                        "error", "RATE_LIMIT_EXCEEDED",
                        "message", ex.getMessage(),
                        "retry_after_seconds", ex.getRetryAfterSeconds()
                ));
    }

    @ExceptionHandler(IllegalStateTransitionException.class)
    public ResponseEntity<Map<String, Object>> handleIllegalState(IllegalStateTransitionException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of(
                "error", "ILLEGAL_STATE_TRANSITION",
                "message", ex.getMessage()
        ));
    }

    @ExceptionHandler(StaleExecutionEpochException.class)
    public ResponseEntity<Map<String, Object>> handleStaleEpoch(StaleExecutionEpochException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of(
                "error", "STALE_EXECUTION_EPOCH",
                "message", ex.getMessage(),
                "task_id", ex.getTaskId(),
                "supplied_epoch", ex.getSuppliedEpoch(),
                "current_epoch", ex.getCurrentEpoch()
        ));
    }

    @ExceptionHandler(RepairReviewConflictException.class)
    public ResponseEntity<Map<String, Object>> handleReviewConflict(RepairReviewConflictException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of(
                "error", ex.getErrorCode(),
                "message", ex.getMessage(),
                "task_id", ex.getTaskId(),
                "expected_patch_sha256", ex.getExpectedPatchSha256() != null ? ex.getExpectedPatchSha256() : "",
                "current_patch_sha256", ex.getCurrentPatchSha256() != null ? ex.getCurrentPatchSha256() : ""
        ));
    }

    @ExceptionHandler(org.springframework.dao.OptimisticLockingFailureException.class)
    public ResponseEntity<Map<String, Object>> handleOptimisticLock(org.springframework.dao.OptimisticLockingFailureException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of(
                "error", "CONCURRENT_MODIFICATION_CONFLICT",
                "message", "Concurrent modification detected; refresh the latest resource version and retry."
        ));
    }

    @ExceptionHandler(SandboxPoolExhaustedException.class)
    public ResponseEntity<Map<String, Object>> handlePoolExhausted(SandboxPoolExhaustedException ex) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of(
                "error", "SANDBOX_POOL_EXHAUSTED",
                "message", ex.getMessage()
        ));
    }

    @ExceptionHandler(DrainStateManager.NodeDrainingException.class)
    public ResponseEntity<Map<String, Object>> handleNodeDraining(DrainStateManager.NodeDrainingException ex) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header("Retry-After", "30")
                .body(Map.of(
                        "error", "NODE_DRAINING",
                        "message", ex.getMessage(),
                        "retry_after_seconds", 30
                ));
    }

    @ExceptionHandler(CallNotPermittedException.class)
    public ResponseEntity<Map<String, Object>> handleCircuitOpen(CallNotPermittedException ex) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of(
                "error", "CIRCUIT_BREAKER_OPEN",
                "message", ex.getMessage()
        ));
    }

    @ExceptionHandler(TenantSuspendedException.class)
    public ResponseEntity<Map<String, Object>> handleTenantSuspended(TenantSuspendedException ex) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN).body(Map.of(
                "error", "TENANT_SUSPENDED",
                "message", ex.getMessage(),
                "tenant_id", ex.getTenantId()
        ));
    }

    @ExceptionHandler(TenantContext.TenantAccessDeniedException.class)
    public ResponseEntity<Map<String, Object>> handleForbidden(TenantContext.TenantAccessDeniedException ex) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN).body(Map.of(
                "error", "FORBIDDEN",
                "message", ex.getMessage()
        ));
    }

    @ExceptionHandler(HttpClientErrorException.class)
    public ResponseEntity<Map<String, Object>> handleUpstreamClientError(HttpClientErrorException ex) {
        return ResponseEntity.status(ex.getStatusCode()).body(Map.of(
                "error", "UPSTREAM_CLIENT_ERROR",
                "message", ex.getMessage()
        ));
    }

    @ExceptionHandler(java.util.NoSuchElementException.class)
    public ResponseEntity<Map<String, Object>> handleNotFound(java.util.NoSuchElementException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of(
                "error", "NOT_FOUND",
                "message", ex.getMessage() != null ? ex.getMessage() : "Resource not found"
        ));
    }

    @ExceptionHandler({IllegalArgumentException.class, CraftRuntimeException.class})
    public ResponseEntity<Map<String, Object>> handleBadRequest(RuntimeException ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Map.of(
                "error", "BAD_REQUEST",
                "message", ex.getMessage()
        ));
    }
}
