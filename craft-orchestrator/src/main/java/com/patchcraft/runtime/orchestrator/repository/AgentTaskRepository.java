package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface AgentTaskRepository extends JpaRepository<AgentTaskEntity, String> {
    List<AgentTaskEntity> findByTenantIdOrderByCreatedAtDesc(String tenantId);

    Optional<AgentTaskEntity> findByTenantIdAndIdempotencyKey(String tenantId, String idempotencyKey);

    List<AgentTaskEntity> findByStatusOrderByCreatedAtAsc(TaskStatus status);

    List<AgentTaskEntity> findByStatusOrderByPriorityAscCreatedAtAsc(TaskStatus status);

    List<AgentTaskEntity> findByStatusInAndUpdatedAtBefore(Collection<TaskStatus> statuses, Instant cutoff);

    List<AgentTaskEntity> findByStatusIn(Collection<TaskStatus> statuses);

    List<AgentTaskEntity> findByParentTaskIdOrderByCreatedAtAsc(String parentTaskId);

    List<AgentTaskEntity> findByDispatchStatusInAndStatusInAndDispatchAttemptsLessThan(
            Collection<String> dispatchStatuses,
            Collection<TaskStatus> statuses,
            int maxAttempts
    );

    @Query("SELECT t FROM AgentTaskEntity t WHERE " +
            "(:tenantId IS NULL OR t.tenantId = :tenantId) AND " +
            "(:status IS NULL OR t.status = :status) AND " +
            "(:tag IS NULL OR COALESCE(t.tagsCsv, '') LIKE CONCAT('%,', :tag, ',%')) AND " +
            "(:q IS NULL OR LOWER(t.problemStatement) LIKE LOWER(CONCAT('%', :q, '%')) " +
            "OR LOWER(COALESCE(t.repoUrl, '')) LIKE LOWER(CONCAT('%', :q, '%')))")
    Page<AgentTaskEntity> searchTasks(
            @Param("tenantId") String tenantId,
            @Param("status") TaskStatus status,
            @Param("tag") String tag,
            @Param("q") String query,
            Pageable pageable
    );

    long countByStatus(TaskStatus status);

    long countByTenantId(String tenantId);

    long countByTenantIdAndStatus(String tenantId, TaskStatus status);

    long countByTenantIdAndStatusIn(String tenantId, Collection<TaskStatus> statuses);

    @Query("SELECT COALESCE(SUM(t.tokenUsed), 0) FROM AgentTaskEntity t")
    long sumTotalTokensUsed();

    @Query("SELECT COALESCE(SUM(t.costUsd), 0.0) FROM AgentTaskEntity t")
    double sumTotalCostUsd();

    @Query("SELECT COALESCE(SUM(t.tokenUsed), 0) FROM AgentTaskEntity t WHERE t.tenantId = :tenantId")
    long sumTokensUsedByTenantId(@Param("tenantId") String tenantId);

    @Query("SELECT COALESCE(SUM(t.costUsd), 0.0) FROM AgentTaskEntity t WHERE t.tenantId = :tenantId")
    double sumCostUsdByTenantId(@Param("tenantId") String tenantId);

    @Query("SELECT DISTINCT t.tenantId FROM AgentTaskEntity t")
    List<String> findDistinctTenantIds();

    long countByTenantIdAndCreatedAtAfter(String tenantId, Instant after);

    long countByTenantIdAndStatusAndCreatedAtAfter(String tenantId, TaskStatus status, Instant after);

    /**
     * Atomic row-level token & cost accumulation eliminating read-modify-write lost updates
     * and avoiding @Version optimistic lock contention during parallel subagent LLM calls.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE AgentTaskEntity t SET t.tokenUsed = t.tokenUsed + :deltaTokens, " +
            "t.costUsd = t.costUsd + :deltaCost, t.updatedAt = :updatedAt WHERE t.taskId = :taskId")
    int incrementTokenUsage(
            @Param("taskId") String taskId,
            @Param("deltaTokens") long deltaTokens,
            @Param("deltaCost") double deltaCost,
            @Param("updatedAt") Instant updatedAt
    );

    /**
     * Atomic monotonic last_seq_id advancement for high-frequency telemetry events without bumping @Version.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE AgentTaskEntity t SET t.lastSeqId = CASE WHEN :seqId > t.lastSeqId THEN :seqId ELSE t.lastSeqId END, " +
            "t.updatedAt = :updatedAt WHERE t.taskId = :taskId")
    int advanceLastSeqId(
            @Param("taskId") String taskId,
            @Param("seqId") long seqId,
            @Param("updatedAt") Instant updatedAt
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE AgentTaskEntity t SET t.updatedAt = :updatedAt WHERE t.taskId = :taskId")
    int touchHeartbeat(@Param("taskId") String taskId, @Param("updatedAt") Instant updatedAt);

    /**
     * Database-side per-tenant aggregation projection eliminating full-table entity hydration in
     * FinOps leaderboard queries (ARCHITECTURE_REVIEW §3.4).
     */
    interface TenantTaskAggregate {
        String getTenantId();
        long getTotalTasks();
        long getCompletedTasks();
        long getFailedTasks();
        long getRetriedTasks();
        long getTotalTokensUsed();
        double getTotalCostUsd();
    }

    @Query("SELECT t.tenantId AS tenantId, " +
            "COUNT(t) AS totalTasks, " +
            "SUM(CASE WHEN t.status = com.patchcraft.runtime.common.contract.TaskStatus.COMPLETED THEN 1L ELSE 0L END) AS completedTasks, " +
            "SUM(CASE WHEN t.status = com.patchcraft.runtime.common.contract.TaskStatus.FAILED THEN 1L ELSE 0L END) AS failedTasks, " +
            "SUM(CASE WHEN t.retryCount > 0 THEN 1L ELSE 0L END) AS retriedTasks, " +
            "COALESCE(SUM(t.tokenUsed), 0L) AS totalTokensUsed, " +
            "COALESCE(SUM(t.costUsd), 0.0) AS totalCostUsd " +
            "FROM AgentTaskEntity t GROUP BY t.tenantId")
    List<TenantTaskAggregate> aggregateTaskStatsByTenant();
}
