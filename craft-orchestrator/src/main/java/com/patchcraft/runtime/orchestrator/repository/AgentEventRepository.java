package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface AgentEventRepository extends JpaRepository<AgentEventEntity, Long> {
    Optional<AgentEventEntity> findByTaskIdAndSeqId(String taskId, long seqId);

    List<AgentEventEntity> findByTaskIdAndSeqIdGreaterThanOrderBySeqIdAsc(String taskId, long afterSeqId);

    List<AgentEventEntity> findByTaskIdAndEventTypeAndSeqIdGreaterThanOrderBySeqIdAsc(
            String taskId, EventType eventType, long afterSeqId);

    List<AgentEventEntity> findByTaskIdOrderBySeqIdAsc(String taskId);

    @Query("SELECT e FROM AgentEventEntity e WHERE " +
            "(:eventType IS NULL OR e.eventType = :eventType) AND " +
            "(:taskId IS NULL OR e.taskId = :taskId) AND " +
            "(:traceId IS NULL OR e.traceId = :traceId) AND " +
            "(:since IS NULL OR e.createdAt >= :since)")
    Page<AgentEventEntity> searchSystemEvents(
            @Param("eventType") EventType eventType,
            @Param("taskId") String taskId,
            @Param("traceId") String traceId,
            @Param("since") Instant since,
            Pageable pageable
    );

    long countByTaskIdIn(Collection<String> taskIds);

    long deleteByTaskIdIn(Collection<String> taskIds);
}
