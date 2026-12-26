package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface AgentEventRepository extends JpaRepository<AgentEventEntity, Long> {
    Optional<AgentEventEntity> findByTaskIdAndSeqId(String taskId, long seqId);

    List<AgentEventEntity> findByTaskIdAndSeqIdGreaterThanOrderBySeqIdAsc(String taskId, long afterSeqId);

    List<AgentEventEntity> findByTaskIdAndEventTypeAndSeqIdGreaterThanOrderBySeqIdAsc(
            String taskId, EventType eventType, long afterSeqId);

    List<AgentEventEntity> findByTaskIdOrderBySeqIdAsc(String taskId);

    long countByTaskIdIn(Collection<String> taskIds);

    long deleteByTaskIdIn(Collection<String> taskIds);
}
