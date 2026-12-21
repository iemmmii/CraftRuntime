package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.AgentCheckpointEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface AgentCheckpointRepository extends JpaRepository<AgentCheckpointEntity, String> {
    List<AgentCheckpointEntity> findByTaskIdOrderByCreatedAtAsc(String taskId);

    Optional<AgentCheckpointEntity> findTopByTaskIdOrderByCreatedAtDesc(String taskId);

    long countByTaskIdIn(Collection<String> taskIds);

    long deleteByTaskIdIn(Collection<String> taskIds);
}
