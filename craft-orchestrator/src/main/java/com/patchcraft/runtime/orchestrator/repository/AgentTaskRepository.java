package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface AgentTaskRepository extends JpaRepository<AgentTaskEntity, String> {
    List<AgentTaskEntity> findByTenantIdOrderByCreatedAtDesc(String tenantId);

    List<AgentTaskEntity> findByStatusOrderByCreatedAtAsc(TaskStatus status);
}
