package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.WorkerNodeEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface WorkerNodeRepository extends JpaRepository<WorkerNodeEntity, String> {
    List<WorkerNodeEntity> findAllByOrderByLastHeartbeatAtDesc();
}
