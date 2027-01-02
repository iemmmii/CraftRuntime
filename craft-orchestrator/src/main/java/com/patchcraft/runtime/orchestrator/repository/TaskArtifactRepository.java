package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.TaskArtifactEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface TaskArtifactRepository extends JpaRepository<TaskArtifactEntity, String> {
    List<TaskArtifactEntity> findByTaskIdOrderByCreatedAtAsc(String taskId);
    Optional<TaskArtifactEntity> findByTaskIdAndArtifactType(String taskId, String artifactType);
}
