package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.TaskScheduleEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface TaskScheduleRepository extends JpaRepository<TaskScheduleEntity, String> {
    Optional<TaskScheduleEntity> findByTenantIdAndName(String tenantId, String name);

    List<TaskScheduleEntity> findByTenantIdOrderByUpdatedAtDesc(String tenantId);

    List<TaskScheduleEntity> findAllByOrderByUpdatedAtDesc();

    List<TaskScheduleEntity> findByEnabledTrueAndNextRunAtLessThanEqualOrderByNextRunAtAsc(Instant now);
}
