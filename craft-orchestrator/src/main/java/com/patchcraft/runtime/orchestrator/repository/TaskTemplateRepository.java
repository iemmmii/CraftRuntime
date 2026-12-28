package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.TaskTemplateEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface TaskTemplateRepository extends JpaRepository<TaskTemplateEntity, String> {
    Optional<TaskTemplateEntity> findByTenantIdAndName(String tenantId, String name);

    List<TaskTemplateEntity> findByTenantIdInOrderByUpdatedAtDesc(Collection<String> tenantIds);

    List<TaskTemplateEntity> findAllByOrderByUpdatedAtDesc();
}
