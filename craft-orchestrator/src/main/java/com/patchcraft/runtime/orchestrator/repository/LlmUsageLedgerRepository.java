package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.LlmUsageLedgerEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface LlmUsageLedgerRepository extends JpaRepository<LlmUsageLedgerEntity, Long> {
    List<LlmUsageLedgerEntity> findByTenantIdOrderByCreatedAtDesc(String tenantId);

    List<LlmUsageLedgerEntity> findByTaskIdOrderByCreatedAtAsc(String taskId);
}
