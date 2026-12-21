package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.AuditLogEntity;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface AuditLogRepository extends JpaRepository<AuditLogEntity, Long> {

    @Query("SELECT a FROM AuditLogEntity a WHERE " +
            "(:tenantId IS NULL OR a.tenantId = :tenantId) AND " +
            "(:action IS NULL OR a.action = :action)")
    Page<AuditLogEntity> searchAudit(
            @Param("tenantId") String tenantId,
            @Param("action") String action,
            Pageable pageable
    );

    List<AuditLogEntity> findByResourceIdOrderByCreatedAtAsc(String resourceId);
}
