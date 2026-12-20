package com.patchcraft.runtime.orchestrator.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.orchestrator.entity.AuditLogEntity;
import com.patchcraft.runtime.orchestrator.repository.AuditLogRepository;
import org.slf4j.MDC;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Map;

/**
 * Append-only governance & security audit trail linking every critical control-plane mutation
 * to its tenant, authenticated actor, and X-Request-Id MDC correlation ID.
 */
@Service
public class AuditLogService {
    private final AuditLogRepository auditRepo;
    private final ObjectMapper objectMapper;

    public AuditLogService(AuditLogRepository auditRepo, ObjectMapper objectMapper) {
        this.auditRepo = auditRepo;
        this.objectMapper = objectMapper;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public AuditLogEntity record(
            String tenantId,
            String actor,
            String action,
            String resourceId,
            Map<String, Object> details
    ) {
        AuditLogEntity entity = new AuditLogEntity();
        entity.setTenantId(tenantId != null && !tenantId.isBlank() ? tenantId : "system");
        entity.setActor(actor != null && !actor.isBlank() ? actor : "system");
        entity.setAction(action);
        entity.setResourceId(resourceId);
        entity.setRequestId(MDC.get("requestId"));
        entity.setDetailsJson(serialize(details));
        entity.setCreatedAt(Instant.now());
        return auditRepo.save(entity);
    }

    @Transactional(readOnly = true)
    public Page<AuditLogEntity> search(String tenantId, String action, int page, int size) {
        String cleanTenant = (tenantId != null && !tenantId.isBlank()) ? tenantId.trim() : null;
        String cleanAction = (action != null && !action.isBlank()) ? action.trim() : null;
        int safePage = Math.max(0, page);
        int safeSize = Math.min(100, Math.max(1, size));
        return auditRepo.searchAudit(
                cleanTenant,
                cleanAction,
                PageRequest.of(safePage, safeSize, Sort.by(Sort.Direction.DESC, "createdAt", "id"))
        );
    }

    private String serialize(Map<String, Object> details) {
        if (details == null || details.isEmpty()) {
            return "{}";
        }
        try {
            return objectMapper.writeValueAsString(details);
        } catch (JsonProcessingException e) {
            return "{}";
        }
    }
}
