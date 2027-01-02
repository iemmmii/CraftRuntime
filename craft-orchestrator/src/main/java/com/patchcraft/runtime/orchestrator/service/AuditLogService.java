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

    public record AuditSummary(
            long totalRecords,
            long recordsLast24h,
            Map<String, Long> byAction,
            Map<String, Long> topActors,
            Map<String, Long> byTenant
    ) {}

    public record AuditExportBundle(
            String ndjsonBody,
            String sha256Digest,
            int recordCount
    ) {}

    @Transactional(readOnly = true)
    public AuditSummary getSummary() {
        java.util.List<AuditLogEntity> all = auditRepo.findAll(Sort.by(Sort.Direction.DESC, "createdAt", "id"));
        Instant cutoff24h = Instant.now().minus(java.time.Duration.ofHours(24));
        long last24 = 0L;
        Map<String, Long> byAction = new java.util.LinkedHashMap<>();
        Map<String, Long> byActor = new java.util.LinkedHashMap<>();
        Map<String, Long> byTenant = new java.util.LinkedHashMap<>();
        for (AuditLogEntity row : all) {
            if (row.getCreatedAt() != null && row.getCreatedAt().isAfter(cutoff24h)) {
                last24++;
            }
            String act = row.getAction() != null ? row.getAction() : "UNKNOWN";
            byAction.put(act, byAction.getOrDefault(act, 0L) + 1L);
            String actor = row.getActor() != null ? row.getActor() : "system";
            byActor.put(actor, byActor.getOrDefault(actor, 0L) + 1L);
            String tid = row.getTenantId() != null ? row.getTenantId() : "system";
            byTenant.put(tid, byTenant.getOrDefault(tid, 0L) + 1L);
        }
        return new AuditSummary(all.size(), last24, byAction, byActor, byTenant);
    }

    @Transactional(readOnly = true)
    public AuditExportBundle exportNdjson(String tenantId, String action, int limit) {
        int safeLimit = Math.min(1000, Math.max(1, limit));
        String cleanTenant = (tenantId != null && !tenantId.isBlank()) ? tenantId.trim() : null;
        String cleanAction = (action != null && !action.isBlank()) ? action.trim() : null;
        java.util.List<AuditLogEntity> rows = auditRepo.searchAudit(
                cleanTenant,
                cleanAction,
                PageRequest.of(0, safeLimit, Sort.by(Sort.Direction.ASC, "createdAt", "id"))
        ).getContent();
        StringBuilder sb = new StringBuilder();
        for (AuditLogEntity row : rows) {
            try {
                Map<String, Object> line = new java.util.LinkedHashMap<>();
                line.put("id", row.getId());
                line.put("tenant_id", row.getTenantId());
                line.put("actor", row.getActor());
                line.put("action", row.getAction());
                line.put("resource_id", row.getResourceId());
                line.put("request_id", row.getRequestId());
                line.put("details_json", row.getDetailsJson());
                line.put("created_at", row.getCreatedAt() != null ? row.getCreatedAt().toString() : null);
                sb.append(objectMapper.writeValueAsString(line)).append('\n');
            } catch (JsonProcessingException ignored) {
                // Skip malformed entry gracefully
            }
        }
        String ndjson = sb.toString();
        String sha256;
        try {
            java.security.MessageDigest md = java.security.MessageDigest.getInstance("SHA-256");
            sha256 = java.util.HexFormat.of().formatHex(md.digest(ndjson.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        } catch (Exception ex) {
            sha256 = "";
        }
        return new AuditExportBundle(ndjson, sha256, rows.size());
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
