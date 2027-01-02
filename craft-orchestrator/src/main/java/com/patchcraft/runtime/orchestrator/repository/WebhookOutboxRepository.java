package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;

public interface WebhookOutboxRepository extends JpaRepository<WebhookOutboxEntity, Long> {
    boolean existsByTaskIdAndEventType(String taskId, String eventType);

    List<WebhookOutboxEntity> findTop50ByStatusInAndNextRetryAtLessThanEqualOrderByNextRetryAtAsc(
            Collection<WebhookOutboxStatus> statuses,
            Instant now
    );

    /**
     * Atomic multi-pod CAS claim: transitions a due record (including crash-orphaned PROCESSING leases
     * whose lease window expired) into PROCESSING with a new lease deadline so concurrent replicas
     * never deliver the same webhook twice.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE WebhookOutboxEntity w SET w.status = :processingStatus, w.nextRetryAt = :leaseUntil " +
            "WHERE w.id = :id AND w.status IN :claimableStatuses AND w.nextRetryAt <= :now")
    int claimForDelivery(
            @Param("id") Long id,
            @Param("processingStatus") WebhookOutboxStatus processingStatus,
            @Param("claimableStatuses") Collection<WebhookOutboxStatus> claimableStatuses,
            @Param("now") Instant now,
            @Param("leaseUntil") Instant leaseUntil
    );

    List<WebhookOutboxEntity> findByTaskIdOrderByCreatedAtAsc(String taskId);

    List<WebhookOutboxEntity> findTop50ByTaskIdInOrderByCreatedAtDesc(Collection<String> taskIds);

    List<WebhookOutboxEntity> findTop20ByOrderByCreatedAtDesc();

    List<WebhookOutboxEntity> findByStatusOrderByCreatedAtAsc(
            WebhookOutboxStatus status,
            org.springframework.data.domain.Pageable pageable
    );

    long countByStatus(WebhookOutboxStatus status);
}
