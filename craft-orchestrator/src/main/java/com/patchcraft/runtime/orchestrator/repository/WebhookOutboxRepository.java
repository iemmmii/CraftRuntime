package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;

public interface WebhookOutboxRepository extends JpaRepository<WebhookOutboxEntity, Long> {
    boolean existsByTaskIdAndEventType(String taskId, String eventType);

    List<WebhookOutboxEntity> findTop50ByStatusInAndNextRetryAtLessThanEqualOrderByNextRetryAtAsc(
            Collection<WebhookOutboxStatus> statuses,
            Instant now
    );

    List<WebhookOutboxEntity> findByTaskIdOrderByCreatedAtAsc(String taskId);

    List<WebhookOutboxEntity> findTop20ByOrderByCreatedAtDesc();

    long countByStatus(WebhookOutboxStatus status);
}
