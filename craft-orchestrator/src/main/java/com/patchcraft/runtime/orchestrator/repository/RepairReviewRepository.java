package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.RepairReviewEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface RepairReviewRepository extends JpaRepository<RepairReviewEntity, String> {
    List<RepairReviewEntity> findByTaskIdOrderByCreatedAtDesc(String taskId);
    Optional<RepairReviewEntity> findByTaskIdAndIdempotencyKey(String taskId, String idempotencyKey);
}
