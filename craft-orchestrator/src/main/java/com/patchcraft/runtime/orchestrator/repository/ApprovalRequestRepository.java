package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.ApprovalRequestEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface ApprovalRequestRepository extends JpaRepository<ApprovalRequestEntity, String> {
    List<ApprovalRequestEntity> findByStatusOrderByCreatedAtAsc(String status);

    List<ApprovalRequestEntity> findByTaskIdOrderByCreatedAtDesc(String taskId);
}
