package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.VerificationRunEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface VerificationRunRepository extends JpaRepository<VerificationRunEntity, String> {
    List<VerificationRunEntity> findByTaskIdOrderByCreatedAtAsc(String taskId);
    List<VerificationRunEntity> findByRevisionIdOrderByCreatedAtAsc(String revisionId);
    Optional<VerificationRunEntity> findTopByTaskIdAndCurrentRunTrueOrderByCreatedAtDesc(String taskId);
    List<VerificationRunEntity> findByTaskIdAndCurrentRunTrue(String taskId);
}
