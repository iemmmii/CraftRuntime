package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.RepairRevisionEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface RepairRevisionRepository extends JpaRepository<RepairRevisionEntity, String> {
    List<RepairRevisionEntity> findByTaskIdOrderByRevisionNoAsc(String taskId);
    Optional<RepairRevisionEntity> findTopByTaskIdOrderByRevisionNoDesc(String taskId);
    Optional<RepairRevisionEntity> findByTaskIdAndRevisionNo(String taskId, int revisionNo);
    Optional<RepairRevisionEntity> findByTaskIdAndPatchSha256AndBaseCommit(String taskId, String patchSha256, String baseCommit);
}
