package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.TenantPolicyEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface TenantPolicyRepository extends JpaRepository<TenantPolicyEntity, String> {
}
