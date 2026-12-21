package com.patchcraft.runtime.orchestrator.repository;

import com.patchcraft.runtime.orchestrator.entity.TenantApiKeyEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface TenantApiKeyRepository extends JpaRepository<TenantApiKeyEntity, String> {
    Optional<TenantApiKeyEntity> findByKeyHash(String keyHash);

    List<TenantApiKeyEntity> findByTenantIdOrderByCreatedAtDesc(String tenantId);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE TenantApiKeyEntity k SET k.lastUsedAt = :ts WHERE k.keyId = :keyId")
    int touchLastUsedAt(@Param("keyId") String keyId, @Param("ts") Instant ts);
}
