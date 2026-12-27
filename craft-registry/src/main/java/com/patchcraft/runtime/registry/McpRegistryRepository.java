package com.patchcraft.runtime.registry;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface McpRegistryRepository extends JpaRepository<McpRegistryEntity, Long> {
    Optional<McpRegistryEntity> findByServerNameAndVersion(String serverName, String version);

    List<McpRegistryEntity> findByEnabledTrueOrderByServerNameAsc();

    List<McpRegistryEntity> findByServerNameOrderByCreatedAtDesc(String serverName);
}
