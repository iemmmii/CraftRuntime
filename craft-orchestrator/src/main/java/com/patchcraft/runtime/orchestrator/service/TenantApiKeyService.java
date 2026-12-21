package com.patchcraft.runtime.orchestrator.service;

import com.patchcraft.runtime.common.exception.CraftRuntimeException;
import com.patchcraft.runtime.orchestrator.entity.TenantApiKeyEntity;
import com.patchcraft.runtime.orchestrator.repository.TenantApiKeyRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Manages SHA-256 hashed multi-tenant API keys (`X-Craft-Api-Key`) backed by Flyway V6 (`tenant_api_key`).
 * Plaintext secrets are generated via SecureRandom and returned ONCE at issuance; only the SHA-256 hex
 * digest and short display prefix (`ck_live_...`) are persisted.
 */
@Service
public class TenantApiKeyService {
    private static final Set<String> ALLOWED_ROLES = Set.of("USER", "ADMIN", "AUDITOR", "VIEWER");
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    private final TenantApiKeyRepository keyRepo;
    private Clock clock = Clock.systemUTC();

    public TenantApiKeyService(TenantApiKeyRepository keyRepo) {
        this.keyRepo = keyRepo;
    }

    public void setClock(Clock clock) {
        this.clock = clock;
    }

    public record IssueApiKeyRequest(
            String name,
            Set<String> roles,
            Long ttlDays
    ) {}

    public record IssuedApiKey(
            String keyId,
            String tenantId,
            String name,
            String keyPrefix,
            String apiKey,
            Set<String> roles,
            Instant expiresAt,
            Instant createdAt
    ) {}

    public record ApiKeyMetadata(
            String keyId,
            String tenantId,
            String name,
            String keyPrefix,
            Set<String> roles,
            boolean revoked,
            Instant expiresAt,
            Instant lastUsedAt,
            Instant createdAt
    ) {}

    public record AuthenticatedApiKey(
            String keyId,
            String tenantId,
            String name,
            Set<String> roles
    ) {}

    @Transactional
    public IssuedApiKey issueKey(String tenantId, IssueApiKeyRequest req) {
        if (tenantId == null || tenantId.isBlank() || tenantId.trim().length() > 64) {
            throw new IllegalArgumentException("tenantId must be 1..64 non-blank characters");
        }
        String cleanTenant = tenantId.trim();
        String cleanName = (req != null && req.name() != null && !req.name().isBlank())
                ? req.name().trim()
                : "default-api-key";
        if (cleanName.length() > 128) {
            throw new IllegalArgumentException("API key name must be <= 128 characters");
        }

        Set<String> roles = (req == null || req.roles() == null || req.roles().isEmpty())
                ? Set.of("USER")
                : req.roles().stream()
                        .filter(Objects::nonNull)
                        .map(r -> r.trim().toUpperCase(Locale.ROOT))
                        .filter(r -> !r.isEmpty())
                        .collect(Collectors.toUnmodifiableSet());
        if (roles.isEmpty()) {
            roles = Set.of("USER");
        }
        for (String role : roles) {
            if (!ALLOWED_ROLES.contains(role)) {
                throw new IllegalArgumentException("Unsupported API key role '" + role + "'; allowed: " + ALLOWED_ROLES);
            }
        }

        byte[] rawSecret = new byte[24];
        SECURE_RANDOM.nextBytes(rawSecret);
        String secretPart = Base64.getUrlEncoder().withoutPadding().encodeToString(rawSecret);
        String keyId = "key_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String prefix = "ck_" + keyId.substring(4, 12);
        String plaintext = prefix + "_" + secretPart;
        String hash = sha256Hex(plaintext);

        Instant now = clock.instant();
        Instant expiresAt = null;
        if (req != null && req.ttlDays() != null) {
            long days = Math.max(1L, Math.min(365L, req.ttlDays()));
            expiresAt = now.plus(Duration.ofDays(days));
        }

        TenantApiKeyEntity entity = new TenantApiKeyEntity();
        entity.setKeyId(keyId);
        entity.setTenantId(cleanTenant);
        entity.setName(cleanName);
        entity.setKeyPrefix(prefix);
        entity.setKeyHash(hash);
        entity.setRolesCsv(String.join(",", roles.stream().sorted().toList()));
        entity.setRevoked(false);
        entity.setExpiresAt(expiresAt);
        entity.setCreatedAt(now);
        keyRepo.saveAndFlush(entity);

        return new IssuedApiKey(keyId, cleanTenant, cleanName, prefix, plaintext, roles, expiresAt, now);
    }

    @Transactional
    public Optional<AuthenticatedApiKey> authenticate(String rawApiKey) {
        if (rawApiKey == null || rawApiKey.isBlank() || !rawApiKey.startsWith("ck_")) {
            return Optional.empty();
        }
        String suppliedHash = sha256Hex(rawApiKey.trim());
        Optional<TenantApiKeyEntity> foundOpt = keyRepo.findByKeyHash(suppliedHash);
        if (foundOpt.isEmpty()) {
            return Optional.empty();
        }
        TenantApiKeyEntity entity = foundOpt.get();
        if (!MessageDigest.isEqual(
                entity.getKeyHash().getBytes(StandardCharsets.UTF_8),
                suppliedHash.getBytes(StandardCharsets.UTF_8)
        )) {
            return Optional.empty();
        }
        Instant now = clock.instant();
        if (entity.isRevoked()) {
            return Optional.empty();
        }
        if (entity.getExpiresAt() != null && entity.getExpiresAt().isBefore(now)) {
            return Optional.empty();
        }
        keyRepo.touchLastUsedAt(entity.getKeyId(), now);
        return Optional.of(new AuthenticatedApiKey(
                entity.getKeyId(),
                entity.getTenantId(),
                entity.getName(),
                parseRoles(entity.getRolesCsv())
        ));
    }

    @Transactional(readOnly = true)
    public List<ApiKeyMetadata> listKeysForTenant(String tenantId) {
        return keyRepo.findByTenantIdOrderByCreatedAtDesc(tenantId).stream()
                .map(e -> new ApiKeyMetadata(
                        e.getKeyId(),
                        e.getTenantId(),
                        e.getName(),
                        e.getKeyPrefix(),
                        parseRoles(e.getRolesCsv()),
                        e.isRevoked(),
                        e.getExpiresAt(),
                        e.getLastUsedAt(),
                        e.getCreatedAt()
                ))
                .toList();
    }

    @Transactional
    public ApiKeyMetadata revokeKey(String keyId) {
        TenantApiKeyEntity entity = keyRepo.findById(keyId)
                .orElseThrow(() -> new CraftRuntimeException("API key not found: " + keyId));
        entity.setRevoked(true);
        keyRepo.saveAndFlush(entity);
        return new ApiKeyMetadata(
                entity.getKeyId(),
                entity.getTenantId(),
                entity.getName(),
                entity.getKeyPrefix(),
                parseRoles(entity.getRolesCsv()),
                entity.isRevoked(),
                entity.getExpiresAt(),
                entity.getLastUsedAt(),
                entity.getCreatedAt()
        );
    }

    public static String sha256Hex(String input) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static Set<String> parseRoles(String csv) {
        if (csv == null || csv.isBlank()) {
            return Set.of("USER");
        }
        return Arrays.stream(csv.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toUnmodifiableSet());
    }
}
