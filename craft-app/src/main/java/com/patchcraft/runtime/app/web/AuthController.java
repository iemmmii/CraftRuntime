package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.app.security.JwtTokenService;
import com.patchcraft.runtime.app.security.TenantAuthFilter;
import com.patchcraft.runtime.orchestrator.service.AuditLogService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Issues scoped HS256 tenant/admin JWTs authenticated via constant-time `X-Craft-Internal-Token`
 * and logs every issuance to the immutable Flyway V4 audit trail.
 */
@RestController
@RequestMapping("/api/auth")
public class AuthController {
    private static final long MAX_TTL_SECONDS = 86_400L;
    private static final Set<String> ALLOWED_ROLES = Set.of("USER", "ADMIN", "AUDITOR", "VIEWER");

    private final JwtTokenService jwtTokenService;
    private final AuditLogService auditLogService;
    private final String internalToken;

    public AuthController(
            JwtTokenService jwtTokenService,
            AuditLogService auditLogService,
            @Value("${craft.security.internal-token:craft-internal-dev-token}") String internalToken
    ) {
        this.jwtTokenService = jwtTokenService;
        this.auditLogService = auditLogService;
        this.internalToken = internalToken;
    }

    public record IssueTokenRequest(
            @NotBlank String tenantId,
            @NotBlank String subject,
            Set<String> roles,
            Long ttlSeconds
    ) {}

    @PostMapping("/token")
    public Map<String, Object> issueToken(
            @RequestHeader(value = TenantAuthFilter.INTERNAL_TOKEN_HEADER, required = false) String suppliedInternalToken,
            @Valid @RequestBody IssueTokenRequest req
    ) {
        boolean authorized = internalToken != null
                && !internalToken.isBlank()
                && suppliedInternalToken != null
                && MessageDigest.isEqual(
                        internalToken.getBytes(StandardCharsets.UTF_8),
                        suppliedInternalToken.getBytes(StandardCharsets.UTF_8)
                );
        if (!authorized) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Valid X-Craft-Internal-Token required to issue JWT");
        }

        long effectiveTtl = req.ttlSeconds() == null
                ? 3600L
                : Math.max(10L, Math.min(MAX_TTL_SECONDS, req.ttlSeconds()));
        Set<String> effectiveRoles = (req.roles() == null || req.roles().isEmpty())
                ? Set.of("USER")
                : req.roles().stream()
                        .filter(r -> r != null && !r.isBlank())
                        .map(r -> r.trim().toUpperCase(Locale.ROOT))
                        .collect(Collectors.toUnmodifiableSet());
        if (effectiveRoles.isEmpty()) {
            effectiveRoles = Set.of("USER");
        }
        for (String role : effectiveRoles) {
            if (!ALLOWED_ROLES.contains(role)) {
                throw new IllegalArgumentException("Unsupported role '" + role + "'; allowed: " + ALLOWED_ROLES);
            }
        }

        String jwt = jwtTokenService.issueToken(
                req.tenantId().trim(),
                req.subject().trim(),
                effectiveRoles,
                Duration.ofSeconds(effectiveTtl)
        );
        auditLogService.record(
                req.tenantId().trim(),
                req.subject().trim(),
                "TOKEN_ISSUED",
                req.tenantId().trim(),
                Map.of("roles", effectiveRoles, "ttl_seconds", effectiveTtl)
        );
        return Map.of(
                "token", jwt,
                "token_type", "Bearer",
                "tenant_id", req.tenantId().trim(),
                "subject", req.subject().trim(),
                "roles", effectiveRoles,
                "expires_in_seconds", effectiveTtl
        );
    }
}
