package com.patchcraft.runtime.app.security;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

/**
 * RFC 7519 HS256 JWT issuer and constant-time verifier for multi-tenant isolation & worker scopes.
 */
@Service
public class JwtTokenService {
    private static final Base64.Encoder B64_URL_ENC = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64_URL_DEC = Base64.getUrlDecoder();

    private final ObjectMapper objectMapper;
    private final byte[] secretBytes;

    public JwtTokenService(
            ObjectMapper objectMapper,
            @Value("${craft.security.jwt-secret:craft-runtime-dev-jwt-secret-change-in-prod-2026}") String secret
    ) {
        this.objectMapper = objectMapper;
        this.secretBytes = secret.getBytes(StandardCharsets.UTF_8);
    }

    public record JwtPrincipal(String tenantId, String subject, Set<String> roles, Instant expiresAt) {
        public boolean isAdmin() {
            return roles != null && roles.contains("ADMIN");
        }
    }

    public String issueToken(String tenantId, String subject, Set<String> roles, Duration ttl) {
        try {
            long nowEpoch = Instant.now().getEpochSecond();
            long expEpoch = nowEpoch + Math.max(10, ttl.toSeconds());

            String header = B64_URL_ENC.encodeToString(
                    "{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
            Map<String, Object> claims = new LinkedHashMap<>();
            claims.put("sub", subject);
            claims.put("tenant_id", tenantId);
            claims.put("roles", roles == null ? List.of("USER") : List.copyOf(roles));
            claims.put("iat", nowEpoch);
            claims.put("exp", expEpoch);
            String payload = B64_URL_ENC.encodeToString(objectMapper.writeValueAsBytes(claims));

            String signingInput = header + "." + payload;
            String signature = B64_URL_ENC.encodeToString(signHmacSha256(signingInput));
            return signingInput + "." + signature;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to issue JWT", e);
        }
    }

    public JwtPrincipal verifyToken(String token) {
        if (token == null || token.isBlank()) {
            throw new SecurityException("Missing JWT token");
        }
        String[] parts = token.split("\\.");
        if (parts.length != 3) {
            throw new SecurityException("Malformed JWT format");
        }
        try {
            JsonNode header = objectMapper.readTree(B64_URL_DEC.decode(parts[0]));
            if (!"HS256".equals(header.path("alg").asText(""))) {
                throw new SecurityException("Unsupported JWT alg (expected HS256)");
            }
            String signingInput = parts[0] + "." + parts[1];
            byte[] expectedSig = signHmacSha256(signingInput);
            byte[] actualSig = B64_URL_DEC.decode(parts[2]);
            if (!MessageDigest.isEqual(expectedSig, actualSig)) {
                throw new SecurityException("Invalid JWT signature");
            }
            JsonNode claims = objectMapper.readTree(B64_URL_DEC.decode(parts[1]));
            long expEpoch = claims.path("exp").asLong(0);
            Instant expiresAt = Instant.ofEpochSecond(expEpoch);
            if (Instant.now().isAfter(expiresAt)) {
                throw new SecurityException("JWT token expired");
            }
            String tenantId = claims.path("tenant_id").asText("");
            String subject = claims.path("sub").asText("");
            if (tenantId.isBlank() || subject.isBlank()) {
                throw new SecurityException("JWT missing required sub or tenant_id claims");
            }
            Set<String> roles = new HashSet<>();
            JsonNode rolesNode = claims.path("roles");
            if (rolesNode.isArray()) {
                rolesNode.forEach(n -> roles.add(n.asText()));
            }
            return new JwtPrincipal(tenantId, subject, Set.copyOf(roles), expiresAt);
        } catch (SecurityException se) {
            throw se;
        } catch (Exception e) {
            throw new SecurityException("Failed to verify JWT: " + e.getMessage(), e);
        }
    }

    private byte[] signHmacSha256(String input) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secretBytes, "HmacSHA256"));
        return mac.doFinal(input.getBytes(StandardCharsets.UTF_8));
    }
}
