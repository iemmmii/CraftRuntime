package com.patchcraft.runtime.app.security;

import com.patchcraft.runtime.orchestrator.service.TenantApiKeyService;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * Enforces:
 * 1. Bearer JWT authentication on protected `/api/**` routes when `craft.security.enabled=true`
 *    (populating ThreadLocal TenantContext cleanly per request).
 * 2. Constant-time `X-Craft-Internal-Token` authentication on `/internal/**` worker routes
 *    when `craft.security.enabled=true`.
 */
@Component
public class TenantAuthFilter extends OncePerRequestFilter {
    public static final String INTERNAL_TOKEN_HEADER = "X-Craft-Internal-Token";
    public static final String API_KEY_HEADER = "X-Craft-Api-Key";

    private final JwtTokenService jwtTokenService;
    private final TenantApiKeyService apiKeyService;
    private final String internalToken;
    private volatile boolean securityEnabled;

    public TenantAuthFilter(
            JwtTokenService jwtTokenService,
            TenantApiKeyService apiKeyService,
            @Value("${craft.security.enabled:false}") boolean securityEnabled,
            @Value("${craft.security.internal-token:craft-internal-dev-token}") String internalToken
    ) {
        this.jwtTokenService = jwtTokenService;
        this.apiKeyService = apiKeyService;
        this.securityEnabled = securityEnabled;
        this.internalToken = internalToken;
    }

    public void setSecurityEnabled(boolean securityEnabled) {
        this.securityEnabled = securityEnabled;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String path = request.getRequestURI();

        if (securityEnabled && path.startsWith("/internal/")) {
            if (!hasValidInternalToken(request)) {
                writeUnauthorized(response, "Missing or invalid X-Craft-Internal-Token");
                return;
            }
            filterChain.doFilter(request, response);
            return;
        }

        if (securityEnabled && path.startsWith("/v1/")) {
            if (hasValidInternalToken(request)) {
                filterChain.doFilter(request, response);
                return;
            }
            String auth = request.getHeader(HttpHeaders.AUTHORIZATION);
            String rawApiKey = request.getHeader(API_KEY_HEADER);
            try {
                if (auth != null && auth.startsWith("Bearer ")) {
                    String token = auth.substring("Bearer ".length()).trim();
                    TenantContext.set(jwtTokenService.verifyToken(token));
                    filterChain.doFilter(request, response);
                    return;
                }
                if (rawApiKey != null && !rawApiKey.isBlank()) {
                    var authed = apiKeyService.authenticate(rawApiKey)
                            .orElseThrow(() -> new SecurityException("Invalid, expired, or revoked X-Craft-Api-Key"));
                    TenantContext.set(new JwtTokenService.JwtPrincipal(
                            authed.tenantId(), "apikey:" + authed.keyId(), authed.roles(), null));
                    filterChain.doFilter(request, response);
                    return;
                }
                writeUnauthorized(response, "LLM Gateway requires Bearer JWT, X-Craft-Api-Key, or X-Craft-Internal-Token");
                return;
            } catch (SecurityException ex) {
                writeUnauthorized(response, ex.getMessage());
                return;
            } finally {
                TenantContext.clear();
            }
        }

        if (securityEnabled && path.equals("/api/system/drain") && hasValidInternalToken(request)) {
            try {
                TenantContext.set(new JwtTokenService.JwtPrincipal("system", "k8s-prestop", java.util.Set.of("ADMIN"), null));
                filterChain.doFilter(request, response);
                return;
            } finally {
                TenantContext.clear();
            }
        }

        boolean requiresJwt = securityEnabled
                && path.startsWith("/api/")
                && !path.startsWith("/api/webhooks/")
                && !path.startsWith("/api/auth/");

        String auth = request.getHeader(HttpHeaders.AUTHORIZATION);
        String rawApiKey = request.getHeader(API_KEY_HEADER);
        try {
            if (auth != null && auth.startsWith("Bearer ")) {
                String token = auth.substring("Bearer ".length()).trim();
                TenantContext.set(jwtTokenService.verifyToken(token));
            } else if (rawApiKey != null && !rawApiKey.isBlank()) {
                var authed = apiKeyService.authenticate(rawApiKey)
                        .orElseThrow(() -> new SecurityException("Invalid, expired, or revoked X-Craft-Api-Key"));
                TenantContext.set(new JwtTokenService.JwtPrincipal(
                        authed.tenantId(), "apikey:" + authed.keyId(), authed.roles(), null));
            } else if (requiresJwt) {
                writeUnauthorized(response, "Missing Bearer JWT token or X-Craft-Api-Key");
                return;
            }
            filterChain.doFilter(request, response);
        } catch (SecurityException ex) {
            if (requiresJwt) {
                writeUnauthorized(response, ex.getMessage());
                return;
            }
            filterChain.doFilter(request, response);
        } finally {
            TenantContext.clear();
        }
    }

    private boolean hasValidInternalToken(HttpServletRequest request) {
        String supplied = request.getHeader(INTERNAL_TOKEN_HEADER);
        return supplied != null && MessageDigest.isEqual(
                internalToken.getBytes(StandardCharsets.UTF_8),
                supplied.getBytes(StandardCharsets.UTF_8)
        );
    }

    private void writeUnauthorized(HttpServletResponse response, String message) throws IOException {
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        String safe = (message == null ? "Unauthorized" : message)
                .replace("\\", "\\\\")
                .replace("\"", "'")
                .replace("\r", " ")
                .replace("\n", " ");
        response.getWriter().write("{\"error\":\"UNAUTHORIZED\",\"message\":\"" + safe + "\"}");
    }
}
