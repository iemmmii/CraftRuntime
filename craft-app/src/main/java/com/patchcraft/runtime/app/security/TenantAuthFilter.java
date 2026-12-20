package com.patchcraft.runtime.app.security;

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

/**
 * Enforces Bearer JWT authentication on protected `/api/**` routes when `craft.security.enabled=true`,
 * populating ThreadLocal TenantContext cleanly per request.
 */
@Component
public class TenantAuthFilter extends OncePerRequestFilter {
    private final JwtTokenService jwtTokenService;
    private volatile boolean securityEnabled;

    public TenantAuthFilter(
            JwtTokenService jwtTokenService,
            @Value("${craft.security.enabled:false}") boolean securityEnabled
    ) {
        this.jwtTokenService = jwtTokenService;
        this.securityEnabled = securityEnabled;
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
        boolean requiresJwt = securityEnabled
                && path.startsWith("/api/")
                && !path.startsWith("/api/webhooks/")
                && !path.startsWith("/api/auth/");

        String auth = request.getHeader(HttpHeaders.AUTHORIZATION);
        try {
            if (auth != null && auth.startsWith("Bearer ")) {
                String token = auth.substring("Bearer ".length()).trim();
                TenantContext.set(jwtTokenService.verifyToken(token));
            } else if (requiresJwt) {
                writeUnauthorized(response, "Missing Bearer JWT token");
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

    private void writeUnauthorized(HttpServletResponse response, String message) throws IOException {
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.getWriter().write("{\"error\":\"UNAUTHORIZED\",\"message\":\"" + message.replace("\"", "'") + "\"}");
    }
}
