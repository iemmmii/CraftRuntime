package com.patchcraft.runtime.app.security;

import java.util.Optional;

public final class TenantContext {
    private static final ThreadLocal<JwtTokenService.JwtPrincipal> CURRENT = new ThreadLocal<>();

    private TenantContext() {}

    public static void set(JwtTokenService.JwtPrincipal principal) {
        CURRENT.set(principal);
    }

    public static Optional<JwtTokenService.JwtPrincipal> current() {
        return Optional.ofNullable(CURRENT.get());
    }

    public static void clear() {
        CURRENT.remove();
    }

    public static String currentActor() {
        return current()
                .map(p -> p.subject() != null && !p.subject().isBlank() ? p.subject() : p.tenantId())
                .orElse("console-operator");
    }

    public static void assertTenantAccess(String resourceTenantId) {
        current().ifPresent(principal -> {
            if (!principal.isAdmin() && !principal.tenantId().equals(resourceTenantId)) {
                throw new TenantAccessDeniedException(
                        "Tenant '" + principal.tenantId() + "' cannot access resource owned by '" + resourceTenantId + "'");
            }
        });
    }

    public static class TenantAccessDeniedException extends RuntimeException {
        public TenantAccessDeniedException(String message) {
            super(message);
        }
    }
}
