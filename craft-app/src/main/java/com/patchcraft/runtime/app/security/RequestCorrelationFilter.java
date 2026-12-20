package com.patchcraft.runtime.app.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;

/**
 * Propagates or generates `X-Request-Id` and binds `requestId` / `taskId` into SLF4J MDC
 * for structured cross-service log correlation, guaranteeing cleanup in `finally`.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class RequestCorrelationFilter extends OncePerRequestFilter {
    public static final String REQUEST_ID_HEADER = "X-Request-Id";

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String requestId = request.getHeader(REQUEST_ID_HEADER);
        if (requestId == null || requestId.isBlank() || requestId.length() > 128) {
            requestId = "req_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        } else {
            requestId = requestId.trim();
        }
        String taskId = request.getHeader("X-Task-Id");

        MDC.put("requestId", requestId);
        if (taskId != null && !taskId.isBlank()) {
            MDC.put("taskId", taskId.trim());
        }
        response.setHeader(REQUEST_ID_HEADER, requestId);

        try {
            filterChain.doFilter(request, response);
        } finally {
            MDC.remove("requestId");
            MDC.remove("taskId");
        }
    }
}
