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
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Propagates or generates `X-Request-Id` and W3C Trace Context (`traceparent` / `X-Trace-Id`),
 * binding `requestId`, `traceId`, `spanId`, `traceparent`, and `taskId` into SLF4J MDC
 * for distributed cross-service observability, guaranteeing cleanup in `finally`.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class RequestCorrelationFilter extends OncePerRequestFilter {
    public static final String REQUEST_ID_HEADER = "X-Request-Id";
    public static final String TRACEPARENT_HEADER = "traceparent";
    public static final String TRACE_ID_HEADER = "X-Trace-Id";

    private static final Pattern W3C_TRACEPARENT_PATTERN =
            Pattern.compile("^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$");
    private static final String ZERO_TRACE_ID = "00000000000000000000000000000000";
    private static final String ZERO_SPAN_ID = "0000000000000000";
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();
    private static final HexFormat HEX = HexFormat.of();

    public static String randomHex(int numBytes) {
        byte[] buf = new byte[numBytes];
        SECURE_RANDOM.nextBytes(buf);
        return HEX.formatHex(buf);
    }

    public static String extractValidTraceIdOrGenerate(String rawTraceparent) {
        if (rawTraceparent != null) {
            Matcher m = W3C_TRACEPARENT_PATTERN.matcher(rawTraceparent.trim().toLowerCase());
            if (m.matches()) {
                String traceId = m.group(1);
                String parentSpanId = m.group(2);
                if (!ZERO_TRACE_ID.equals(traceId) && !ZERO_SPAN_ID.equals(parentSpanId)) {
                    return traceId;
                }
            }
        }
        return randomHex(16);
    }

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
        String traceId = extractValidTraceIdOrGenerate(request.getHeader(TRACEPARENT_HEADER));
        String spanId = randomHex(8);
        String traceparent = "00-" + traceId + "-" + spanId + "-01";

        MDC.put("requestId", requestId);
        MDC.put("traceId", traceId);
        MDC.put("spanId", spanId);
        MDC.put("traceparent", traceparent);
        if (taskId != null && !taskId.isBlank()) {
            MDC.put("taskId", taskId.trim());
        }
        response.setHeader(REQUEST_ID_HEADER, requestId);
        response.setHeader(TRACE_ID_HEADER, traceId);
        response.setHeader(TRACEPARENT_HEADER, traceparent);

        try {
            filterChain.doFilter(request, response);
        } finally {
            MDC.remove("requestId");
            MDC.remove("traceId");
            MDC.remove("spanId");
            MDC.remove("traceparent");
            MDC.remove("taskId");
        }
    }
}
