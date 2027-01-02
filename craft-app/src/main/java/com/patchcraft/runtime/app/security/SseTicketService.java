package com.patchcraft.runtime.app.security;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Issues and atomically consumes short-lived, single-use, task-bound SSE stream tickets.
 *
 * <p>Native browser {@code EventSource} cannot attach {@code Authorization} or
 * {@code X-Craft-Api-Key} headers. Clients authenticate normally against
 * {@code POST /api/tasks/{taskId}/sse-ticket}, obtain a 30-second one-time ticket bound
 * strictly to that task and principal, and connect via
 * {@code GET /api/tasks/{taskId}/events?sse_ticket=...}.</p>
 */
@Service
public class SseTicketService {
    private static final int MAX_ACTIVE_TICKETS = 4096;
    private static final int CLEANUP_THRESHOLD = 1024;

    public record SseTicket(
            String ticket,
            String taskId,
            Instant expiresAt,
            int ttlSeconds
    ) {}

    private record TicketRecord(
            String taskId,
            JwtTokenService.JwtPrincipal principal,
            Instant expiresAt
    ) {}

    private final SecureRandom secureRandom = new SecureRandom();
    private final ConcurrentHashMap<String, TicketRecord> tickets = new ConcurrentHashMap<>();
    private final int ttlSeconds;

    public SseTicketService(@Value("${craft.security.sse-ticket-ttl-seconds:30}") int ttlSeconds) {
        this.ttlSeconds = Math.max(5, Math.min(300, ttlSeconds));
    }

    public SseTicket issueTicket(String taskId, JwtTokenService.JwtPrincipal principal) {
        if (taskId == null || taskId.isBlank()) {
            throw new IllegalArgumentException("taskId must not be blank");
        }
        if (principal == null) {
            throw new IllegalArgumentException("principal must not be null");
        }
        Instant now = Instant.now();
        if (tickets.size() >= CLEANUP_THRESHOLD) {
            evictExpired(now);
        }
        if (tickets.size() >= MAX_ACTIVE_TICKETS) {
            evictExpired(now);
            if (tickets.size() >= MAX_ACTIVE_TICKETS) {
                throw new IllegalStateException("SSE ticket capacity exceeded; retry shortly");
            }
        }
        byte[] randomBytes = new byte[32];
        secureRandom.nextBytes(randomBytes);
        String token = "sse_" + Base64.getUrlEncoder().withoutPadding().encodeToString(randomBytes);
        Instant expiresAt = now.plusSeconds(ttlSeconds);
        tickets.put(token, new TicketRecord(taskId, principal, expiresAt));
        return new SseTicket(token, taskId, expiresAt, ttlSeconds);
    }

    /**
     * Atomically consumes a one-time ticket only if it exists, has not expired,
     * and matches {@code expectedTaskId}.
     */
    public Optional<JwtTokenService.JwtPrincipal> consumeTicket(String rawTicket, String expectedTaskId) {
        if (rawTicket == null || rawTicket.isBlank() || expectedTaskId == null || expectedTaskId.isBlank()) {
            return Optional.empty();
        }
        TicketRecord record = tickets.remove(rawTicket.trim());
        if (record == null) {
            return Optional.empty();
        }
        if (Instant.now().isAfter(record.expiresAt())) {
            return Optional.empty();
        }
        if (!record.taskId().equals(expectedTaskId)) {
            return Optional.empty();
        }
        return Optional.of(record.principal());
    }

    public int activeTicketCount() {
        evictExpired(Instant.now());
        return tickets.size();
    }

    private void evictExpired(Instant now) {
        tickets.entrySet().removeIf(e -> now.isAfter(e.getValue().expiresAt()));
    }
}
