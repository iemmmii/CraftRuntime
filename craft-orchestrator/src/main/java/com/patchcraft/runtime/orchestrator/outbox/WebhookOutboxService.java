package com.patchcraft.runtime.orchestrator.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus;
import com.patchcraft.runtime.orchestrator.repository.WebhookOutboxRepository;
import com.patchcraft.runtime.orchestrator.service.TenantPolicyService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Implements the Transactional Outbox Pattern:
 * 1. Enqueues callback events inside the exact DB transaction updating AgentTask terminal status.
 * 2. Asynchronously polls due outbox entries, posts with `X-Craft-Idempotency-Key`,
 *    retries transient failures with capped exponential backoff, and routes exhausted records to DEAD_LETTER.
 */
@Service
public class WebhookOutboxService {
    private static final Logger log = LoggerFactory.getLogger(WebhookOutboxService.class);
    private static final long BASE_BACKOFF_SECONDS = 5L;
    private static final long MAX_BACKOFF_SECONDS = 300L;
    private static final long PROCESSING_LEASE_SECONDS = 60L;
    private static final int HOST_FAILURE_THRESHOLD = 3;
    private static final long HOST_COOLDOWN_BASE_SECONDS = 30L;
    private static final long HOST_COOLDOWN_MAX_SECONDS = 300L;
    private static final List<WebhookOutboxStatus> CLAIMABLE_STATUSES = List.of(
            WebhookOutboxStatus.PENDING,
            WebhookOutboxStatus.RETRYING,
            WebhookOutboxStatus.PROCESSING
    );

    public record HostCircuitView(
            String hostKey,
            String state,
            int consecutiveFailures,
            long totalSuccesses,
            long totalFailures,
            Instant openUntil,
            String lastError
    ) {}

    private static final class HostCircuitState {
        int consecutiveFailures;
        long totalSuccesses;
        long totalFailures;
        Instant openUntil;
        String lastError;
    }

    private final WebhookOutboxRepository outboxRepo;
    private final WebhookDeliveryClient deliveryClient;
    private final ObjectMapper objectMapper;
    private final WebhookUrlValidator urlValidator;
    private final TransactionTemplate requiresNewTx;
    private final String signingSecret;
    private TenantPolicyService tenantPolicyService;
    private final ConcurrentHashMap<String, HostCircuitState> hostCircuits = new ConcurrentHashMap<>();
    private final AtomicLong totalDelivered = new AtomicLong(0);
    private final AtomicLong totalFailedAttempts = new AtomicLong(0);
    private final AtomicLong totalDeadLettered = new AtomicLong(0);
    private final AtomicLong totalHostCircuitSkips = new AtomicLong(0);
    private Clock clock = Clock.systemUTC();

    public WebhookOutboxService(
            WebhookOutboxRepository outboxRepo,
            WebhookDeliveryClient deliveryClient,
            ObjectMapper objectMapper
    ) {
        this(outboxRepo, deliveryClient, objectMapper, new WebhookUrlValidator(true), null, "craft-dev-outbox-signing-secret");
    }

    public WebhookOutboxService(
            WebhookOutboxRepository outboxRepo,
            WebhookDeliveryClient deliveryClient,
            ObjectMapper objectMapper,
            WebhookUrlValidator urlValidator,
            PlatformTransactionManager txManager
    ) {
        this(outboxRepo, deliveryClient, objectMapper, urlValidator, txManager, "craft-dev-outbox-signing-secret");
    }

    @Autowired
    public WebhookOutboxService(
            WebhookOutboxRepository outboxRepo,
            WebhookDeliveryClient deliveryClient,
            ObjectMapper objectMapper,
            WebhookUrlValidator urlValidator,
            PlatformTransactionManager txManager,
            @Value("${craft.webhook.outbox-signing-secret:craft-dev-outbox-signing-secret}") String signingSecret
    ) {
        this.outboxRepo = outboxRepo;
        this.deliveryClient = deliveryClient;
        this.objectMapper = objectMapper;
        this.urlValidator = urlValidator;
        this.signingSecret = signingSecret != null ? signingSecret : "craft-dev-outbox-signing-secret";
        if (txManager != null) {
            TransactionTemplate tpl = new TransactionTemplate(txManager);
            tpl.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            this.requiresNewTx = tpl;
        } else {
            this.requiresNewTx = null;
        }
    }

    public static String computeSignatureHeader(String timestampEpochSec, String payloadJson, String secret) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] digest = mac.doFinal((timestampEpochSec + "." + payloadJson).getBytes(StandardCharsets.UTF_8));
            return "sha256=" + HexFormat.of().formatHex(digest);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to compute outbound HMAC-SHA256 signature", e);
        }
    }

    @Autowired(required = false)
    public void setTenantPolicyService(TenantPolicyService tenantPolicyService) {
        this.tenantPolicyService = tenantPolicyService;
    }

    public void validateCallbackUrl(String callbackUrl) {
        urlValidator.validateOrThrow(callbackUrl);
    }

    public void setClock(Clock clock) {
        this.clock = clock;
    }

    public long getTotalDelivered() {
        return totalDelivered.get();
    }

    public long getTotalFailedAttempts() {
        return totalFailedAttempts.get();
    }

    public long getTotalDeadLettered() {
        return totalDeadLettered.get();
    }

    public long getTotalHostCircuitSkips() {
        return totalHostCircuitSkips.get();
    }

    public List<HostCircuitView> getHostCircuitHealth() {
        Instant now = clock.instant();
        return hostCircuits.entrySet().stream()
                .map(entry -> {
                    HostCircuitState st = entry.getValue();
                    synchronized (st) {
                        boolean open = st.openUntil != null && now.isBefore(st.openUntil);
                        return new HostCircuitView(
                                entry.getKey(),
                                open ? "OPEN" : "CLOSED",
                                st.consecutiveFailures,
                                st.totalSuccesses,
                                st.totalFailures,
                                open ? st.openUntil : null,
                                st.lastError
                        );
                    }
                })
                .sorted(Comparator.comparing(HostCircuitView::hostKey))
                .toList();
    }

    public void resetHostCircuit(String hostKey) {
        if (hostKey == null || hostKey.isBlank()) {
            hostCircuits.clear();
            return;
        }
        hostCircuits.remove(hostKey.trim().toLowerCase(Locale.ROOT));
    }

    static String extractHostKey(String targetUrl) {
        try {
            URI uri = URI.create(targetUrl);
            if (uri.getHost() == null || uri.getHost().isBlank()) {
                return "invalid-uri";
            }
            String host = uri.getHost().toLowerCase(Locale.ROOT);
            return uri.getPort() > 0 ? host + ":" + uri.getPort() : host;
        } catch (Exception ex) {
            return "invalid-uri";
        }
    }

    private boolean isHostCircuitOpen(String hostKey, Instant now) {
        HostCircuitState st = hostCircuits.get(hostKey);
        if (st == null) {
            return false;
        }
        synchronized (st) {
            return st.openUntil != null && now.isBefore(st.openUntil);
        }
    }

    private void recordHostSuccess(String hostKey) {
        HostCircuitState st = hostCircuits.computeIfAbsent(hostKey, k -> new HostCircuitState());
        synchronized (st) {
            st.consecutiveFailures = 0;
            st.totalSuccesses++;
            st.openUntil = null;
            st.lastError = null;
        }
    }

    private void recordHostFailure(String hostKey, Instant now, Exception ex) {
        HostCircuitState st = hostCircuits.computeIfAbsent(hostKey, k -> new HostCircuitState());
        synchronized (st) {
            st.consecutiveFailures++;
            st.totalFailures++;
            String msg = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            st.lastError = msg.length() > 200 ? msg.substring(0, 200) : msg;
            if (st.consecutiveFailures >= HOST_FAILURE_THRESHOLD) {
                int over = Math.min(4, st.consecutiveFailures - HOST_FAILURE_THRESHOLD);
                long cooldownSec = Math.min(HOST_COOLDOWN_MAX_SECONDS, HOST_COOLDOWN_BASE_SECONDS * (1L << over));
                st.openUntil = now.plusSeconds(cooldownSec);
                log.warn("Per-host webhook circuit OPEN for host={} (consecutiveFailures={}, cooldown={}s)",
                        hostKey, st.consecutiveFailures, cooldownSec);
            }
        }
    }

    /**
     * Participates in caller's transaction: atomic with AgentTaskEntity terminal transition.
     */
    @Transactional
    public WebhookOutboxEntity enqueueWithinTransaction(
            AgentTaskEntity task,
            String eventType,
            Map<String, Object> details
    ) {
        if (task.getCallbackUrl() == null || task.getCallbackUrl().isBlank()) {
            return null;
        }
        if (outboxRepo.existsByTaskIdAndEventType(task.getTaskId(), eventType)) {
            return null;
        }

        Instant now = clock.instant();
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("task_id", task.getTaskId());
        envelope.put("tenant_id", task.getTenantId());
        envelope.put("event_type", eventType);
        envelope.put("status", task.getStatus().name());
        envelope.put("token_used", task.getTokenUsed());
        envelope.put("cost_usd", task.getCostUsd());
        envelope.put("timestamp", now.toString());
        String activeTraceparent = MDC.get("traceparent");
        if (activeTraceparent != null && !activeTraceparent.isBlank()) {
            envelope.put("traceparent", activeTraceparent);
        }
        if (details != null && !details.isEmpty()) {
            envelope.put("details", details);
        }

        WebhookOutboxEntity entity = new WebhookOutboxEntity();
        entity.setTaskId(task.getTaskId());
        entity.setEventType(eventType);
        entity.setTargetUrl(task.getCallbackUrl());
        entity.setPayloadJson(serialize(envelope));
        entity.setStatus(WebhookOutboxStatus.PENDING);
        entity.setRetryCount(0);
        entity.setMaxRetries(5);
        entity.setCreatedAt(now);
        entity.setNextRetryAt(now);
        return outboxRepo.save(entity);
    }

    /**
     * Multi-pod safe Transactional Outbox dispatcher:
     * 1. Atomically CAS-claims each due row into `PROCESSING` with a 60s lease in a short REQUIRES_NEW tx
     *    so concurrent CraftRuntime replicas never deliver the same webhook twice (and crashed leases auto-expire).
     * 2. Performs SSRF validation and HTTP delivery strictly OUTSIDE any DB transaction so slow external
     *    endpoints never pin HikariCP connections.
     * 3. Persists final state (`DELIVERED` / `RETRYING` / `DEAD_LETTER`) in a short REQUIRES_NEW tx.
     */
    @Scheduled(fixedDelayString = "${craft.outbox.poll-interval-ms:5000}")
    public int dispatchDueBatch() {
        Instant now = clock.instant();
        List<WebhookOutboxEntity> due = outboxRepo.findTop50ByStatusInAndNextRetryAtLessThanEqualOrderByNextRetryAtAsc(
                CLAIMABLE_STATUSES,
                now
        );
        int deliveredCount = 0;
        for (WebhookOutboxEntity item : due) {
            String hostKey = extractHostKey(item.getTargetUrl());
            if (isHostCircuitOpen(hostKey, now)) {
                totalHostCircuitSkips.incrementAndGet();
                continue; // Isolate unhealthy destination host so healthy tenants are never starved
            }
            if (!claimRowAtomically(item, now)) {
                continue; // Another replica already claimed this row
            }
            String idempotencyKey = item.getTaskId() + ":" + item.getEventType();
            try {
                urlValidator.validateOrThrow(item.getTargetUrl());
                String ts = String.valueOf(now.getEpochSecond());
                String tenantId = extractJsonField(item.getPayloadJson(), "tenant_id");
                String effectiveSecret = (tenantPolicyService != null && tenantId != null)
                        ? tenantPolicyService.resolveWebhookSigningSecret(tenantId, signingSecret)
                        : signingSecret;
                String sig = computeSignatureHeader(ts, item.getPayloadJson(), effectiveSecret);
                Map<String, String> headers = new LinkedHashMap<>();
                headers.put("X-Craft-Timestamp", ts);
                headers.put("X-Craft-Signature-256", sig);
                String traceparent = extractJsonField(item.getPayloadJson(), "traceparent");
                if (traceparent != null) {
                    headers.put("traceparent", traceparent);
                }
                deliveryClient.postJson(
                        item.getTargetUrl(),
                        item.getPayloadJson(),
                        idempotencyKey,
                        headers
                );
                finalizeDeliverySuccess(item, now);
                recordHostSuccess(hostKey);
                totalDelivered.incrementAndGet();
                deliveredCount++;
            } catch (Exception ex) {
                totalFailedAttempts.incrementAndGet();
                recordHostFailure(hostKey, now, ex);
                finalizeDeliveryFailure(item, now, ex);
            }
        }
        return deliveredCount;
    }

    private boolean claimRowAtomically(WebhookOutboxEntity item, Instant now) {
        if (item.getId() == null) {
            return true; // Transient in-memory unit-test entity without DB-assigned ID
        }
        Instant leaseUntil = now.plusSeconds(PROCESSING_LEASE_SECONDS);
        Integer updated = runInTx(() -> outboxRepo.claimForDelivery(
                item.getId(),
                WebhookOutboxStatus.PROCESSING,
                CLAIMABLE_STATUSES,
                now,
                leaseUntil
        ));
        return updated != null && updated > 0;
    }

    private void finalizeDeliverySuccess(WebhookOutboxEntity item, Instant now) {
        runInTx(() -> {
            WebhookOutboxEntity target = (item.getId() != null)
                    ? outboxRepo.findById(item.getId()).orElse(item)
                    : item;
            target.setStatus(WebhookOutboxStatus.DELIVERED);
            target.setDeliveredAt(now);
            target.setLastError(null);
            outboxRepo.save(target);
            item.setStatus(target.getStatus());
            item.setDeliveredAt(target.getDeliveredAt());
            item.setLastError(null);
            return null;
        });
    }

    private void finalizeDeliveryFailure(WebhookOutboxEntity item, Instant now, Exception ex) {
        runInTx(() -> {
            WebhookOutboxEntity target = (item.getId() != null)
                    ? outboxRepo.findById(item.getId()).orElse(item)
                    : item;
            int nextAttempt = target.getRetryCount() + 1;
            target.setRetryCount(nextAttempt);
            String errMsg = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            target.setLastError(errMsg.length() > 500 ? errMsg.substring(0, 500) : errMsg);

            if (nextAttempt >= target.getMaxRetries()) {
                log.error("Outbox delivery {} exhausted {} retries; moving to DEAD_LETTER", target.getId(), target.getMaxRetries());
                target.setStatus(WebhookOutboxStatus.DEAD_LETTER);
                totalDeadLettered.incrementAndGet();
            } else {
                long backoffSec = Math.min(MAX_BACKOFF_SECONDS, BASE_BACKOFF_SECONDS * (1L << (nextAttempt - 1)));
                target.setStatus(WebhookOutboxStatus.RETRYING);
                target.setNextRetryAt(now.plusSeconds(backoffSec));
                log.warn("Outbox delivery {} failed (attempt {}/{}); retrying in {}s",
                        target.getId(), nextAttempt, target.getMaxRetries(), backoffSec);
            }
            outboxRepo.save(target);
            item.setStatus(target.getStatus());
            item.setRetryCount(target.getRetryCount());
            item.setLastError(target.getLastError());
            item.setNextRetryAt(target.getNextRetryAt());
            return null;
        });
    }

    private <T> T runInTx(java.util.function.Supplier<T> work) {
        if (requiresNewTx != null) {
            return requiresNewTx.execute(status -> work.get());
        }
        return work.get();
    }

    public record OutboxSummary(
            Map<String, Long> countByStatus,
            long totalDelivered,
            long totalFailedAttempts,
            long totalDeadLettered,
            double deliverySuccessRatePct
    ) {}

    @Transactional(readOnly = true)
    public OutboxSummary getOutboxSummary() {
        Map<String, Long> byStatus = new LinkedHashMap<>();
        for (WebhookOutboxStatus st : WebhookOutboxStatus.values()) {
            byStatus.put(st.name(), outboxRepo.countByStatus(st));
        }
        long delivered = totalDelivered.get();
        long failed = totalFailedAttempts.get();
        long totalAttempts = delivered + failed;
        double rate = totalAttempts > 0
                ? Math.round((delivered * 10000.0) / totalAttempts) / 100.0
                : 100.0;
        return new OutboxSummary(byStatus, delivered, failed, totalDeadLettered.get(), rate);
    }

    @Transactional(readOnly = true)
    public List<WebhookOutboxEntity> listRecent() {
        return outboxRepo.findTop20ByOrderByCreatedAtDesc();
    }

    @Transactional(readOnly = true)
    public List<WebhookOutboxEntity> listForTask(String taskId) {
        return outboxRepo.findByTaskIdOrderByCreatedAtAsc(taskId);
    }

    public List<WebhookOutboxEntity> listForTasks(java.util.Collection<String> taskIds) {
        if (taskIds == null || taskIds.isEmpty()) {
            return List.of();
        }
        return outboxRepo.findTop50ByTaskIdInOrderByCreatedAtDesc(taskIds);
    }

    /**
     * Operator redrive endpoint: resets a DEAD_LETTER or RETRYING outbox record back to PENDING
     * for immediate asynchronous redelivery.
     */
    @Transactional
    public WebhookOutboxEntity replayDeadLetter(Long outboxId) {
        WebhookOutboxEntity item = outboxRepo.findById(outboxId)
                .orElseThrow(() -> new IllegalArgumentException("Outbox record not found: " + outboxId));
        if (item.getStatus() == WebhookOutboxStatus.DELIVERED) {
            return item;
        }
        item.setStatus(WebhookOutboxStatus.PENDING);
        item.setRetryCount(0);
        item.setLastError(null);
        item.setNextRetryAt(clock.instant());
        return outboxRepo.save(item);
    }

    public record WebhookTestResult(
            boolean delivered,
            long latencyMs,
            boolean signedWithCustomSecret,
            String targetUrl,
            String error
    ) {}

    /**
     * Side-effect-free webhook connectivity & SSRF pre-flight probe signed with the tenant's
     * resolved HMAC-SHA256 secret (Flyway V10 custom secret or platform default).
     */
    public WebhookTestResult testWebhookDelivery(String tenantId, String targetUrl) {
        if (targetUrl == null || targetUrl.isBlank()) {
            throw new IllegalArgumentException("targetUrl is required");
        }
        String cleanUrl = targetUrl.trim();
        urlValidator.validateOrThrow(cleanUrl);

        Instant now = clock.instant();
        String effTenant = (tenantId == null || tenantId.isBlank()) ? "system" : tenantId.trim();
        String effectiveSecret = (tenantPolicyService != null)
                ? tenantPolicyService.resolveWebhookSigningSecret(effTenant, signingSecret)
                : signingSecret;
        boolean customSecretUsed = !effectiveSecret.equals(signingSecret);

        Map<String, Object> probe = new LinkedHashMap<>();
        probe.put("event_type", "WEBHOOK_PING");
        probe.put("tenant_id", effTenant);
        probe.put("timestamp", now.toString());
        probe.put("message", "CraftRuntime outbound webhook connectivity & HMAC-SHA256 verification probe");
        String payloadJson = serialize(probe);

        String ts = String.valueOf(now.getEpochSecond());
        String sig = computeSignatureHeader(ts, payloadJson, effectiveSecret);
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Craft-Timestamp", ts);
        headers.put("X-Craft-Signature-256", sig);
        String activeTp = MDC.get("traceparent");
        if (activeTp != null && !activeTp.isBlank()) {
            headers.put("traceparent", activeTp);
        }

        long startNs = System.nanoTime();
        try {
            deliveryClient.postJson(cleanUrl, payloadJson, "ping:" + effTenant + ":" + ts, headers);
            long latencyMs = Math.max(0L, (System.nanoTime() - startNs) / 1_000_000L);
            return new WebhookTestResult(true, latencyMs, customSecretUsed, cleanUrl, null);
        } catch (Exception ex) {
            long latencyMs = Math.max(0L, (System.nanoTime() - startNs) / 1_000_000L);
            String err = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            return new WebhookTestResult(false, latencyMs, customSecretUsed, cleanUrl, err);
        }
    }

    public record BatchReplayResult(int replayedCount, List<Long> replayedIds) {}

    /**
     * Operator batch redrive: resets up to `limit` DEAD_LETTER outbox rows back to PENDING for immediate retry.
     */
    @Transactional
    public BatchReplayResult replayAllDeadLetters(int limit) {
        int safeLimit = Math.min(200, Math.max(1, limit));
        List<WebhookOutboxEntity> deadLetters = outboxRepo.findByStatusOrderByCreatedAtAsc(
                WebhookOutboxStatus.DEAD_LETTER,
                org.springframework.data.domain.PageRequest.of(0, safeLimit)
        );
        Instant now = clock.instant();
        List<Long> replayedIds = new java.util.ArrayList<>();
        for (WebhookOutboxEntity item : deadLetters) {
            item.setStatus(WebhookOutboxStatus.PENDING);
            item.setRetryCount(0);
            item.setLastError(null);
            item.setNextRetryAt(now);
            outboxRepo.save(item);
            if (item.getId() != null) {
                replayedIds.add(item.getId());
            }
        }
        return new BatchReplayResult(deadLetters.size(), replayedIds);
    }

    private String extractJsonField(String payloadJson, String fieldName) {
        if (payloadJson == null || !payloadJson.contains(fieldName)) {
            return null;
        }
        try {
            var node = objectMapper.readTree(payloadJson);
            String val = node.path(fieldName).asText("");
            return val.isBlank() ? null : val;
        } catch (Exception ignored) {
            return null;
        }
    }

    private String serialize(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Failed to serialize webhook outbox payload", e);
        }
    }
}
