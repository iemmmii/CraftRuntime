package com.patchcraft.runtime.orchestrator.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxEntity;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus;
import com.patchcraft.runtime.orchestrator.repository.WebhookOutboxRepository;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class WebhookOutboxServiceTest {

    @Test
    void retriesWithExponentialBackoffAndTransitionsToDeliveredOrDeadLetter() {
        WebhookOutboxRepository repo = mock(WebhookOutboxRepository.class);
        AtomicInteger callCount = new AtomicInteger();
        AtomicReference<String> lastIdempotencyKey = new AtomicReference<>();
        WebhookDeliveryClient client = (url, payload, key) -> {
            lastIdempotencyKey.set(key);
            if (callCount.incrementAndGet() <= 2) {
                throw new RuntimeException("502 Bad Gateway");
            }
        };

        Instant t0 = Instant.parse("2026-12-20T12:00:00Z");
        WebhookOutboxService service = new WebhookOutboxService(repo, client, new ObjectMapper());
        service.setClock(Clock.fixed(t0, ZoneOffset.UTC));

        AgentTaskEntity task = new AgentTaskEntity();
        task.setTaskId("task_outbox_01");
        task.setTenantId("tenant-1");
        task.setStatus(TaskStatus.COMPLETED);
        task.setCallbackUrl("https://hooks.example.test/patchcraft");
        task.setTokenUsed(2400L);
        task.setCostUsd(0.015);

        when(repo.existsByTaskIdAndEventType("task_outbox_01", "TASK_FINISHED")).thenReturn(false);
        when(repo.save(any())).thenAnswer(inv -> inv.getArgument(0));

        WebhookOutboxEntity item = service.enqueueWithinTransaction(task, "TASK_FINISHED", Map.of("exit_status", "Submitted"));
        assertThat(item).isNotNull();
        assertThat(item.getStatus()).isEqualTo(WebhookOutboxStatus.PENDING);
        assertThat(item.getPayloadJson()).contains("task_outbox_01").contains("COMPLETED");

        when(repo.findTop50ByStatusInAndNextRetryAtLessThanEqualOrderByNextRetryAtAsc(any(), any()))
                .thenReturn(List.of(item));

        // Attempt 1 fails -> RETRYING with +5s backoff
        assertThat(service.dispatchDueBatch()).isZero();
        assertThat(item.getStatus()).isEqualTo(WebhookOutboxStatus.RETRYING);
        assertThat(item.getRetryCount()).isEqualTo(1);
        assertThat(item.getNextRetryAt()).isEqualTo(t0.plusSeconds(5));
        assertThat(lastIdempotencyKey.get()).isEqualTo("task_outbox_01:TASK_FINISHED");

        // Attempt 2 fails at t0+5s -> RETRYING with +10s exponential backoff
        service.setClock(Clock.fixed(t0.plusSeconds(5), ZoneOffset.UTC));
        assertThat(service.dispatchDueBatch()).isZero();
        assertThat(item.getStatus()).isEqualTo(WebhookOutboxStatus.RETRYING);
        assertThat(item.getRetryCount()).isEqualTo(2);
        assertThat(item.getNextRetryAt()).isEqualTo(t0.plusSeconds(15));

        // Attempt 3 succeeds at t0+15s -> DELIVERED
        service.setClock(Clock.fixed(t0.plusSeconds(15), ZoneOffset.UTC));
        assertThat(service.dispatchDueBatch()).isEqualTo(1);
        assertThat(item.getStatus()).isEqualTo(WebhookOutboxStatus.DELIVERED);
        assertThat(item.getDeliveredAt()).isEqualTo(t0.plusSeconds(15));
        assertThat(item.getLastError()).isNull();
    }

    @Test
    void movesRecordToDeadLetterWhenMaxRetriesExhausted() {
        WebhookOutboxRepository repo = mock(WebhookOutboxRepository.class);
        WebhookDeliveryClient alwaysFail = (url, payload, key) -> {
            throw new RuntimeException("Connection refused");
        };

        Instant t0 = Instant.parse("2026-12-20T12:00:00Z");
        WebhookOutboxService service = new WebhookOutboxService(repo, alwaysFail, new ObjectMapper());
        service.setClock(Clock.fixed(t0, ZoneOffset.UTC));

        WebhookOutboxEntity item = new WebhookOutboxEntity();
        item.setId(42L);
        item.setTaskId("task_dlq_outbox");
        item.setEventType("TASK_FAILED");
        item.setTargetUrl("https://dead.example.test/hook");
        item.setPayloadJson("{}");
        item.setStatus(WebhookOutboxStatus.RETRYING);
        item.setRetryCount(2);
        item.setMaxRetries(3);
        item.setNextRetryAt(t0);

        when(repo.findTop50ByStatusInAndNextRetryAtLessThanEqualOrderByNextRetryAtAsc(any(), any()))
                .thenReturn(List.of(item));
        when(repo.claimForDelivery(any(), any(), any(), any(), any())).thenReturn(1);
        when(repo.findById(42L)).thenReturn(java.util.Optional.of(item));
        when(repo.save(any())).thenAnswer(inv -> inv.getArgument(0));

        assertThat(service.dispatchDueBatch()).isZero();
        assertThat(item.getStatus()).isEqualTo(WebhookOutboxStatus.DEAD_LETTER);
        assertThat(item.getRetryCount()).isEqualTo(3);
        assertThat(item.getLastError()).contains("Connection refused");

        // Operator replays dead-letter entry -> resets to PENDING and retryCount=0
        WebhookOutboxEntity replayed = service.replayDeadLetter(42L);
        assertThat(replayed.getStatus()).isEqualTo(WebhookOutboxStatus.PENDING);
        assertThat(replayed.getRetryCount()).isZero();
        assertThat(replayed.getLastError()).isNull();

        // When another replica already won CAS claim (claimForDelivery returns 0), deliveryClient is skipped
        when(repo.claimForDelivery(any(), any(), any(), any(), any())).thenReturn(0);
        assertThat(service.dispatchDueBatch()).isZero();
    }
}
