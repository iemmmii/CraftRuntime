package com.patchcraft.runtime.orchestrator.dispatch;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.patchcraft.runtime.common.contract.AgentEvent;
import com.patchcraft.runtime.common.contract.EventType;
import com.patchcraft.runtime.common.exception.StaleExecutionEpochException;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class RedisStreamEventConsumerTest {

    private StringRedisTemplate redisTemplate;
    private StreamOperations<String, Object, Object> streamOps;
    private TaskOrchestrationService orchestrationService;
    private ObjectMapper objectMapper;
    private RedisStreamEventConsumer consumer;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        streamOps = mock(StreamOperations.class);
        orchestrationService = mock(TaskOrchestrationService.class);
        when(redisTemplate.opsForStream()).thenReturn(streamOps);

        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        consumer = new RedisStreamEventConsumer(
                redisTemplate,
                objectMapper,
                orchestrationService,
                "agent:events",
                "craft-orchestrator",
                "node-1"
        );
    }

    @Test
    @SuppressWarnings("unchecked")
    void validEventsAreIngestedAndAcknowledgedWhilePoisonMessagesRouteToDlqAndAck() throws Exception {
        AgentEvent validEvent = new AgentEvent(
                "1.0",
                "task-dlq-test",
                7L,
                3,
                EventType.THOUGHT,
                Instant.parse("2026-12-20T10:00:00Z"),
                "trace-abc",
                Map.of("content", "Running targeted unit test")
        );
        String validJson = objectMapper.writeValueAsString(validEvent);

        MapRecord<String, Object, Object> validRecord = StreamRecords.newRecord()
                .in("agent:events")
                .withId(RecordId.of("1700000000001-0"))
                .ofMap(Map.of("payload", validJson));

        MapRecord<String, Object, Object> malformedJsonRecord = StreamRecords.newRecord()
                .in("agent:events")
                .withId(RecordId.of("1700000000002-0"))
                .ofMap(Map.of("payload", "{not-valid-json"));

        MapRecord<String, Object, Object> missingPayloadRecord = StreamRecords.newRecord()
                .in("agent:events")
                .withId(RecordId.of("1700000000003-0"))
                .ofMap(Map.of("unexpected", "value"));

        when(streamOps.read(
                any(Consumer.class),
                any(StreamReadOptions.class),
                eq(StreamOffset.create("agent:events", ReadOffset.lastConsumed()))
        )).thenReturn(List.of(validRecord, malformedJsonRecord, missingPayloadRecord));

        int processed = consumer.pollBatch();

        assertThat(processed).isEqualTo(1);

        // 1. Valid record ingested & XACK'd
        ArgumentCaptor<AgentEvent> eventCaptor = ArgumentCaptor.forClass(AgentEvent.class);
        verify(orchestrationService, times(1)).ingestEvent(eventCaptor.capture());
        assertThat(eventCaptor.getValue().taskId()).isEqualTo("task-dlq-test");
        assertThat(eventCaptor.getValue().seqId()).isEqualTo(7L);
        verify(streamOps).acknowledge("agent:events", "craft-orchestrator", RecordId.of("1700000000001-0"));

        // 2. Both poison records routed to DLQ stream AND XACK'd so consumer group never blocks
        ArgumentCaptor<MapRecord<String, String, String>> dlqCaptor = ArgumentCaptor.forClass(MapRecord.class);
        verify(streamOps, times(2)).add(dlqCaptor.capture());

        List<MapRecord<String, String, String>> dlqEntries = dlqCaptor.getAllValues();
        assertThat(dlqEntries).allSatisfy(entry -> assertThat(entry.getStream()).isEqualTo("agent:events:dlq"));
        assertThat(dlqEntries.get(0).getValue())
                .containsEntry("original_id", "1700000000002-0")
                .containsEntry("payload", "{not-valid-json");
        assertThat(dlqEntries.get(1).getValue())
                .containsEntry("original_id", "1700000000003-0")
                .containsEntry("payload", "");
        assertThat(dlqEntries.get(1).getValue().get("error")).contains("Missing 'payload' field");

        verify(streamOps).acknowledge("agent:events", "craft-orchestrator", RecordId.of("1700000000002-0"));
        verify(streamOps).acknowledge("agent:events", "craft-orchestrator", RecordId.of("1700000000003-0"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void downstreamIngestionExceptionRoutesMessageToDlqAndStillAcks() throws Exception {
        AgentEvent event = new AgentEvent(
                "1.0",
                "task-err",
                1L,
                1,
                EventType.TOOL_CALL,
                Instant.now(),
                null,
                Map.of("command", "pytest")
        );
        MapRecord<String, Object, Object> rec = StreamRecords.newRecord()
                .in("agent:events")
                .withId(RecordId.of("1700000000009-0"))
                .ofMap(Map.of("payload", objectMapper.writeValueAsString(event)));

        when(streamOps.read(
                any(Consumer.class),
                any(StreamReadOptions.class),
                eq(StreamOffset.create("agent:events", ReadOffset.lastConsumed()))
        )).thenReturn(List.of(rec));
        doThrow(new IllegalStateException("Task already COMPLETED")).when(orchestrationService).ingestEvent(any());

        int processed = consumer.pollBatch();

        assertThat(processed).isZero();
        verify(streamOps, times(1)).add(any(MapRecord.class));
        verify(streamOps).acknowledge("agent:events", "craft-orchestrator", RecordId.of("1700000000009-0"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void staleExecutionEpochEventIsDroppedAndAckedWithoutDlqOrStateMutation() throws Exception {
        AgentEvent staleFinish = new AgentEvent(
                "1.0",
                "task-fenced",
                4L,
                2,
                EventType.TASK_FINISHED,
                Instant.now(),
                "trace-stale",
                1L,
                "worker-A",
                Map.of("exit_status", "Submitted")
        );
        MapRecord<String, Object, Object> rec = StreamRecords.newRecord()
                .in("agent:events")
                .withId(RecordId.of("1700000000010-0"))
                .ofMap(Map.of("payload", objectMapper.writeValueAsString(staleFinish)));

        when(streamOps.read(
                any(Consumer.class),
                any(StreamReadOptions.class),
                eq(StreamOffset.create("agent:events", ReadOffset.lastConsumed()))
        )).thenReturn(List.of(rec));
        doThrow(new StaleExecutionEpochException("task-fenced", 1L, 2L))
                .when(orchestrationService).ingestEvent(any());

        int processed = consumer.pollBatch();

        assertThat(processed).isZero();
        assertThat(consumer.getStaleEpochDroppedCount()).isEqualTo(1L);
        ArgumentCaptor<AgentEvent> captor = ArgumentCaptor.forClass(AgentEvent.class);
        verify(orchestrationService).ingestEvent(captor.capture());
        assertThat(captor.getValue().executionEpoch()).isEqualTo(1L);
        assertThat(captor.getValue().workerId()).isEqualTo("worker-A");
        verify(streamOps, never()).add(any(MapRecord.class));
        verify(streamOps).acknowledge("agent:events", "craft-orchestrator", RecordId.of("1700000000010-0"));
    }
}
