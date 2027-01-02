package com.patchcraft.runtime.orchestrator.dispatch;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.common.contract.AgentEvent;
import com.patchcraft.runtime.common.exception.StaleExecutionEpochException;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Production Redis Stream consumer ingesting AgentEvent messages published by PatchCraft Python workers
 * on `agent:events` using consumer-group delivery with explicit XACK and dead-letter routing on poison messages.
 */
public class RedisStreamEventConsumer {
    private static final Logger log = LoggerFactory.getLogger(RedisStreamEventConsumer.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final TaskOrchestrationService orchestrationService;
    private final String eventStreamKey;
    private final String deadLetterStreamKey;
    private final String consumerGroup;
    private final String consumerName;
    private final AtomicLong staleEpochDroppedCount = new AtomicLong(0);

    public RedisStreamEventConsumer(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            TaskOrchestrationService orchestrationService,
            String eventStreamKey,
            String consumerGroup,
            String consumerName
    ) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.orchestrationService = orchestrationService;
        this.eventStreamKey = eventStreamKey;
        this.deadLetterStreamKey = eventStreamKey + ":dlq";
        this.consumerGroup = consumerGroup;
        this.consumerName = consumerName;
    }

    public void ensureConsumerGroup() {
        try {
            redisTemplate.opsForStream().createGroup(eventStreamKey, ReadOffset.from("0"), consumerGroup);
        } catch (Exception e) {
            if (e.getMessage() == null || !e.getMessage().contains("BUSYGROUP")) {
                log.debug("Consumer group init note for {}: {}", eventStreamKey, e.getMessage());
            }
        }
    }

    public long getStaleEpochDroppedCount() {
        return staleEpochDroppedCount.get();
    }

    @Scheduled(fixedDelayString = "${craft.dispatch.event-poll-ms:250}")
    @SuppressWarnings("unchecked")
    public int pollBatch() {
        List<MapRecord<String, Object, Object>> records = redisTemplate.opsForStream().read(
                Consumer.from(consumerGroup, consumerName),
                StreamReadOptions.empty().count(50).block(Duration.ofMillis(100)),
                StreamOffset.create(eventStreamKey, ReadOffset.lastConsumed())
        );
        if (records == null || records.isEmpty()) {
            return 0;
        }
        int processed = 0;
        for (MapRecord<String, Object, Object> record : records) {
            RecordId id = record.getId();
            Object rawPayload = record.getValue().get("payload");
            try {
                if (rawPayload == null) {
                    throw new IllegalArgumentException("Missing 'payload' field in stream entry " + id);
                }
                AgentEvent event = objectMapper.readValue(rawPayload.toString(), AgentEvent.class);
                orchestrationService.ingestEvent(event);
                redisTemplate.opsForStream().acknowledge(eventStreamKey, consumerGroup, id);
                processed++;
            } catch (StaleExecutionEpochException staleEx) {
                staleEpochDroppedCount.incrementAndGet();
                log.warn(
                        "Dropped stale-epoch Redis event {} for task {} (suppliedEpoch={}, currentEpoch={}); acknowledging without state mutation",
                        id, staleEx.getTaskId(), staleEx.getSuppliedEpoch(), staleEx.getCurrentEpoch()
                );
                redisTemplate.opsForStream().acknowledge(eventStreamKey, consumerGroup, id);
            } catch (Exception ex) {
                log.error("Failed ingesting stream event {}; routing to DLQ {}", id, deadLetterStreamKey, ex);
                redisTemplate.opsForStream().add(StreamRecords.string(Map.of(
                        "original_id", id.getValue(),
                        "error", ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName(),
                        "payload", rawPayload != null ? rawPayload.toString() : ""
                )).withStreamKey(deadLetterStreamKey));
                redisTemplate.opsForStream().acknowledge(eventStreamKey, consumerGroup, id);
            }
        }
        return processed;
    }
}
