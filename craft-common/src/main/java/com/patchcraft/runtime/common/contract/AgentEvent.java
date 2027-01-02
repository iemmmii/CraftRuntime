package com.patchcraft.runtime.common.contract;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.Map;

/**
 * Matches contracts/agent_event.schema.json (v1.0).
 */
public record AgentEvent(
        @JsonProperty("schema_version") String schemaVersion,
        @JsonProperty("task_id") @NotBlank String taskId,
        @JsonProperty("seq_id") @Min(1) long seqId,
        @JsonProperty("step_count") int stepCount,
        @JsonProperty("event_type") @NotNull EventType eventType,
        @JsonProperty("timestamp") Instant timestamp,
        @JsonProperty("trace_id") String traceId,
        @JsonProperty("execution_epoch") Long executionEpoch,
        @JsonProperty("worker_id") String workerId,
        @JsonProperty("payload") Map<String, Object> payload
) {
    /** Backward-compatible constructor for callers omitting optional distributed fencing fields. */
    public AgentEvent(
            String schemaVersion,
            String taskId,
            long seqId,
            int stepCount,
            EventType eventType,
            Instant timestamp,
            String traceId,
            Map<String, Object> payload
    ) {
        this(schemaVersion, taskId, seqId, stepCount, eventType, timestamp, traceId, null, null, payload);
    }
}
