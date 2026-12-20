package com.patchcraft.runtime.orchestrator.entity;

import com.patchcraft.runtime.common.contract.EventType;
import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "agent_event", uniqueConstraints = {
        @UniqueConstraint(name = "uk_task_seq", columnNames = {"task_id", "seq_id"})
})
public class AgentEventEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "task_id", nullable = false, length = 64)
    private String taskId;

    @Column(name = "seq_id", nullable = false)
    private long seqId;

    @Column(name = "step_count", nullable = false)
    private int stepCount;

    @Enumerated(EnumType.STRING)
    @Column(name = "event_type", nullable = false, length = 48)
    private EventType eventType;

    @Column(name = "trace_id", length = 128)
    private String traceId;

    @Column(name = "payload_json", nullable = false, columnDefinition = "TEXT")
    private String payloadJson;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }
    public long getSeqId() { return seqId; }
    public void setSeqId(long seqId) { this.seqId = seqId; }
    public int getStepCount() { return stepCount; }
    public void setStepCount(int stepCount) { this.stepCount = stepCount; }
    public EventType getEventType() { return eventType; }
    public void setEventType(EventType eventType) { this.eventType = eventType; }
    public String getTraceId() { return traceId; }
    public void setTraceId(String traceId) { this.traceId = traceId; }
    public String getPayloadJson() { return payloadJson; }
    public void setPayloadJson(String payloadJson) { this.payloadJson = payloadJson; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}
