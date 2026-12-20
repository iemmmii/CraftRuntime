package com.patchcraft.runtime.orchestrator.entity;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "agent_checkpoint", indexes = {
        @Index(name = "idx_ckpt_task_created", columnList = "task_id, created_at")
})
public class AgentCheckpointEntity {
    @Id
    @Column(name = "checkpoint_id", length = 64)
    private String checkpointId;

    @Column(name = "task_id", nullable = false, length = 64)
    private String taskId;

    @Column(name = "parent_checkpoint_id", length = 64)
    private String parentCheckpointId;

    @Column(name = "step_count", nullable = false)
    private int stepCount;

    @Column(name = "seq_id", nullable = false)
    private long seqId;

    @Column(name = "status", nullable = false, length = 32)
    private String status;

    @Column(name = "state_json", nullable = false, columnDefinition = "LONGTEXT")
    private String stateJson;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    public String getCheckpointId() { return checkpointId; }
    public void setCheckpointId(String checkpointId) { this.checkpointId = checkpointId; }
    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }
    public String getParentCheckpointId() { return parentCheckpointId; }
    public void setParentCheckpointId(String parentCheckpointId) { this.parentCheckpointId = parentCheckpointId; }
    public int getStepCount() { return stepCount; }
    public void setStepCount(int stepCount) { this.stepCount = stepCount; }
    public long getSeqId() { return seqId; }
    public void setSeqId(long seqId) { this.seqId = seqId; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public String getStateJson() { return stateJson; }
    public void setStateJson(String stateJson) { this.stateJson = stateJson; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}
