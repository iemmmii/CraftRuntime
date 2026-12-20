package com.patchcraft.runtime.orchestrator.service;

import java.time.Instant;

/**
 * Lightweight Checkpoint DAG node returned by GET /api/tasks/{taskId}/checkpoints
 * without shipping multi-MB serialized message histories over list APIs.
 */
public record CheckpointSummary(
        String checkpointId,
        String parentCheckpointId,
        int stepCount,
        long seqId,
        String status,
        Instant createdAt
) {}
