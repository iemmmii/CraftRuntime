package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.common.contract.AgentEvent;
import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.orchestrator.entity.AgentCheckpointEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.service.TaskArtifactService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.orchestrator.service.WorkerRegistryService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * Internal endpoints called by PatchCraft Python workers (HttpCheckpointStore & event push).
 */
@RestController
@RequestMapping("/internal")
public class InternalWorkerController {
    public static final String EXECUTION_EPOCH_HEADER = "X-Craft-Execution-Epoch";
    public static final String WORKER_ID_HEADER = "X-Craft-Worker-Id";

    private final TaskOrchestrationService orchestrationService;
    private final WorkerRegistryService workerRegistryService;
    private final TaskArtifactService artifactService;

    public InternalWorkerController(
            TaskOrchestrationService orchestrationService,
            WorkerRegistryService workerRegistryService,
            TaskArtifactService artifactService
    ) {
        this.orchestrationService = orchestrationService;
        this.workerRegistryService = workerRegistryService;
        this.artifactService = artifactService;
    }

    @PostMapping("/events")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public AgentEventEntity ingestEvent(
            @Valid @RequestBody AgentEvent event,
            @RequestHeader(value = EXECUTION_EPOCH_HEADER, required = false) Long executionEpoch,
            @RequestHeader(value = WORKER_ID_HEADER, required = false) String workerId
    ) {
        return orchestrationService.ingestEvent(event, executionEpoch, workerId);
    }

    @PostMapping(value = "/tasks/{taskId}/claim", produces = MediaType.APPLICATION_JSON_VALUE)
    public TaskOrchestrationService.ExecutionLease claimTaskExecution(
            @PathVariable String taskId,
            @RequestParam String workerId
    ) {
        return orchestrationService.claimTaskExecution(taskId, workerId);
    }

    @PostMapping(value = "/tasks/{taskId}/checkpoints", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    public Map<String, Object> saveCheckpoint(
            @PathVariable String taskId,
            @RequestBody String rawJson,
            @RequestHeader(value = EXECUTION_EPOCH_HEADER, required = false) Long executionEpoch,
            @RequestHeader(value = WORKER_ID_HEADER, required = false) String workerId
    ) {
        AgentCheckpointEntity saved = orchestrationService.saveCheckpointJson(taskId, rawJson, executionEpoch, workerId);
        return Map.of("checkpoint_id", saved.getCheckpointId(), "task_id", saved.getTaskId());
    }

    @PostMapping(value = "/tasks/{taskId}/artifacts", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    public TaskArtifactService.ArtifactMetadata uploadTaskArtifact(
            @PathVariable String taskId,
            @RequestBody TaskArtifactService.UploadArtifactRequest req,
            @RequestHeader(value = EXECUTION_EPOCH_HEADER, required = false) Long executionEpoch,
            @RequestHeader(value = WORKER_ID_HEADER, required = false) String workerId
    ) {
        return artifactService.saveArtifact(taskId, req, executionEpoch, workerId);
    }

    @GetMapping(value = "/tasks/{taskId}/checkpoints", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, List<String>> listCheckpoints(@PathVariable String taskId) {
        return Map.of("checkpoint_ids", orchestrationService.listCheckpointIds(taskId));
    }

    @GetMapping(value = "/tasks/{taskId}/checkpoints/latest", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> loadLatestCheckpoint(@PathVariable String taskId) {
        return orchestrationService.loadLatestCheckpoint(taskId)
                .map(c -> ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(c.getStateJson()))
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping(value = "/tasks/{taskId}/checkpoints/{checkpointId}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> loadCheckpoint(@PathVariable String taskId, @PathVariable String checkpointId) {
        return orchestrationService.loadCheckpoint(taskId, checkpointId)
                .map(c -> ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(c.getStateJson()))
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    /**
     * Lightweight cooperative-cancellation probe polled by PatchCraft workers between LLM steps.
     */
    @GetMapping(value = "/tasks/{taskId}/status", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, Object> getWorkerTaskStatus(@PathVariable String taskId) {
        AgentTaskEntity task = orchestrationService.getTask(taskId);
        return Map.of(
                "task_id", task.getTaskId(),
                "status", task.getStatus().name(),
                "cancel_requested", task.getStatus() == TaskStatus.CANCELLED,
                "terminal", task.getStatus().isTerminal(),
                "last_seq_id", task.getLastSeqId()
        );
    }

    /**
     * Worker liveness heartbeat refreshing task `updated_at` so long legitimate test builds
     * are not misclassified as silent OOM crashes by the Stuck-Task Watchdog.
     */
    @PostMapping(value = "/tasks/{taskId}/heartbeat", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, Object> recordWorkerHeartbeat(
            @PathVariable String taskId,
            @RequestHeader(value = EXECUTION_EPOCH_HEADER, required = false) Long executionEpoch,
            @RequestHeader(value = WORKER_ID_HEADER, required = false) String workerId
    ) {
        orchestrationService.recordHeartbeat(taskId, executionEpoch, workerId);
        AgentTaskEntity task = orchestrationService.getTask(taskId);
        return Map.of(
                "task_id", task.getTaskId(),
                "status", task.getStatus().name(),
                "cancel_requested", task.getStatus() == TaskStatus.CANCELLED
        );
    }

    /**
     * Worker fleet registration & capacity heartbeat called periodically by Python PatchCraftRedisWorker nodes.
     */
    @PostMapping(value = "/workers/heartbeat", produces = MediaType.APPLICATION_JSON_VALUE)
    public WorkerRegistryService.WorkerHeartbeatAck recordWorkerFleetHeartbeat(
            @RequestBody WorkerRegistryService.WorkerHeartbeatRequest req
    ) {
        return workerRegistryService.recordHeartbeat(req);
    }
}
