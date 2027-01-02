package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.common.contract.AgentEvent;
import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.orchestrator.entity.AgentCheckpointEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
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
    private final TaskOrchestrationService orchestrationService;
    private final WorkerRegistryService workerRegistryService;

    public InternalWorkerController(
            TaskOrchestrationService orchestrationService,
            WorkerRegistryService workerRegistryService
    ) {
        this.orchestrationService = orchestrationService;
        this.workerRegistryService = workerRegistryService;
    }

    @PostMapping("/events")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public AgentEventEntity ingestEvent(@Valid @RequestBody AgentEvent event) {
        return orchestrationService.ingestEvent(event);
    }

    @PostMapping(value = "/tasks/{taskId}/checkpoints", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    public Map<String, Object> saveCheckpoint(@PathVariable String taskId, @RequestBody String rawJson) {
        AgentCheckpointEntity saved = orchestrationService.saveCheckpointJson(taskId, rawJson);
        return Map.of("checkpoint_id", saved.getCheckpointId(), "task_id", saved.getTaskId());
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
    public Map<String, Object> recordWorkerHeartbeat(@PathVariable String taskId) {
        orchestrationService.recordHeartbeat(taskId);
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
