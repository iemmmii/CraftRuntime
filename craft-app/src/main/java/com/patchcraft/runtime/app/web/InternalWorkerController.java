package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.common.contract.AgentEvent;
import com.patchcraft.runtime.orchestrator.entity.AgentCheckpointEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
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

    public InternalWorkerController(TaskOrchestrationService orchestrationService) {
        this.orchestrationService = orchestrationService;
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
}
