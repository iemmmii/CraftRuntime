package com.patchcraft.runtime.app.web;

import com.patchcraft.runtime.common.contract.PolicyConfig;
import com.patchcraft.runtime.gateway.TaskBudgetTracker;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;

@RestController
@RequestMapping("/api/tasks")
public class TaskController {
    private final TaskOrchestrationService orchestrationService;
    private final TaskBudgetTracker budgetTracker;

    public TaskController(TaskOrchestrationService orchestrationService, TaskBudgetTracker budgetTracker) {
        this.orchestrationService = orchestrationService;
        this.budgetTracker = budgetTracker;
    }

    public record SubmitTaskRequest(
            @NotBlank String tenantId,
            String repoUrl,
            @NotBlank String problemStatement,
            Long tokenBudget,
            String primaryModel,
            PolicyConfig policy
    ) {}

    public record ForkTaskRequest(
            @NotBlank String checkpointId,
            String overrideInstruction
    ) {}

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public AgentTaskEntity submitTask(@Valid @RequestBody SubmitTaskRequest req) {
        AgentTaskEntity task = orchestrationService.submitTask(
                req.tenantId(),
                req.repoUrl(),
                req.problemStatement(),
                req.tokenBudget(),
                "http://localhost:8080/v1",
                req.primaryModel(),
                req.policy()
        );
        budgetTracker.setBudget(task.getTaskId(), task.getTokenBudget());
        return task;
    }

    @GetMapping
    public List<AgentTaskEntity> listTasks(@RequestParam(required = false) String tenantId) {
        return orchestrationService.listTasks(tenantId);
    }

    @GetMapping("/{taskId}")
    public AgentTaskEntity getTask(@PathVariable String taskId) {
        return orchestrationService.getTask(taskId);
    }

    @GetMapping("/{taskId}/events/history")
    public List<AgentEventEntity> listEventHistory(
            @PathVariable String taskId,
            @RequestParam(defaultValue = "0") long afterSeqId
    ) {
        return orchestrationService.getEventsAfter(taskId, afterSeqId);
    }

    @GetMapping(value = "/{taskId}/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamEvents(
            @PathVariable String taskId,
            @RequestHeader(value = "Last-Event-ID", required = false) String lastEventIdHeader,
            @RequestParam(value = "afterSeqId", defaultValue = "0") long afterSeqIdParam
    ) {
        long afterSeqId = afterSeqIdParam;
        if (lastEventIdHeader != null && !lastEventIdHeader.isBlank()) {
            try {
                afterSeqId = Long.parseLong(lastEventIdHeader.trim());
            } catch (NumberFormatException ignored) {
                // fallback to query param
            }
        }
        return orchestrationService.streamTaskEvents(taskId, afterSeqId);
    }

    @PostMapping("/{taskId}/fork")
    @ResponseStatus(HttpStatus.CREATED)
    public AgentTaskEntity forkFromCheckpoint(@PathVariable String taskId, @Valid @RequestBody ForkTaskRequest req) {
        AgentTaskEntity forked = orchestrationService.forkFromCheckpoint(
                taskId, req.checkpointId(), req.overrideInstruction());
        budgetTracker.setBudget(forked.getTaskId(), forked.getTokenBudget());
        return forked;
    }

    @PostMapping("/{taskId}/cancel")
    public AgentTaskEntity cancelTask(@PathVariable String taskId) {
        return orchestrationService.cancelTask(taskId);
    }
}
