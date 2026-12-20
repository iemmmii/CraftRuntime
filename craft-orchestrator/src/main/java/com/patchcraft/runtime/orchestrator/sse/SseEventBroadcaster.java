package com.patchcraft.runtime.orchestrator.sse;

import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Manages live SSE subscribers per task with exact Last-Event-ID incremental replay
 * and automatic dead-emitter cleanup.
 */
@Component
public class SseEventBroadcaster {
    private static final Logger log = LoggerFactory.getLogger(SseEventBroadcaster.class);
    private static final long SSE_TIMEOUT_MS = 30 * 60 * 1000L;

    private final Map<String, CopyOnWriteArrayList<SseEmitter>> subscribers = new ConcurrentHashMap<>();

    public SseEmitter subscribe(String taskId, List<AgentEventEntity> backlogEvents) {
        SseEmitter emitter = new SseEmitter(SSE_TIMEOUT_MS);
        CopyOnWriteArrayList<SseEmitter> list = subscribers.computeIfAbsent(taskId, k -> new CopyOnWriteArrayList<>());
        list.add(emitter);

        Runnable cleanup = () -> removeEmitter(taskId, emitter);
        emitter.onCompletion(cleanup);
        emitter.onTimeout(cleanup);
        emitter.onError(ex -> cleanup.run());

        // Replay persisted events after Last-Event-ID in strict seq_id order
        for (AgentEventEntity event : backlogEvents) {
            if (!sendSingle(emitter, event)) {
                removeEmitter(taskId, emitter);
                break;
            }
        }
        return emitter;
    }

    public void broadcast(AgentEventEntity event) {
        CopyOnWriteArrayList<SseEmitter> list = subscribers.get(event.getTaskId());
        if (list == null || list.isEmpty()) {
            return;
        }
        for (SseEmitter emitter : list) {
            if (!sendSingle(emitter, event)) {
                removeEmitter(event.getTaskId(), emitter);
            }
        }
    }

    public int activeSubscribers(String taskId) {
        CopyOnWriteArrayList<SseEmitter> list = subscribers.get(taskId);
        return list == null ? 0 : list.size();
    }

    private boolean sendSingle(SseEmitter emitter, AgentEventEntity event) {
        try {
            emitter.send(SseEmitter.event()
                    .id(String.valueOf(event.getSeqId()))
                    .name(event.getEventType().name())
                    .data(event.getPayloadJson(), MediaType.APPLICATION_JSON));
            return true;
        } catch (IOException | IllegalStateException e) {
            log.debug("Removing disconnected SSE emitter for task {}: {}", event.getTaskId(), e.getMessage());
            return false;
        }
    }

    private void removeEmitter(String taskId, SseEmitter emitter) {
        CopyOnWriteArrayList<SseEmitter> list = subscribers.get(taskId);
        if (list != null) {
            list.remove(emitter);
            if (list.isEmpty()) {
                subscribers.remove(taskId, list);
            }
        }
    }
}
