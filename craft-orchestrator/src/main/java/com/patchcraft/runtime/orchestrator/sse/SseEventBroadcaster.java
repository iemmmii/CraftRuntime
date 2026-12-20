package com.patchcraft.runtime.orchestrator.sse;

import com.patchcraft.runtime.common.exception.RateLimitExceededException;
import com.patchcraft.runtime.orchestrator.entity.AgentEventEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Race-free SSE broadcaster: registers the subscriber BEFORE querying persisted backlog,
 * enforces per-subscriber monotonic seq_id delivery so reconnects with Last-Event-ID
 * experience zero missed events and zero duplicates, and caps concurrent subscribers
 * to protect JVM memory against connection-flood DoS.
 */
@Component
public class SseEventBroadcaster {
    private static final Logger log = LoggerFactory.getLogger(SseEventBroadcaster.class);
    private static final long SSE_TIMEOUT_MS = 30 * 60 * 1000L;

    private final Map<String, CopyOnWriteArrayList<Subscriber>> subscribers = new ConcurrentHashMap<>();
    private final AtomicInteger totalSubscribers = new AtomicInteger(0);
    private final int maxSubscribersPerTask;
    private final int maxTotalSubscribers;

    public SseEventBroadcaster() {
        this(64, 1024);
    }

    @Autowired
    public SseEventBroadcaster(
            @Value("${craft.sse.max-subscribers-per-task:64}") int maxSubscribersPerTask,
            @Value("${craft.sse.max-total-subscribers:1024}") int maxTotalSubscribers
    ) {
        this.maxSubscribersPerTask = Math.max(1, maxSubscribersPerTask);
        this.maxTotalSubscribers = Math.max(1, maxTotalSubscribers);
    }

    public SseEmitter subscribe(String taskId, long afterSeqId, Supplier<List<AgentEventEntity>> backlogLoader) {
        CopyOnWriteArrayList<Subscriber> existing = subscribers.get(taskId);
        if (existing != null && existing.size() >= maxSubscribersPerTask) {
            throw new RateLimitExceededException(
                    "Max SSE subscribers (" + maxSubscribersPerTask + ") reached for task " + taskId, 5);
        }
        if (totalSubscribers.incrementAndGet() > maxTotalSubscribers) {
            totalSubscribers.decrementAndGet();
            throw new RateLimitExceededException(
                    "Global SSE subscriber limit (" + maxTotalSubscribers + ") reached", 5);
        }

        SseEmitter emitter = createEmitter(SSE_TIMEOUT_MS);
        Subscriber sub = new Subscriber(emitter, afterSeqId);
        CopyOnWriteArrayList<Subscriber> list = subscribers.computeIfAbsent(taskId, k -> new CopyOnWriteArrayList<>());

        Runnable cleanup = () -> removeSubscriber(taskId, sub);
        emitter.onCompletion(cleanup);
        emitter.onTimeout(cleanup);
        emitter.onError(ex -> cleanup.run());

        // Hold per-subscriber lock while registering + replaying backlog so any concurrent broadcast()
        // queues strictly after backlog and deduplicates via lastSentSeqId.
        synchronized (sub) {
            list.add(sub);
            try {
                List<AgentEventEntity> backlog = backlogLoader.get();
                for (AgentEventEntity event : backlog) {
                    if (!sub.sendIfNewer(event)) {
                        removeSubscriber(taskId, sub);
                        break;
                    }
                }
            } catch (RuntimeException ex) {
                removeSubscriber(taskId, sub);
                throw ex;
            }
        }
        return emitter;
    }

    public SseEmitter subscribe(String taskId, List<AgentEventEntity> backlogEvents) {
        return subscribe(taskId, 0L, () -> backlogEvents);
    }

    public void broadcast(AgentEventEntity event) {
        CopyOnWriteArrayList<Subscriber> list = subscribers.get(event.getTaskId());
        if (list == null || list.isEmpty()) {
            return;
        }
        for (Subscriber sub : list) {
            synchronized (sub) {
                if (!sub.sendIfNewer(event)) {
                    removeSubscriber(event.getTaskId(), sub);
                }
            }
        }
    }

    public int activeSubscribers(String taskId) {
        CopyOnWriteArrayList<Subscriber> list = subscribers.get(taskId);
        return list == null ? 0 : list.size();
    }

    public int totalActiveSubscribers() {
        return totalSubscribers.get();
    }

    protected SseEmitter createEmitter(long timeoutMs) {
        return new SseEmitter(timeoutMs);
    }

    private void removeSubscriber(String taskId, Subscriber sub) {
        CopyOnWriteArrayList<Subscriber> list = subscribers.get(taskId);
        if (list != null && list.remove(sub)) {
            totalSubscribers.decrementAndGet();
            if (list.isEmpty()) {
                subscribers.remove(taskId, list);
            }
        }
    }

    private static final class Subscriber {
        private final SseEmitter emitter;
        private long lastSentSeqId;

        Subscriber(SseEmitter emitter, long initialAfterSeqId) {
            this.emitter = emitter;
            this.lastSentSeqId = initialAfterSeqId;
        }

        boolean sendIfNewer(AgentEventEntity event) {
            if (event.getSeqId() <= lastSentSeqId) {
                return true; // already delivered; skip duplicate cleanly
            }
            try {
                emitter.send(SseEmitter.event()
                        .id(String.valueOf(event.getSeqId()))
                        .name(event.getEventType().name())
                        .data(event.getPayloadJson(), MediaType.APPLICATION_JSON));
                lastSentSeqId = event.getSeqId();
                return true;
            } catch (IOException | IllegalStateException e) {
                log.debug("Removing disconnected SSE emitter for task {}: {}", event.getTaskId(), e.getMessage());
                try {
                    emitter.completeWithError(e);
                } catch (RuntimeException ignored) {
                    // Already completed or detached by container
                }
                return false;
            }
        }
    }
}
