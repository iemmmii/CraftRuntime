package com.patchcraft.runtime.app.config;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Coordinates zero-downtime Kubernetes rolling upgrades:
 * when draining=true, Actuator readiness returns OUT_OF_SERVICE (HTTP 503) and new task
 * submissions are rejected with 503 while in-flight tasks, events, and HITL approvals finish cleanly.
 */
@Component
public class DrainStateManager {
    private final AtomicBoolean draining = new AtomicBoolean(false);

    public boolean isDraining() {
        return draining.get();
    }

    public boolean setDraining(boolean target) {
        return draining.getAndSet(target);
    }

    public static class NodeDrainingException extends RuntimeException {
        public NodeDrainingException(String message) {
            super(message);
        }
    }
}
