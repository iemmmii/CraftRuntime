package com.patchcraft.runtime.orchestrator.dispatch;

import com.patchcraft.runtime.common.contract.TaskCommand;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Thread-safe in-memory dispatcher used for local standalone runs and integration tests.
 * Supports deterministic transient dispatch-failure injection for command recovery tests (F35-F36).
 */
public class InMemoryCommandDispatcher implements CommandDispatcher {
    private final CopyOnWriteArrayList<TaskCommand> dispatched = new CopyOnWriteArrayList<>();
    private final AtomicInteger failNextCount = new AtomicInteger(0);

    @Override
    public void dispatch(TaskCommand command) {
        if (failNextCount.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0) {
            throw new IllegalStateException("Simulated transient command dispatch failure (Redis unreachable)");
        }
        dispatched.add(command);
    }

    public void failNextDispatches(int count) {
        failNextCount.set(Math.max(0, count));
    }

    public List<TaskCommand> getDispatched() {
        return List.copyOf(dispatched);
    }

    public void clear() {
        failNextCount.set(0);
        dispatched.clear();
    }
}
