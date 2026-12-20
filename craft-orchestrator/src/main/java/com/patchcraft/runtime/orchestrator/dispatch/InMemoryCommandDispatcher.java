package com.patchcraft.runtime.orchestrator.dispatch;

import com.patchcraft.runtime.common.contract.TaskCommand;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Thread-safe in-memory dispatcher used for local standalone runs and integration tests.
 */
public class InMemoryCommandDispatcher implements CommandDispatcher {
    private final CopyOnWriteArrayList<TaskCommand> dispatched = new CopyOnWriteArrayList<>();

    @Override
    public void dispatch(TaskCommand command) {
        dispatched.add(command);
    }

    public List<TaskCommand> getDispatched() {
        return List.copyOf(dispatched);
    }

    public void clear() {
        dispatched.clear();
    }
}
