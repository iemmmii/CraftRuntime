package com.patchcraft.runtime.orchestrator.dispatch;

import com.patchcraft.runtime.common.contract.TaskCommand;

public interface CommandDispatcher {
    void dispatch(TaskCommand command);
}
