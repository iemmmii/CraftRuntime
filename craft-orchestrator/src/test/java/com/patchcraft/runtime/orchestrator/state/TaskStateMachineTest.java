package com.patchcraft.runtime.orchestrator.state;

import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.common.exception.IllegalStateTransitionException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TaskStateMachineTest {

    @Test
    void allowsStandardAndHitlLifecycleTransitions() {
        assertThat(TaskStateMachine.canTransition(TaskStatus.PENDING, TaskStatus.ALLOCATING)).isTrue();
        assertThat(TaskStateMachine.canTransition(TaskStatus.ALLOCATING, TaskStatus.RUNNING)).isTrue();
        assertThat(TaskStateMachine.canTransition(TaskStatus.RUNNING, TaskStatus.WAITING_APPROVAL)).isTrue();
        assertThat(TaskStateMachine.canTransition(TaskStatus.WAITING_APPROVAL, TaskStatus.RESUMING)).isTrue();
        assertThat(TaskStateMachine.canTransition(TaskStatus.RESUMING, TaskStatus.RUNNING)).isTrue();
        assertThat(TaskStateMachine.canTransition(TaskStatus.RUNNING, TaskStatus.COMPLETED)).isTrue();
        assertThat(TaskStateMachine.canTransition(TaskStatus.RESUMING, TaskStatus.COMPLETED)).isTrue();
    }

    @Test
    void rejectsIllegalAndPostTerminalTransitions() {
        assertThatThrownBy(() -> TaskStateMachine.assertTransition("t1", TaskStatus.PENDING, TaskStatus.COMPLETED))
                .isInstanceOf(IllegalStateTransitionException.class);
        assertThatThrownBy(() -> TaskStateMachine.assertTransition("t1", TaskStatus.COMPLETED, TaskStatus.RUNNING))
                .isInstanceOf(IllegalStateTransitionException.class);
        assertThatThrownBy(() -> TaskStateMachine.assertTransition("t1", TaskStatus.FAILED, TaskStatus.RESUMING))
                .isInstanceOf(IllegalStateTransitionException.class);
        assertThatThrownBy(() -> TaskStateMachine.assertTransition("t1", TaskStatus.CANCELLED, TaskStatus.ALLOCATING))
                .isInstanceOf(IllegalStateTransitionException.class);
    }
}
