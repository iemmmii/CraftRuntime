package com.patchcraft.runtime.orchestrator.domain;

import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.common.exception.StaleExecutionEpochException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExecutionOwnershipPolicyTest {

    @Test
    void exactMatchingEpochAndWorkerIdIsAllowed() {
        assertThatCode(() -> ExecutionOwnershipPolicy.enforce(
                "task-1", TaskStatus.RUNNING, 3L, "worker-B", 3L, "worker-B", true
        )).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @CsvSource({
            "2, worker-B, stale older epoch",
            "4, worker-B, forged future epoch",
            "3, worker-A, wrong worker identity on current epoch",
            "3, '', blank worker identity on claimed task"
    })
    void invalidEpochOrWorkerIdentityIsRejectedOnClaimedTask(long suppliedEpoch, String suppliedWorker, String desc) {
        assertThatThrownBy(() -> ExecutionOwnershipPolicy.enforce(
                "task-1", TaskStatus.RUNNING, 3L, "worker-B", suppliedEpoch, suppliedWorker, false
        )).as(desc).isInstanceOf(StaleExecutionEpochException.class);
    }

    @Test
    void missingEpochOrNullWorkerIdIsRejectedOnClaimedTask() {
        assertThatThrownBy(() -> ExecutionOwnershipPolicy.enforce(
                "task-1", TaskStatus.RUNNING, 3L, "worker-B", null, "worker-B", false
        )).isInstanceOf(StaleExecutionEpochException.class);

        assertThatThrownBy(() -> ExecutionOwnershipPolicy.enforce(
                "task-1", TaskStatus.RUNNING, 3L, "worker-B", 3L, null, false
        )).isInstanceOf(StaleExecutionEpochException.class);
    }

    @Test
    void terminalTaskMutationRejectedWhenStrictTerminalGuardEnabled() {
        assertThatThrownBy(() -> ExecutionOwnershipPolicy.enforce(
                "task-1", TaskStatus.COMPLETED, 3L, "worker-B", 3L, "worker-B", true
        )).isInstanceOf(StaleExecutionEpochException.class);
    }

    @Test
    void unclaimedLegacyTaskAllowsOmittedHeadersButRejectsStaleSuppliedEpoch() {
        assertThatCode(() -> ExecutionOwnershipPolicy.enforce(
                "task-legacy", TaskStatus.RUNNING, 1L, null, null, null, false
        )).doesNotThrowAnyException();

        assertThatThrownBy(() -> ExecutionOwnershipPolicy.enforce(
                "task-legacy", TaskStatus.RUNNING, 2L, null, 1L, null, false
        )).isInstanceOf(StaleExecutionEpochException.class);
    }
}
