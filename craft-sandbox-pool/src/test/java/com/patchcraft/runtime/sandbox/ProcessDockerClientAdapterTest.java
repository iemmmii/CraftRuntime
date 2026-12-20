package com.patchcraft.runtime.sandbox;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProcessDockerClientAdapterTest {

    @Test
    void rejectsFlagInjectionAndMalformedContainerIds() {
        assertThatThrownBy(() -> ProcessDockerClientAdapter.assertValidContainerId("--privileged"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ProcessDockerClientAdapter.assertValidContainerId("abc; rm -rf /"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ProcessDockerClientAdapter.assertValidContainerId(""))
                .isInstanceOf(IllegalArgumentException.class);
        // Valid Docker hex / named container IDs succeed
        ProcessDockerClientAdapter.assertValidContainerId("craft-sbx-a1b2c3d4");
        ProcessDockerClientAdapter.assertValidContainerId("9f86d081884c7d659a2feaa0c55ad015");
    }

    @Test
    void hungSubprocessHonorsTimeoutInsteadOfDeadlockingStdoutReader() {
        ProcessDockerClientAdapter adapter = new ProcessDockerClientAdapter();
        boolean isWindows = System.getProperty("os.name", "").toLowerCase().contains("win");
        // Spawn a child process that sleeps 10 seconds without closing stdout
        List<String> hangCmd = isWindows
                ? List.of("cmd", "/c", "ping -n 11 127.0.0.1 >nul")
                : List.of("sh", "-c", "sleep 10");

        long startMs = System.currentTimeMillis();
        ProcessDockerClientAdapter.CommandResult res = adapter.runCommand(hangCmd, 1);
        long elapsedMs = System.currentTimeMillis() - startMs;

        assertThat(res.exitCode()).isEqualTo(-1);
        assertThat(res.output()).contains("timed out");
        assertThat(elapsedMs).isLessThan(5_000L);
    }
}
