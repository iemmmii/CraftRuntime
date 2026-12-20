package com.patchcraft.runtime.sandbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Production Docker CLI adapter applying strict container isolation:
 * CPU/Memory/PID limits, dropped Linux capabilities, no-new-privileges, optional network=none,
 * and managed-by=craft-runtime label for zombie container reaping.
 */
public class ProcessDockerClientAdapter implements DockerClientAdapter {
    private static final Logger log = LoggerFactory.getLogger(ProcessDockerClientAdapter.class);
    public static final String MANAGED_LABEL = "managed-by=craft-runtime";

    @Override
    public String createWarmContainer(SandboxPoolProperties props) {
        String name = "craft-sbx-" + UUID.randomUUID().toString().substring(0, 8);
        List<String> cmd = new ArrayList<>();
        cmd.add("docker");
        cmd.add("run");
        cmd.add("-d");
        cmd.add("--name");
        cmd.add(name);
        cmd.add("--label");
        cmd.add(MANAGED_LABEL);
        cmd.add("--cpus");
        cmd.add(props.getCpuLimit());
        cmd.add("--memory");
        cmd.add(props.getMemoryLimitMb() + "m");
        cmd.add("--pids-limit");
        cmd.add(String.valueOf(props.getPidsLimit()));
        cmd.add("--cap-drop");
        cmd.add("ALL");
        cmd.add("--security-opt");
        cmd.add("no-new-privileges");
        if (props.isNetworkDisabled()) {
            cmd.add("--network");
            cmd.add("none");
        }
        cmd.add("-w");
        cmd.add("/workspace");
        cmd.add(props.getImage());
        cmd.add("sleep");
        cmd.add("infinity");

        CommandResult res = run(cmd, 60);
        if (res.exitCode != 0 || res.output.isBlank()) {
            throw new IllegalStateException("Failed to create Docker warm container: " + res.output);
        }
        String containerId = res.output.trim();
        log.info("Created isolated warm container {} ({})", name, containerId);
        return containerId;
    }

    @Override
    public boolean isHealthy(String containerId) {
        CommandResult res = run(List.of("docker", "inspect", "-f", "{{.State.Running}}", containerId), 10);
        return res.exitCode == 0 && "true".equalsIgnoreCase(res.output.trim());
    }

    @Override
    public boolean resetWorkspace(String containerId) {
        CommandResult res = run(
                List.of("docker", "exec", containerId, "bash", "-lc",
                        "rm -rf /workspace/* /workspace/.[!.]* /tmp/patchcraft_outputs 2>/dev/null || true"),
                15
        );
        return res.exitCode == 0;
    }

    @Override
    public void destroyContainer(String containerId) {
        CommandResult res = run(List.of("docker", "rm", "-f", containerId), 20);
        if (res.exitCode != 0) {
            log.warn("docker rm -f {} exited {}: {}", containerId, res.exitCode, res.output);
        }
    }

    @Override
    public Set<String> listManagedContainers() {
        CommandResult res = run(
                List.of("docker", "ps", "-aq", "--filter", "label=" + MANAGED_LABEL),
                15
        );
        Set<String> ids = new HashSet<>();
        if (res.exitCode == 0) {
            for (String line : res.output.split("\\R")) {
                String trimmed = line.trim();
                if (!trimmed.isEmpty()) {
                    ids.add(trimmed);
                }
            }
        }
        return ids;
    }

    private record CommandResult(int exitCode, String output) {}

    private CommandResult run(List<String> cmd, int timeoutSec) {
        try {
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.redirectErrorStream(true);
            Process p = pb.start();
            StringBuilder sb = new StringBuilder();
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    sb.append(line).append('\n');
                }
            }
            boolean finished = p.waitFor(timeoutSec, TimeUnit.SECONDS);
            if (!finished) {
                p.destroyForcibly();
                return new CommandResult(-1, "Command timed out: " + cmd);
            }
            return new CommandResult(p.exitValue(), sb.toString());
        } catch (Exception e) {
            return new CommandResult(-1, e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
        }
    }
}
