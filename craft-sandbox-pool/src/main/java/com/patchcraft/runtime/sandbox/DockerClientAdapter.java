package com.patchcraft.runtime.sandbox;

import java.util.Set;

/**
 * Abstraction over Docker container lifecycle operations so WarmSandboxPool can run
 * against real Docker Engine in production and fast deterministic adapters in tests.
 */
public interface DockerClientAdapter {
    String createWarmContainer(SandboxPoolProperties props);

    boolean isHealthy(String containerId);

    boolean resetWorkspace(String containerId);

    void destroyContainer(String containerId);

    Set<String> listManagedContainers();
}
