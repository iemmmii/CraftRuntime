package com.patchcraft.runtime.orchestrator.entity;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(
        name = "worker_node",
        indexes = @Index(name = "idx_worker_heartbeat", columnList = "last_heartbeat_at")
)
public class WorkerNodeEntity {
    @Id
    @Column(name = "worker_id", length = 64, nullable = false)
    private String workerId;

    @Column(name = "hostname", length = 128, nullable = false)
    private String hostname;

    @Column(name = "version", length = 64)
    private String version;

    @Column(name = "supported_models", length = 512)
    private String supportedModels;

    @Column(name = "capabilities", length = 512)
    private String capabilities;

    @Column(name = "max_concurrency", nullable = false)
    private int maxConcurrency = 4;

    @Column(name = "active_tasks", nullable = false)
    private int activeTasks = 0;

    @Column(name = "draining", nullable = false)
    private boolean draining = false;

    @Column(name = "last_heartbeat_at", nullable = false)
    private Instant lastHeartbeatAt;

    @Column(name = "registered_at", nullable = false)
    private Instant registeredAt;

    public String getWorkerId() { return workerId; }
    public void setWorkerId(String workerId) { this.workerId = workerId; }
    public String getHostname() { return hostname; }
    public void setHostname(String hostname) { this.hostname = hostname; }
    public String getVersion() { return version; }
    public void setVersion(String version) { this.version = version; }
    public String getSupportedModels() { return supportedModels; }
    public void setSupportedModels(String supportedModels) { this.supportedModels = supportedModels; }
    public String getCapabilities() { return capabilities; }
    public void setCapabilities(String capabilities) { this.capabilities = capabilities; }
    public int getMaxConcurrency() { return maxConcurrency; }
    public void setMaxConcurrency(int maxConcurrency) { this.maxConcurrency = maxConcurrency; }
    public int getActiveTasks() { return activeTasks; }
    public void setActiveTasks(int activeTasks) { this.activeTasks = activeTasks; }
    public boolean isDraining() { return draining; }
    public void setDraining(boolean draining) { this.draining = draining; }
    public Instant getLastHeartbeatAt() { return lastHeartbeatAt; }
    public void setLastHeartbeatAt(Instant lastHeartbeatAt) { this.lastHeartbeatAt = lastHeartbeatAt; }
    public Instant getRegisteredAt() { return registeredAt; }
    public void setRegisteredAt(Instant registeredAt) { this.registeredAt = registeredAt; }
}
