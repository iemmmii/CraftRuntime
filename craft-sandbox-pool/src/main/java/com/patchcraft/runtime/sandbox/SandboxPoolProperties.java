package com.patchcraft.runtime.sandbox;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "craft.sandbox")
public class SandboxPoolProperties {
    private boolean enabled = true;
    private boolean useDockerCli = false;
    private String image = "python:3.12-slim";
    private int warmSize = 2;
    private int maxTotal = 8;
    private String cpuLimit = "1.0";
    private int memoryLimitMb = 1024;
    private int pidsLimit = 256;
    private boolean networkDisabled = true;
    private long leaseTimeoutSeconds = 600;
    private long borrowTimeoutMs = 5000;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isUseDockerCli() {
        return useDockerCli;
    }

    public void setUseDockerCli(boolean useDockerCli) {
        this.useDockerCli = useDockerCli;
    }

    public String getImage() {
        return image;
    }

    public void setImage(String image) {
        this.image = image;
    }

    public int getWarmSize() {
        return warmSize;
    }

    public void setWarmSize(int warmSize) {
        this.warmSize = warmSize;
    }

    public int getMaxTotal() {
        return maxTotal;
    }

    public void setMaxTotal(int maxTotal) {
        this.maxTotal = maxTotal;
    }

    public String getCpuLimit() {
        return cpuLimit;
    }

    public void setCpuLimit(String cpuLimit) {
        this.cpuLimit = cpuLimit;
    }

    public int getMemoryLimitMb() {
        return memoryLimitMb;
    }

    public void setMemoryLimitMb(int memoryLimitMb) {
        this.memoryLimitMb = memoryLimitMb;
    }

    public int getPidsLimit() {
        return pidsLimit;
    }

    public void setPidsLimit(int pidsLimit) {
        this.pidsLimit = pidsLimit;
    }

    public boolean isNetworkDisabled() {
        return networkDisabled;
    }

    public void setNetworkDisabled(boolean networkDisabled) {
        this.networkDisabled = networkDisabled;
    }

    public long getLeaseTimeoutSeconds() {
        return leaseTimeoutSeconds;
    }

    public void setLeaseTimeoutSeconds(long leaseTimeoutSeconds) {
        this.leaseTimeoutSeconds = leaseTimeoutSeconds;
    }

    public long getBorrowTimeoutMs() {
        return borrowTimeoutMs;
    }

    public void setBorrowTimeoutMs(long borrowTimeoutMs) {
        this.borrowTimeoutMs = borrowTimeoutMs;
    }
}
