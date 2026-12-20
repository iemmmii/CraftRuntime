package com.patchcraft.runtime.gateway;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "craft.llm-gateway")
public class LlmGatewayProperties {
    private String upstreamBaseUrl = "https://api.deepseek.com";
    private String fallbackBaseUrl = "";
    private String apiKey = "";
    private String primaryModel = "deepseek-chat";
    private String fastModel = "deepseek-chat";
    private int tenantRequestsPerMinute = 60;
    private long defaultTaskTokenBudget = 120_000L;
    private double uncachedPromptCostPerMillion = 0.27;
    private double cachedPromptCostPerMillion = 0.07;
    private double completionCostPerMillion = 1.10;

    public String getUpstreamBaseUrl() { return upstreamBaseUrl; }
    public void setUpstreamBaseUrl(String upstreamBaseUrl) { this.upstreamBaseUrl = upstreamBaseUrl; }
    public String getFallbackBaseUrl() { return fallbackBaseUrl; }
    public void setFallbackBaseUrl(String fallbackBaseUrl) { this.fallbackBaseUrl = fallbackBaseUrl; }
    public String getApiKey() { return apiKey; }
    public void setApiKey(String apiKey) { this.apiKey = apiKey; }
    public String getPrimaryModel() { return primaryModel; }
    public void setPrimaryModel(String primaryModel) { this.primaryModel = primaryModel; }
    public String getFastModel() { return fastModel; }
    public void setFastModel(String fastModel) { this.fastModel = fastModel; }
    public int getTenantRequestsPerMinute() { return tenantRequestsPerMinute; }
    public void setTenantRequestsPerMinute(int tenantRequestsPerMinute) { this.tenantRequestsPerMinute = tenantRequestsPerMinute; }
    public long getDefaultTaskTokenBudget() { return defaultTaskTokenBudget; }
    public void setDefaultTaskTokenBudget(long defaultTaskTokenBudget) { this.defaultTaskTokenBudget = defaultTaskTokenBudget; }
    public double getUncachedPromptCostPerMillion() { return uncachedPromptCostPerMillion; }
    public void setUncachedPromptCostPerMillion(double uncachedPromptCostPerMillion) { this.uncachedPromptCostPerMillion = uncachedPromptCostPerMillion; }
    public double getCachedPromptCostPerMillion() { return cachedPromptCostPerMillion; }
    public void setCachedPromptCostPerMillion(double cachedPromptCostPerMillion) { this.cachedPromptCostPerMillion = cachedPromptCostPerMillion; }
    public double getCompletionCostPerMillion() { return completionCostPerMillion; }
    public void setCompletionCostPerMillion(double completionCostPerMillion) { this.completionCostPerMillion = completionCostPerMillion; }
}
