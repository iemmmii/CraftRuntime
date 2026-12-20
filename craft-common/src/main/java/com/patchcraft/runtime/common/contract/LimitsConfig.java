package com.patchcraft.runtime.common.contract;

import com.fasterxml.jackson.annotation.JsonProperty;

public record LimitsConfig(
        @JsonProperty("max_steps") int maxSteps,
        @JsonProperty("max_total_tokens") int maxTotalTokens,
        @JsonProperty("max_cost_usd") double maxCostUsd,
        @JsonProperty("command_timeout_sec") int commandTimeoutSec
) {
    public static LimitsConfig defaults() {
        return new LimitsConfig(40, 120_000, 3.0, 60);
    }
}
