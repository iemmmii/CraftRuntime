package com.patchcraft.runtime.common.contract;

import com.fasterxml.jackson.annotation.JsonProperty;

public record LlmConfig(
        @JsonProperty("base_url") String baseUrl,
        @JsonProperty("api_key") String apiKey,
        @JsonProperty("primary_model") String primaryModel,
        @JsonProperty("fast_model") String fastModel
) {
}
