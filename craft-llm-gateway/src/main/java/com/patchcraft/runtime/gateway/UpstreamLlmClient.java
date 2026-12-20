package com.patchcraft.runtime.gateway;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.Map;

public interface UpstreamLlmClient {
    JsonNode chatCompletions(String baseUrl, String apiKey, Map<String, Object> requestBody);
}
