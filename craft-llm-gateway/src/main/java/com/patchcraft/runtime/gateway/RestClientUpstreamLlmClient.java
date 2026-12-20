package com.patchcraft.runtime.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

import java.util.Map;

public class RestClientUpstreamLlmClient implements UpstreamLlmClient {
    private final RestClient restClient;

    public RestClientUpstreamLlmClient() {
        this.restClient = RestClient.builder().build();
    }

    @Override
    public JsonNode chatCompletions(String baseUrl, String apiKey, Map<String, Object> requestBody) {
        String normalizedBase = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        String endpoint = normalizedBase.endsWith("/v1")
                ? normalizedBase + "/chat/completions"
                : normalizedBase + "/v1/chat/completions";

        RestClient.RequestBodySpec spec = restClient.post()
                .uri(endpoint)
                .contentType(MediaType.APPLICATION_JSON);

        if (apiKey != null && !apiKey.isBlank()) {
            spec = spec.header(HttpHeaders.AUTHORIZATION, "Bearer " + apiKey);
        }

        return spec.body(requestBody).retrieve().body(JsonNode.class);
    }
}
