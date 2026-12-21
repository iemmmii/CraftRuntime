package com.patchcraft.runtime.orchestrator.outbox;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;

/**
 * Hardened HTTP delivery client posting JSON callbacks with `X-Craft-Idempotency-Key`:
 * - Bounded connect (5s) and read (10s) timeouts prevent hung webhook servers from stalling the scheduler.
 * - Redirect following is strictly DISABLED (`Redirect.NEVER`) and 3xx responses are rejected to close
 *   HTTP 302 redirect SSRF bypasses against internal/metadata endpoints.
 */
public class RestClientWebhookDeliveryClient implements WebhookDeliveryClient {
    private final RestClient restClient;

    public RestClientWebhookDeliveryClient() {
        this(Duration.ofSeconds(5), Duration.ofSeconds(10));
    }

    public RestClientWebhookDeliveryClient(Duration connectTimeout, Duration readTimeout) {
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(connectTimeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(httpClient);
        factory.setReadTimeout(readTimeout);
        this.restClient = RestClient.builder()
                .requestFactory(factory)
                .build();
    }

    @Override
    public void postJson(String targetUrl, String payloadJson, String idempotencyKey) {
        postJson(targetUrl, payloadJson, idempotencyKey, Map.of());
    }

    @Override
    public void postJson(String targetUrl, String payloadJson, String idempotencyKey, Map<String, String> extraHeaders) {
        RestClient.RequestBodySpec spec = restClient.post()
                .uri(targetUrl)
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-Craft-Idempotency-Key", idempotencyKey);
        if (extraHeaders != null) {
            for (Map.Entry<String, String> entry : extraHeaders.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    spec = spec.header(entry.getKey(), entry.getValue());
                }
            }
        }
        ResponseEntity<Void> response = spec
                .body(payloadJson)
                .retrieve()
                .toBodilessEntity();
        if (!response.getStatusCode().is2xxSuccessful()) {
            throw new IllegalStateException(
                    "Webhook delivery rejected non-2xx response (redirects are disabled): HTTP "
                            + response.getStatusCode().value()
            );
        }
    }
}
