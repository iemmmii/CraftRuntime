package com.patchcraft.runtime.orchestrator.outbox;

import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

/**
 * Default HTTP implementation posting JSON callbacks with `X-Craft-Idempotency-Key`.
 */
public class RestClientWebhookDeliveryClient implements WebhookDeliveryClient {
    private final RestClient restClient;

    public RestClientWebhookDeliveryClient() {
        this.restClient = RestClient.create();
    }

    @Override
    public void postJson(String targetUrl, String payloadJson, String idempotencyKey) {
        restClient.post()
                .uri(targetUrl)
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-Craft-Idempotency-Key", idempotencyKey)
                .body(payloadJson)
                .retrieve()
                .toBodilessEntity();
    }
}
