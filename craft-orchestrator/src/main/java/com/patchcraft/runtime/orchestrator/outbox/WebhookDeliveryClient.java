package com.patchcraft.runtime.orchestrator.outbox;

import java.util.Map;

/**
 * Port for delivering outbound webhook payloads from the Transactional Outbox.
 */
@FunctionalInterface
public interface WebhookDeliveryClient {
    void postJson(String targetUrl, String payloadJson, String idempotencyKey);

    default void postJson(String targetUrl, String payloadJson, String idempotencyKey, Map<String, String> extraHeaders) {
        postJson(targetUrl, payloadJson, idempotencyKey);
    }
}
