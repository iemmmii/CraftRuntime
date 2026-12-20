package com.patchcraft.runtime.orchestrator.outbox;

/**
 * Port for delivering outbound webhook payloads from the Transactional Outbox.
 */
@FunctionalInterface
public interface WebhookDeliveryClient {
    void postJson(String targetUrl, String payloadJson, String idempotencyKey);
}
