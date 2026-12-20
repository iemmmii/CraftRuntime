package com.patchcraft.runtime.orchestrator.entity;

public enum WebhookOutboxStatus {
    PENDING,
    PROCESSING,
    RETRYING,
    DELIVERED,
    DEAD_LETTER
}
