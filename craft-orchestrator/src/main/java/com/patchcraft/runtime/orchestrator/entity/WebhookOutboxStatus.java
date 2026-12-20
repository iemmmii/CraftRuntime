package com.patchcraft.runtime.orchestrator.entity;

public enum WebhookOutboxStatus {
    PENDING,
    RETRYING,
    DELIVERED,
    DEAD_LETTER
}
