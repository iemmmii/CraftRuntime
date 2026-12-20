ALTER TABLE agent_task ADD COLUMN callback_url VARCHAR(512);

CREATE TABLE IF NOT EXISTS webhook_outbox (
    id            BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id       VARCHAR(64)  NOT NULL,
    event_type    VARCHAR(48)  NOT NULL,
    target_url    VARCHAR(512) NOT NULL,
    payload_json  TEXT         NOT NULL,
    status        VARCHAR(32)  NOT NULL,
    retry_count   INT          NOT NULL DEFAULT 0,
    max_retries   INT          NOT NULL DEFAULT 5,
    next_retry_at TIMESTAMP    NOT NULL,
    last_error    VARCHAR(512),
    created_at    TIMESTAMP    NOT NULL,
    delivered_at  TIMESTAMP,
    CONSTRAINT uk_outbox_task_event UNIQUE (task_id, event_type)
);

CREATE INDEX idx_outbox_status_next_retry ON webhook_outbox (status, next_retry_at);
CREATE INDEX idx_outbox_task ON webhook_outbox (task_id);
