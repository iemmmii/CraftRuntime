-- Flyway V13: Distributed Python Worker Fleet Registry & Live Heartbeat Capacity Tracker
CREATE TABLE worker_node (
    worker_id         VARCHAR(64)  PRIMARY KEY,
    hostname          VARCHAR(128) NOT NULL,
    version           VARCHAR(64),
    supported_models  VARCHAR(512),
    max_concurrency   INT          NOT NULL DEFAULT 4,
    active_tasks      INT          NOT NULL DEFAULT 0,
    draining          BOOLEAN      NOT NULL DEFAULT FALSE,
    last_heartbeat_at TIMESTAMP    NOT NULL,
    registered_at     TIMESTAMP    NOT NULL
);

CREATE INDEX idx_worker_heartbeat ON worker_node (last_heartbeat_at);
