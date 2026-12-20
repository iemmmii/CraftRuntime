CREATE TABLE IF NOT EXISTS agent_task (
    task_id                  VARCHAR(64)  PRIMARY KEY,
    tenant_id                VARCHAR(64)  NOT NULL,
    repo_url                 VARCHAR(512),
    problem_statement        TEXT         NOT NULL,
    status                   VARCHAR(32)  NOT NULL,
    version                  BIGINT       NOT NULL DEFAULT 0,
    container_id             VARCHAR(128),
    latest_checkpoint_id     VARCHAR(64),
    parent_task_id           VARCHAR(64),
    forked_from_checkpoint_id VARCHAR(64),
    token_budget             BIGINT       NOT NULL DEFAULT 120000,
    token_used               BIGINT       NOT NULL DEFAULT 0,
    cost_usd                 DOUBLE       NOT NULL DEFAULT 0.0,
    last_seq_id              BIGINT       NOT NULL DEFAULT 0,
    created_at               TIMESTAMP    NOT NULL,
    updated_at               TIMESTAMP    NOT NULL
);

CREATE INDEX idx_task_tenant_created ON agent_task (tenant_id, created_at);
CREATE INDEX idx_task_status ON agent_task (status);

CREATE TABLE IF NOT EXISTS agent_event (
    id           BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_id      VARCHAR(64) NOT NULL,
    seq_id       BIGINT      NOT NULL,
    step_count   INT         NOT NULL DEFAULT 0,
    event_type   VARCHAR(48) NOT NULL,
    trace_id     VARCHAR(128),
    payload_json TEXT        NOT NULL,
    created_at   TIMESTAMP   NOT NULL,
    CONSTRAINT uk_task_seq UNIQUE (task_id, seq_id)
);

CREATE TABLE IF NOT EXISTS agent_checkpoint (
    checkpoint_id        VARCHAR(64) PRIMARY KEY,
    task_id              VARCHAR(64) NOT NULL,
    parent_checkpoint_id VARCHAR(64),
    step_count           INT         NOT NULL DEFAULT 0,
    seq_id               BIGINT      NOT NULL DEFAULT 0,
    status               VARCHAR(32) NOT NULL,
    state_json           LONGTEXT    NOT NULL,
    created_at           TIMESTAMP   NOT NULL
);

CREATE INDEX idx_ckpt_task_created ON agent_checkpoint (task_id, created_at);

CREATE TABLE IF NOT EXISTS approval_request (
    approval_id     VARCHAR(64)  PRIMARY KEY,
    task_id         VARCHAR(64)  NOT NULL,
    checkpoint_id   VARCHAR(64)  NOT NULL,
    tool_name       VARCHAR(64)  NOT NULL,
    command_preview TEXT         NOT NULL,
    risk_reason     VARCHAR(512) NOT NULL,
    status          VARCHAR(32)  NOT NULL,
    reviewer_id     VARCHAR(64),
    decision_json   TEXT,
    created_at      TIMESTAMP    NOT NULL,
    decided_at      TIMESTAMP
);

CREATE INDEX idx_approval_status ON approval_request (status, created_at);
CREATE INDEX idx_approval_task ON approval_request (task_id);

CREATE TABLE IF NOT EXISTS mcp_registry_item (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    server_name     VARCHAR(64) NOT NULL,
    version         VARCHAR(32) NOT NULL,
    tool_count      INT         NOT NULL,
    sha256_checksum VARCHAR(64) NOT NULL,
    manifest_json   LONGTEXT    NOT NULL,
    enabled         BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMP   NOT NULL,
    CONSTRAINT uk_mcp_server_version UNIQUE (server_name, version)
);
