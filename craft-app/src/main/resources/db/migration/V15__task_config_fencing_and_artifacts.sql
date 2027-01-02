-- Flyway V15: Persisted Task Execution Config (P0 #3.2), Execution-Epoch Fencing (P0 #3.3),
-- and Durable Deliverable Patch/Verification Artifact Storage (P0 #3.5)
ALTER TABLE agent_task ADD COLUMN requested_model VARCHAR(128);
ALTER TABLE agent_task ADD COLUMN llm_base_url VARCHAR(512);
ALTER TABLE agent_task ADD COLUMN policy_json TEXT;
ALTER TABLE agent_task ADD COLUMN execution_epoch BIGINT NOT NULL DEFAULT 0;
ALTER TABLE agent_task ADD COLUMN active_worker_id VARCHAR(64);

CREATE TABLE task_artifact (
    artifact_id      VARCHAR(64)  PRIMARY KEY,
    task_id          VARCHAR(64)  NOT NULL,
    tenant_id        VARCHAR(64)  NOT NULL,
    artifact_type    VARCHAR(32)  NOT NULL,
    filename         VARCHAR(128) NOT NULL,
    content_type     VARCHAR(64)  NOT NULL,
    content_text     TEXT         NOT NULL,
    sha256_checksum  VARCHAR(64)  NOT NULL,
    size_bytes       BIGINT       NOT NULL,
    verified         BOOLEAN      NOT NULL DEFAULT FALSE,
    base_commit      VARCHAR(64),
    created_at       TIMESTAMP    NOT NULL,
    CONSTRAINT fk_artifact_task FOREIGN KEY (task_id) REFERENCES agent_task(task_id) ON DELETE CASCADE,
    CONSTRAINT uk_artifact_task_type UNIQUE (task_id, artifact_type)
);

CREATE INDEX idx_artifact_task ON task_artifact (task_id, created_at);
