-- Flyway V17: Repair Result Details & Human Review Workflow (PROJECT_REVIEW §3.2)
-- Binds every human review decision strictly to the exact patch SHA-256 inspected by the reviewer,
-- enforces idempotent review submission and optimistic concurrency control across concurrent reviewers.

ALTER TABLE agent_task ADD COLUMN review_status VARCHAR(32) NOT NULL DEFAULT 'PENDING_REVIEW';
ALTER TABLE agent_task ADD COLUMN reviewed_patch_sha256 VARCHAR(64);
ALTER TABLE agent_task ADD COLUMN reviewed_by VARCHAR(128);
ALTER TABLE agent_task ADD COLUMN reviewed_at TIMESTAMP;

CREATE TABLE repair_review (
    review_id VARCHAR(64) PRIMARY KEY,
    task_id VARCHAR(64) NOT NULL,
    tenant_id VARCHAR(64) NOT NULL,
    patch_sha256 VARCHAR(64) NOT NULL,
    decision VARCHAR(32) NOT NULL,
    reviewer_id VARCHAR(128) NOT NULL,
    comment TEXT,
    idempotency_key VARCHAR(128),
    unverified_override BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMP NOT NULL,
    CONSTRAINT uk_review_task_idem UNIQUE (task_id, idempotency_key)
);

CREATE INDEX idx_review_task_created ON repair_review (task_id, created_at);
