-- Flyway V18: Immutable Repair Revisions, Scoped Verification Runs, Actionable Review Follow-Ups,
-- and Post-Commit Command Dispatch Recovery (WAVE1_REVIEW_AND_WAVE2_PLAN §3 D2/D3 & §4 Wave 2.1; F28, F34-F36, F40).

ALTER TABLE agent_task ADD COLUMN current_revision_id VARCHAR(64);
ALTER TABLE agent_task ADD COLUMN current_verification_run_id VARCHAR(64);
ALTER TABLE agent_task ADD COLUMN pending_command_id VARCHAR(64);
ALTER TABLE agent_task ADD COLUMN pending_command_type VARCHAR(32);
ALTER TABLE agent_task ADD COLUMN pending_command_json LONGTEXT;
ALTER TABLE agent_task ADD COLUMN dispatch_status VARCHAR(32) NOT NULL DEFAULT 'DISPATCHED';
ALTER TABLE agent_task ADD COLUMN dispatch_attempts INT NOT NULL DEFAULT 0;
ALTER TABLE agent_task ADD COLUMN last_dispatch_at TIMESTAMP;
ALTER TABLE agent_task ADD COLUMN last_dispatch_error VARCHAR(512);

ALTER TABLE repair_review ADD COLUMN revision_id VARCHAR(64);
ALTER TABLE repair_review ADD COLUMN verification_run_id VARCHAR(64);
ALTER TABLE repair_review ADD COLUMN follow_up_task_id VARCHAR(64);
ALTER TABLE repair_review ADD COLUMN follow_up_run_id VARCHAR(64);

CREATE TABLE repair_revision (
    revision_id VARCHAR(64) PRIMARY KEY,
    task_id VARCHAR(64) NOT NULL,
    tenant_id VARCHAR(64) NOT NULL,
    revision_no INT NOT NULL,
    parent_revision_id VARCHAR(64),
    execution_epoch BIGINT NOT NULL DEFAULT 0,
    base_commit VARCHAR(64),
    patch_sha256 VARCHAR(64) NOT NULL,
    filename VARCHAR(128) NOT NULL,
    patch_text LONGTEXT NOT NULL,
    diff_from_parent LONGTEXT,
    verified BOOLEAN NOT NULL DEFAULT FALSE,
    current_verification_run_id VARCHAR(64),
    trigger_reason VARCHAR(64) NOT NULL DEFAULT 'INITIAL',
    created_at TIMESTAMP NOT NULL,
    CONSTRAINT uk_revision_task_no UNIQUE (task_id, revision_no)
);

CREATE INDEX idx_revision_task_created ON repair_revision (task_id, created_at);

CREATE TABLE verification_run (
    run_id VARCHAR(64) PRIMARY KEY,
    task_id VARCHAR(64) NOT NULL,
    tenant_id VARCHAR(64) NOT NULL,
    revision_id VARCHAR(64),
    patch_sha256 VARCHAR(64),
    base_commit VARCHAR(64),
    verification_mode VARCHAR(32) NOT NULL,
    verify_command VARCHAR(512),
    regression_command VARCHAR(512),
    status VARCHAR(32) NOT NULL,
    verified BOOLEAN NOT NULL DEFAULT FALSE,
    outcome_category VARCHAR(64),
    baseline_reproduced BOOLEAN,
    isolation_mode VARCHAR(64),
    pre_test_exit_code INT,
    post_test_exit_code INT,
    regression_exit_code INT,
    report_json LONGTEXT,
    trigger_source VARCHAR(64) NOT NULL DEFAULT 'WORKER',
    is_current_run BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP NOT NULL,
    completed_at TIMESTAMP
);

CREATE INDEX idx_vrun_task_created ON verification_run (task_id, created_at);
CREATE INDEX idx_vrun_rev_current ON verification_run (revision_id, is_current_run);
CREATE INDEX idx_task_dispatch_pending ON agent_task (dispatch_status, status);
