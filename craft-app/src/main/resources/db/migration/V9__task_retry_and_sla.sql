-- Flyway V9: Per-task execution SLA timeout, automatic watchdog retry policy, and failure diagnostics
ALTER TABLE agent_task ADD COLUMN max_retries INT NOT NULL DEFAULT 0;
ALTER TABLE agent_task ADD COLUMN retry_count INT NOT NULL DEFAULT 0;
ALTER TABLE agent_task ADD COLUMN timeout_seconds INT NOT NULL DEFAULT 1800;
ALTER TABLE agent_task ADD COLUMN failure_reason VARCHAR(512);
CREATE INDEX idx_task_status_updated ON agent_task (status, updated_at);
