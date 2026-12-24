ALTER TABLE agent_task ADD COLUMN priority INT NOT NULL DEFAULT 5;
ALTER TABLE agent_task ADD COLUMN tags_csv VARCHAR(256);
CREATE INDEX idx_task_status_priority ON agent_task (status, priority, created_at);
