-- Flyway V16: Persist immutable base_commit, task verification policy, and backend-computed repair_verdict
-- Separates lifecycle completion (COMPLETED/FAILED) from business repair conclusion (VERIFIED/SUBMITTED_UNVERIFIED/etc.)

ALTER TABLE agent_task ADD COLUMN base_commit VARCHAR(64);
ALTER TABLE agent_task ADD COLUMN verification_mode VARCHAR(32) NOT NULL DEFAULT 'OPTIONAL';
ALTER TABLE agent_task ADD COLUMN verify_command VARCHAR(512);
ALTER TABLE agent_task ADD COLUMN regression_command VARCHAR(512);
ALTER TABLE agent_task ADD COLUMN repair_verdict VARCHAR(32);
ALTER TABLE agent_task ADD COLUMN verdict_reason VARCHAR(512);
