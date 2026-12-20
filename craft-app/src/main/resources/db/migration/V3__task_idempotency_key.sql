ALTER TABLE agent_task ADD COLUMN idempotency_key VARCHAR(128);

CREATE UNIQUE INDEX uk_task_tenant_idem ON agent_task (tenant_id, idempotency_key);
