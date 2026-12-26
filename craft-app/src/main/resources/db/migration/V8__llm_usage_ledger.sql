CREATE TABLE llm_usage_ledger (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL,
    task_id VARCHAR(64),
    agent_role VARCHAR(32) NOT NULL,
    requested_model VARCHAR(128) NOT NULL,
    routed_model VARCHAR(128) NOT NULL,
    prompt_tokens BIGINT NOT NULL DEFAULT 0,
    completion_tokens BIGINT NOT NULL DEFAULT 0,
    cached_tokens BIGINT NOT NULL DEFAULT 0,
    cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    cache_savings_usd DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    latency_ms BIGINT NOT NULL DEFAULT 0,
    used_fallback BOOLEAN NOT NULL DEFAULT FALSE,
    trace_id VARCHAR(64),
    created_at TIMESTAMP NOT NULL
);

CREATE INDEX idx_llm_ledger_tenant_ts ON llm_usage_ledger (tenant_id, created_at);
CREATE INDEX idx_llm_ledger_task_ts ON llm_usage_ledger (task_id, created_at);
