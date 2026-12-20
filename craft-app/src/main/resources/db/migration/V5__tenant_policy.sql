CREATE TABLE IF NOT EXISTS tenant_policy (
    tenant_id                 VARCHAR(64) PRIMARY KEY,
    plan_tier                 VARCHAR(32) NOT NULL DEFAULT 'STANDARD',
    enabled                   BOOLEAN     NOT NULL DEFAULT TRUE,
    max_active_tasks          INT         NOT NULL DEFAULT 64,
    max_token_budget_per_task BIGINT      NOT NULL DEFAULT 1000000,
    rpm_limit                 INT         NOT NULL DEFAULT 60,
    monthly_budget_usd        DOUBLE      NOT NULL DEFAULT 0.0,
    allowed_models_csv        TEXT,
    updated_at                TIMESTAMP   NOT NULL
);
