-- Flyway V11: Reusable saved task templates with {{variable}} substitution (MySQL 8 + H2 compatible)
CREATE TABLE task_template (
    template_id             VARCHAR(64)  PRIMARY KEY,
    tenant_id               VARCHAR(64)  NOT NULL,
    name                    VARCHAR(128) NOT NULL,
    description             VARCHAR(512),
    repo_url                VARCHAR(512),
    problem_template        LONGTEXT     NOT NULL,
    default_token_budget    BIGINT       NOT NULL DEFAULT 100000,
    default_primary_model   VARCHAR(128),
    default_priority        INT          NOT NULL DEFAULT 5,
    default_tags_csv        VARCHAR(512),
    default_timeout_seconds INT,
    default_max_retries     INT          NOT NULL DEFAULT 0,
    created_by              VARCHAR(128),
    created_at              TIMESTAMP    NOT NULL,
    updated_at              TIMESTAMP    NOT NULL,
    CONSTRAINT uk_template_tenant_name UNIQUE (tenant_id, name)
);

CREATE INDEX idx_template_tenant ON task_template (tenant_id);
