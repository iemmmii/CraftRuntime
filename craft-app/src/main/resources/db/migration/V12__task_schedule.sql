-- Flyway V12: Persistent recurring task schedules with leader-elected execution (MySQL 8 + H2 compatible)
CREATE TABLE task_schedule (
    schedule_id       VARCHAR(64)  PRIMARY KEY,
    tenant_id         VARCHAR(64)  NOT NULL,
    name              VARCHAR(128) NOT NULL,
    template_id       VARCHAR(64),
    repo_url          VARCHAR(512),
    problem_statement LONGTEXT,
    variables_json    LONGTEXT,
    interval_seconds  INT          NOT NULL DEFAULT 3600,
    priority          INT          NOT NULL DEFAULT 5,
    tags_csv          VARCHAR(512),
    enabled           BOOLEAN      NOT NULL DEFAULT TRUE,
    next_run_at       TIMESTAMP    NOT NULL,
    last_run_at       TIMESTAMP,
    last_task_id      VARCHAR(64),
    run_count         BIGINT       NOT NULL DEFAULT 0,
    created_by        VARCHAR(128),
    created_at        TIMESTAMP    NOT NULL,
    updated_at        TIMESTAMP    NOT NULL,
    CONSTRAINT uk_schedule_tenant_name UNIQUE (tenant_id, name)
);

CREATE INDEX idx_schedule_due ON task_schedule (enabled, next_run_at);
CREATE INDEX idx_schedule_tenant ON task_schedule (tenant_id);
