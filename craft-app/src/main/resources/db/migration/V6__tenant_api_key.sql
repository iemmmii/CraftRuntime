CREATE TABLE IF NOT EXISTS tenant_api_key (
    key_id       VARCHAR(64)  PRIMARY KEY,
    tenant_id    VARCHAR(64)  NOT NULL,
    name         VARCHAR(128) NOT NULL,
    key_prefix   VARCHAR(24)  NOT NULL,
    key_hash     VARCHAR(64)  NOT NULL,
    roles_csv    VARCHAR(128) NOT NULL DEFAULT 'USER',
    revoked      BOOLEAN      NOT NULL DEFAULT FALSE,
    expires_at   TIMESTAMP,
    last_used_at TIMESTAMP,
    created_at   TIMESTAMP    NOT NULL,
    CONSTRAINT uk_tenant_api_key_hash UNIQUE (key_hash)
);

CREATE INDEX idx_api_key_tenant ON tenant_api_key (tenant_id, revoked);
