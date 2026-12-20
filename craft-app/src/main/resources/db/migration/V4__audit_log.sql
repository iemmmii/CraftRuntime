CREATE TABLE audit_log (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL,
    actor VARCHAR(128) NOT NULL,
    action VARCHAR(64) NOT NULL,
    resource_id VARCHAR(128),
    request_id VARCHAR(64),
    details_json TEXT,
    created_at TIMESTAMP NOT NULL
);

CREATE INDEX idx_audit_tenant_created ON audit_log (tenant_id, created_at);
CREATE INDEX idx_audit_action_created ON audit_log (action, created_at);
