-- Flyway V10: Per-tenant custom outbound webhook HMAC-SHA256 signing secret
ALTER TABLE tenant_policy ADD COLUMN webhook_signing_secret VARCHAR(128);
