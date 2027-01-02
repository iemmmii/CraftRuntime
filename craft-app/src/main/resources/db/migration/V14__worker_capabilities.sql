-- Flyway V14: Distributed Worker Capability Advertising & Stale-Pod Reconciliation
ALTER TABLE worker_node ADD COLUMN capabilities VARCHAR(512);
