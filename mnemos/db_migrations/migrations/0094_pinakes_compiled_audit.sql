-- Bounded canonical PINAKES metadata, keyed by the signed chain entry ID.
CREATE TABLE IF NOT EXISTS pinakes_audit_payloads (entry_id VARCHAR(64) PRIMARY KEY, payload TEXT NOT NULL);
