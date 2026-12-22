-- Bounded canonical PINAKES metadata, keyed by the signed chain entry ID.
CREATE TABLE IF NOT EXISTS pinakes_audit_payloads (entry_id VARCHAR(64) PRIMARY KEY, payload LONGTEXT NOT NULL) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
