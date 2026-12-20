-- migration: 0075_memory_audit_chain
-- target:    MariaDB 11.7+
-- purpose:   v6.2 M-2.2.1 per-memory append-only audit chain (MySQL shape).
-- design:    docs/v6.2-nexus-pattern-adoption.md § 1.
-- Mirrors db/migrations/0029_memory_audit_chain.sql +
--         db/migrations/0030_memory_audit_roots.sql. The authoritative
--         file is migrations_mysql/0075_memory_audit_chain.sql; this copy
--         carries the identical DDL because MariaDB is wire-compatible
--         and its ordered runner reads migrations_mariadb/.
--
-- Byte columns are VARBINARY: the audit application layer enforces the
-- exact 16/32/64-byte lengths (see mnemos/audit/writer.py::build_entry)
-- and the constraints below repeat that check in the engine. LENGTH()
-- is byte length in MySQL/MariaDB, unlike CHAR_LENGTH() which is
-- characters.
--
-- signed_at / sealed_at are DATETIME(6) holding UTC wall-clock; the
-- backend pins time_zone = '+00:00' on the connection.
--
-- MySQL has no partial index, so the sealer's unsealed-window read uses
-- the leftmost prefix of (global_root, signed_at, entry_id) instead of a
-- WHERE global_root IS NULL index.
--
-- Indexes are defined INLINE: real MySQL 8 does not support
-- CREATE INDEX IF NOT EXISTS at all. CREATE TABLE IF NOT EXISTS makes
-- the whole table, indexes and constraints included, idempotent — the
-- same convention as 0073_memory_acl.sql.
CREATE TABLE IF NOT EXISTS memory_audit_chain (
    entry_id         VARBINARY(16)  NOT NULL,
    memory_id        VARBINARY(16)  NOT NULL,
    prev_entry_id    VARBINARY(16)      NULL,
    prev_entry_hash  VARBINARY(32)      NULL,
    op               VARCHAR(16)    NOT NULL,
    payload_hash     VARBINARY(32)  NOT NULL,
    writer_id        VARCHAR(128)   NOT NULL,
    writer_pubkey    VARBINARY(32)  NOT NULL,
    signature        VARBINARY(64)  NOT NULL,
    signed_at        DATETIME(6)    NOT NULL,
    global_root      VARBINARY(32)      NULL,
    global_seq       BIGINT              NULL,
    PRIMARY KEY (entry_id),
    KEY idx_memory_audit_by_memory (memory_id, signed_at DESC),
    KEY idx_memory_audit_by_root (global_root),
    KEY idx_memory_audit_unsigned (global_root, signed_at, entry_id),
    KEY idx_memory_audit_by_writer (writer_id, signed_at DESC),
    CONSTRAINT ck_memory_audit_op
        CHECK (op IN ('create','update','delete','archive','replicate')),
    CONSTRAINT ck_memory_audit_lengths
        CHECK (
            LENGTH(entry_id) = 16 AND
            LENGTH(memory_id) = 16 AND
            (prev_entry_id IS NULL OR LENGTH(prev_entry_id) = 16) AND
            (prev_entry_hash IS NULL OR LENGTH(prev_entry_hash) = 32) AND
            LENGTH(payload_hash) = 32 AND
            LENGTH(writer_pubkey) = 32 AND
            LENGTH(signature) = 64 AND
            (global_root IS NULL OR LENGTH(global_root) = 32)
        )
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
;

CREATE TABLE IF NOT EXISTS memory_audit_roots (
    global_root     VARBINARY(32)  NOT NULL,
    window_start    DATETIME(6)    NOT NULL,
    window_end      DATETIME(6)    NOT NULL,
    entry_count     BIGINT         NOT NULL,
    root_signature  VARBINARY(64)  NOT NULL,
    signer_pubkey   VARBINARY(32)  NOT NULL,
    sealed_at       DATETIME(6)    NOT NULL,
    PRIMARY KEY (global_root),
    KEY idx_memory_audit_roots_window (window_end DESC),
    CONSTRAINT ck_memory_audit_roots_window
        CHECK (window_end > window_start),
    CONSTRAINT ck_memory_audit_roots_lengths
        CHECK (
            LENGTH(global_root) = 32 AND
            LENGTH(root_signature) = 64 AND
            LENGTH(signer_pubkey) = 32
        )
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
