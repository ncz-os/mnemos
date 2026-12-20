-- migration: 0083_memory_audit_key
-- target:    SQLite
-- purpose:   the audit key of a memory — the first 16 bytes of
--            ``sha256(memory_id)``, hex — as a stored column, so resolving
--            an audit key is one indexed lookup with the key bound as a
--            parameter instead of a scan that hashes ids in the application.
--
-- SQLite's core build has no SHA-256 function, so the value is computed when
-- the row is written (the insert trigger below covers every writer: the
-- repository, bulk imports, and any statement that names an id without the
-- column) and backfilled here for rows that already exist. ``length(id)``
-- distinguishes the id from the rowid SQLite reports for rowid tables, which
-- would otherwise make the trigger compute a key for a row that does not
-- carry one yet.
--
-- SQLite has no ADD COLUMN IF NOT EXISTS, so replaying this file on a
-- database that already carries the column raises "duplicate column name".
-- The SQLite migration runner treats that exact error as a no-op, so this
-- stays idempotent on existing files. migrations.sql deliberately does not
-- declare the column, so it has exactly one origin on every database.

ALTER TABLE memories ADD COLUMN audit_key TEXT;

-- The backfill uses the application's own ``mnemos_audit_key`` UDF, which
-- SqliteBackend registers before the manifest runs; the value is then
-- identical to what the trigger stores for rows written later.
UPDATE memories SET audit_key = mnemos_audit_key(id) WHERE audit_key IS NULL;

CREATE TRIGGER IF NOT EXISTS trg_memories_audit_key
AFTER INSERT ON memories
FOR EACH ROW
WHEN NEW.audit_key IS NULL AND length(NEW.id) > 0
BEGIN
  UPDATE memories SET audit_key = mnemos_audit_key(NEW.id) WHERE id = NEW.id;
END;

CREATE INDEX IF NOT EXISTS idx_memories_audit_key ON memories(audit_key);
