-- SQLite mirror for db/migrations_v5_1_0_deletion_log.sql.
-- Differences from Postgres:
--   * gen_random_uuid()  -> id is TEXT NOT NULL with API-side UUID;
--   * TIMESTAMPTZ        -> TEXT (ISO-8601 UTC)
--   * TEXT[]             -> TEXT (JSON-encoded array; API serializes)
--   * CHECK enum kept verbatim (sqlite supports CHECK)
--   * DEFAULT now()      -> DEFAULT (datetime('now'))

CREATE TABLE IF NOT EXISTS deletion_log (
    id           TEXT PRIMARY KEY NOT NULL,
    memory_id    TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    owner_id     TEXT,
    namespace    TEXT,
    requested_by TEXT NOT NULL,
    requested_at TEXT NOT NULL,
    executed_at  TEXT NOT NULL DEFAULT (datetime('now')),
    request_kind TEXT NOT NULL CHECK (
        request_kind IN ('gdpr_wipe', 'admin_purge', 'tombstone_collected')
    ),
    reason       TEXT,
    source       TEXT
);

CREATE INDEX IF NOT EXISTS deletion_log_requested_at_idx
    ON deletion_log (requested_at DESC);

CREATE INDEX IF NOT EXISTS deletion_log_memory_id_idx
    ON deletion_log (memory_id);

CREATE INDEX IF NOT EXISTS deletion_log_owner_namespace_idx
    ON deletion_log (owner_id, namespace);

-- Reconcile earlier versions of the table on open.
UPDATE deletion_log SET id = lower(hex(randomblob(16))) WHERE id IS NULL;

CREATE TRIGGER IF NOT EXISTS deletion_log_require_id_insert
BEFORE INSERT ON deletion_log WHEN NEW.id IS NULL
BEGIN
    SELECT RAISE(ABORT, 'deletion_log.id is required');
END;

CREATE TRIGGER IF NOT EXISTS deletion_log_require_id_update
BEFORE UPDATE OF id ON deletion_log WHEN NEW.id IS NULL
BEGIN
    SELECT RAISE(ABORT, 'deletion_log.id is required');
END;
