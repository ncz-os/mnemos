-- 0093: PINAKES scheduler schedule store — PostgreSQL physical shape.
-- Additive and replay-safe.

CREATE TABLE IF NOT EXISTS pinakes_schedule_history (
    schedule_key          TEXT    NOT NULL PRIMARY KEY,
    last_run_at           TEXT,
    consecutive_failures  INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS pinakes_schedule_tokens (
    ledger_day  TEXT    NOT NULL PRIMARY KEY,
    tokens_used INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS pinakes_schedule_claims (
    due_window_key  TEXT    NOT NULL PRIMARY KEY,
    schedule_key    TEXT    NOT NULL,
    namespace       TEXT    NOT NULL,
    owner           TEXT    NOT NULL,
    fencing_token   BIGINT NOT NULL,
    lease_expires_at TEXT   NOT NULL,
    claimed_at      TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_pinakes_schedule_claims_expiry
    ON pinakes_schedule_claims (lease_expires_at, due_window_key);

CREATE TABLE IF NOT EXISTS pinakes_schedule_audit (
    operation_id  TEXT    NOT NULL PRIMARY KEY,
    decision      TEXT    NOT NULL,
    schedule_key  TEXT    NOT NULL,
    namespace     TEXT    NOT NULL,
    reason        TEXT,
    recorded_at   TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_pinakes_schedule_audit_recorded
    ON pinakes_schedule_audit (recorded_at DESC, operation_id ASC);
