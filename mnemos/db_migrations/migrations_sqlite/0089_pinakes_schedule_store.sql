-- migration: 0089_pinakes_schedule_store
-- target:    SQLite
-- purpose:   the PINAKES scheduler schedule store (build step 5,
--            docs/design/PINAKES_LIFECYCLE.md § 7 step 5): run history,
--            daily token ledger, due-window claims with lease fencing, and
--            a bounded audit trail of scheduling decisions. Every instant is
--            TEXT in the one canonical form (YYYY-MM-DDTHH:MM:SS.ffffffZ).
--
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
    due_window_key   TEXT    NOT NULL PRIMARY KEY,
    schedule_key     TEXT    NOT NULL,
    namespace        TEXT    NOT NULL,
    owner            TEXT    NOT NULL,
    fencing_token    INTEGER NOT NULL,
    lease_expires_at TEXT    NOT NULL,
    claimed_at       TEXT    NOT NULL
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
    ON pinakes_schedule_audit (recorded_at, operation_id);