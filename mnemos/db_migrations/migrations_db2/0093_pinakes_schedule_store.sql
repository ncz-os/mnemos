-- 0093: PINAKES scheduler schedule store — IBM Db2 12.1 (Oracle Compat mode).
-- Mirrors migrations/0093_pinakes_schedule_store.sql with Db2-compatible
-- VARCHAR types and CREATE TABLE IF NOT EXISTS guards. Db2 has no
-- CREATE INDEX IF NOT EXISTS: the indexes are created plainly and the
-- runner treats SQLSTATE 42710 (name already exists) as a replay.

CREATE TABLE IF NOT EXISTS pinakes_schedule_history (
    schedule_key VARCHAR(255) NOT NULL,
    last_run_at VARCHAR(27),
    consecutive_failures INTEGER DEFAULT 0 NOT NULL,
    CONSTRAINT pk_pinakes_schedule_history PRIMARY KEY (schedule_key)
);

CREATE TABLE IF NOT EXISTS pinakes_schedule_tokens (
    ledger_day VARCHAR(27) NOT NULL,
    tokens_used BIGINT DEFAULT 0 NOT NULL,
    CONSTRAINT pk_pinakes_schedule_tokens PRIMARY KEY (ledger_day)
);

CREATE TABLE IF NOT EXISTS pinakes_schedule_claims (
    due_window_key VARCHAR(255) NOT NULL,
    schedule_key VARCHAR(255) NOT NULL,
    namespace VARCHAR(255) NOT NULL,
    owner VARCHAR(128) NOT NULL,
    fencing_token BIGINT NOT NULL,
    lease_expires_at VARCHAR(27) NOT NULL,
    claimed_at VARCHAR(27) NOT NULL,
    CONSTRAINT pk_pinakes_schedule_claims PRIMARY KEY (due_window_key)
);

CREATE INDEX ix_pinakes_schedule_claims_expiry
    ON pinakes_schedule_claims (lease_expires_at, due_window_key);

CREATE TABLE IF NOT EXISTS pinakes_schedule_audit (
    operation_id VARCHAR(255) NOT NULL,
    decision VARCHAR(64) NOT NULL,
    schedule_key VARCHAR(255) NOT NULL,
    namespace VARCHAR(255) NOT NULL,
    reason VARCHAR(255),
    recorded_at VARCHAR(27) NOT NULL,
    CONSTRAINT pk_pinakes_schedule_audit PRIMARY KEY (operation_id)
);

CREATE INDEX ix_pinakes_schedule_audit_recorded
    ON pinakes_schedule_audit (recorded_at, operation_id);
