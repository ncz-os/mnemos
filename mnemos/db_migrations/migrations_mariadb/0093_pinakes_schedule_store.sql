-- 0093: PINAKES scheduler schedule store — MariaDB 11.7+.
-- Applied by the backend on startup.

CREATE TABLE IF NOT EXISTS pinakes_schedule_history (
    schedule_key VARCHAR(255) NOT NULL,
    last_run_at VARCHAR(27),
    consecutive_failures INT NOT NULL DEFAULT 0,
    PRIMARY KEY (schedule_key)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS pinakes_schedule_tokens (
    ledger_day VARCHAR(27) NOT NULL,
    tokens_used BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (ledger_day)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS pinakes_schedule_claims (
    due_window_key VARCHAR(255) NOT NULL,
    schedule_key VARCHAR(255) NOT NULL,
    namespace VARCHAR(255) NOT NULL,
    owner VARCHAR(128) NOT NULL,
    fencing_token BIGINT NOT NULL,
    lease_expires_at VARCHAR(27) NOT NULL,
    claimed_at VARCHAR(27) NOT NULL,
    PRIMARY KEY (due_window_key),
    INDEX idx_pinakes_schedule_claims_expiry (lease_expires_at, due_window_key)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS pinakes_schedule_audit (
    operation_id VARCHAR(255) NOT NULL,
    decision VARCHAR(64) NOT NULL,
    schedule_key VARCHAR(255) NOT NULL,
    namespace VARCHAR(255) NOT NULL,
    reason VARCHAR(255),
    recorded_at VARCHAR(27) NOT NULL,
    PRIMARY KEY (operation_id),
    INDEX idx_pinakes_schedule_audit_recorded (recorded_at, operation_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;