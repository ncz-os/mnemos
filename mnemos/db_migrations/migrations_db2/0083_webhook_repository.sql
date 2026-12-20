--#SET TERMINATOR @
-- migration: 0083_webhook_repository
-- target:    IBM Db2 12.1.x (native Db2 — no ORA-compat required)
-- purpose:   Bring the Db2 webhook tables created by 0001_core_schema.sql
--            up to the row-per-attempt delivery-lifecycle schema consumed by
--            Db2WebhookRepository (mnemos/persistence/db2.py). Mirrors Oracle
--            migration 0066_webhook_repository_parity.sql and MySQL/MariaDB
--            migration 0040_webhook_repository.sql.
--
-- The Db2 0001 core schema shipped a legacy webhook_deliveries table keyed on
-- state / attempt_count / next_attempt_at / last_error. The current repository
-- contract (claim, attempt, retry, dead-letter) reads and writes the lease-aware
-- columns below instead, so this migration adds them, backfills the legacy rows
-- into the new shape, repairs historical duplicates, and installs the indexes the
-- repository relies on. webhook_subscriptions already carries created_at; the
-- optional description column is added here so a database that has not run the
-- Oracle 0066 still gets it.
--
-- Statement terminator is ``@`` (the Db2 CLP convention used across
-- mnemos/db_migrations/migrations_db2/; see 0040_memory_compression_queue_parity.sql).
-- Every DDL statement is wrapped in ``BEGIN ... END`` with a CONTINUE HANDLER so a
-- replay against an already-provisioned database is a no-op: SQLSTATE 42710
-- (object already exists) is swallowed per statement, and the migration runner
-- (mnemos/persistence/schema.py::_execute_cursor_statement) also treats 42710
-- as benign. The migration is idempotent and safe to replay on every startup.
--
-- Dialect notes vs Oracle 0066 / MySQL 0040:
--   * Oracle TIMESTAMP WITH TIME ZONE -> Db2 TIMESTAMP (the Db2 session runs in
--     UTC and the repository binds naive UTC instants).
--   * Oracle NUMBER(10) / NUMBER(1) -> Db2 INTEGER / SMALLINT.
--   * Oracle VARCHAR2 -> Db2 VARCHAR.
--   * Oracle STANDARD_HASH(..., 'SHA256') -> Db2 LOWER(HEX(HASH(payload, 2))) (SHA-256 hex, fits VARCHAR(64)).
--     ``payload`` is a CLOB (character data), so the digest is taken over the
--     hex of the leading character slice; RAWTOHEX is deliberately NOT used
--     because it operates on BLOB/binary, not on character CLOBs.
--   * Oracle MERGE ... ROW_NUMBER() duplicate repair -> the same Db2 MERGE form
--     (Db2 supports MERGE with a ROW_NUMBER() USING source).
--   * Oracle partial unique indexes -> Db2 functional unique indexes. Db2 treats
--     NULL values in a unique index as non-conflicting, so a CASE expression that
--     yields NULL for terminal rows gives the same "partial unique" semantics the
--     MySQL generated-column emulators provide.
--   * No triggers. Db2 trigger DDL varies across versions and the repository SQL
--     already maintains status_updated_at and the succeeded-terminal guard in
--     every UPDATE it issues (see Db2WebhookRepository / OracleWebhookRepository),
--     so the migration carries columns, backfill, duplicate repair and indexes
--     only. MySQL 0040 is shaped the same way.

-- ────────────────────────────────────────────────────────────────────────────
-- 1. webhook_subscriptions: the optional description column.
--    0066 already adds it; the handler makes this a safe no-op on replay and on
--    a database that has not run 0066 yet.
-- ────────────────────────────────────────────────────────────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_subscriptions ADD COLUMN description CLOB';
END@

-- ────────────────────────────────────────────────────────────────────────────
-- 2. webhook_deliveries: add the lease-aware delivery-lifecycle columns.
--    Each ADD is guarded so a replay (or a column already present) is benign.
-- ────────────────────────────────────────────────────────────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN payload_hash VARCHAR(64)';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN attempt_num INTEGER DEFAULT 1';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN status VARCHAR(32) DEFAULT ''pending''';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN response_status INTEGER';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN response_body CLOB';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN error CLOB';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN scheduled_at TIMESTAMP DEFAULT CURRENT TIMESTAMP';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN delivered_at TIMESTAMP';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN lease_token VARCHAR(64)';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN lease_expires_at TIMESTAMP';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN writer_revision INTEGER DEFAULT 0';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN status_updated_at TIMESTAMP DEFAULT CURRENT TIMESTAMP';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ADD COLUMN superseded SMALLINT DEFAULT 0';
END@

-- ────────────────────────────────────────────────────────────────────────────
-- 3. Backfill only missing new-shape values from the legacy columns. Every SET
--    is a COALESCE(existing, fallback): a column that is already populated keeps
--    its value untouched, so a row is only ever filled in where a new column is
--    still NULL. The predicate targets exactly those rows, which makes replay a
--    no-op for rows already written by the current repository and preserves
--    their live status/lease state. Legacy writer_revision stays 0 by design so
--    recovery workers never mistake an old row for a lease-aware write.
-- ────────────────────────────────────────────────────────────────────────────
UPDATE webhook_deliveries
SET payload_hash = COALESCE(
        payload_hash,
        LOWER(HEX(HASH(COALESCE(CAST(payload AS VARCHAR(32000)), id), 2)))
    ),
    attempt_num = COALESCE(attempt_num, GREATEST(COALESCE(attempt_count, 0) + 1, 1)),
    status = COALESCE(
        status,
        CASE LOWER(COALESCE(state, 'pending'))
            WHEN 'delivered' THEN 'succeeded'
            WHEN 'succeeded' THEN 'succeeded'
            WHEN 'failed' THEN 'abandoned'
            WHEN 'abandoned' THEN 'abandoned'
            WHEN 'retrying' THEN 'retrying'
            ELSE 'pending'
        END
    ),
    error = COALESCE(error, last_error),
    scheduled_at = COALESCE(scheduled_at, next_attempt_at, created_at, CURRENT TIMESTAMP),
    writer_revision = COALESCE(writer_revision, 0),
    status_updated_at = COALESCE(status_updated_at, updated_at, created_at, CURRENT TIMESTAMP),
    superseded = COALESCE(superseded, 0)
WHERE payload_hash IS NULL
   OR attempt_num IS NULL
   OR status IS NULL
   OR scheduled_at IS NULL
   OR writer_revision IS NULL
   OR status_updated_at IS NULL
   OR superseded IS NULL@

-- ────────────────────────────────────────────────────────────────────────────
-- 4. Set the NOT NULL + DEFAULT shape on the new columns now that every row is
--    populated. Each ALTER is guarded so a replay (or a column already in the
--    target state) is benign.
-- ────────────────────────────────────────────────────────────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN payload_hash SET NOT NULL';
END@
-- Db2 puts the table in reorg-pending after SET NOT NULL; reorg before the next ALTER or DML.
BEGIN
  EXECUTE IMMEDIATE 'CALL SYSPROC.ADMIN_CMD(''REORG TABLE webhook_deliveries'')';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN attempt_num SET DEFAULT 1';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN attempt_num SET NOT NULL';
END@
-- Db2 puts the table in reorg-pending after SET NOT NULL; reorg before the next ALTER or DML.
BEGIN
  EXECUTE IMMEDIATE 'CALL SYSPROC.ADMIN_CMD(''REORG TABLE webhook_deliveries'')';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN status SET DEFAULT ''pending''';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN status SET NOT NULL';
END@
-- Db2 puts the table in reorg-pending after SET NOT NULL; reorg before the next ALTER or DML.
BEGIN
  EXECUTE IMMEDIATE 'CALL SYSPROC.ADMIN_CMD(''REORG TABLE webhook_deliveries'')';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN scheduled_at SET DEFAULT CURRENT TIMESTAMP';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN scheduled_at SET NOT NULL';
END@
-- Db2 puts the table in reorg-pending after SET NOT NULL; reorg before the next ALTER or DML.
BEGIN
  EXECUTE IMMEDIATE 'CALL SYSPROC.ADMIN_CMD(''REORG TABLE webhook_deliveries'')';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN writer_revision SET DEFAULT 0';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN writer_revision SET NOT NULL';
END@
-- Db2 puts the table in reorg-pending after SET NOT NULL; reorg before the next ALTER or DML.
BEGIN
  EXECUTE IMMEDIATE 'CALL SYSPROC.ADMIN_CMD(''REORG TABLE webhook_deliveries'')';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN status_updated_at SET DEFAULT CURRENT TIMESTAMP';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN status_updated_at SET NOT NULL';
END@
-- Db2 puts the table in reorg-pending after SET NOT NULL; reorg before the next ALTER or DML.
BEGIN
  EXECUTE IMMEDIATE 'CALL SYSPROC.ADMIN_CMD(''REORG TABLE webhook_deliveries'')';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN superseded SET DEFAULT 0';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  -- 42893: column is already part of an index (replay); its default/nullability is already in place.
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42893' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE webhook_deliveries ALTER COLUMN superseded SET NOT NULL';
END@
-- Db2 puts the table in reorg-pending after SET NOT NULL; reorg before the next ALTER or DML.
BEGIN
  EXECUTE IMMEDIATE 'CALL SYSPROC.ADMIN_CMD(''REORG TABLE webhook_deliveries'')';
END@

-- ────────────────────────────────────────────────────────────────────────────
-- 5. Repair historical duplicate live/succeeded rows BEFORE installing the
--    row-per-attempt uniqueness guarantees, so the unique functional indexes
--    below can be created. Each MERGE ranks the rows inside its duplicate
--    partition by ROW_NUMBER() and terminalizes only the redundant ones
--    (duplicate_rank > 1), keeping the single best row per partition. This is
--    the Db2 form of the Oracle 0066 MERGE repair; it never marks the whole
--    duplicate group, only the extra members.
-- ────────────────────────────────────────────────────────────────────────────
MERGE INTO webhook_deliveries d
USING (
    SELECT id
    FROM (
        SELECT id,
               ROW_NUMBER() OVER (
                   PARTITION BY subscription_id, event_type, payload_hash, attempt_num
                   ORDER BY created_at DESC, id DESC
               ) AS duplicate_rank
        FROM webhook_deliveries
        WHERE status IN ('pending', 'retrying') AND superseded = 0
    )
    WHERE duplicate_rank > 1
) duplicate_live
ON (d.id = duplicate_live.id)
WHEN MATCHED THEN UPDATE SET
    d.status = 'abandoned',
    d.superseded = 1,
    d.lease_token = NULL,
    d.lease_expires_at = NULL,
    d.error = COALESCE(d.error, 'superseded duplicate live retry attempt')@

MERGE INTO webhook_deliveries d
USING (
    SELECT id
    FROM (
        SELECT id,
               ROW_NUMBER() OVER (
                   PARTITION BY subscription_id, event_type, payload_hash
                   ORDER BY attempt_num ASC, created_at ASC, id ASC
               ) AS duplicate_rank
        FROM webhook_deliveries
        WHERE status = 'succeeded'
    )
    WHERE duplicate_rank > 1
) duplicate_success
ON (d.id = duplicate_success.id)
WHEN MATCHED THEN UPDATE SET
    d.status = 'abandoned',
    d.superseded = 1,
    d.lease_token = NULL,
    d.lease_expires_at = NULL@

-- ────────────────────────────────────────────────────────────────────────────
-- 6. Indexes the repository's claim / due / repair queries rely on.
-- ────────────────────────────────────────────────────────────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_webhook_deliveries_pending ON webhook_deliveries(scheduled_at)';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_webhook_deliveries_lease_expires_at ON webhook_deliveries(lease_expires_at)';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_webhook_deliveries_subscription ON webhook_deliveries(subscription_id, created_at DESC)';
END@

-- Functional unique indexes. Db2 treats NULL values in a unique index as
-- non-conflicting, so the CASE expressions below give "partial unique"
-- semantics: live rows are fenced one-attempt-per-chain while terminal rows are
-- free to repeat.
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE UNIQUE INDEX uq_webhook_deliveries_live_chain_attempt ON webhook_deliveries(
      CASE WHEN status IN (''pending'', ''retrying'') AND superseded = 0
           THEN subscription_id || ''|'' || event_type || ''|'' || payload_hash || ''|'' || CAST(attempt_num AS VARCHAR(10))
           ELSE NULL END) EXCLUDE NULL KEYS';
END@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE UNIQUE INDEX uq_webhook_deliveries_succeeded_chain ON webhook_deliveries(
      CASE WHEN status = ''succeeded''
           THEN subscription_id || ''|'' || event_type || ''|'' || payload_hash
           ELSE NULL END) EXCLUDE NULL KEYS';
END@
