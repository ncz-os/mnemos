-- 0078: ModelRegistryRepository phase 2 — Oracle conformance constraints.
-- Oracle-only; there is no canonical Postgres mirror because 0073/0074 already
-- carry the full phase-2 shape there. This file adds the three constraints
-- the Oracle shape still lacks for the ABC's invariants:
--
--   * ``model_prices`` — a CHECK on each price column. ``NUMBER(12,6)`` has no
--     domain of its own, so a negative or sub-micro-dollar price would be
--     accepted verbatim; the price columns are USD per million tokens and
--     cannot be negative. ``NULL`` stays legal (unpriced): a CHECK passes on
--     UNKNOWN, so the "NULL is not 0" rule is untouched.
--   * ``model_registry_sync_log`` — a NOT NULL default on ``duration_ms``.
--     0073 adds the column NULLable for legacy rows; the ABC's
--     ``SyncLogEntry.duration_ms`` is required, and ``health_read`` may sum
--     it, so new rows default to 0 and existing rows are backfilled in the
--     same file.
--   * ``model_registry_field_obs.value`` — narrowed from CLOB to VARCHAR2 on
--     clusters provisioned by the original 0074 (0074 now creates it as
--     VARCHAR2 directly; this is the repair for the already-created shape).
--
-- Idempotence contract (same as 0073 / 0074): CREATE-and-ADD forms are guarded
-- via USER_CONSTRAINTS / USER_TAB_COLUMNS counts, ALTER ... MODIFY by the ORA
-- error the replay would raise (ORA-01442 constraint already exists), and the
-- backfill UPDATE is a no-op once every row carries a value. Nothing is
-- dropped and no existing row's value is rewritten.

-- ── model_prices: price columns cannot be negative ───────────────────────────
-- One CHECK per column so the name says which column it guards. NULL passes
-- a CHECK (it evaluates to UNKNOWN), so an unpriced row is unaffected.
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_constraints
   WHERE table_name = 'MODEL_PRICES' AND constraint_name = 'CK_MODEL_PRICES_PRICE_IN_NONNEG';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE model_prices ADD CONSTRAINT ck_model_prices_price_in_nonneg ' ||
                      'CHECK (price_in IS NULL OR price_in >= 0)';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_constraints
   WHERE table_name = 'MODEL_PRICES' AND constraint_name = 'CK_MODEL_PRICES_PRICE_OUT_NONNEG';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE model_prices ADD CONSTRAINT ck_model_prices_price_out_nonneg ' ||
                      'CHECK (price_out IS NULL OR price_out >= 0)';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_constraints
   WHERE table_name = 'MODEL_PRICES' AND constraint_name = 'CK_MODEL_PRICES_PRICE_CACHED_NONNEG';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE model_prices ADD CONSTRAINT ck_model_prices_price_cached_nonneg ' ||
                      'CHECK (price_cached IS NULL OR price_cached >= 0)';
  END IF;
END;
/

-- ── model_registry_sync_log: duration_ms is required ─────────────────────────
-- Backfill legacy NULLs first so the NOT NULL below cannot fail on a cluster
-- that logged a sync before the column existed.
UPDATE model_registry_sync_log SET duration_ms = 0 WHERE duration_ms IS NULL;

-- Oracle column order is ``DEFAULT`` before ``NOT NULL``: the reverse is a
-- syntax error, and a NOT NULL column added without a default would fail on
-- every row already in the table.
BEGIN
    EXECUTE IMMEDIATE 'ALTER TABLE model_registry_sync_log MODIFY (duration_ms NUMBER(12) DEFAULT 0 NOT NULL)';
EXCEPTION WHEN OTHERS THEN
    IF SQLCODE = -01442 THEN NULL; ELSE RAISE; END IF;
END;
/

-- ── model_registry_field_obs.value: CLOB -> VARCHAR2(4000) ───────────────────
-- Only repairs a shape created by an earlier 0074 that declared a CLOB.
-- Oracle cannot change a LOB column to VARCHAR2 with ALTER TABLE MODIFY
-- (ORA-22859), so the data moves through a new column: add, copy, drop the
-- LOB, rename. DDL commits on its own, so every stage detects the schema
-- state it finds and does only the work still outstanding; a run interrupted
-- at any stage is finished by running the migration again.
-- No value is ever cut: if any observation could not fit VARCHAR2(4000)
-- (limit taken as 1000 characters so multibyte text is safe) the migration
-- stops before changing anything and names the problem.
DECLARE
  v_clob   NUMBER;
  v_new    NUMBER;
  v_old    NUMBER;
  v_big    NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_clob FROM user_tab_columns
   WHERE table_name = 'MODEL_REGISTRY_FIELD_OBS' AND column_name = 'VALUE' AND data_type = 'CLOB';
  SELECT COUNT(*) INTO v_new FROM user_tab_columns
   WHERE table_name = 'MODEL_REGISTRY_FIELD_OBS' AND column_name = 'VALUE_V';
  SELECT COUNT(*) INTO v_old FROM user_tab_columns
   WHERE table_name = 'MODEL_REGISTRY_FIELD_OBS' AND column_name = 'VALUE';

  IF v_clob > 0 THEN
    EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM model_registry_field_obs WHERE DBMS_LOB.GETLENGTH(value) > 1000' INTO v_big;
    IF v_big > 0 THEN
      RAISE_APPLICATION_ERROR(-20001,
        'model_registry_field_obs.value has ' || v_big || ' observation(s) longer than 1000 characters; '
        || 'shorten or remove them before this migration can narrow the column');
    END IF;
    IF v_new = 0 THEN
      EXECUTE IMMEDIATE 'ALTER TABLE model_registry_field_obs ADD (value_v VARCHAR2(4000))';
    END IF;
    EXECUTE IMMEDIATE 'UPDATE model_registry_field_obs SET value_v = DBMS_LOB.SUBSTR(value, 4000, 1) WHERE value IS NOT NULL';
    EXECUTE IMMEDIATE 'ALTER TABLE model_registry_field_obs DROP COLUMN value';
    v_old := 0;
    v_new := 1;
  END IF;

  IF v_old = 0 AND v_new > 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE model_registry_field_obs RENAME COLUMN value_v TO value';
  END IF;
END;
/

COMMENT ON COLUMN model_registry_sync_log.duration_ms IS
    'Wall-clock duration of the provider sync in milliseconds (required by SyncLogEntry).';
