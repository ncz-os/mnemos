-- 0079: MORPHEUS run leases — Oracle physical shape.
-- Mirror of the SQLite morpheus_run_leases table (see
-- migrations_sqlite/migrations_v7_7_morpheus_run_leases_sqlite.sql)
-- for what the table holds and why. Queued-execution SQL for this
-- engine arrives in a later slice.
--
-- Additive and replay-safe: the table is created only when it does not
-- exist and the index only when its name is absent. Nothing is dropped or
-- rewritten. The guard uses USER_TABLES / USER_INDEXES counts.
-- ---------------------------------------------------------------------------

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'MORPHEUS_RUN_LEASES';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE morpheus_run_leases (
        run_id     VARCHAR2(36) NOT NULL,
        owner      VARCHAR2(255) NOT NULL,
        token      VARCHAR2(64) NOT NULL,
        expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
        CONSTRAINT pk_morpheus_run_leases PRIMARY KEY (run_id)
      )
    ]';
  END IF;

  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name = 'IDX_MORPHEUS_RUN_LEASES_EXPIRY';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_morpheus_run_leases_expiry ON morpheus_run_leases (expires_at)';
  END IF;
END;
/
