--#SET TERMINATOR @
-- 0079: MORPHEUS run leases — IBM Db2 12.1 native dialect.
-- Mirror of the SQLite morpheus_run_leases table (see
-- migrations_sqlite/migrations_v7_7_morpheus_run_leases_sqlite.sql)
-- for what the table holds and why. Queued-execution SQL for this
-- engine arrives in a later slice.
--
-- Additive and replay-safe: the guard is a continue handler for the
-- object-exists SQLSTATE (42710), so re-running the file is a no-op.
-- ---------------------------------------------------------------------------

BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE '
    CREATE TABLE morpheus_run_leases (
      run_id     VARCHAR(36)  NOT NULL,
      owner      VARCHAR(255) NOT NULL,
      token      VARCHAR(64)  NOT NULL,
      expires_at TIMESTAMP(6) NOT NULL,
      CONSTRAINT pk_morpheus_run_leases PRIMARY KEY (run_id)
    )
  ';
END@

BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE '
    CREATE INDEX idx_morpheus_run_leases_expiry
      ON morpheus_run_leases (expires_at)
  ';
END@
