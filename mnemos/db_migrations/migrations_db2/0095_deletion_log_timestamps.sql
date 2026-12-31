--#SET TERMINATOR @
-- deletion_log time columns carry time of day at microsecond precision.
-- Each step looks at the catalog first, so a replay or a database whose
-- columns already hold timestamps is left untouched, and a run that stopped
-- part-way is completed by the next one. The two conversion blocks accept
-- 42501 on DROP DEFAULT or SET DATA TYPE. Date columns still present at
-- startup limit deletion reads to requests without time bounds. Catalog
-- reads, SET DEFAULT, ADMIN_GET_TAB_INFO and any required REORG must succeed.
BEGIN
  DECLARE v_plain_date INTEGER DEFAULT 0;
  SELECT COUNT(*) INTO v_plain_date FROM SYSCAT.COLUMNS
    WHERE TABNAME = 'DELETION_LOG'
      AND TABSCHEMA = CURRENT SCHEMA
      AND COLNAME = 'EXECUTED_AT'
      AND TYPENAME = 'DATE';
  IF v_plain_date > 0 THEN
    BEGIN
      DECLARE EXIT HANDLER FOR SQLSTATE '42501' BEGIN END;
      EXECUTE IMMEDIATE 'ALTER TABLE deletion_log ALTER COLUMN executed_at SET DATA TYPE TIMESTAMP(6)';
    END;
  END IF;
END@

BEGIN
  DECLARE v_plain_date INTEGER DEFAULT 0;
  DECLARE v_has_default INTEGER DEFAULT 0;
  SELECT COUNT(*), COUNT(DEFAULT) INTO v_plain_date, v_has_default FROM SYSCAT.COLUMNS
    WHERE TABNAME = 'DELETION_LOG'
      AND TABSCHEMA = CURRENT SCHEMA
      AND COLNAME = 'REQUESTED_AT'
      AND TYPENAME = 'DATE';
  IF v_plain_date > 0 THEN
    BEGIN
      DECLARE EXIT HANDLER FOR SQLSTATE '42501' BEGIN END;
      IF v_has_default > 0 THEN
        EXECUTE IMMEDIATE 'ALTER TABLE deletion_log ALTER COLUMN requested_at DROP DEFAULT';
      END IF;
      EXECUTE IMMEDIATE 'ALTER TABLE deletion_log ALTER COLUMN requested_at SET DATA TYPE TIMESTAMP(6)';
    END;
  END IF;
END@

BEGIN
  DECLARE v_missing_default INTEGER DEFAULT 0;
  SELECT COUNT(*) INTO v_missing_default FROM SYSCAT.COLUMNS
    WHERE TABNAME = 'DELETION_LOG'
      AND TABSCHEMA = CURRENT SCHEMA
      AND COLNAME = 'REQUESTED_AT'
      AND TYPENAME = 'TIMESTAMP'
      AND DEFAULT IS NULL;
  IF v_missing_default > 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE deletion_log ALTER COLUMN requested_at SET DEFAULT CURRENT TIMESTAMP';
  END IF;
END@

BEGIN
  DECLARE v_pending INTEGER DEFAULT 0;
  SELECT COUNT(*) INTO v_pending
    FROM TABLE(SYSPROC.ADMIN_GET_TAB_INFO(CURRENT SCHEMA, 'DELETION_LOG')) AS t
    WHERE t.REORG_PENDING = 'Y';
  IF v_pending > 0 THEN
    EXECUTE IMMEDIATE 'CALL SYSPROC.ADMIN_CMD(''REORG TABLE deletion_log'')';
  END IF;
END@
