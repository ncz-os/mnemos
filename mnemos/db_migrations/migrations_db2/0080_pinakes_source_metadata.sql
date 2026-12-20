--#SET TERMINATOR @
-- 0080: PINAKES review — the source trust metadata column (IBM Db2 12.1).
-- Mirror of migrations/0080_pinakes_source_metadata.sql (canonical PG); see that
-- file for what the column holds and why it arrives from a separate additive
-- migration rather than from 0075_pinakes_review_lifecycle.sql.
--
-- The JSON document is stored as CLOB text, the same way every engine carries
-- it, so the neutral adapter reads one shape per backend. The runner splits on
-- `@`, and Db2 has no ``ADD COLUMN IF NOT EXISTS``, so idempotence comes from a
-- continue handler for the duplicate-column SQLSTATE (42711) in addition to the
-- SYSCAT.COLUMNS lookup: a replayed ALTER is a no-op either way. Nothing is
-- dropped or rewritten.
-- ---------------------------------------------------------------------------

BEGIN
  DECLARE v_count INTEGER DEFAULT 0;
  SELECT COUNT(*) INTO v_count
    FROM SYSCAT.COLUMNS
   WHERE TABSCHEMA = CURRENT SCHEMA
     AND TABNAME = 'PINAKES_REVIEW' AND COLNAME = 'SOURCE_METADATA';
  IF v_count = 0 THEN
    BEGIN
      DECLARE CONTINUE HANDLER FOR SQLSTATE '42711' BEGIN END;
      EXECUTE IMMEDIATE 'ALTER TABLE pinakes_review ADD COLUMN source_metadata CLOB';
    END;
  END IF;
END@
