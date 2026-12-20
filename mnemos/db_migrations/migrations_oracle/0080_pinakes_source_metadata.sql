-- 0080: PINAKES review — the source trust metadata column (Oracle).
-- Mirror of migrations/0080_pinakes_source_metadata.sql (canonical PG); see that
-- file for what the column holds and why it arrives from a separate additive
-- migration rather than from 0075_pinakes_review_lifecycle.sql.
--
-- The JSON document is stored as CLOB text, the same way every engine carries
-- it, so the neutral adapter reads one shape per backend. Oracle has no
-- ``ADD COLUMN IF NOT EXISTS``, so idempotence comes from a catalog lookup:
-- USER_TAB_COLUMNS is counted for the column before the ALTER runs, making a
-- replay a no-op. Nothing is dropped or rewritten.
-- ---------------------------------------------------------------------------

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count
    FROM user_tab_columns
   WHERE table_name = 'PINAKES_REVIEW' AND column_name = 'SOURCE_METADATA';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE pinakes_review ADD (source_metadata CLOB)';
  END IF;
END;
/
