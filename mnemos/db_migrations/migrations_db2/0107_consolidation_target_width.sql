--#SET TERMINATOR @
-- Widen the existing column in place, preserving its data and dependencies.
-- Db2 revalidates dependent views and triggers after the alteration.
BEGIN
  IF EXISTS (SELECT 1 FROM SYSCAT.COLUMNS
              WHERE TABSCHEMA = CURRENT SCHEMA AND TABNAME = 'MEMORIES'
                AND COLNAME = 'CONSOLIDATED_INTO' AND TYPENAME = 'VARCHAR'
                AND COALESCE(STRINGUNITSLENGTH, LENGTH) < 100) THEN
    EXECUTE IMMEDIATE 'ALTER TABLE memories ALTER COLUMN consolidated_into SET DATA TYPE VARCHAR(100)';
  END IF;
END@

-- A replay must finish a pending reorganization even if the width is already 100.
BEGIN
  IF EXISTS (SELECT 1 FROM TABLE(SYSPROC.ADMIN_GET_TAB_INFO(CURRENT SCHEMA, 'MEMORIES')) AS t
              WHERE t.REORG_PENDING = 'Y') THEN
    EXECUTE IMMEDIATE 'CALL SYSPROC.ADMIN_CMD(''REORG TABLE memories'')';
  END IF;
END@
