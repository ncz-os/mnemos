-- Widen memories.consolidated_into to hold a full memory id (VARCHAR2(100)).
-- Idempotent guard: alter only while the column is narrower.
DECLARE
  n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM user_tab_columns
   WHERE table_name = 'MEMORIES' AND column_name = 'CONSOLIDATED_INTO' AND char_length < 100;
  IF n > 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE memories MODIFY (consolidated_into VARCHAR2(100))';
  END IF;
END;
/
