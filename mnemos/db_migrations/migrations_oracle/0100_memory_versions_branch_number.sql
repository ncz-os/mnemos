-- migration: 0100_memory_versions_branch_number
-- target:    Oracle 23ai
-- purpose:   one version number per branch of a memory, as SQLite, MySQL and
--            MariaDB already require. The server also checks this on every
--            write, so a database that holds repeated numbers keeps working:
--            the index is then left out, and is added on a later start once
--            the repeated rows have been resolved.
-- replay:    the index is created only when the catalog does not list it.
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name = 'UX_MV_BRANCH_NUMBER';
  IF v_count = 0 THEN
    SELECT COUNT(*) INTO v_count FROM (
      SELECT memory_id FROM memory_versions
       GROUP BY memory_id, branch, version_num HAVING COUNT(*) > 1);
    IF v_count = 0 THEN
      EXECUTE IMMEDIATE 'CREATE UNIQUE INDEX ux_mv_branch_number ON memory_versions (memory_id, branch, version_num)';
    END IF;
  END IF;
END;
/
