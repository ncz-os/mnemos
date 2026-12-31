-- migration: 0101_memory_version_groups_cleared
-- target:    Oracle 23ai
-- purpose:   a group recorded on a version that exists at this point cannot
--            be verified against the group the version was taken under.
--            Every version gets no group once; its owner, the holders of an
--            access grant and, where the mode allows, everyone read it. The
--            former value is kept in memory_version_groups_cleared, from which
--            an operator can put back a group that is known to be right
--            (docs/version_group_reconciliation.md).
-- replay:    the primary key is added last. Until it exists a start repeats the
--            update for the copied rows; afterwards nothing is changed again.
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_constraints WHERE constraint_name = 'PK_MV_GROUPS_CLEARED';
  IF v_count = 0 THEN
    BEGIN
      EXECUTE IMMEDIATE 'CREATE TABLE memory_version_groups_cleared AS
        SELECT id AS version_id, memory_id, group_id FROM memory_versions WHERE group_id IS NOT NULL';
    EXCEPTION WHEN OTHERS THEN
      -- ORA-00955: an earlier or a concurrent start made the copy.
      IF SQLCODE != -955 THEN RAISE; END IF;
    END;
    EXECUTE IMMEDIATE 'UPDATE memory_versions SET group_id = NULL
      WHERE id IN (SELECT version_id FROM memory_version_groups_cleared)';
    EXECUTE IMMEDIATE 'DELETE FROM memory_version_groups_cleared c
      WHERE NOT EXISTS (SELECT 1 FROM memory_versions v WHERE v.id = c.version_id)';
    BEGIN
      EXECUTE IMMEDIATE 'ALTER TABLE memory_version_groups_cleared ADD (
        CONSTRAINT pk_mv_groups_cleared PRIMARY KEY (version_id),
        CONSTRAINT fk_mv_groups_cleared FOREIGN KEY (version_id)
          REFERENCES memory_versions (id) ON DELETE CASCADE)';
    EXCEPTION WHEN OTHERS THEN
      -- ORA-02260: a concurrent start finished first.
      IF SQLCODE != -2260 THEN RAISE; END IF;
    END;
  END IF;
END;
/
