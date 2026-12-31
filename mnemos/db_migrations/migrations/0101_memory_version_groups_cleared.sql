-- migration: 0101_memory_version_groups_cleared
-- target:    PostgreSQL 16
-- purpose:   a group recorded on a version that exists at this point cannot
--            be verified against the group the version was taken under.
--            Every version gets no group once; its owner, the holders of an
--            access grant and, where the mode allows, everyone read it. The
--            former value is kept in memory_version_groups_cleared, from which
--            an operator can put back a group that is known to be right
--            (docs/version_group_reconciliation.md).
-- replay:    the table is created in the same statement that clears the groups,
--            so once it exists nothing is changed again.
DO $$
BEGIN
  IF to_regclass('memory_version_groups_cleared') IS NULL THEN
    -- No version may be added between the copy and the update.
    LOCK TABLE memory_versions IN SHARE ROW EXCLUSIVE MODE;
    CREATE TABLE memory_version_groups_cleared (
      version_id UUID PRIMARY KEY REFERENCES memory_versions(id) ON DELETE CASCADE,
      memory_id TEXT NOT NULL,
      group_id TEXT NOT NULL
    );
    INSERT INTO memory_version_groups_cleared (version_id, memory_id, group_id)
      SELECT id, memory_id, group_id FROM memory_versions WHERE group_id IS NOT NULL;
    UPDATE memory_versions SET group_id = NULL WHERE group_id IS NOT NULL;
  END IF;
END;
$$;
