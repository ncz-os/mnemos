--#SET TERMINATOR @
-- migration: 0101_memory_version_groups_cleared
-- target:    IBM Db2 12.1.x
-- purpose:   a group recorded on a version that exists at this point cannot
--            be verified against the group the version was taken under.
--            Every version gets no group once; its owner, the holders of an
--            access grant and, where the mode allows, everyone read it. The
--            former value is kept in memory_version_groups_cleared, from which
--            an operator can put back a group that is known to be right
--            (docs/version_group_reconciliation.md).
-- replay:    Db2 commits this file as one unit, so once the table exists the
--            groups have been cleared and nothing is changed again. The
--            foreign key is added by its own step, also to a table that was
--            made without it: a kept value goes when its version is deleted,
--            as on the other engines.
BEGIN
  IF NOT EXISTS (SELECT 1 FROM SYSCAT.TABLES WHERE TABSCHEMA = CURRENT SCHEMA
                 AND TABNAME = 'MEMORY_VERSION_GROUPS_CLEARED') THEN
    -- No version may be added between the copy and the update.
    EXECUTE IMMEDIATE 'LOCK TABLE memory_versions IN EXCLUSIVE MODE';
    EXECUTE IMMEDIATE 'CREATE TABLE memory_version_groups_cleared (version_id VARCHAR(100) NOT NULL PRIMARY KEY, memory_id VARCHAR(100) NOT NULL, group_id VARCHAR(255) NOT NULL)';
    EXECUTE IMMEDIATE 'INSERT INTO memory_version_groups_cleared (version_id, memory_id, group_id) SELECT id, memory_id, group_id FROM memory_versions WHERE group_id IS NOT NULL';
    EXECUTE IMMEDIATE 'UPDATE memory_versions SET group_id = NULL WHERE group_id IS NOT NULL';
  END IF;
END@

BEGIN
  IF NOT EXISTS (SELECT 1 FROM SYSCAT.REFERENCES WHERE TABSCHEMA = CURRENT SCHEMA
                 AND TABNAME = 'MEMORY_VERSION_GROUPS_CLEARED') THEN
    EXECUTE IMMEDIATE 'DELETE FROM memory_version_groups_cleared c WHERE NOT EXISTS (SELECT 1 FROM memory_versions v WHERE v.id = c.version_id)';
    EXECUTE IMMEDIATE 'ALTER TABLE memory_version_groups_cleared ADD CONSTRAINT fk_mv_groups_cleared FOREIGN KEY (version_id) REFERENCES memory_versions (id) ON DELETE CASCADE';
  END IF;
END@
