-- migration: 0101_memory_version_groups_cleared
-- target:    SQLite
-- purpose:   a group recorded on a version that exists at this point cannot
--            be verified against the group the version was taken under.
--            Every version gets no group once; its owner, the holders of an
--            access grant and, where the mode allows, everyone read it. The
--            former value is kept in memory_version_groups_cleared, from which
--            an operator can put back a group that is known to be right
--            (docs/version_group_reconciliation.md).
-- replay:    schema_marker is written in the same transaction, and the loader
--            skips a file it lists. Two processes can both pass that test, so
--            the copy and the update look for the marker again once they hold
--            the write lock.
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS memory_version_groups_cleared (
  version_id TEXT PRIMARY KEY REFERENCES memory_versions(id) ON DELETE CASCADE,
  memory_id TEXT NOT NULL,
  group_id TEXT NOT NULL
);
INSERT OR IGNORE INTO memory_version_groups_cleared (version_id, memory_id, group_id)
  SELECT id, memory_id, group_id FROM memory_versions WHERE group_id IS NOT NULL
     AND NOT EXISTS (SELECT 1 FROM schema_marker
                      WHERE name = '0101_memory_version_groups_cleared.sql' AND applied = 1);
UPDATE memory_versions SET group_id = NULL WHERE group_id IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM schema_marker
                    WHERE name = '0101_memory_version_groups_cleared.sql' AND applied = 1);
INSERT OR REPLACE INTO schema_marker(name,applied) VALUES('0101_memory_version_groups_cleared.sql',1);
COMMIT;
