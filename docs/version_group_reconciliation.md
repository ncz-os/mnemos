# Groups of older versions after an upgrade

A version is read through a group only when that group is known to be the one
the version was taken under. For versions that exist at the upgrade this cannot
be established from the store, so migration `0101_memory_version_groups_cleared`
removes the group from every version once, on PostgreSQL, SQLite, Oracle and
Db2.

After it, a version from before the upgrade is read by its owner, by holders of
an access grant on the memory, and by everyone where its mode allows that. The
members of a group do not read it through the group. Current memories are not
affected, and new versions record their group. On MySQL and MariaDB, versions
that exist at the upgrade carry no group, and `0101` has nothing to change.

The removed values are kept in `memory_version_groups_cleared` (`version_id`,
`memory_id`, `group_id`). To put back a group you have verified, for example for
memories that never changed their group:

```sql
UPDATE memory_versions
   SET group_id = (SELECT c.group_id FROM memory_version_groups_cleared c
                    WHERE c.version_id = memory_versions.id
                      AND c.memory_id = memory_versions.memory_id)
 WHERE memory_id = '<memory>'
   AND EXISTS (SELECT 1 FROM memory_version_groups_cleared c
                WHERE c.version_id = memory_versions.id
                  AND c.memory_id = memory_versions.memory_id);
```

Check the versions of the memory first: a version whose owner, namespace or mode
differs from the later ones was probably taken under another group. Leave the
table in place when you are done, as it is also what tells the server that the
migration has run; its rows can be deleted.
