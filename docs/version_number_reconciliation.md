# Repeated version numbers on Oracle and Db2

On MySQL, MariaDB, Oracle, and Db2, a schema upgrade records version 1 from the
current row for each memory without stored versions. The upgrade preserves
deletion state, includes archived rows, and leaves existing version numbers
in place.

Migration `0100_memory_versions_branch_number` adds a unique index on
`memory_versions (memory_id, branch, version_num)`. When the table already
repeats a number, the migration leaves the index out and the server logs an
error at every start that names the first repeated number. The migration
counts all stored rows, including soft-deleted rows and versions excluded
by the caller's visibility filters. A numbered read or diff returns HTTP 409
when more than one undeleted row is visible for a requested number. It can succeed
when only one row matches each number. History lists can show multiple
visible rows with the same number. Use the query in step 3 to verify
uniqueness across the whole table.

To install the index, give each repeated row a number of its own. Row ids do not
change, so parent links and branch heads stay valid.

1. Stop the server and back up the database.
2. Oracle and Db2 accept a row without a branch name. Give such rows the main
   branch first:

   ```sql
   UPDATE memory_versions SET branch = 'main' WHERE branch IS NULL;
   ```

3. List the repeated rows:

   ```sql
   SELECT v.memory_id, v.branch, v.version_num, v.id, v.parent_version_id, v.snapshot_at
     FROM memory_versions v
     JOIN (SELECT memory_id, branch, version_num FROM memory_versions
            GROUP BY memory_id, branch, version_num HAVING COUNT(*) > 1) r
       ON r.memory_id = v.memory_id
      AND (r.branch = v.branch OR (r.branch IS NULL AND v.branch IS NULL))
      AND (r.version_num = v.version_num OR (r.version_num IS NULL AND v.version_num IS NULL))
    ORDER BY v.memory_id, v.branch, v.version_num, v.snapshot_at;
   ```

4. For each repeated number, keep it on the row that the later versions descend
   from (follow `parent_version_id` from the branch head). Give every other row
   the next free number of its branch:

   ```sql
   UPDATE memory_versions
      SET version_num = (SELECT COALESCE(MAX(x.version_num), 0) + 1 FROM memory_versions x
                          WHERE x.memory_id = '<memory>' AND x.branch = '<branch>')
    WHERE id = '<version id>';
   ```

   Rows with `deleted_at` set count as well: they keep their numbers.
5. The head of each branch you changed must still have the highest number,
   because readers that rebuild a head take the highest one. If it does not,
   give the head row the next free number with the same statement.
6. Run the list of step 3 again; it must return no row. Then commit and start
   the server. The migration runs again on start and creates
   the index; the error is no longer logged.
