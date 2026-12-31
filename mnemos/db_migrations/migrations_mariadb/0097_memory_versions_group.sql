-- 0097: group column on memory_versions (MariaDB).
-- Version reads decide group access from the group recorded on the version
-- itself, as PostgreSQL, SQLite, Oracle and Db2 do (their migration 0048).
-- Versions that exist when the column is added carry no group: their owner,
-- and holders of an access grant on the memory, read them.
--
-- ADD COLUMN IF NOT EXISTS is not available on every supported server, so
-- each step is prepared from its own information_schema probe. Neither step
-- writes a row, so a replay never changes a recorded group.
SET @mv_group_column = (
    SELECT COUNT(*) FROM information_schema.COLUMNS
     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'memory_versions'
       AND COLUMN_NAME = 'group_id'
);
SET @mv_group_step = IF(
    @mv_group_column = 0,
    'ALTER TABLE memory_versions ADD COLUMN group_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL',
    'DO 0'
);
PREPARE mv_group_stmt FROM @mv_group_step;
EXECUTE mv_group_stmt;
DEALLOCATE PREPARE mv_group_stmt;

SET @mv_group_index = (
    SELECT COUNT(*) FROM information_schema.STATISTICS
     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'memory_versions'
       AND INDEX_NAME = 'idx_mv_group'
);
SET @mv_group_step = IF(
    @mv_group_index = 0,
    'CREATE INDEX idx_mv_group ON memory_versions (group_id)',
    'DO 0'
);
PREPARE mv_group_stmt FROM @mv_group_step;
EXECUTE mv_group_stmt;
DEALLOCATE PREPARE mv_group_stmt;
