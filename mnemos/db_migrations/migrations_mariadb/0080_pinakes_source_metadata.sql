-- 0080: PINAKES review — the source trust metadata column (MariaDB).
-- Mirror of migrations/0080_pinakes_source_metadata.sql (canonical PG); see that
-- file for what the column holds and why it arrives from a separate additive
-- migration rather than from 0075_pinakes_review_lifecycle.sql.
--
-- The JSON document is stored as LONGTEXT, the shape MariaDB's JSON alias is
-- an alias of, so the neutral adapter reads one shape per backend. MariaDB has
-- no ``ADD COLUMN IF NOT EXISTS``, so idempotence is decided by the database:
-- a PREPARE of the ALTER runs only when information_schema reports the column
-- absent, and the setup statements are no-ops of themselves. Nothing is
-- dropped or rewritten.
SET @ddl = (
  SELECT IF(
    COUNT(*) = 0,
    'ALTER TABLE pinakes_review ADD COLUMN source_metadata LONGTEXT COLLATE utf8mb4_unicode_ci NULL',
    'DO 0'
  )
  FROM information_schema.columns
  WHERE table_schema = DATABASE()
    AND table_name = 'pinakes_review'
    AND column_name = 'source_metadata'
);
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
