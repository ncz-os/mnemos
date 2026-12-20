-- migration: 0090_session_memory_injections_message_relevance
-- target:    MariaDB 11.7+
-- purpose:   session_memory_injections parity with the MySQL table: the
--            message_id link to the session message that carried the
--            injection, and the nullable relevance_score. The shared
--            insert in mnemos/persistence/mysql_sessions.py writes both
--            columns on MySQL and MariaDB alike, so an install created
--            before the MariaDB inline DDL carried them needs this
--            additive upgrade. Fresh installs get both columns from the
--            inline CREATE TABLE; MariadbBackend.open() also backfills
--            them on every open.
--
-- MariaDB supports ADD COLUMN IF NOT EXISTS, so replaying this file on
-- an already-migrated database is a no-op. Nothing is dropped or
-- rewritten.

ALTER TABLE session_memory_injections ADD COLUMN IF NOT EXISTS message_id VARCHAR(64) COLLATE utf8mb4_unicode_ci NULL;
ALTER TABLE session_memory_injections ADD COLUMN IF NOT EXISTS relevance_score DOUBLE NULL;
