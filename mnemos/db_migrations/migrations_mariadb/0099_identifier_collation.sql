-- 0099: case-sensitive tenant identifiers (MariaDB).
-- Owner, namespace, group and principal identifiers compare case-sensitively
-- on every engine. On this one they inherited a case-insensitive collation;
-- the users and groups tables already use utf8mb4_bin. The server applies the
-- same change on open to any of these columns that still needs it, so this
-- file is for operators who run migrations by hand. Running it again is safe.
-- Stop every API server and deletion worker of the previous version before this
-- change, whether the server or an operator applies it, and keep them stopped.
-- Before running it by hand, cancel, restore or complete every deletion request
-- in status requested, confirmed, sweep_verifying, soft_deleted or hard_deleting
-- with the previous version. Under the earlier collation a request also covers
-- the rows of names that differ from its target only in case, and after this
-- change it no longer does. The server checks this itself when it applies the
-- change and refuses to start while such rows exist; a change made by hand is
-- not checked.
-- The deletion log keeps the original spelling of each memory ID. The server
-- converts the remaining memory IDs and branch names on open, taking down
-- and restoring the foreign keys to memories.id around the change.
ALTER TABLE memories
    MODIFY COLUMN owner_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    MODIFY COLUMN namespace VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    MODIFY COLUMN group_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL;
ALTER TABLE memory_versions
    MODIFY COLUMN owner_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default',
    MODIFY COLUMN namespace VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default',
    MODIFY COLUMN group_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL;
ALTER TABLE memory_acl
    MODIFY COLUMN principal VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
ALTER TABLE kg_triples
    MODIFY COLUMN owner_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    MODIFY COLUMN namespace VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL;
ALTER TABLE state
    MODIFY COLUMN owner_id VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default',
    MODIFY COLUMN namespace VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default';
ALTER TABLE journal
    MODIFY COLUMN owner_id VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default',
    MODIFY COLUMN namespace VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default';
ALTER TABLE entities
    MODIFY COLUMN owner_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default',
    MODIFY COLUMN namespace VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default';
ALTER TABLE sessions
    MODIFY COLUMN user_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    MODIFY COLUMN namespace VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default';
ALTER TABLE graeae_consultations
    MODIFY COLUMN owner_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default',
    MODIFY COLUMN namespace VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default';
ALTER TABLE webhook_subscriptions
    MODIFY COLUMN owner_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default',
    MODIFY COLUMN namespace VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default';
ALTER TABLE deletion_log
    MODIFY COLUMN memory_id VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    MODIFY COLUMN owner_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    MODIFY COLUMN namespace VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL;
ALTER TABLE deletion_requests
    MODIFY COLUMN target_user_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    MODIFY COLUMN target_namespace VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL;
ALTER TABLE intake_sources
    MODIFY COLUMN owner_id VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    MODIFY COLUMN namespace VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
ALTER TABLE memory_compressed_variants
    MODIFY COLUMN owner_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default';
ALTER TABLE memory_compression_candidates
    MODIFY COLUMN owner_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default';
ALTER TABLE memory_compression_queue
    MODIFY COLUMN owner_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
ALTER TABLE memory_retrieval_weight_transitions
    MODIFY COLUMN owner_id VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    MODIFY COLUMN namespace VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
ALTER TABLE morpheus_runs
    MODIFY COLUMN namespace VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL;
ALTER TABLE pinakes_schedule_audit
    MODIFY COLUMN namespace VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
ALTER TABLE pinakes_schedule_claims
    MODIFY COLUMN namespace VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
