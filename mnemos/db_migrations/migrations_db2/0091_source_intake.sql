-- 0091: source-intake tables for Db2 (bounded character columns).
CREATE TABLE intake_sources (
    source_id VARCHAR(256) NOT NULL PRIMARY KEY,
    connector VARCHAR(128) NOT NULL,
    config CLOB(1M) NOT NULL,
    namespace VARCHAR(256) NOT NULL,
    owner_id VARCHAR(256) NOT NULL,
    created_at VARCHAR(27) NOT NULL,
    enabled SMALLINT DEFAULT 1 NOT NULL,
    schedule_minutes INTEGER,
    last_pull_at VARCHAR(27),
    last_content_hash VARCHAR(64),
    last_status VARCHAR(64) DEFAULT 'registered' NOT NULL,
    failure_count INTEGER DEFAULT 0 NOT NULL,
    last_error VARCHAR(64)
);
CREATE INDEX idx_intake_sources_ns_created ON intake_sources(namespace, enabled, created_at, source_id);
CREATE TABLE intake_hashes (
    content_hash VARCHAR(64) NOT NULL PRIMARY KEY,
    memory_id VARBINARY(64) NOT NULL,
    source_id VARCHAR(256) NOT NULL,
    recorded_at VARCHAR(27) NOT NULL,
    last_seen_at VARCHAR(27) NOT NULL
);
CREATE INDEX idx_intake_hashes_last_seen ON intake_hashes(last_seen_at, content_hash);
CREATE TABLE intake_fences (fence_key VARCHAR(32) NOT NULL PRIMARY KEY);
MERGE INTO intake_fences t USING (VALUES 'source-intake') AS s(fence_key)
ON (t.fence_key = s.fence_key) WHEN NOT MATCHED THEN INSERT (fence_key) VALUES (s.fence_key);
MERGE INTO intake_fences t USING (VALUES 'source-intake-hashes') AS s(fence_key)
ON (t.fence_key = s.fence_key) WHEN NOT MATCHED THEN INSERT (fence_key) VALUES (s.fence_key);
