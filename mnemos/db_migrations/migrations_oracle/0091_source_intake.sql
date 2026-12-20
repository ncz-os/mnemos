-- 0091: source intake tables for Oracle.
-- Oracle compares VARCHAR2 in binary code-point order by default (NLS_COMP=LITERAL,
-- NLS_SORT=BINARY), the reference order, and rejects a per-column COLLATE clause
-- when MAX_STRING_SIZE=STANDARD, so no column declares a collation.
CREATE TABLE intake_sources (
    source_id VARCHAR2(256 CHAR) NOT NULL PRIMARY KEY,
    connector VARCHAR2(128 CHAR) NOT NULL,
    config CLOB NOT NULL,
    namespace VARCHAR2(256 CHAR) NOT NULL,
    owner_id VARCHAR2(256 CHAR) NOT NULL,
    created_at VARCHAR2(27 CHAR) NOT NULL,
    enabled NUMBER(1) DEFAULT 1 NOT NULL,
    schedule_minutes NUMBER(10),
    last_pull_at VARCHAR2(27 CHAR),
    last_content_hash VARCHAR2(64 CHAR),
    last_status VARCHAR2(64 CHAR) DEFAULT 'registered' NOT NULL,
    failure_count NUMBER(10) DEFAULT 0 NOT NULL,
    last_error VARCHAR2(64 CHAR)
);
CREATE INDEX idx_intake_sources_ns_created ON intake_sources(namespace, enabled, created_at, source_id);
CREATE TABLE intake_hashes (
    content_hash VARCHAR2(64 CHAR) NOT NULL PRIMARY KEY,
    memory_id RAW(64) NOT NULL,
    source_id VARCHAR2(256 CHAR) NOT NULL,
    recorded_at VARCHAR2(27 CHAR) NOT NULL,
    last_seen_at VARCHAR2(27 CHAR) NOT NULL
);
CREATE INDEX idx_intake_hashes_last_seen ON intake_hashes(last_seen_at, content_hash);
CREATE TABLE intake_fences (fence_key VARCHAR2(32 CHAR) NOT NULL PRIMARY KEY);
MERGE INTO intake_fences t USING (SELECT 'source-intake' fence_key FROM dual) s
ON (t.fence_key = s.fence_key) WHEN NOT MATCHED THEN INSERT (fence_key) VALUES (s.fence_key);
MERGE INTO intake_fences t USING (SELECT 'source-intake-hashes' fence_key FROM dual) s
ON (t.fence_key = s.fence_key) WHEN NOT MATCHED THEN INSERT (fence_key) VALUES (s.fence_key);
