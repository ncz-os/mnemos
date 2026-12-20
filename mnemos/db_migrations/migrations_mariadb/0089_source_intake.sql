-- 0089: source-intake tables for MySQL.
-- Canonical instants remain fixed-width TEXT; explicit collations keep
-- every textual key and filter independent of the server default.
CREATE TABLE IF NOT EXISTS intake_sources (
    source_id VARCHAR(128) COLLATE utf8mb4_unicode_ci NOT NULL PRIMARY KEY,
    connector VARCHAR(64) COLLATE utf8mb4_unicode_ci NOT NULL,
    config TEXT COLLATE utf8mb4_unicode_ci NOT NULL,
    namespace VARCHAR(128) COLLATE utf8mb4_unicode_ci NOT NULL,
    owner_id VARCHAR(128) COLLATE utf8mb4_unicode_ci NOT NULL,
    created_at CHAR(27) COLLATE utf8mb4_unicode_ci NOT NULL,
    enabled TINYINT(1) NOT NULL DEFAULT 1,
    schedule_minutes INT NULL,
    last_pull_at CHAR(27) COLLATE utf8mb4_unicode_ci NULL,
    last_content_hash CHAR(64) COLLATE utf8mb4_unicode_ci NULL,
    last_status VARCHAR(64) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'registered',
    failure_count INT NOT NULL DEFAULT 0,
    last_error VARCHAR(128) COLLATE utf8mb4_unicode_ci NULL,
    KEY idx_intake_sources_namespace_created (namespace, enabled, created_at, source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS intake_hashes (
    content_hash CHAR(64) COLLATE utf8mb4_unicode_ci NOT NULL PRIMARY KEY,
    memory_id VARBINARY(64) NOT NULL,
    source_id VARCHAR(128) COLLATE utf8mb4_unicode_ci NOT NULL,
    recorded_at CHAR(27) COLLATE utf8mb4_unicode_ci NOT NULL,
    last_seen_at CHAR(27) COLLATE utf8mb4_unicode_ci NOT NULL,
    KEY idx_intake_hashes_last_seen (last_seen_at, content_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
