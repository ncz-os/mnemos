-- 0082: PINAKES compiled-record schema — MySQL physical shape.
--
-- Mirror of migrations/0082_pinakes_compiled_records.sql (canonical PG); see
-- that file for what the tables hold and why they arrive from a numbered
-- migration rather than from 0076_pinakes_review_lifecycle.sql.
--
-- Additive and replay-safe: every table is created with IF NOT EXISTS and
-- the indexes are declared inline in the table definition. MySQL 8 (as
-- opposed to MariaDB) has no IF NOT EXISTS on a standalone CREATE INDEX,
-- and CREATE TABLE IF NOT EXISTS already makes the whole table, indexes
-- and constraints included, idempotent — the same convention as
-- 0043_memory_acl and 0076_pinakes_review_lifecycle.
--
-- JSON documents ride in MySQL's native JSON columns, the same shape the
-- MariaDB mirror keeps as LONGTEXT: the neutral adapter stores canonical
-- JSON text and parses whatever the driver hands back. Timestamps are
-- DATETIME(6) with the session pinned to UTC at open() time, matching the
-- rest of the MySQL-family schema.

CREATE TABLE IF NOT EXISTS pinakes_records (
  namespace       VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  slug            VARCHAR(255) NOT NULL,
  subject         VARCHAR(512) NULL,
  gist            TEXT         NULL,
  body            MEDIUMTEXT   NULL,
  entities        JSON         NOT NULL DEFAULT (JSON_ARRAY()),
  valid_from      DATETIME(6)  NULL,
  valid_until     DATETIME(6)  NULL,
  confidence      DOUBLE       NOT NULL DEFAULT 0.5,
  state           VARCHAR(16)  NOT NULL DEFAULT 'compiled',
  stale_at        DATETIME(6)  NULL,
  revision        BIGINT       NOT NULL DEFAULT 1,
  content_hash    VARCHAR(64)  NULL,
  permission      JSON         NULL,
  compiler_version VARCHAR(64) NULL,
  compiled_at     DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  updated_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  PRIMARY KEY (namespace, slug),
  KEY idx_pinakes_records_state (namespace, state),
  KEY idx_pinakes_records_stale (namespace, stale_at),
  CONSTRAINT ck_pinakes_records_state
      CHECK (state IN ('candidate', 'compiled', 'verified', 'published', 'stale', 'quarantined')),
  CONSTRAINT ck_pinakes_records_confidence
      CHECK (confidence >= 0 AND confidence <= 1)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS pinakes_record_claims (
  namespace         VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  slug              VARCHAR(255) NOT NULL,
  claim_index       INT          NOT NULL,
  claim_text        MEDIUMTEXT   NOT NULL,
  source_memory_ids JSON         NOT NULL DEFAULT (JSON_ARRAY()),
  quote             MEDIUMTEXT   NULL,
  source_span       TEXT         NULL,
  quote_hash        VARCHAR(64)  NULL,
  source_hashes     JSON         NOT NULL DEFAULT (JSON_ARRAY()),
  PRIMARY KEY (namespace, slug, claim_index),
  KEY idx_pinakes_record_claims_slug (namespace, slug)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS pinakes_record_sources (
  namespace        VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  slug             VARCHAR(255) NOT NULL,
  source_memory_id VARCHAR(128) NOT NULL,
  source_version   BIGINT       NULL,
  content_hash     VARCHAR(64)  NULL,
  permission       JSON         NULL,
  vault_state      VARCHAR(16)  NULL,
  compiled_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (namespace, slug, source_memory_id),
  KEY idx_pinakes_record_sources_source (source_memory_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
