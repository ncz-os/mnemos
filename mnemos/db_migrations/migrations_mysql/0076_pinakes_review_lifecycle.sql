-- 0075: PINAKES review lifecycle — MySQL physical shape.
-- Mirror of migrations/0075_pinakes_review_lifecycle.sql (canonical PG); see
-- that file for what the tables hold and why they arrive from a numbered
-- migration rather than from 0001_core_schema.sql.
--
-- Additive and replay-safe: both tables are created with IF NOT EXISTS and
-- the indexes are declared inline in the table definition. MySQL 8 (as
-- opposed to MariaDB) has no IF NOT EXISTS on a standalone CREATE INDEX, and
-- CREATE TABLE IF NOT EXISTS already makes the whole table, indexes and
-- constraints included, idempotent — the same convention as 0043_memory_acl.
CREATE TABLE IF NOT EXISTS pinakes_review (
  namespace      VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  slug           VARCHAR(255) NOT NULL,
  state          VARCHAR(16)  NOT NULL DEFAULT 'draft',
  content_hash   VARCHAR(64)  NULL,
  confidence     DOUBLE       NOT NULL DEFAULT 0.5,
  revision       BIGINT       NOT NULL DEFAULT 1,
  reviewer       VARCHAR(255) NULL,
  invalidated_at DATETIME(6)  NULL,
  updated_at     DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (namespace, slug),
  KEY idx_pinakes_review_state (namespace, state),
  CONSTRAINT ck_pinakes_review_state
      CHECK (state IN ('draft', 'verified', 'published')),
  CONSTRAINT ck_pinakes_review_confidence
      CHECK (confidence >= 0 AND confidence <= 1)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS pinakes_review_rejections (
  id          BIGINT       NOT NULL AUTO_INCREMENT,
  namespace   VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  slug        VARCHAR(255) NOT NULL,
  revision    BIGINT       NOT NULL,
  reason      VARCHAR(64)  NOT NULL,
  detail      TEXT         NULL,
  rejected_by VARCHAR(255) NULL,
  created_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (id),
  KEY idx_pinakes_review_rejections_slug (namespace, slug, revision)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
