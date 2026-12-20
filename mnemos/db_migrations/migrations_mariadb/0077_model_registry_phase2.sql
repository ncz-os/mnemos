-- 0077: ModelRegistryRepository phase 2 — MariaDB physical shape.
--
-- MariaDB is wire-compatible with MySQL and the MySQL implementation is
-- shared, so the phase-2 tables are the MySQL mirror with two dialect
-- differences only:
--
--   * every ALTER carries the replay-safe column clause, so replaying the
--     ALTERs below is a no-op rather than error 1060;
--   * there is no JSON column type: ``curated_routing.rules`` is LONGTEXT
--     (the code writes canonical JSON text and parses it back).
--
-- Everything else — column names, nullability, the DECIMAL(20,6) price type,
-- ``NULL`` for an unknown price and never ``0`` — is identical on both
-- engines, so the startup provisioning path and the repository SQL are
-- shared (``_ensure_mysql_model_registry_schema``).

ALTER TABLE model_registry
  ADD COLUMN IF NOT EXISTS price_in DECIMAL(12,6) NULL;

ALTER TABLE model_registry
  ADD COLUMN IF NOT EXISTS price_out DECIMAL(12,6) NULL;

ALTER TABLE model_registry
  ADD COLUMN IF NOT EXISTS price_cached DECIMAL(12,6) NULL;

ALTER TABLE model_registry
  ADD COLUMN IF NOT EXISTS price_updated_at TIMESTAMP(6) NULL;

ALTER TABLE model_registry
  ADD COLUMN IF NOT EXISTS pricing_model VARCHAR(32) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'unknown';

ALTER TABLE model_registry
  ADD COLUMN IF NOT EXISTS band VARCHAR(16) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'standard';

ALTER TABLE model_registry
  ADD COLUMN IF NOT EXISTS alias_of VARCHAR(512) COLLATE utf8mb4_unicode_ci NULL;

CREATE TABLE IF NOT EXISTS model_prices (
  provider      VARCHAR(50)    NOT NULL,
  model_id      VARCHAR(512)   NOT NULL,
  pricing_model VARCHAR(32)    NOT NULL DEFAULT 'unknown',
  band          VARCHAR(16)    NOT NULL DEFAULT 'standard',
  price_in      DECIMAL(20,6)  NULL,
  price_out     DECIMAL(20,6)  NULL,
  price_cached  DECIMAL(20,6)  NULL,
  observed_at   TIMESTAMP(6)   NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (provider, model_id, pricing_model, band),
  INDEX idx_model_prices_model (provider, model_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS model_registry_field_obs (
  provider   VARCHAR(50)  NOT NULL,
  `field`    VARCHAR(128) NOT NULL,
  model_id   VARCHAR(512) NOT NULL,
  value      TEXT         NULL,
  source     VARCHAR(256) NOT NULL,
  fetched_at VARCHAR(64)  NOT NULL,
  PRIMARY KEY (provider, model_id, `field`),
  INDEX idx_model_registry_field_obs_source (source)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS model_benchmarks (
  provider   VARCHAR(50)   NOT NULL,
  model_id   VARCHAR(512)  NOT NULL,
  benchmark  VARCHAR(128)  NOT NULL,
  score      DECIMAL(20,6) NULL,
  source     VARCHAR(256)  NOT NULL,
  fetched_at VARCHAR(64)   NOT NULL,
  PRIMARY KEY (provider, model_id, benchmark)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Row ``version = 0`` is the serialization sentinel ``curated_routing_replace``
-- locks before it allocates the next version, so the table is never empty and
-- a fresh table still has a row to lock. Idempotent: replaying the migration
-- is a no-op. The read paths select ``WHERE version >= 1``, so the sentinel is
-- never surfaced as a curated layer.
CREATE TABLE IF NOT EXISTS curated_routing (
  version    INT          NOT NULL,
  rules      LONGTEXT     NOT NULL,
  note       TEXT         NULL,
  created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (version)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO curated_routing (version, rules, note, created_at)
    VALUES (0, '[]', NULL, CURRENT_TIMESTAMP(6))
    ON DUPLICATE KEY UPDATE version = version;

CREATE TABLE IF NOT EXISTS model_registry_health (
  backend         VARCHAR(32)  NOT NULL,
  model_count     INT          NOT NULL DEFAULT 0,
  priced_count    INT          NOT NULL DEFAULT 0,
  unpriced_count  INT          NOT NULL DEFAULT 0,
  curated_version INT          NOT NULL DEFAULT 0,
  last_sync_at    VARCHAR(64)  NULL,
  recorded_at     TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (backend)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
