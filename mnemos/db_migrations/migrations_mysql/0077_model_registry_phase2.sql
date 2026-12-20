-- 0077: ModelRegistryRepository phase 2 — MySQL physical shape.
--
-- The MySQL ``model_registry`` table predates the registry contract and was
-- priced through the legacy ``input_cost_per_mtok`` / ``output_cost_per_mtok``
-- columns. It had no per-band price rows, no per-field observations, no
-- benchmarks and no versioned curated routing, so
-- ``MysqlModelRegistryRepository`` had nothing to write to.
--
-- This migration is additive and replay-safe on MySQL 8:
--
--   * ``CREATE TABLE IF NOT EXISTS`` for the five companion tables;
--   * the ``model_registry`` columns are added by the DELIMITER-blocked
--     procedure below, which probes ``information_schema.COLUMNS`` for each
--     one. ``ADD COLUMN IF NOT EXISTS`` does not exist in MySQL's grammar
--     (it is MariaDB syntax), so a plain ALTER would raise error 1060 on
--     replay; the information_schema guard is the 0065/0071 pattern and it is
--     exactly what the startup provisioning helper
--     ``_ensure_mysql_model_registry_schema`` does. The procedure is split
--     out with ``DELIMITER $$`` because its body uses its own ``;``.
--
-- Price columns are nullable with no default on purpose: ``NULL`` is an
-- unknown price and must never read as ``0`` (a demonstrably free model).
-- The legacy ``*_per_mtok`` columns are left untouched; the band tables are
-- authoritative for the contract and the export never falls back to them
-- (a legacy ``DEFAULT 0`` cannot be told apart from a real free price).

DELIMITER $$
CREATE PROCEDURE IF NOT EXISTS mnemos_model_registry_phase2_columns()
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'model_registry' AND COLUMN_NAME = 'price_in') THEN
        ALTER TABLE model_registry ADD COLUMN price_in DECIMAL(12,6) NULL;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'model_registry' AND COLUMN_NAME = 'price_out') THEN
        ALTER TABLE model_registry ADD COLUMN price_out DECIMAL(12,6) NULL;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'model_registry' AND COLUMN_NAME = 'price_cached') THEN
        ALTER TABLE model_registry ADD COLUMN price_cached DECIMAL(12,6) NULL;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'model_registry' AND COLUMN_NAME = 'price_updated_at') THEN
        ALTER TABLE model_registry ADD COLUMN price_updated_at TIMESTAMP(6) NULL;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'model_registry' AND COLUMN_NAME = 'pricing_model') THEN
        ALTER TABLE model_registry ADD COLUMN pricing_model VARCHAR(32) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'unknown';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'model_registry' AND COLUMN_NAME = 'band') THEN
        ALTER TABLE model_registry ADD COLUMN band VARCHAR(16) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'standard';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'model_registry' AND COLUMN_NAME = 'alias_of') THEN
        ALTER TABLE model_registry ADD COLUMN alias_of VARCHAR(512) COLLATE utf8mb4_unicode_ci NULL;
    END IF;
END$$
DELIMITER ;

CALL mnemos_model_registry_phase2_columns();
DROP PROCEDURE IF EXISTS mnemos_model_registry_phase2_columns;

-- ── model_prices: (model, pricing_model, band) rows ─────────────────────────
-- DECIMAL(20,6): at most 14 integer digits and six decimals. The model row's
-- mirrored price columns are DECIMAL(12,6) for compatibility with the legacy
-- table shape (at most six integer digits). The mirror UPDATE is guarded by
-- ``_validate_price_range`` in the repository, which checks each value
-- against the real range of the column it is written to -- applying the
-- server's rounding at the boundary -- and rejects it before any write rather
-- than letting the server overflow the column.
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

-- ── model_registry_field_obs: per-field value + provenance ──────────────────
-- One row per (provider, model_id, field). ``source`` and ``fetched_at``
-- belong to the FIELD, so refreshing one upstream never restamps a sibling
-- field. ``value`` is TEXT and NULL-able: a known-unknown observation is
-- stored as NULL and projected as NULL, never as 0. The column is named
-- ``field`` and is always written backtick-quoted in code: it is not a
-- reserved word, but it is a common one in neighbouring tables' SQL.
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

-- ── model_benchmarks: (model, benchmark) with provenance ────────────────────
CREATE TABLE IF NOT EXISTS model_benchmarks (
  provider   VARCHAR(50)   NOT NULL,
  model_id   VARCHAR(512)  NOT NULL,
  benchmark  VARCHAR(128)  NOT NULL,
  score      DECIMAL(20,6) NULL,
  source     VARCHAR(256)  NOT NULL,
  fetched_at VARCHAR(64)   NOT NULL,
  PRIMARY KEY (provider, model_id, benchmark)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ── curated_routing: versioned, append-only ─────────────────────────────────
-- Version is the primary identity: ``curated_routing_replace`` inserts the
-- next version and never rewrites a prior one. The refresh path only SELECTs.
-- Row ``version = 0`` is a sentinel: it is inserted below (and again,
-- idempotently, by the startup schema path) so the table is never empty, and
-- ``curated_routing_replace`` locks that one row (``SELECT ... LIMIT 1 FOR
-- UPDATE``) before it allocates ``MAX(version) + 1`` with a locking current
-- read. A locking read over the aggregate itself is rejected by MySQL when
-- the table is the target of the following INSERT (and ``FOR UPDATE`` may not
-- follow it there), so the lock lives on its own statement; a plain ``MAX``
-- could be answered from an older REPEATABLE READ snapshot. The sentinel row
-- holds an empty rules array and is never read as a curated layer: the read
-- paths use ``WHERE version >= 1``.
-- ``rules`` is JSON on MySQL 8; the MariaDB mirror declares it LONGTEXT
-- because that server has no JSON column type (it aliases it to LONGTEXT but
-- the stricter declaration round-trips on 10.x/11.x alike).
CREATE TABLE IF NOT EXISTS curated_routing (
  version    INT          NOT NULL,
  rules      JSON         NOT NULL,
  note       TEXT         NULL,
  created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (version)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- The serialization sentinel (row ``version = 0``). Idempotent, so replaying
-- the migration on an already-provisioned database is a no-op.
INSERT INTO curated_routing (version, rules, note, created_at)
    VALUES (0, '[]', NULL, CURRENT_TIMESTAMP(6))
    ON DUPLICATE KEY UPDATE version = version;

-- ── model_registry_health: last health snapshot per backend ─────────────────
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
