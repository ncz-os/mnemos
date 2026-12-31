--#SET TERMINATOR @
-- 0074: ModelRegistryRepository phase 2 — IBM Db2 12.1 native dialect.
-- Mirror of migrations/0074_model_registry_phase2_schema_repair.sql (canonical
-- PG). See that file and 0073 for the nullable-price rule: NULL represents an
-- unknown price and 0 represents a free model.
--
-- Repair-only and additive: every table and index is created only when the
-- object does not exist, and nothing is dropped or rewritten. On a schema
-- provisioned by 0073 this is a no-op.
--
-- Idempotence contract (same as 0073): Db2 has no PG-style IF NOT EXISTS and
-- the runner splits on `@`, so ADD COLUMN is guarded via a continue handler
-- for the column-exists SQLSTATE and CREATE TABLE / CREATE INDEX via the
-- object-exists SQLSTATE.

-- ── model_registry: alias column and its index ───────────────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42711' BEGIN END;
  EXECUTE IMMEDIATE 'ALTER TABLE model_registry ADD COLUMN alias_of VARCHAR(400)';
END@

BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_model_registry_provider_alias ON model_registry (provider, alias_of)';
END@

-- ── model_prices: (model, pricing_model, band) rows ──────────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE '
    CREATE TABLE model_prices (
      provider      VARCHAR(50)  NOT NULL,
      model_id      VARCHAR(400) NOT NULL,
      pricing_model VARCHAR(50)  NOT NULL WITH DEFAULT ''unknown''
        CHECK (pricing_model IN (''payg'', ''subscription'', ''free_tier'', ''local'', ''unknown'')),
      band          VARCHAR(50)  NOT NULL WITH DEFAULT ''standard''
        CHECK (band IN (''standard'', ''peak'', ''off_peak'')),
      price_in      DECIMAL(12,6),
      price_out     DECIMAL(12,6),
      price_cached  DECIMAL(12,6),
      observed_at   TIMESTAMP(6) NOT NULL WITH DEFAULT CURRENT TIMESTAMP,
      CONSTRAINT pk_model_prices PRIMARY KEY (provider, model_id, pricing_model, band)
    )';
END@

BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_model_prices_model ON model_prices (provider, model_id)';
END@

-- Copy timestamped legacy prices for canonical models without band rows.
-- Preserve the observation timestamp and each price, including NULL and zero.
MERGE INTO model_prices p
USING (
    SELECT m.provider, m.model_id, 'unknown' pricing_model, 'standard' band,
           m.price_in, m.price_out, m.price_cached, m.price_updated_at observed_at
    FROM model_registry m
    WHERE m.alias_of IS NULL
      AND m.price_updated_at IS NOT NULL
      AND (m.price_in IS NOT NULL OR m.price_out IS NOT NULL OR m.price_cached IS NOT NULL)
      AND NOT EXISTS (
          SELECT 1 FROM model_prices p
          WHERE p.provider = m.provider AND p.model_id = m.model_id
      )
) AS src(provider, model_id, pricing_model, band, price_in, price_out, price_cached, observed_at)
ON p.provider = src.provider
   AND p.model_id = src.model_id
   AND p.pricing_model = src.pricing_model
   AND p.band = src.band
WHEN NOT MATCHED THEN
    INSERT (provider, model_id, pricing_model, band, price_in, price_out, price_cached, observed_at)
    VALUES (src.provider, src.model_id, src.pricing_model, src.band,
            src.price_in, src.price_out, src.price_cached, src.observed_at)@

-- ── model_registry_field_obs: per-field value + provenance ───────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE '
    CREATE TABLE model_registry_field_obs (
      provider    VARCHAR(50)  NOT NULL,
      model_id    VARCHAR(400) NOT NULL,
      field       VARCHAR(400) NOT NULL,
      value       VARCHAR(4000),
      source      VARCHAR(400) NOT NULL,
      fetched_at  TIMESTAMP(6) NOT NULL,
      CONSTRAINT pk_model_registry_field_obs PRIMARY KEY (provider, model_id, field)
    )';
END@

BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_model_registry_field_obs_source ON model_registry_field_obs (source)';
END@

-- ── model_benchmarks: (model, benchmark) with provenance ────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE '
    CREATE TABLE model_benchmarks (
      provider    VARCHAR(50)  NOT NULL,
      model_id    VARCHAR(400) NOT NULL,
      benchmark   VARCHAR(400) NOT NULL,
      score       DECIMAL(12,6),
      source      VARCHAR(400) NOT NULL,
      fetched_at  TIMESTAMP(6) NOT NULL,
      CONSTRAINT pk_model_benchmarks PRIMARY KEY (provider, model_id, benchmark)
    )';
END@

-- One-time backfill: the legacy arena score lives on the model row.
MERGE INTO model_benchmarks b
USING (
    SELECT m.provider, m.model_id, 'arena_score' benchmark, m.arena_score score
    FROM model_registry m
    WHERE m.alias_of IS NULL
      AND m.arena_score IS NOT NULL
      AND NOT EXISTS (
          SELECT 1 FROM model_benchmarks b
          WHERE b.provider = m.provider AND b.model_id = m.model_id
      )
) AS src(provider, model_id, benchmark, score)
ON b.provider = src.provider
   AND b.model_id = src.model_id
   AND b.benchmark = src.benchmark
WHEN NOT MATCHED THEN
    INSERT (provider, model_id, benchmark, score, source, fetched_at)
    VALUES (src.provider, src.model_id, src.benchmark, src.score, 'model_registry_row', CURRENT TIMESTAMP)@

-- ── curated_routing: versioned, append-only ──────────────────────────────────
-- Version is the primary identity: ``curated_routing_replace`` bumps it and
-- never rewrites a prior version. JSON validation follows the 0044 convention
-- (``CHECK (rules IS NULL OR SYSTOOLS.JSON2BSON(rules) IS NOT NULL)``).
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE '
    CREATE TABLE curated_routing (
      version     BIGINT       NOT NULL PRIMARY KEY,
      rules       CLOB(10M)    NOT NULL WITH DEFAULT ''[]''
                  CHECK (rules IS NULL OR SYSTOOLS.JSON2BSON(rules) IS NOT NULL),
      note        VARCHAR(4000),
      created_at  TIMESTAMP(6) NOT NULL WITH DEFAULT CURRENT TIMESTAMP
    )';
END@

-- ── model_registry_health: last health snapshot per backend ──────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE '
    CREATE TABLE model_registry_health (
      backend         VARCHAR(50) NOT NULL PRIMARY KEY,
      model_count     INTEGER     NOT NULL WITH DEFAULT 0,
      priced_count    INTEGER     NOT NULL WITH DEFAULT 0,
      unpriced_count  INTEGER     NOT NULL WITH DEFAULT 0,
      curated_version BIGINT      NOT NULL WITH DEFAULT 0,
      last_sync_at    TIMESTAMP(6),
      recorded_at     TIMESTAMP(6) NOT NULL WITH DEFAULT CURRENT TIMESTAMP
    )';
END@

COMMENT ON TABLE model_prices IS 'Band-aware price rows for ModelRegistryRepository'@
COMMENT ON TABLE model_benchmarks IS 'Benchmark scores with per-row provenance for ModelRegistryRepository'@
COMMENT ON TABLE curated_routing IS 'Versioned, append-only curated routing layer owned by operators'@
COMMENT ON TABLE model_registry_health IS 'Last health snapshot written by ModelRegistryRepository.health_write'@
