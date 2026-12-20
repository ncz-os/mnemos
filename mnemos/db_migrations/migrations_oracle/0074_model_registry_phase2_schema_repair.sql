-- 0074: ModelRegistryRepository phase 2 — Oracle schema repair.
-- Mirror of migrations/0074_model_registry_phase2_schema_repair.sql (canonical
-- PG). See that file and 0073 for the nullable-price rule: NULL represents an
-- unknown price and 0 represents a free model.
--
-- Repair-only and additive: every table is created only when it does not
-- exist, the alias index is created only when it does not exist, and nothing
-- is dropped or rewritten. On a schema provisioned by 0073 this is a no-op.
--
-- Idempotence contract (same as 0073): CREATE TABLE / CREATE INDEX are guarded
-- via USER_TABLES / USER_INDEXES counts, and ADD COLUMN via ORA-01430.

-- ── model_registry: alias column and its index ───────────────────────────────
BEGIN
    EXECUTE IMMEDIATE 'ALTER TABLE model_registry ADD (alias_of VARCHAR2(400))';
EXCEPTION WHEN OTHERS THEN
    IF SQLCODE = -1430 THEN NULL; ELSE RAISE; END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name = 'IDX_MODEL_REGISTRY_PROVIDER_ALIAS';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_model_registry_provider_alias ON model_registry (provider, alias_of)';
  END IF;
END;
/

-- ── model_prices: (model, pricing_model, band) rows ──────────────────────────
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'MODEL_PRICES';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE model_prices (
        provider      VARCHAR2(50)  NOT NULL,
        model_id      VARCHAR2(400) NOT NULL,
        pricing_model VARCHAR2(50)  DEFAULT 'unknown' NOT NULL
                      CHECK (pricing_model IN ('payg', 'subscription', 'free_tier', 'local', 'unknown')),
        band          VARCHAR2(50)  DEFAULT 'standard' NOT NULL
                      CHECK (band IN ('standard', 'peak', 'off_peak')),
        price_in      NUMBER(12,6),
        price_out     NUMBER(12,6),
        price_cached  NUMBER(12,6),
        observed_at   TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
        CONSTRAINT pk_model_prices PRIMARY KEY (provider, model_id, pricing_model, band)
      )]';
  END IF;
END;
/

DECLARE
  v_n NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_n FROM user_indexes WHERE index_name = 'IDX_MODEL_PRICES_MODEL';
  IF v_n = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_model_prices_model ON model_prices (provider, model_id)';
  END IF;
END;
/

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
) src
ON (p.provider = src.provider
    AND p.model_id = src.model_id
    AND p.pricing_model = src.pricing_model
    AND p.band = src.band)
WHEN NOT MATCHED THEN
    INSERT (provider, model_id, pricing_model, band, price_in, price_out, price_cached, observed_at)
    VALUES (src.provider, src.model_id, src.pricing_model, src.band,
            src.price_in, src.price_out, src.price_cached, src.observed_at);

-- ── model_registry_field_obs: per-field value + provenance ───────────────────
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'MODEL_REGISTRY_FIELD_OBS';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE model_registry_field_obs (
        provider   VARCHAR2(50)  NOT NULL,
        model_id   VARCHAR2(400) NOT NULL,
        field      VARCHAR2(200) NOT NULL,
        value      CLOB,
        source     VARCHAR2(400) NOT NULL,
        fetched_at TIMESTAMP WITH TIME ZONE NOT NULL,
        CONSTRAINT pk_model_registry_field_obs PRIMARY KEY (provider, model_id, field)
      )]';
  END IF;
END;
/

DECLARE
  v_n NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_n FROM user_indexes WHERE index_name = 'IDX_MODEL_REGISTRY_FIELD_OBS_SOURCE';
  IF v_n = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_model_registry_field_obs_source ON model_registry_field_obs (source)';
  END IF;
END;
/

-- ── model_benchmarks: (model, benchmark) with provenance ────────────────────
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'MODEL_BENCHMARKS';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE model_benchmarks (
        provider   VARCHAR2(50)  NOT NULL,
        model_id   VARCHAR2(400) NOT NULL,
        benchmark  VARCHAR2(200) NOT NULL,
        score      NUMBER(12,6),
        source     VARCHAR2(400) NOT NULL,
        fetched_at TIMESTAMP WITH TIME ZONE NOT NULL,
        CONSTRAINT pk_model_benchmarks PRIMARY KEY (provider, model_id, benchmark)
      )]';
  END IF;
END;
/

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
) src
ON (b.provider = src.provider AND b.model_id = src.model_id AND b.benchmark = src.benchmark)
WHEN NOT MATCHED THEN
    INSERT (provider, model_id, benchmark, score, source, fetched_at)
    VALUES (src.provider, src.model_id, src.benchmark, src.score, 'model_registry_row', SYSTIMESTAMP);

-- ── curated_routing: versioned, append-only ──────────────────────────────────
-- Version is the primary identity: ``curated_routing_replace`` bumps it and
-- never rewrites a prior version. JSONB becomes CLOB CHECK (IS JSON) per the
-- Oracle JSON convention (0001, 0002, 0003).
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'CURATED_ROUTING';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'~
      CREATE TABLE curated_routing (
        version     NUMBER(19)   NOT NULL PRIMARY KEY,
        rules       CLOB         DEFAULT '[]' NOT NULL CHECK (rules IS JSON),
        note        VARCHAR2(4000),
        created_at  TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
      )~';
  END IF;
END;
/

-- ── model_registry_health: last health snapshot per backend ──────────────────
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'MODEL_REGISTRY_HEALTH';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE model_registry_health (
        backend         VARCHAR2(50) PRIMARY KEY,
        model_count     NUMBER(12)  DEFAULT 0 NOT NULL,
        priced_count    NUMBER(12)  DEFAULT 0 NOT NULL,
        unpriced_count  NUMBER(12)  DEFAULT 0 NOT NULL,
        curated_version NUMBER(19)  DEFAULT 0 NOT NULL,
        last_sync_at    TIMESTAMP WITH TIME ZONE,
        recorded_at     TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
      )]';
  END IF;
END;
/

COMMENT ON TABLE model_prices IS
    'Band-aware price rows for ModelRegistryRepository (provider, model_id, pricing_model, band).';
COMMENT ON TABLE model_benchmarks IS
    'Benchmark scores with per-row provenance for ModelRegistryRepository.';
COMMENT ON TABLE curated_routing IS
    'Versioned, append-only curated routing layer owned by operators.';
COMMENT ON TABLE model_registry_health IS
    'Last health snapshot written by ModelRegistryRepository.health_write.';
