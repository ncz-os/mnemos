-- 0074: ModelRegistryRepository phase 2 — Postgres schema repair.
--
-- Migration 0073 introduced the physical shape behind the five phase-2
-- registry operations (price bands, benchmarks, curated routing reads and
-- replacements, health writes). This migration re-asserts that shape
-- idempotently, so a database where 0073 was recorded but a table or index
-- is absent (for example one restored from a partial dump) ends with every
-- table the operations use. It is additive and repair-only: every statement
-- is guarded (``IF NOT EXISTS``), nothing is dropped, and no stored value is
-- rewritten. On a database where 0073 completed it changes nothing.
--
-- The nullable-price rule is unchanged: ``NULL`` is an unknown price and ``0``
-- is a demonstrably free model.

BEGIN;

-- ── alias index ──────────────────────────────────────────────────────────────
-- The contract only requires per-provider alias ids and permits
-- several distinct aliases pointing at one target, which the
-- (provider, model_id) primary key already guarantees; the partial index below
-- keeps alias lookups bounded without restricting that. ``alias_of`` is added
-- here first so the statement is valid on a database that stopped at 0072.
ALTER TABLE model_registry ADD COLUMN IF NOT EXISTS alias_of TEXT;

CREATE INDEX IF NOT EXISTS idx_model_registry_provider_alias
    ON model_registry (provider, alias_of)
    WHERE alias_of IS NOT NULL;

-- ── model_prices: (model, pricing_model, band) rows ──────────────────────────
CREATE TABLE IF NOT EXISTS model_prices (
    provider       VARCHAR(50) NOT NULL,
    model_id       TEXT        NOT NULL,
    pricing_model  TEXT        NOT NULL DEFAULT 'unknown'
                   CHECK (pricing_model IN ('payg', 'subscription', 'free_tier', 'local', 'unknown')),
    band           TEXT        NOT NULL DEFAULT 'standard'
                   CHECK (band IN ('standard', 'peak', 'off_peak')),
    price_in       NUMERIC(12, 6),
    price_out      NUMERIC(12, 6),
    price_cached   NUMERIC(12, 6),
    observed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (provider, model_id, pricing_model, band)
);

CREATE INDEX IF NOT EXISTS idx_model_prices_model
    ON model_prices (provider, model_id);

-- Backfill band rows for timestamped legacy prices only. The observation
-- timestamp and every price (including NULL and zero) are preserved, and the
-- correlated ``NOT EXISTS`` keeps the append per-model so a replay is a no-op.
INSERT INTO model_prices
    (provider, model_id, pricing_model, band, price_in, price_out, price_cached, observed_at)
SELECT m.provider, m.model_id, 'unknown', 'standard',
       m.price_in, m.price_out, m.price_cached, m.price_updated_at
FROM model_registry m
WHERE m.alias_of IS NULL
  AND m.price_updated_at IS NOT NULL
  AND (m.price_in IS NOT NULL OR m.price_out IS NOT NULL OR m.price_cached IS NOT NULL)
  AND NOT EXISTS (
      SELECT 1 FROM model_prices p
      WHERE p.provider = m.provider AND p.model_id = m.model_id
  )
ON CONFLICT (provider, model_id, pricing_model, band) DO NOTHING;

-- ── model_registry_field_obs: per-field value + provenance ───────────────────
CREATE TABLE IF NOT EXISTS model_registry_field_obs (
    provider    VARCHAR(50) NOT NULL,
    model_id    TEXT        NOT NULL,
    field       TEXT        NOT NULL,
    value       TEXT,
    source      TEXT        NOT NULL,
    fetched_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (provider, model_id, field)
);

CREATE INDEX IF NOT EXISTS idx_model_registry_field_obs_source
    ON model_registry_field_obs (source);

-- ── model_benchmarks: (model, benchmark) with provenance ────────────────────
CREATE TABLE IF NOT EXISTS model_benchmarks (
    provider    VARCHAR(50) NOT NULL,
    model_id    TEXT        NOT NULL,
    benchmark   TEXT        NOT NULL,
    score       NUMERIC(12, 6),
    source      TEXT        NOT NULL,
    fetched_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (provider, model_id, benchmark)
);

-- One-time backfill of the legacy arena score carried on the model row.
INSERT INTO model_benchmarks
    (provider, model_id, benchmark, score, source, fetched_at)
SELECT m.provider, m.model_id, 'arena_score', m.arena_score, 'model_registry_row', NOW()
FROM model_registry m
WHERE m.alias_of IS NULL
  AND m.arena_score IS NOT NULL
  AND NOT EXISTS (
      SELECT 1 FROM model_benchmarks b
      WHERE b.provider = m.provider AND b.model_id = m.model_id
  )
ON CONFLICT (provider, model_id, benchmark) DO NOTHING;

-- ── curated_routing: versioned, append-only ──────────────────────────────────
-- Version is the primary identity: replacing bumps it and never rewrites a
-- prior version. The refresh path only ever reads. The default binds an empty
-- JSON array with an explicit cast — a bare ``'[]'`` literal in a DEFAULT
-- clause is resolved as ``unknown`` and rejected for ``jsonb``.
CREATE TABLE IF NOT EXISTS curated_routing (
    version     BIGINT      NOT NULL PRIMARY KEY,
    rules       JSONB       NOT NULL DEFAULT '[]'::jsonb,
    note        TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ── model_registry_health: last health snapshot per backend ──────────────────
CREATE TABLE IF NOT EXISTS model_registry_health (
    backend          VARCHAR(50) PRIMARY KEY,
    model_count      INTEGER     NOT NULL DEFAULT 0,
    priced_count     INTEGER     NOT NULL DEFAULT 0,
    unpriced_count   INTEGER     NOT NULL DEFAULT 0,
    curated_version  BIGINT      NOT NULL DEFAULT 0,
    last_sync_at     TIMESTAMPTZ,
    recorded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE model_prices IS
    'Band-aware price rows for ModelRegistryRepository (provider, model_id, pricing_model, band).';
COMMENT ON TABLE model_benchmarks IS
    'Benchmark scores with per-row provenance for ModelRegistryRepository.';
COMMENT ON TABLE curated_routing IS
    'Versioned, append-only curated routing layer owned by operators.';
COMMENT ON TABLE model_registry_health IS
    'Last health snapshot written by ModelRegistryRepository.health_write.';

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON model_registry_field_obs TO mnemos_user;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON model_registry_field_obs TO mnemos;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON model_prices TO mnemos_user;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON model_prices TO mnemos;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON model_benchmarks TO mnemos_user;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON model_benchmarks TO mnemos;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON curated_routing TO mnemos_user;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON curated_routing TO mnemos;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON model_registry_health TO mnemos_user;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON model_registry_health TO mnemos;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

COMMIT;
