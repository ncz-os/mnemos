-- 0082: PINAKES compiled-record schema — Postgres physical shape.
--
-- The compiled record of ID_EGO_ARCHITECTURE section 3 is one structured
-- memory per (namespace, slug), stored as derived data that the compiler can
-- rebuild from the raw memories at any time:
--
--   pinakes_records         one row per (namespace, slug): the subject, the
--                            tier texts (a one-line gist for routing, a
--                            compact body for answering), the entity list,
--                            the validity window, the confidence score, the
--                            lifecycle state, the stale marker, the revision
--                            counter, and the compile provenance (compiler
--                            version and compile time). The revision and the
--                            stable slug let a reader detect a rebuild.
--   pinakes_record_claims   one row per claim of a record, in ordinal
--                            order: the claim text, the source memory ids
--                            that support it (JSON array), the quoted source
--                            span and its hash, and the source span hashes
--                            for the quoted support. A claim outlives the
--                            deletion of its source only as a record of
--                            what was cited at compile time.
--   pinakes_record_sources  the provenance AND reverse index, one row per
--                            (namespace, slug, source_memory_id): the raw
--                            memory id, the version and content hash at
--                            compile time, and the permission and vault
--                            state the record's permission was computed
--                            against. A source that changed maps directly to
--                            the records that cite it, which is what makes
--                            invalidation incremental.
--
-- Additive and replay-safe: every statement is guarded (``IF NOT EXISTS``),
-- nothing is dropped and no stored value is rewritten. A fresh database and
-- one upgraded from an earlier release end with the same shape, because a
-- database that already ran 0001_... never re-applies it — the tables must
-- therefore arrive from this numbered migration, not from the core schema.
--
-- The MySQL family, Oracle and Db2 mirrors of these tables are a follow-up
-- slice; only PostgreSQL and SQLite advertise the compiled-record capability
-- until their migrations land.

BEGIN;

CREATE TABLE IF NOT EXISTS pinakes_records (
    namespace       VARCHAR(128)   NOT NULL,
    slug            VARCHAR(255)   NOT NULL,
    subject         VARCHAR(512),
    gist            TEXT,
    body            TEXT,
    entities        JSON           NOT NULL DEFAULT '[]'::json,
    valid_from      TIMESTAMPTZ,
    valid_until     TIMESTAMPTZ,
    confidence      DOUBLE PRECISION NOT NULL DEFAULT 0.5
                    CHECK (confidence >= 0 AND confidence <= 1),
    state           VARCHAR(16)    NOT NULL DEFAULT 'compiled'
                    CHECK (state IN ('candidate', 'compiled', 'verified', 'published', 'stale', 'quarantined')),
    stale_at        TIMESTAMPTZ,
    revision        BIGINT         NOT NULL DEFAULT 1,
    content_hash    VARCHAR(64),
    permission      JSON,
    compiler_version VARCHAR(64),
    compiled_at     TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (namespace, slug)
);

CREATE INDEX IF NOT EXISTS idx_pinakes_records_state
    ON pinakes_records (namespace, state);

CREATE INDEX IF NOT EXISTS idx_pinakes_records_stale
    ON pinakes_records (namespace, stale_at)
    WHERE stale_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS pinakes_record_claims (
    namespace       VARCHAR(128)   NOT NULL,
    slug            VARCHAR(255)   NOT NULL,
    claim_index     INTEGER        NOT NULL,
    claim_text      TEXT           NOT NULL,
    source_memory_ids JSON         NOT NULL DEFAULT '[]'::json,
    quote           TEXT,
    source_span     TEXT,
    quote_hash      VARCHAR(64),
    source_hashes   JSON           NOT NULL DEFAULT '[]'::json,
    PRIMARY KEY (namespace, slug, claim_index)
);

CREATE INDEX IF NOT EXISTS idx_pinakes_record_claims_slug
    ON pinakes_record_claims (namespace, slug);

CREATE TABLE IF NOT EXISTS pinakes_record_sources (
    namespace        VARCHAR(128)   NOT NULL,
    slug             VARCHAR(255)   NOT NULL,
    source_memory_id VARCHAR(128)   NOT NULL,
    source_version   BIGINT,
    content_hash     VARCHAR(64),
    permission       JSON,
    vault_state      VARCHAR(16),
    compiled_at      TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (namespace, slug, source_memory_id)
);

-- The reverse index half of the provenance table: raw memory id -> records.
CREATE INDEX IF NOT EXISTS idx_pinakes_record_sources_source
    ON pinakes_record_sources (source_memory_id);

COMMIT;