-- migration: 0082_pinakes_compiled_records
-- target:    SQLite
-- purpose:   PINAKES compiled-record schema — the SQLite mirror of
--            migrations/0082_pinakes_compiled_records.sql (canonical PG).
--
-- One row per (namespace, slug) holds the compiled record: subject, tier
-- texts, entity list, validity window, confidence, lifecycle state, stale
-- marker, revision counter, permission and the compile provenance. The
-- claims table holds each claim with its ordinal, source memory ids, quoted
-- span and hashes; the sources table is the provenance AND reverse index
-- (raw memory id -> records), keyed so a changed source maps directly to the
-- records that cite it.
--
-- See the canonical PostgreSQL migration for the full description of what
-- the tables hold and why they arrive from a numbered migration rather than
-- from the core schema.
--
-- Every statement is guarded (``CREATE TABLE IF NOT EXISTS`` /
-- ``CREATE INDEX IF NOT EXISTS``), so a fresh database and an upgraded one
-- end in the same shape.

CREATE TABLE IF NOT EXISTS pinakes_records (
    namespace        TEXT    NOT NULL,
    slug             TEXT    NOT NULL,
    subject          TEXT,
    gist             TEXT,
    body             TEXT,
    entities         TEXT    NOT NULL DEFAULT '[]',
    valid_from       TEXT,
    valid_until      TEXT,
    confidence       REAL    NOT NULL DEFAULT 0.5,
    state            TEXT    NOT NULL DEFAULT 'compiled',
    stale_at         TEXT,
    revision         INTEGER NOT NULL DEFAULT 1,
    content_hash     TEXT,
    permission       TEXT,
    compiler_version TEXT,
    compiled_at      TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (namespace, slug),
    CONSTRAINT ck_pinakes_records_state
        CHECK (state IN ('candidate', 'compiled', 'verified', 'published', 'stale', 'quarantined')),
    CONSTRAINT ck_pinakes_records_confidence
        CHECK (confidence >= 0 AND confidence <= 1)
);

CREATE INDEX IF NOT EXISTS idx_pinakes_records_state ON pinakes_records(namespace, state);

CREATE INDEX IF NOT EXISTS idx_pinakes_records_stale
    ON pinakes_records(namespace, stale_at)
    WHERE stale_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS pinakes_record_claims (
    namespace          TEXT    NOT NULL,
    slug               TEXT    NOT NULL,
    claim_index        INTEGER NOT NULL,
    claim_text         TEXT    NOT NULL,
    source_memory_ids  TEXT    NOT NULL DEFAULT '[]',
    quote              TEXT,
    source_span        TEXT,
    quote_hash         TEXT,
    source_hashes      TEXT    NOT NULL DEFAULT '[]',
    PRIMARY KEY (namespace, slug, claim_index)
);

CREATE INDEX IF NOT EXISTS idx_pinakes_record_claims_slug
    ON pinakes_record_claims(namespace, slug);

CREATE TABLE IF NOT EXISTS pinakes_record_sources (
    namespace         TEXT    NOT NULL,
    slug              TEXT    NOT NULL,
    source_memory_id  TEXT    NOT NULL,
    source_version    INTEGER,
    content_hash      TEXT,
    permission        TEXT,
    vault_state       TEXT,
    compiled_at       TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (namespace, slug, source_memory_id)
);

-- The reverse index half of the provenance table: raw memory id -> records.
CREATE INDEX IF NOT EXISTS idx_pinakes_record_sources_source
    ON pinakes_record_sources(source_memory_id);