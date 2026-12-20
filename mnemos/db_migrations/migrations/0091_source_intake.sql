-- 0091: source-intake tables — PostgreSQL physical shape.
--
-- The registered-source table and the content-hash dedup index behind
-- ``SourceIntakeRepository`` (V8-P11 job J2, docs/design/SOURCE_INTAKE.md
-- § 12), mirroring the SQLite shape in
-- ``migrations_sqlite/0086_source_intake.sql``:
--
--   intake_sources             one row per source_id: the connector, the
--                              config as JSONB, the namespace and owner, the
--                              enabled flag, the optional schedule, and the
--                              pull state (last pull, last hash, last status,
--                              failure count, bounded error class). The
--                              primary key on source_id is the fence the
--                              first registration conflicts against.
--   intake_hashes              one row per content_hash: the memory it first
--                              landed in (BYTEA, like the audit tables) and
--                              the source that produced it (the origin
--                              reference, not a foreign key), the first-seen
--                              instant and the latest sighting. The primary
--                              key on content_hash is the dedup fence: only
--                              one caller wins the insert, a repeat refreshes
--                              ``last_seen_at`` through a guarded UPDATE that only moves it forward, and never
--                              touches the origin columns.
--
-- Every instant is TEXT in the ONE canonical form the contract pins
-- (``YYYY-MM-DDTHH:MM:SS.ffffffZ``), not a native timestamp type. With a
-- single fixed-width spelling text comparison IS instant comparison, so the
-- list keyset order, the never-backwards ``last_seen_at`` move and the prune
-- sweep all compare stored instants as text. A ``timestamptz`` column would
-- renormalize the fractional precision on the way in and break that; the
-- boundary values ``...000000Z`` and ``...999999Z`` both round-trip
-- byte-identically here.
--
-- Additive and replay-safe: every statement is guarded (``IF NOT EXISTS``),
-- nothing is dropped and no stored value is rewritten. A fresh database and
-- one upgraded from an earlier release end with the same shape.
--
-- The MySQL family, Oracle and Db2 mirrors of these tables are a follow-up
-- slice; only SQLite and PostgreSQL advertise the source-intake capability
-- until their migrations land.

BEGIN;

CREATE TABLE IF NOT EXISTS intake_sources (
    source_id         TEXT    NOT NULL PRIMARY KEY,
    connector         TEXT    NOT NULL,
    config            JSONB   NOT NULL,
    namespace         TEXT    NOT NULL,
    owner_id          TEXT    NOT NULL,
    created_at        TEXT    NOT NULL,
    enabled           BOOLEAN NOT NULL DEFAULT TRUE,
    schedule_minutes  INTEGER,
    last_pull_at      TEXT,
    last_content_hash TEXT,
    last_status       TEXT    NOT NULL DEFAULT 'registered',
    failure_count     INTEGER NOT NULL DEFAULT 0,
    last_error        TEXT
);

-- The state reads are namespace-scoped and ordered by (created_at,
-- source_id); this index serves the list page and the pipeline's
-- enabled-only sweep.
CREATE INDEX IF NOT EXISTS idx_intake_sources_namespace_created
    ON intake_sources (namespace, enabled, created_at, source_id);

CREATE TABLE IF NOT EXISTS intake_hashes (
    content_hash TEXT  NOT NULL PRIMARY KEY,
    memory_id    BYTEA NOT NULL,
    source_id    TEXT  NOT NULL,
    recorded_at  TEXT  NOT NULL,
    last_seen_at TEXT  NOT NULL
);

-- The prune sweep deletes by last sighting, bounded and ordered; this index
-- keeps the sweep from scanning the whole table.
CREATE INDEX IF NOT EXISTS idx_intake_hashes_last_seen
    ON intake_hashes (last_seen_at, content_hash);

COMMIT;
