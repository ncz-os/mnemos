-- migration: 0086_source_intake
-- target:    SQLite
-- purpose:   the source-intake tables (V8-P11 job J2,
--            docs/design/SOURCE_INTAKE.md § 12): registered sources with
--            per-source pull state, and the content-hash dedup index.
--
-- Two tables, one shape:
--
--   intake_sources             one row per source_id: the connector, the
--                              config as canonical JSON text, the namespace
--                              and owner, the enabled flag, the optional
--                              schedule, and the pull state (last pull, last
--                              hash, last status, failure count, bounded
--                              error class). The primary key on source_id is
--                              the fence the first registration conflicts
--                              against.
--   intake_hashes              one row per content_hash: the memory it first
--                              landed in and the source that produced it (the
--                              origin reference, not a foreign key), the
--                              first-seen instant and the latest sighting.
--                              The primary key on content_hash is the
--                              dedup fence: only one caller wins the insert,
--                              a repeat refreshes last_seen_at only.
--
-- Every instant is stored as TEXT in the ONE canonical form the contract pins
-- (``YYYY-MM-DDTHH:MM:SS.ffffffZ`` — UTC, Z suffix, exactly six fractional
-- digits). That is not a style choice: with a single fixed-width spelling,
-- text comparison IS instant comparison, so the list keyset order, the
-- never-backwards last_seen_at move and the prune sweep all compare stored
-- instants as text and get the right answer. A native datetime column would
-- renormalize the fractional precision on the way in and break that. The two
-- boundary values ``...000000Z`` and ``...999999Z`` are the two ends of that
-- guarantee; both round-trip byte-identically.
--
-- Additive and replay-safe: every statement is guarded with
-- ``IF NOT EXISTS`` and nothing is dropped or rewritten, so a fresh database
-- and one upgraded from an earlier release end with the same shape.

CREATE TABLE IF NOT EXISTS intake_sources (
    source_id         TEXT    NOT NULL PRIMARY KEY,
    connector         TEXT    NOT NULL,
    config            TEXT    NOT NULL,
    namespace         TEXT    NOT NULL,
    owner_id          TEXT    NOT NULL,
    created_at        TEXT    NOT NULL,
    enabled           INTEGER NOT NULL DEFAULT 1,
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
    content_hash TEXT NOT NULL PRIMARY KEY,
    memory_id    BLOB NOT NULL,
    source_id    TEXT NOT NULL,
    recorded_at  TEXT NOT NULL,
    last_seen_at TEXT NOT NULL
);

-- The prune sweep deletes by last sighting, bounded and ordered; this index
-- keeps the sweep from scanning the whole table.
CREATE INDEX IF NOT EXISTS idx_intake_hashes_last_seen
    ON intake_hashes (last_seen_at, content_hash);
