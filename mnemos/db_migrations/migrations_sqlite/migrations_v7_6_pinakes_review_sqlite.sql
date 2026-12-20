-- PINAKES review lifecycle — SQLite mirror of the pinakes_review tables.
--
-- One row per (namespace, slug) holds the letter's review state
-- (draft / verified / published), the content_hash the current content was
-- compiled with, a confidence score, a monotonic revision, and the reviewer.
-- The hash column is the hand-edit fence: a compiler write carries the hash
-- it compiled against and is refused when another write (a human edit or a
-- second compiler) has moved it since.
--
-- Feedback lives in pinakes_review_rejections, one row per rejection of a
-- revision, so a later revision does not inherit stale feedback.
--
-- Every statement is IF NOT EXISTS, so a fresh database and an upgraded one
-- end in the same shape.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS pinakes_review (
    namespace    TEXT NOT NULL,
    slug         TEXT NOT NULL,
    state        TEXT NOT NULL DEFAULT 'draft',
    content_hash TEXT,
    confidence   REAL NOT NULL DEFAULT 0.5,
    revision     INTEGER NOT NULL DEFAULT 1,
    reviewer     TEXT,
    invalidated_at TEXT,
    updated_at   TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (namespace, slug),
    CONSTRAINT ck_pinakes_review_state
        CHECK (state IN ('draft', 'verified', 'published'))
);

CREATE INDEX IF NOT EXISTS idx_pinakes_review_state ON pinakes_review(namespace, state);

CREATE TABLE IF NOT EXISTS pinakes_review_rejections (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace   TEXT NOT NULL,
    slug        TEXT NOT NULL,
    revision    INTEGER NOT NULL,
    reason      TEXT NOT NULL,
    detail      TEXT,
    rejected_by TEXT,
    created_at  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_pinakes_review_rejections_slug
    ON pinakes_review_rejections(namespace, slug, revision);
