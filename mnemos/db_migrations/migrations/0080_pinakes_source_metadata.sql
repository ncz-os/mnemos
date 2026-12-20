-- 0080: PINAKES review — the source trust metadata column (Postgres).
--
-- The publish trust gate (P5) reads the source tier a compiler recorded with a
-- letter's content, and the provenance record behind it. Both live in one JSON
-- document on the review row rather than in columns: the record is opaque to
-- SQL, is never queried by value, and is written and read whole by the review
-- lifecycle on the caller's transaction.
--
-- ``0075_pinakes_review_lifecycle.sql`` created the table without this column.
-- It cannot be added to that file's ``CREATE``: a database that already ran
-- 0075 never re-applies it, so an upgraded node would keep a table the adapter
-- cannot read (its column list names ``source_metadata``). The column therefore
-- arrives from this separate additive migration, the Postgres counterpart of
-- ``migrations_sqlite/migrations_v7_8_pinakes_source_trust_sqlite.sql``.
--
-- Additive and replay-safe: ``ADD COLUMN IF NOT EXISTS`` makes the statement a
-- no-op on a database that already carries the column, a fresh one and an
-- upgraded one end with the same shape, and nothing is dropped or rewritten.
-- ---------------------------------------------------------------------------

BEGIN;

ALTER TABLE pinakes_review ADD COLUMN IF NOT EXISTS source_metadata JSON;

COMMIT;
