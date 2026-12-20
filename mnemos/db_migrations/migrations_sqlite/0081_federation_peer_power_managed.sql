-- migration: 0081_federation_peer_power_managed
-- target:    SQLite
-- purpose:   per-peer ``power_managed`` flag. Some hosts are suspended by a
--            power keeper when idle; an unreachable power-managed peer is
--            reported as 'sleeping' instead of 'degraded' and its state
--            change is logged at INFO. The flag changes wording and level
--            only — never transport, timing, or anything that could reach a
--            sleeping host. Default false keeps existing peers unchanged.
--
-- SQLite has no ADD COLUMN IF NOT EXISTS, so replaying this file on a
-- database that already carries the column raises
-- ``duplicate column name``. The SQLite migration runner
-- (_apply_migrations in mnemos/persistence/sqlite.py) treats that exact
-- error as a no-op, so this stays idempotent on existing files.
--
-- The ``federation_peers`` baseline (``CREATE TABLE IF NOT EXISTS`` in
-- migrations.sql) deliberately does NOT carry the column: ``migrations.sql``
-- is itself the first entry of ``SQLITE_MIGRATION_FILES``, so it runs in the
-- same pass, immediately before this file. On a fresh database the baseline
-- creates the table without ``power_managed`` and this statement adds it —
-- the same single path an upgraded database takes. The column therefore has
-- exactly one origin on every database, fresh or upgraded.

ALTER TABLE federation_peers ADD COLUMN power_managed INTEGER NOT NULL DEFAULT 0;

-- The reachability sample the bounded-backoff gate reads. One column per
-- fact: when the peer last failed to answer at all, and why. Kept apart from
-- last_error/last_error_at on purpose: those name the last recorded FAULT,
-- and an unreachable peer is not a fault, so a sleeping host must not appear
-- in the status endpoint's error_count.

ALTER TABLE federation_peers ADD COLUMN last_unreachable_at TEXT;

ALTER TABLE federation_peers ADD COLUMN last_unreachable_reason TEXT;
