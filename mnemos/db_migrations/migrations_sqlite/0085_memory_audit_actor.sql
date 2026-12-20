-- migration: 0085_memory_audit_actor
-- target:    SQLite
-- purpose:   audit-chain actor column for the signed agent identity
--            (V8-O08 job J9, docs/design/AGENT_IDENTITY.md § 3.8).
--            The actor is the agent id of the request that caused the
--            mutation, signed as part of the payload from version 3; the
--            empty string means no signed agent acted.
--
-- SQLite has no ADD COLUMN IF NOT EXISTS, so replaying this file on a
-- database that already carries the column raises
-- ``duplicate column name``. The SQLite migration runner
-- (_apply_migrations in mnemos/persistence/sqlite.py) treats that exact
-- error as a no-op, so this stays idempotent on existing files.
--
-- The ``memory_audit_chain`` baseline (``migrations_v6_2_audit_chain_sqlite.sql``)
-- deliberately does NOT carry the column: the ordered runner applies this
-- file after the baseline on every database, so the column has exactly one
-- origin on every database, fresh or upgraded.

ALTER TABLE memory_audit_chain ADD COLUMN actor TEXT NOT NULL DEFAULT '';
