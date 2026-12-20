-- migration: 0085_memory_audit_actor
-- target:    MySQL 8.0+
-- purpose:   audit-chain actor column for the signed agent identity
--            (V8-O08 job J9, docs/design/AGENT_IDENTITY.md § 3.8).
--            The actor is the agent id of the request that caused the
--            mutation, signed as part of the payload from version 3; the
--            empty string means no signed agent acted.
--
-- MySQL has no ADD COLUMN IF NOT EXISTS, so a replay on an
-- already-migrated database raises error 1060. The provisioning helper
-- swallows exactly that code (see _ensure_mysql_audit_actor_schema
-- in mnemos/persistence/mysql.py), the same contract 0081 uses.

ALTER TABLE memory_audit_chain ADD COLUMN actor VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '';
