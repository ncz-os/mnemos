-- migration: 0086_memory_audit_actor
-- target:    Oracle 23ai
-- purpose:   audit-chain actor column for the signed agent identity
--            (V8-O08 job J9, docs/design/AGENT_IDENTITY.md § 3.8).
--            The actor is the agent id of the request that caused the
--            mutation, signed as part of the payload from version 3; no
--            actor (NULL here) means no signed agent acted.
--
-- Oracle stores the empty string as NULL, so the column is nullable with no
-- default: a NOT NULL column would refuse every write that has no actor
-- (ORA-01400). The repository maps NULL back to the empty string on read, so
-- the rest of the code sees the same value as on every other engine.
--
-- Oracle has no ADD COLUMN IF NOT EXISTS; the runner treats ORA-01430
-- (column already being added) as already-applied, matching 0081's contract.

ALTER TABLE memory_audit_chain ADD actor VARCHAR2(128);
