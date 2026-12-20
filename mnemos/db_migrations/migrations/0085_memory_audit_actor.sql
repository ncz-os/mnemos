-- migration: 0085_memory_audit_actor
-- target:    PostgreSQL 16
-- purpose:   audit-chain actor column for the signed agent identity
--            (V8-O08 job J9, docs/design/AGENT_IDENTITY.md § 3.8).
--            The actor is the agent id of the request that caused the
--            mutation, signed as part of the payload from version 3; the
--            empty string means no signed agent acted.
-- replay:    every statement is IF NOT EXISTS; this series is re-run on start.

ALTER TABLE memory_audit_chain
  ADD COLUMN IF NOT EXISTS actor TEXT NOT NULL DEFAULT '';
