-- migration: 0089_memory_audit_actor
-- target:    IBM Db2 12.1.x
-- purpose:   audit-chain actor column for the signed agent identity
--            (V8-O08 job J9, docs/design/AGENT_IDENTITY.md § 3.8).
--            The actor is the agent id of the request that caused the
--            mutation, signed as part of the payload from version 3; the
--            empty string means no signed agent acted.
--
-- Replay-safe: the column is added only while it does not exist yet.

BEGIN NOT ATOMIC
  IF NOT EXISTS (
    SELECT 1 FROM SYSCAT.COLUMNS
    WHERE TABSCHEMA = CURRENT SCHEMA AND TABNAME = 'MEMORY_AUDIT_CHAIN' AND COLNAME = 'ACTOR'
  ) THEN
    EXECUTE IMMEDIATE 'ALTER TABLE memory_audit_chain ADD actor VARCHAR(128) NOT NULL DEFAULT ''''';
  END IF;
END@
