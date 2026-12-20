-- migration: 0085_consultation_memory_refs_null_memory
-- target:    IBM Db2 12.1.x
-- purpose:   uniq_consultation_memory is a UNIQUE index on
--            (consultation_id, memory_id), and memory_id is nullable: the
--            foreign key to memories is ON DELETE SET NULL. Db2 treats NULL
--            key parts as equal in a unique index, so a second row with the
--            same consultation_id and a NULL memory_id fails with SQL0803N,
--            and deleting two memories that one consultation referenced
--            fails the same way. EXCLUDE NULL KEYS does not help: it only
--            drops keys whose columns are ALL null, and consultation_id is
--            NOT NULL. Rebuild the index on an expression that gives every
--            NULL-memory row its own key (the row id under a prefix no memory
--            id can have), so NULL rows stay distinct, as on the other
--            engines, while non-NULL (consultation_id, memory_id) pairs stay
--            unique. Replay-safe: the index is rebuilt only while it still
--            indexes the plain column pair.
BEGIN NOT ATOMIC
  IF EXISTS (
    SELECT 1 FROM SYSCAT.INDEXES
    WHERE INDSCHEMA = CURRENT SCHEMA AND INDNAME = 'UNIQ_CONSULTATION_MEMORY'
      AND COLNAMES = '+CONSULTATION_ID+MEMORY_ID'
  ) THEN
    EXECUTE IMMEDIATE 'DROP INDEX uniq_consultation_memory';
    EXECUTE IMMEDIATE 'CREATE UNIQUE INDEX uniq_consultation_memory ON consultation_memory_refs (consultation_id, COALESCE(memory_id, ''null:'' || id))';
  END IF;
END@
