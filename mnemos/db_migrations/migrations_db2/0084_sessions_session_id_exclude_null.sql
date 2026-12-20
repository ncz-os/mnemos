-- migration: 0084_sessions_session_id_exclude_null
-- target:    IBM Db2 12.1.x
-- purpose:   idx_sessions_session_id is a UNIQUE index on the nullable legacy
--            column sessions.session_id. Db2 treats NULL keys as equal in a
--            unique index, so only one session row with a NULL session_id can
--            exist and the second session insert fails with SQL0803N. The
--            repository does not write session_id, so every session has NULL.
--            Rebuild the index with EXCLUDE NULL KEYS (the same form 0083 uses
--            for the webhook chain indexes) so NULLs no longer collide while
--            non-NULL values stay unique. Replay-safe: the index is rebuilt
--            only while it still indexes NULL keys.
BEGIN NOT ATOMIC
  IF EXISTS (
    SELECT 1 FROM SYSCAT.INDEXES
    WHERE INDSCHEMA = CURRENT SCHEMA AND INDNAME = 'IDX_SESSIONS_SESSION_ID' AND NULLKEYS = 'Y'
  ) THEN
    EXECUTE IMMEDIATE 'DROP INDEX idx_sessions_session_id';
    EXECUTE IMMEDIATE 'CREATE UNIQUE INDEX idx_sessions_session_id ON sessions(session_id) EXCLUDE NULL KEYS';
  END IF;
END@
