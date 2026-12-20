-- 0085: Signed agent identity — Oracle physical shape.
-- Mirror of migrations/0084_agent_identities.sql (PostgreSQL) and
-- migrations_sqlite/0084_agent_identities.sql (SQLite) for what the tables
-- hold and why (V8-O08 job J4, docs/design/AGENT_IDENTITY.md § 3.3).
--
-- Four tables, one shape for the first three and a fence table for the cap
-- critical sections:
--
--   agent_identities               one row per agent_id: the enrolled public
--                                  key, the principal it acts for, its scopes
--                                  as canonical JSON text, the label, the key
--                                  version, and the lifecycle instants. The
--                                  primary key on agent_id is the fence the
--                                  first-creation insert conflicts against.
--   agent_identity_key_history     the superseded generations rotation left
--                                  behind, each marked with the instant it
--                                  stopped being current. Bounded per agent by
--                                  the repository, not by the schema.
--   agent_identity_nonces          one row per (agent_id, nonce) the replay
--                                  gate has consumed. The composite primary
--                                  key is the first-use fence.
--   agent_identity_fences          64 pre-seeded rows, one per fence slot. The
--                                  repository locks one with SELECT ... FOR
--                                  UPDATE for the rest of its transaction, so
--                                  the cap checks that count rows and then
--                                  insert (the per-principal active cap, the
--                                  store identity ceiling, the nonce budgets,
--                                  the revoke critical section) are serialized
--                                  across sessions. Oracle's READ COMMITTED
--                                  isolation does not serialize them and the
--                                  primary keys fence only the one row they
--                                  name, never a COUNT.
--
-- Dialect decisions for this engine:
--
--   * Identifiers are VARCHAR2(128) BYTE. Oracle VARCHAR2 defaults to BYTE
--     semantics, which is the exact-match shape the contract pins: a
--     case-insensitive or blank-padded comparison would make two distinct
--     principals the same row. agent_id is lowercase-only by the § 3.1
--     shape, so a case-insensitive collation cannot collide two valid ids,
--     and the repository refuses a trailing space before anything is stored.
--   * public_key is RAW(32): exactly the 32-byte Ed25519 key, no text
--     renormalization.
--   * Every instant is VARCHAR2(32) in the ONE canonical text form the
--     contract pins (``YYYY-MM-DDTHH:MM:SS.ffffffZ`` — UTC, Z suffix, exactly
--     six fractional digits, 32 characters). This is NOT a style choice: with
--     a single fixed-width spelling text comparison IS instant comparison, so
--     the expiry gate, the revocation fences, the active count and the keyset
--     page cursor all compare stored instants correctly as text. A TIMESTAMP
--     WITH TIME ZONE column would renormalize the fractional precision on the
--     way in and break that; the boundary values ``...000000Z`` and
--     ``...999999Z`` both round-trip byte-identically as text.
--   * scopes is VARCHAR2(4000): the canonical compact JSON text of at most
--     16 scope names from the closed vocabulary, far inside the limit, and a
--     byte-length that needs no CLOB locator. NULL (unset) and '' cannot be
--     confused because Oracle stores '' as NULL and the repository never
--     stores an empty scope list — it stores the JSON text ``[]``.
--   * Ordering is binary. NLS_COMP and NLS_SORT default to BINARY, and the
--     columns are BYTE-semantics VARCHAR2, so the keyset page cursor and the
--     prune order compare identifiers and instants by byte value, which for the
--     lowercase-ASCII ids and the canonical instants is code-point order, the
--     order the SQLite and PostgreSQL reference uses. (A session that sets a
--     linguistic NLS_COMP/NLS_SORT would change that; the repository does not.)
--   * Additive and replay-safe: every object is created only when absent
--     (USER_TABLES / USER_INDEXES guards), nothing is dropped or rewritten.
--     The guard uses anonymous PL/SQL blocks, the shape every sibling Oracle
--     migration uses.

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'AGENT_IDENTITIES';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE agent_identities (
        agent_id       VARCHAR2(128 BYTE) NOT NULL,
        user_id        VARCHAR2(128 BYTE) NOT NULL,
        public_key     RAW(32) NOT NULL,
        label          VARCHAR2(128 BYTE),
        scopes         VARCHAR2(4000 BYTE),
        key_version    NUMBER(10) DEFAULT 1 NOT NULL,
        created_at     VARCHAR2(32 BYTE) NOT NULL,
        expires_at     VARCHAR2(32 BYTE),
        revoked_at     VARCHAR2(32 BYTE),
        rotated_from   VARCHAR2(128 BYTE),
        owner_id       VARCHAR2(128 BYTE) NOT NULL,
        enrolled_by    VARCHAR2(128 BYTE) NOT NULL,
        proof_recorded NUMBER(1) DEFAULT 0 NOT NULL,
        rotated_by     VARCHAR2(128 BYTE),
        superseded_at  VARCHAR2(32 BYTE),
        CONSTRAINT pk_agent_identities PRIMARY KEY (agent_id)
      )
    ]';
  END IF;

  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name = 'IDX_AGENT_IDENTITIES_USER_CREATED';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_agent_identities_user_created ON agent_identities (user_id, created_at, agent_id)';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'AGENT_IDENTITY_KEY_HISTORY';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE agent_identity_key_history (
        agent_id       VARCHAR2(128 BYTE) NOT NULL,
        user_id        VARCHAR2(128 BYTE) NOT NULL,
        public_key     RAW(32) NOT NULL,
        label          VARCHAR2(128 BYTE),
        scopes         VARCHAR2(4000 BYTE),
        key_version    NUMBER(10) NOT NULL,
        created_at     VARCHAR2(32 BYTE) NOT NULL,
        expires_at     VARCHAR2(32 BYTE),
        revoked_at     VARCHAR2(32 BYTE),
        rotated_from   VARCHAR2(128 BYTE),
        owner_id       VARCHAR2(128 BYTE) NOT NULL,
        enrolled_by    VARCHAR2(128 BYTE) NOT NULL,
        proof_recorded NUMBER(1) DEFAULT 0 NOT NULL,
        rotated_by     VARCHAR2(128 BYTE),
        superseded_at  VARCHAR2(32 BYTE),
        CONSTRAINT pk_agent_identity_key_history PRIMARY KEY (agent_id, key_version)
      )
    ]';
  END IF;

  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name = 'IDX_AGENT_IDENTITY_KEY_HISTORY_AGENT';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_agent_identity_key_history_agent ON agent_identity_key_history (agent_id, superseded_at)';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'AGENT_IDENTITY_NONCES';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE agent_identity_nonces (
        agent_id      VARCHAR2(128 BYTE) NOT NULL,
        nonce         VARCHAR2(64 BYTE) NOT NULL,
        first_seen_at VARCHAR2(32 BYTE) NOT NULL,
        expires_at    VARCHAR2(32 BYTE) NOT NULL,
        CONSTRAINT pk_agent_identity_nonces PRIMARY KEY (agent_id, nonce)
      )
    ]';
  END IF;

  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name = 'IDX_AGENT_IDENTITY_NONCES_EXPIRES';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_agent_identity_nonces_expires ON agent_identity_nonces (expires_at)';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'AGENT_IDENTITY_FENCES';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE agent_identity_fences (
        fence_id NUMBER(5) NOT NULL,
        CONSTRAINT pk_agent_identity_fences PRIMARY KEY (fence_id)
      )
    ]';
  END IF;
END;
/

BEGIN
  FOR i IN 0 .. 63 LOOP
    BEGIN
      INSERT INTO agent_identity_fences (fence_id) VALUES (i);
    EXCEPTION
      WHEN DUP_VAL_ON_INDEX THEN NULL;
    END;
  END LOOP;
  COMMIT;
END;
/
