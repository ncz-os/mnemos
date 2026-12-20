-- migration: 0088_agent_identities
-- target:    IBM Db2 12.1.x (native Db2 — no ORA-compat required)
-- purpose:   the signed-agent-identity tables (V8-O08 job J4,
--            docs/design/AGENT_IDENTITY.md § 3.3): the current key generation
--            per agent, the bounded history of superseded generations, and the
--            replay nonces the request gate consumes. Mirrors Oracle
--            migration 0085_agent_identities.sql and PostgreSQL/SQLite
--            migration 0084_agent_identities.sql.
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
--                                  UPDATE ... USE AND KEEP EXCLUSIVE LOCKS for
--                                  the rest of its transaction, so the cap
--                                  checks that count rows and then insert (the
--                                  per-principal active cap, the store identity
--                                  ceiling, the nonce budgets, the revoke
--                                  critical section) are serialized across
--                                  sessions. The primary keys fence only the
--                                  one row they name, never a COUNT.
--
-- Dialect decisions for this engine:
--
--   * Identifiers are VARCHAR(n). Db2 compares VARCHAR case-SENSITIVELY and by
--     code point on this UTF-8 database (the default IDENTITY collation), so
--     'A' and 'a' are different keys and the keyset order matches the
--     SQLite/PostgreSQL reference. Db2 does pad-compare trailing blanks, so
--     'a' and 'a ' name the same key; the repository refuses a trailing space
--     before anything is stored, which is what keeps two distinct principals
--     from becoming the same row. The migration relies on no other collation.
--   * public_key is BLOB(32): exactly the 32-byte Ed25519 key, no text
--     renormalization.
--   * Every instant is VARCHAR(32) in the ONE canonical text form the
--     contract pins (``YYYY-MM-DDTHH:MM:SS.ffffffZ`` — UTC, Z suffix, exactly
--     six fractional digits, 32 characters). This is NOT a style choice: with
--     a single fixed-width spelling text comparison IS instant comparison, so
--     the expiry gate, the revocation fences, the active count and the keyset
--     page cursor all compare stored instants correctly as text. A TIMESTAMP
--     column would renormalize the fractional precision on the way in and
--     break that; the boundary values ``...000000Z`` and ``...999999Z`` both
--     round-trip byte-identically as text.
--   * scopes is VARCHAR(4000): the canonical compact JSON text of at most 16
--     scope names from the closed vocabulary, far inside the limit. NULL
--     (unset) and the empty list stay distinct: the repository stores the
--     JSON text ``[]`` for an explicitly empty scope list and NULL for unset.
--   * The DDL is wrapped in ``BEGIN ... END`` blocks with a CONTINUE HANDLER
--     on SQLSTATE '42710' (object already exists) so a replay against an
--     already-provisioned database is a no-op; the migration runner also
--     treats 42710 as benign. Statement terminator is ``@`` (the Db2 CLP
--     convention used across mnemos/db_migrations/migrations_db2/).

-- ────────────────────────────────────────────────────────────────────────────
-- 1. agent_identities: the current key generation per agent.
-- ────────────────────────────────────────────────────────────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE TABLE agent_identities (
    agent_id       VARCHAR(128) NOT NULL,
    user_id        VARCHAR(128) NOT NULL,
    public_key     BLOB(32) NOT NULL,
    label          VARCHAR(128),
    scopes         VARCHAR(4000),
    key_version    INTEGER DEFAULT 1 NOT NULL,
    created_at     VARCHAR(32) NOT NULL,
    expires_at     VARCHAR(32),
    revoked_at     VARCHAR(32),
    rotated_from   VARCHAR(128),
    owner_id       VARCHAR(128) NOT NULL,
    enrolled_by    VARCHAR(128) NOT NULL,
    proof_recorded SMALLINT DEFAULT 0 NOT NULL,
    rotated_by     VARCHAR(128),
    superseded_at  VARCHAR(32),
    CONSTRAINT pk_agent_identities PRIMARY KEY (agent_id)
  )';
END@

-- The active-count and keyset-page reads are principal-scoped and ordered by
-- (created_at, agent_id); this index serves both.
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_agent_identities_user_created ON agent_identities (user_id, created_at, agent_id)';
END@

-- ────────────────────────────────────────────────────────────────────────────
-- 2. agent_identity_key_history: the superseded generations.
-- ────────────────────────────────────────────────────────────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE TABLE agent_identity_key_history (
    agent_id       VARCHAR(128) NOT NULL,
    user_id        VARCHAR(128) NOT NULL,
    public_key     BLOB(32) NOT NULL,
    label          VARCHAR(128),
    scopes         VARCHAR(4000),
    key_version    INTEGER NOT NULL,
    created_at     VARCHAR(32) NOT NULL,
    expires_at     VARCHAR(32),
    revoked_at     VARCHAR(32),
    rotated_from   VARCHAR(128),
    owner_id       VARCHAR(128) NOT NULL,
    enrolled_by    VARCHAR(128) NOT NULL,
    proof_recorded SMALLINT DEFAULT 0 NOT NULL,
    rotated_by     VARCHAR(128),
    superseded_at  VARCHAR(32),
    CONSTRAINT pk_agent_identity_key_history PRIMARY KEY (agent_id, key_version)
  )';
END@

-- A revocation stamps every retained generation, and the latest-rotation floor
-- reads the maximum superseded_at per agent; this index serves both.
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_agent_identity_key_history_agent ON agent_identity_key_history (agent_id, superseded_at)';
END@

-- ────────────────────────────────────────────────────────────────────────────
-- 3. agent_identity_nonces: the replay nonces.
-- ────────────────────────────────────────────────────────────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE TABLE agent_identity_nonces (
    agent_id      VARCHAR(128) NOT NULL,
    nonce         VARCHAR(64) NOT NULL,
    first_seen_at VARCHAR(32) NOT NULL,
    expires_at    VARCHAR(32) NOT NULL,
    CONSTRAINT pk_agent_identity_nonces PRIMARY KEY (agent_id, nonce)
  )';
END@

-- The prune sweep deletes by expiry, bounded and ordered; this index serves it
-- and keeps the sweep from scanning the whole table.
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_agent_identity_nonces_expires ON agent_identity_nonces (expires_at)';
END@

-- ────────────────────────────────────────────────────────────────────────────
-- 4. agent_identity_fences: the pre-seeded fence rows.
-- ────────────────────────────────────────────────────────────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE TABLE agent_identity_fences (
    fence_id INTEGER NOT NULL,
    CONSTRAINT pk_agent_identity_fences PRIMARY KEY (fence_id)
  )';
END@

BEGIN
  DECLARE i INTEGER DEFAULT 0;
  DECLARE CONTINUE HANDLER FOR SQLSTATE '23505' BEGIN END;
  WHILE i < 64 DO
    INSERT INTO agent_identity_fences (fence_id) VALUES (i);
    SET i = i + 1;
  END WHILE;
END@
