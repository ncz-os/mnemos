-- migration: 0084_agent_identities
-- target:    MariaDB 11.7+
-- purpose:   the signed-agent-identity tables (V8-O08 job J3,
--            docs/design/AGENT_IDENTITY.md § 3.3): the current key generation
--            per agent, the bounded history of superseded generations, and the
--            replay nonces the request gate consumes. Mirrors
--            migrations/0084_agent_identities.sql (canonical PG) and
--            migrations_sqlite/0084_agent_identities.sql.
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
--
-- Every instant is VARCHAR(32) in the ONE canonical form the contract pins
-- (YYYY-MM-DDTHH:MM:SS.ffffffZ — UTC, Z suffix, exactly six fractional
-- digits). That is not a style choice: with a single fixed-width spelling,
-- text comparison IS instant comparison, so the expiry gate, the revocation
-- fences, the active count and the keyset page cursor can all compare stored
-- instants as text and get the right answer. A TIMESTAMP column would
-- renormalize the fractional precision on the way in and break that; the two
-- boundary values ...000000Z and ...999999Z are the ends of that
-- guarantee and both round-trip byte-identically here.
--
-- The identifier and text columns are declared with explicit binary
-- collations: the contract refuses a case-insensitive match
-- (utf8mb4_unicode_ci), under which two distinct principals would be the
-- same row. agent_id and nonce are ascii-only by the § 3.1/§ 3.2
-- shapes, so they carry ascii_bin; the principal, owner, enroller and
-- label columns carry utf8mb4_bin. The table default stays
-- utf8mb4_unicode_ci like every other table in the family; the
-- collation that matters is the one on the columns the repository matches
-- and compares.
--
-- Additive and replay-safe: every table is created with IF NOT EXISTS and
-- the indexes are declared inline in the table definition. MariaDB accepts
-- IF NOT EXISTS on a standalone CREATE INDEX, but CREATE TABLE IF NOT EXISTS
-- already makes the whole table, indexes and constraints included,
-- idempotent, so the inline form is the replay-safe one on both engines —
-- the same convention as 0043_memory_acl and 0076_pinakes_review_lifecycle.

CREATE TABLE IF NOT EXISTS agent_identities (
    agent_id       VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    user_id        VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    public_key     VARBINARY(32) NOT NULL,
    label          VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    scopes         TEXT          NULL,
    key_version    INT           NOT NULL DEFAULT 1,
    created_at     VARCHAR(32)   NOT NULL,
    expires_at     VARCHAR(32)   NULL,
    revoked_at     VARCHAR(32)   NULL,
    rotated_from   VARCHAR(191)  NULL,
    owner_id       VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    enrolled_by    VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    proof_recorded TINYINT(1)    NOT NULL DEFAULT 0,
    rotated_by     VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    superseded_at  VARCHAR(32)   NULL,
    PRIMARY KEY (agent_id),
    KEY idx_agent_identities_user_created (user_id, created_at, agent_id),
    CONSTRAINT chk_agent_identities_key_version
        CHECK (key_version >= 1),
    CONSTRAINT chk_agent_identities_proof_recorded
        CHECK (proof_recorded IN (0, 1)),
    CONSTRAINT chk_agent_identities_public_key_length
        CHECK (LENGTH(public_key) = 32)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS agent_identity_key_history (
    agent_id       VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    user_id        VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    public_key     VARBINARY(32) NOT NULL,
    label          VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    scopes         TEXT          NULL,
    key_version    INT           NOT NULL,
    created_at     VARCHAR(32)   NOT NULL,
    expires_at     VARCHAR(32)   NULL,
    revoked_at     VARCHAR(32)   NULL,
    rotated_from   VARCHAR(191)  NULL,
    owner_id       VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    enrolled_by    VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    proof_recorded TINYINT(1)    NOT NULL DEFAULT 0,
    rotated_by     VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    superseded_at  VARCHAR(32)   NULL,
    PRIMARY KEY (agent_id, key_version),
    KEY idx_agent_identity_key_history_agent (agent_id, superseded_at),
    CONSTRAINT chk_agent_identity_key_history_key_version
        CHECK (key_version >= 1),
    CONSTRAINT chk_agent_identity_key_history_proof_recorded
        CHECK (proof_recorded IN (0, 1)),
    CONSTRAINT chk_agent_identity_key_history_public_key_length
        CHECK (LENGTH(public_key) = 32)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS agent_identity_nonces (
    agent_id      VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    nonce         VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    first_seen_at VARCHAR(32) NOT NULL,
    expires_at    VARCHAR(32) NOT NULL,
    PRIMARY KEY (agent_id, nonce),
    KEY idx_agent_identity_nonces_expires (expires_at)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
