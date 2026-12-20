-- 0084: Signed agent identity — PostgreSQL physical shape.
--
-- The enrolled-public-key and replay-nonce tables behind
-- ``AgentIdentityRepository`` (V8-O08 job J2b, docs/design/AGENT_IDENTITY.md
-- § 3.3), mirroring the SQLite shape in
-- ``migrations_sqlite/0084_agent_identities.sql``:
--
--   agent_identities            one row per agent_id: the enrolled public key,
--                               the principal it acts for, its scopes as
--                               canonical JSON text, the label, the key
--                               version, and the lifecycle instants. The
--                               primary key on agent_id is the fence the
--                               first-creation insert conflicts against.
--   agent_identity_key_history  the superseded generations rotation left
--                               behind, each marked with the instant it stopped
--                               being current. Bounded per agent by the
--                               repository, not by the schema.
--   agent_identity_nonces       one row per (agent_id, nonce) the replay gate
--                               has consumed. The composite primary key is the
--                               first-use fence.
--
-- Every instant is TEXT in the ONE canonical form the contract pins
-- (``YYYY-MM-DDTHH:MM:SS.ffffffZ``), not a native timestamp type. With a single
-- fixed-width spelling text comparison IS instant comparison, so the expiry
-- gate, the revocation fences, the active count and the keyset page cursor all
-- compare stored instants correctly as text. A ``timestamptz`` column would
-- renormalize the fractional precision on the way in and break that; the
-- boundary values ``...000000Z`` and ``...999999Z`` both round-trip
-- byte-identically here.
--
-- Additive and replay-safe: every statement is guarded (``IF NOT EXISTS``),
-- nothing is dropped and no stored value is rewritten. A fresh database and
-- one upgraded from an earlier release end with the same shape.
--
-- The MySQL family, Oracle and Db2 mirrors of these tables are a follow-up
-- slice; only SQLite and PostgreSQL advertise the agent-identity capability
-- until their migrations land.

BEGIN;

CREATE TABLE IF NOT EXISTS agent_identities (
    agent_id       TEXT        NOT NULL PRIMARY KEY,
    user_id        TEXT        NOT NULL,
    public_key     BYTEA       NOT NULL,
    label          TEXT,
    scopes         TEXT,
    key_version    INTEGER     NOT NULL DEFAULT 1,
    created_at     TEXT        NOT NULL,
    expires_at     TEXT,
    revoked_at     TEXT,
    rotated_from   TEXT,
    owner_id       TEXT        NOT NULL,
    enrolled_by    TEXT        NOT NULL,
    proof_recorded INTEGER     NOT NULL DEFAULT 0,
    rotated_by     TEXT,
    superseded_at  TEXT
);

-- The active-count and keyset-page reads are principal-scoped and ordered by
-- (created_at, agent_id); this index serves both.
CREATE INDEX IF NOT EXISTS idx_agent_identities_user_created
    ON agent_identities (user_id, created_at, agent_id);

CREATE TABLE IF NOT EXISTS agent_identity_key_history (
    agent_id       TEXT        NOT NULL,
    user_id        TEXT        NOT NULL,
    public_key     BYTEA       NOT NULL,
    label          TEXT,
    scopes         TEXT,
    key_version    INTEGER     NOT NULL,
    created_at     TEXT        NOT NULL,
    expires_at     TEXT,
    revoked_at     TEXT,
    rotated_from   TEXT,
    owner_id       TEXT        NOT NULL,
    enrolled_by    TEXT        NOT NULL,
    proof_recorded INTEGER     NOT NULL DEFAULT 0,
    rotated_by     TEXT,
    superseded_at  TEXT,
    PRIMARY KEY (agent_id, key_version)
);

-- A revocation stamps every retained generation, and the latest-rotation floor
-- reads the maximum superseded_at per agent; this index serves both.
CREATE INDEX IF NOT EXISTS idx_agent_identity_key_history_agent
    ON agent_identity_key_history (agent_id, superseded_at);

CREATE TABLE IF NOT EXISTS agent_identity_nonces (
    agent_id      TEXT    NOT NULL,
    nonce         TEXT    NOT NULL,
    first_seen_at TEXT    NOT NULL,
    expires_at    TEXT    NOT NULL,
    PRIMARY KEY (agent_id, nonce)
);

-- The prune sweep deletes by expiry, bounded and ordered; this index serves it
-- and keeps the sweep from scanning the whole table.
CREATE INDEX IF NOT EXISTS idx_agent_identity_nonces_expires
    ON agent_identity_nonces (expires_at);

COMMIT;