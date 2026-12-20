-- migration: 0084_agent_identities
-- target:    SQLite
-- purpose:   the signed-agent-identity tables (V8-O08 job J2b,
--            docs/design/AGENT_IDENTITY.md § 3.3): the current key generation
--            per agent, the bounded history of superseded generations, and the
--            replay nonces the request gate consumes.
--
-- Three tables, one shape:
--
--   agent_identities               one row per agent_id: the enrolled public
--                                  key, the principal it acts for, its scopes
--                                  as canonical JSON text, the label, the key
--                                  version, and the lifecycle instants
--                                  (created, expires, revoked, superseded).
--                                  The primary key on agent_id is the fence
--                                  the first-creation insert conflicts against.
--   agent_identity_key_history     the superseded generations rotation left
--                                  behind, each marked with the instant it
--                                  stopped being current. Bounded per agent by
--                                  the repository, not by the schema, so a
--                                  rotation past the bound is refused rather
--                                  than dropping the head of the chain.
--   agent_identity_nonces          one row per (agent_id, nonce) the replay
--                                  gate has consumed. The composite primary key
--                                  is the first-use fence: the conflict-safe
--                                  insert is the atomic claim.
--
-- Every instant is stored as TEXT in the ONE canonical form the contract pins
-- (``YYYY-MM-DDTHH:MM:SS.ffffffZ`` — UTC, Z suffix, exactly six fractional
-- digits). That is not a style choice: with a single fixed-width spelling,
-- text comparison IS instant comparison, so the expiry gate, the revocation
-- fences, the active count and the keyset page cursor can all compare stored
-- instants as text and get the right answer. A native datetime column would
-- renormalize the fractional precision on the way in and break that. The two
-- boundary values ``...000000Z`` and ``...999999Z`` are the ends of that
-- guarantee; both round-trip byte-identically.
--
-- Additive and replay-safe: every statement is guarded with
-- ``IF NOT EXISTS`` and nothing is dropped or rewritten, so a fresh database
-- and one upgraded from an earlier release end with the same shape.

CREATE TABLE IF NOT EXISTS agent_identities (
    agent_id       TEXT    NOT NULL PRIMARY KEY,
    user_id        TEXT    NOT NULL,
    public_key     BLOB    NOT NULL,
    label          TEXT,
    scopes         TEXT,
    key_version    INTEGER NOT NULL DEFAULT 1,
    created_at     TEXT    NOT NULL,
    expires_at     TEXT,
    revoked_at     TEXT,
    rotated_from   TEXT,
    owner_id       TEXT    NOT NULL,
    enrolled_by    TEXT    NOT NULL,
    proof_recorded INTEGER NOT NULL DEFAULT 0,
    rotated_by     TEXT,
    superseded_at  TEXT
);

-- The active-count and keyset-page reads are principal-scoped and ordered by
-- (created_at, agent_id); this index serves both.
CREATE INDEX IF NOT EXISTS idx_agent_identities_user_created
    ON agent_identities (user_id, created_at, agent_id);

CREATE TABLE IF NOT EXISTS agent_identity_key_history (
    agent_id       TEXT    NOT NULL,
    user_id        TEXT    NOT NULL,
    public_key     BLOB    NOT NULL,
    label          TEXT,
    scopes         TEXT,
    key_version    INTEGER NOT NULL,
    created_at     TEXT    NOT NULL,
    expires_at     TEXT,
    revoked_at     TEXT,
    rotated_from   TEXT,
    owner_id       TEXT    NOT NULL,
    enrolled_by    TEXT    NOT NULL,
    proof_recorded INTEGER NOT NULL DEFAULT 0,
    rotated_by     TEXT,
    superseded_at  TEXT,
    PRIMARY KEY (agent_id, key_version)
);

-- A revocation stamps every retained generation, and the latest-rotation floor
-- reads the maximum superseded_at per agent; this index serves both.
CREATE INDEX IF NOT EXISTS idx_agent_identity_key_history_agent
    ON agent_identity_key_history (agent_id, superseded_at);

CREATE TABLE IF NOT EXISTS agent_identity_nonces (
    agent_id      TEXT NOT NULL,
    nonce         TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    expires_at    TEXT NOT NULL,
    PRIMARY KEY (agent_id, nonce)
);

-- The prune sweep deletes by expiry, bounded and ordered; this index serves it
-- and keeps the sweep from scanning the whole table.
CREATE INDEX IF NOT EXISTS idx_agent_identity_nonces_expires
    ON agent_identity_nonces (expires_at);