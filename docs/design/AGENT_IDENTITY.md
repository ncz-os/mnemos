# Optional signed agent identity (V8-O08)

Status: design. No product code ships with this document; it is the
specification the implementation jobs decompose into. Gating flag:
`MNEMOS_AGENT_IDENTITY_ENABLED` (default `off`).

Punch-list reference: `docs/v8-status/V8-PUNCHLIST.md` row V8-O08 —
"Optional signed agent identity (certificate envelope) next to API keys
and OAuth", engines sqlite, postgres, mysql, mariadb, oracle, db2,
size L. Revision 2 folds in the review decisions listed in section 8.

## 1. Problem

MNEMOS today authenticates callers with exactly two credential shapes:

1. **API keys** — a bearer secret minted by root through
   `POST /admin/users/{user_id}/apikeys` (`mnemos/api/routes/admin.py`),
   stored as a SHA-256 hash in `api_keys`, resolved per request by
   `get_current_user` (`mnemos/api/dependencies.py`) through
   `OAuthRepository.lookup_api_key`.
2. **OAuth sessions** — a browser session cookie minted by the
   authorization-code flow in `mnemos/api/routes/oauth.py`, resolved by
   `OAuthRepository.resolve_active_session`.

Both credentials are **bearer secrets**: whoever holds the string holds
the identity. A bearer secret can be copied, replayed from any host, and
leaks through logs, environment dumps, and process listings. For
interactive humans that trade is acceptable. For autonomous agents
talking to MNEMOS over MCP (stdio and HTTP/SSE transports) and REST, it
is the weak point of the whole deployment:

- an agent process is a long-lived, frequently shared environment —
  its bearer token is as shareable as the machine it runs on;
- there is no cryptographic binding between the request and the
  principal that authorized it, so an audit entry can only attest "the
  key was presented", never "the enrolled agent signed this";
- rotation and revocation of a bearer secret require the operator to
  reissue the secret to every holder; a signature scheme rotates the
  server-side record without ever touching a request payload.

The goal is an **optional third authentication mode**, off by default,
that coexists with API keys and OAuth: an enrolled agent holds an
Ed25519 key pair, signs each request (method, path, body hash,
timestamp, nonce), and the server maps a verified signature to a
principal and namespace. The design follows the repository ABC
persistence contract (`mnemos/persistence/base.py`) so the feature
ships on all six engines (sqlite, postgres, mysql, mariadb, oracle,
db2) with dialect-correct SQL, never raw `_lc._pool` access.

## 2. Goals and non-goals

### Goals

- Optional enrollment of agents by a root principal; public keys only
  on the server, private keys only on the agent.
- Per-request Ed25519 signatures over a canonical request tuple
  (method, path, body hash, timestamp, nonce), verified before the
  request reaches any route handler.
- Verified identity feeds the existing authorization model unchanged:
  ACLs (`mnemos/api/routes/acl.py`), namespace scoping
  (`mnemos/core/security.py`), and the audit chain actor field.
- Rotation and revocation with fail-closed behavior: an unverifiable,
  revoked, or expired identity is a 401, never a fallback to a weaker
  credential.
- Replay protection with a nonce store bounded in size and time,
  implemented on all six engines through the persistence layer.
- Works over both MCP transports (stdio and HTTP/SSE) and the REST
  surface.
- Error responses that leak nothing: no key material, no principal
  existence, no internal state in any failure response.
- Off by default; a deployment that never sets the flag behaves exactly
  as today.

### Non-goals

- **The server cannot prove an authorized agent told the truth.** A
  valid signature proves the holder of the private key sent the
  request. It says nothing about the accuracy of the content the agent
  wrote, the correctness of its reasoning, or whether a human approved
  it. The audit chain attests authorship of a request, not truth.
- Not a replacement for API keys or OAuth in this slice. The three
  modes coexist; operators pick per deployment.
- Not mutual TLS. The signature scheme is application-layer and works
  through any proxy that forwards the request; it does not authenticate
  the transport peer.
- Not hardware-backed keys (HSM/TPM) in this slice. The design keeps
  the crypto boundary thin enough that a hardware-backed signer can be
  swapped in later without changing the wire format.
- Not an agent-to-agent identity federation. Federation peers keep
  their existing `fed:` writer identities in the audit chain.
- Not a certificate authority for third parties. Enrollment is
  operator-internal: root enrolls agents this server serves.

## 3. Design

### 3.1 Key pairs and enrollment

An agent is enrolled by a root principal. Enrollment creates an Ed25519
key pair **on the agent side**; the server receives and stores only the
public key.

Enrollment flow (REST):

```
POST /admin/agents
{
  "agent_id": "agent-research-01",        // operator-chosen stable id
  "user_id": "alice",                     // principal the agent acts for
  "public_key": "base64(32-byte Ed25519 public key)",
  "label": "research agent",              // optional
  "expires_at": "2027-01-01T00:00:00Z"    // optional
}
```

- The route is root-only (`require_root`), mirrors the API-key admin
  routes in `mnemos/api/routes/admin.py`, and writes through the
  persistence ABC (§3.3), never raw SQL.
- A request that authenticated through a signed agent identity (the
  context carries `agent_id`) is refused on every identity route with a
  fixed 403, even when the principal behind the agent is root: these
  routes mint, rotate and revoke credentials, so only a bearer-
  authenticated root may call them.
- The server validates the public key is well-formed Ed25519 (32 bytes,
  decodable, on-curve check delegated to the `cryptography` library
  already in `requirements.txt`) and stores it in a new `agent_identities`
  table. The server **never generates or stores the private key**.
- The agent generates its key pair locally (e.g. `mnemos agent enroll`
  helper, or its own tooling) and submits the public key together with
  a proof of possession: a signature by the new private key over the
  canonical bytes of the enrollment request (agent_id, user_id,
  public_key, audience, timestamp). The server verifies it before it
  stores the key, so nobody can enroll a public key they do not hold.
  Enrollment without a valid proof is a 400.
- `agent_id` must match `^[a-z0-9][a-z0-9._-]{2,63}$` (no `:` or
  whitespace, so the `Authorization` header parses unambiguously).
- Duplicate `agent_id` is a 409, matching the API-key route behavior.
  A revoked `agent_id` is never reused; re-enrolling needs a new id.
- Optional `scopes` (default: all of the principal's rights): a
  closed list such as `read`, `write`, `delete`, `admin`. The input
  is accepted only as an exact `list` or `tuple` (an unordered or
  one-shot iterable is refused, because its order is not the
  caller's stated order), bounded by `AGENT_IDENTITY_MAX_SCOPES`
  entries before duplicate collapse. The server
  intersects the scope with the principal's rights, so a signed agent
  can be narrower than its principal, never wider. Least privilege is
  the recommended default for agents that only recall.
- **Enforcement (J6).** The request-time rights of an agent are the
  principal's rights narrowed by the identity's scopes, never wider.
  The principal's rights follow its role: `root` and `operator` hold
  `read`, `write`, `delete` and `admin`; `user` holds `read`, `write`
  and `delete`; any other role holds none, and an identity enrolled for
  it is refused. Unset scopes (`None`) mean all of the principal's
  rights; an explicit empty list means none. A request needs the scope
  of its method: `GET`, `HEAD` and `OPTIONS` need `read`; `POST`, `PUT`
  and `PATCH` need `write`; `DELETE` needs `delete`; any other method is
  refused. An operator-role principal whose identity lacks `admin` acts
  with the `user` role. A request outside the identity's scopes gets the
  same neutral 401 as every other refusal. The scope is chosen from the
  HTTP method only, so read-style `POST` routes such as search and
  rehydrate need `write`: a read-only identity cannot call them. That
  limits the recommended least-privilege default for agents that only
  recall to routes that use `GET`, until a route-level read marker
  exists; the marker is a follow-up item for J7. An identity whose `owner_id` differs from its `user_id` is
  refused.
- Per-principal cap: at most N active agent identities per user
  (default 10, same cap shape as `count_active_api_keys`).

The agent-side key file (when using the shipped helper) is written
`0600` under a path the operator controls; the design never requires
the server to hold or see private key material.

### 3.2 Request signing

Every signed request carries these headers:

```
Authorization: Agent <agent_id>:<base64url(signature)>
X-MNEMOS-Timestamp: <unix seconds, integer>
X-MNEMOS-Nonce: <random 128-bit, base64url, per request>
```

The signed payload is the canonical bytes of the tuple
(method, path, body hash, timestamp, nonce, agent_id), serialized with
the same JCS-lite canonicalization the audit chain already uses
(`mnemos/audit/crypto.py::_jcs`). Concretely:

```
signed_bytes = JCS({
  "v": 1,
  "agent_id": agent_id,
  "audience": audience,               // this server's configured id (MNEMOS_AGENT_AUDIENCE)
  "method": method.upper(),
  "path": path,
  "query": canonical_query,           // per-occurrence (name, has_value, value) parameters sorted by that triple, percent-decoded once, "" when none
  "body_hash": sha256(request_body).hexdigest(),   // hash of the empty string for bodyless requests
  "timestamp": timestamp,             // unix seconds as string
  "nonce": nonce,
})
signature = Ed25519.sign(private_key, signed_bytes)
```

Design decisions:

- **Path AND query are signed.** Many routes take security-relevant
  parameters in the query string (namespace, owner, include flags,
  limits). Leaving them unsigned would let anything that can modify a
  request in flight change what a valid signature authorizes. The
  query is canonicalized (sorted, decoded once) so proxies that reorder
  parameters do not break verification. The raw query must be
  printable ASCII only (RFC 3986, ``0x21``–``0x7E``): raw control
  characters, raw whitespace, and raw non-ASCII characters are refused,
  so a raw character is never treated as equal to its percent-encoded
  form.
- **The signed path is the decoded path.** The path in the canonical
  request is the one the router matches: the percent-decoded ASGI path.
  A client signs the decoded form (`/v1/item/a b`) even when it sends
  `/v1/item/a%20b`; a signature made over the still-encoded text does not
  verify. The query, by contrast, is taken from the raw query string and
  canonicalized as described above.
- **Audience is signed.** A signature made for one MNEMOS deployment
  never verifies on another that happens to hold the same public key.
- **Body hash, not body.** The signature binds the body's SHA-256, so
  the server verifies without holding the body in canonical form, and
  streaming bodies work. Bodyless requests (GET, DELETE) sign the empty
  hash.
- **Timestamp is unix seconds as a string**, integer, no fractional
  part, so every engine's clock comparison is exact.
- **Nonce is 128 random bits**, base64url, per request. The server
  records it (§3.4).

The verification order in `get_current_user` (see §3.5) is:

1. Detect the `Authorization: Agent` scheme (the existing
   `HTTPBearer` path keeps `Bearer`).
2. Parse `agent_id` and signature; 401 on malformed headers with no
   detail beyond "agent authentication failed".
3. Look up the agent identity through the ABC (§3.3). Unknown
   `agent_id` → 401 (same response as revoked/expired — see §3.10).
   For an unknown id the server still performs one dummy Ed25519
   verification against a fixed key, so response time does not reveal
   whether an id exists.
4. Check expiry and revocation; fail closed.
5. Check the timestamp is inside the clock-skew window (§3.4), on both
   sides of the server clock.
6. Verify the Ed25519 signature against the stored public key. The
   signature is verified BEFORE the nonce is recorded (§3.4), so a caller
   without the private key cannot write to the nonce store.
7. Resolve the enrolled principal and narrow its rights by the identity's
   scopes (§3.5).
8. Record the nonce's first use in its own committed transaction (§3.4);
   a repeat is a refusal.
9. Build the `UserContext` from the enrolled principal (`user_id`,
   `role`, `namespace`, `group_ids`) — the agent acts **as** its
   enrolled principal, narrowed by its scopes, so every downstream
   authorization path (ACL, namespace scoping, root checks) works
   unchanged.

Every refusal in steps 2 to 6 runs the same expensive work: the body read,
one identity read and exactly one signature verification (a dummy one
against a fixed public key when the request cannot be parsed or the id is
unknown). The reason is remembered and raised after the verification, so
no failure class returns earlier than another.

The signature has exactly one wire form, matching the nonce: unpadded
url-safe base64 of the 64 signature bytes (86 characters) in canonical
form. Padded, standard-alphabet, whitespace-bearing and non-canonical
(non-zero trailing bits) encodings are refused.

### 3.3 Persistence: the ABC and the six engines

> **J2a clarification (contract-first slice).** The sketch below is the
> design's first-pass shape; the shipped contract in
> ``mnemos/persistence/base.py`` refines it in the following ways, each recorded so
> the sketch and the code cannot be read as contradicting each other:
>
> 1. **Method names.** The shipped ABC uses ``enroll``,
>    ``get_agent_identity``, ``get_agent_identity_by_key_id``,
>    ``list_agent_identities``, ``count_active_agent_identities``,
>    ``revoke``, ``rotate``, ``record_nonce`` and ``prune_nonces`` rather
>    than the sketch's ``create_agent_identity`` / ``revoke_agent_identity``
>    / ``prune_expired_nonces``. ``enroll`` states the possession-proof
>    recording (§ 3.1) in its name; ``rotate`` is the § 3.7 re-enrollment
>    the sketch left implicit; ``prune_nonces(older_than, limit)`` is the
>    bounded form the retention worker calls, and its time bound is the row's
>    ``expires_at`` — never ``first_seen_at`` — so a nonce that is still
>    live can never be pruned (§ 3.3). The sketch's ``now``-based
>    ``prune_expired_nonces`` read the clock; this contract forbids reading
>    the clock for any STORED value — every stored instant is a caller
>    argument — with the single exception of the prune sweep's own bound
>    check (item 10), which may read the repository clock to refuse a
>    bound in the future.
> 2. **Typed records, not bare ``Row``.** Reads and writes return the frozen
>    dataclasses ``AgentIdentityRecord`` / ``AgentNonceRecord`` (and
>    ``AgentNonceRecordResult`` for the first-use decision) instead of a
>    backend-neutral ``Row`` mapping, so the six engines surface one typed
>    shape and the immutability/clock contracts are enforceable at the type
>    level. The ``Row``-shaped facade exposure the sketch describes still
>    lands where a route needs a mapping; the repository contract itself is
>    typed.
> 3. **Bounded keyset paging.** ``list_agent_identities`` takes an
>    ``after=(created_at, agent_id)`` keyset cursor and a ``limit``
>    (refused when negative or above ``AGENT_IDENTITY_LIST_MAX_LIMIT``) and
>    orders by ``created_at`` then ``agent_id``, so a page is stable under
>    concurrent inserts — the sketch's unbounded ``list`` and an offset page
>    (which shifts under an insert) are both superseded by the cursor form.
> 4. **Nonce first-use is typed.** ``record_nonce`` returns
>    ``AgentNonceRecordResult(first_seen=...)`` rather than a bare ``bool``,
>    so the atomic first-use/replay decision (§ 3.4) carries the stored
>    record with it and a caller never re-reads to learn what was stored.
> 5. **The possession proof is recorded as a flag, not as bytes.** The
>    enrollment route verifies the proof (§ 3.1) and the repository's
>    recording obligation is the boolean ``proof_recorded`` field on
>    ``AgentIdentityRecord`` — True when a non-empty proof accompanied the
>    enrollment. Rotation is a re-enrollment (§ 3.7), so ``rotate`` takes a
>    REQUIRED ``possession_proof`` and refuses an empty, non-``bytes`` or
>    over-long one with the typed invalid, exactly as enrollment does: a
>    rotation is a re-enrollment under the NEW private key, so the server
>    may not accept one without a proof of possession of it. The route
>    verifies the proof; the repository records the boolean flag and never
>    stores the bytes. The signature bytes are never stored:
>    the record carries the fact, never the material.
> 6. **Rotation keeps the chain resolvable.** Rotation replaces the stored
>    row (§ 3.7), so ``get_agent_identity_by_key_id`` must resolve the
>    CURRENT generation; an implementation that retains a bounded history of
>    superseded generations may also answer a past ``key_id`` from it. The
>    in-memory reference retains ``AGENT_IDENTITY_MAX_KEY_HISTORY``
>    superseded generations per agent; a rotation that would exceed the
>    bound raises the typed cap error rather than silently dropping the head
>    of the chain, and ``revoke`` stamps every retained generation with the
>    revocation instant so a past ``key_id`` never reads as a live key. The
>    six SQL engines decide their own retention in their J2–J5 jobs.
>    Revocation is agent-scoped (§ 3.7): ``revoke`` stamps EVERY retained
>    generation of the ``agent_id``, so each one resolves with its own
>    ``revoked_at`` and its ``revoked`` flag set. The method does NOT return
>    ``None`` for a revoked agent's past key ids — it keeps resolving them,
>    and every record it returns is authoritative about its own state. The
>    verifier is the gate: it MUST refuse the request when the record is
>    revoked or superseded (resolving a key id names the key, it does not
>    authorize the request), so an implementation that instead dropped the
>    history would break the walkable chain the contract suite pins.
> 7. **The timestamp form is ONE canonical UTC text shape.** Every instant
>    the contract carries (``created_at``, ``expires_at``, ``revoked_at``,
>    ``rotated_at``, ``first_seen_at``, ``superseded_at``) is
>    ``YYYY-MM-DDTHH:MM:SS.ffffffZ`` — UTC only, ``Z`` suffix, exactly six
>    fractional digits, ASCII digits only, and a real calendar date (month
>    13, February 31, and February 29 in a non-leap year are refused). A
>    space-separated form, a naive (zone-less) instant, an offset zone, a
>    different fractional precision, Unicode digits, or an out-of-range
>    field is refused with the typed invalid error — never normalized. One
>    spelling is the whole point: with a single canonical form, string order
>    equals instant order on every engine, so the expiry gate, the prune
>    sweep and the keyset page cursor can all compare stored instants as
>    text and get the right answer. Every required instant is a caller
>    argument and refuses ``None``; ``expires_at`` is the one optional
>    instant. No lifecycle instant may precede ``created_at``.
> 8. **``count_active_agent_identities`` gates both instants against the
>    injected ``now``.** An identity counts as active when its ``revoked_at``
>    is ``None`` or later than ``now`` and its ``expires_at`` is ``None`` or
>    not earlier than ``now``: a revocation stamped after ``now`` does not
>    count against the identity at ``now``, exactly as an expiry stamped
>    after ``now`` does not. The revocation gate is strict (``>``) and the
>    expiry gate is closed (``>=``), matching the rotate gate's treatment of
>    the expiry instant; both comparisons are text on the canonical form,
>    which is instant order. The per-principal cap in ``enroll`` counts
>    identities active at the NEW identity's ``created_at`` under the SAME
>    injected-instant definition: an identity whose expiry passed before
>    ``created_at`` does not consume a slot, exactly as the active count at
>    that instant does not count it. One definition of "active" serves the
>    cap and the count, so a principal at its cap by expiry still enrolls.
> 9. **The revocation gate on ``record_nonce`` and ``rotate`` is relative to
>    the operation's own instant.** An identity is revoked only once its
>    ``revoked_at`` is not later than ``first_seen_at`` (nonce) or
>    ``rotated_at`` (rotation) — the same injected-instant definition the
>    active count uses. A revocation stamped in the future therefore does
>    not block a call stamped before it, and the gates close together at
>    the revocation instant itself. A rotation stamped before a scheduled
>    (future) revocation is accepted, and the scheduled revocation is
>    CARRIED to the successor record: the successor's ``revoked_at`` is that
>    same scheduled instant, because a rotation that does not block the
>    revocation must not erase it. Every gate keeps its relative definition,
>    so the carried revocation takes effect at its own instant. A scheduled
>    (future) revocation can be made IMMEDIATE: ``revoke`` returns ``True``
>    when the call changed the revocation state, so a later ``revoke`` with
>    an EARLIER stamp moves ``revoked_at`` earlier and takes effect at that
>    earlier instant; a later stamp (or a repeat) returns ``False`` and
>    changes nothing, so the revocation is never moved later. The history
>    records and any rotate successor carry the moved stamp consistently,
>    and ``count_active_agent_identities`` follows it. A revoke stamp may
>    NOT be earlier than the chain's latest rotation instant — the maximum
>    of the retained generations' ``superseded_at`` instants: such a revoke
>    returns ``False`` and changes nothing (it is not a typed error),
>    because moving a revocation earlier than a rotation that already
>    happened would place the revocation before the rotation, and moving a
>    revocation earlier retroactively invalidates the nonces accepted after
>    the new stamp. Replay safety is unchanged either way: a replay always
>    returns ``first_seen=False`` — the nonce row exists and is never stored
>    twice — so ``record_nonce`` checks the replay BEFORE the revocation
>    gate; what the move changes is only whether the revocation gate reads
>    the nonce's acceptance instant as revoked. A stamp that precedes the
>    identity's ``created_at`` is refused by the CREATION rule (typed
>    invalid) before the floor is consulted — a stamp before creation
>    necessarily precedes every rotation of the chain, so the two rules
>    never conflict and a stamp before creation never moves the
>    revocation.
> 10. **``prune_nonces`` refuses a bound in the future.** ``older_than`` may
>    not be later than ``now``: a sweep bound ahead of the retention
>    clock would delete rows still inside their replay window, so it is
>    refused with the typed invalid (error code ``prune_in_future``).
>    ``now`` is an optional caller argument defaulting to the repository's
>    own clock reading; the sweep's bound check is the one place a clock
>    reading is allowed. An injected ``now`` may NEVER be later than the
>    repository's own clock reading: a future ``now`` with a future
>    ``older_than`` would delete rows still inside their replay window —
>    the same ``prune_in_future`` defect the default clock path refuses —
>    so it is refused with the same typed error. A caller-supplied ``now``
>    can never lift the guard. The bound is strict: a row whose
>    ``expires_at`` EQUALS ``older_than`` is KEPT, because the nonce is
>    still inside its replay window at that instant. The bound compares the
>    stored ``expires_at`` text with the canonical ``older_than`` text: one
>    accepted spelling per instant is what makes that text comparison an
>    instant comparison, so no engine parses or re-zones either side.
> 11. **Reads return fresh copies.** Every read — and every write path
>    (``enroll``, ``rotate``, and the rotate idempotent retry) — returns a
>    copy of the stored record (frozen dataclass, tuple-copied fields), so
>    mutating a returned record never changes a later read. The key id has ONE canonical
>    spelling: the version digits carry no leading zero, and a non-canonical
>    spelling (``v01``, ``v+1``, whitespace, Unicode digits) is refused with
>    the typed invalid rather than normalized or resolved.
> 12. **The field-level timestamp validator refuses a ``datetime`` of any
>    kind, an impossible calendar date, and a missing required instant.** No
>    ``datetime`` reaches a stored record, naive or aware: the accepted input
>    is the exact pinned ``str`` shape, and a ``datetime``'s ``isoformat()`` is
>    either the zone-less text the contract refuses or a differently-spelled
>    instant, so both are refused at the field level with the typed invalid
>    rather than coerced. The validator also proves the text denotes a real
>    calendar instant (a month of 13, February 31 and February 29 in a
>    non-leap year match the shape but are not instants), so the store can
>    never hold a string the text comparison would order wrongly. Fields the
>    ABC declares REQUIRED (``created_at``, ``rotated_at``, a nonce's
>    ``first_seen_at`` / ``expires_at``, ``older_than``, an injected ``now``)
>    refuse ``None`` with the typed invalid, never a stored ``None`` that
>    later escapes as a bare ``TypeError`` out of the repository — at the
>    method boundary and in the record constructors alike. Only the genuinely
>    optional ``expires_at`` is validated with ``required=False``; the
>    record's ``revoked_at`` is optional because "not revoked" is a real
>    state, while the ``revoke`` method's own argument is required.
>
> The sketch's ``supports_agent_identities`` facade flag is shipped as an
> optional capability protocol (``AgentIdentityPersistence``) plus
> ``require_agent_identities``; the default for every existing backend is
> "not supported", so nothing changes until a later job wires an engine.

New repository contract in `mnemos/persistence/base.py` (the shipped shape;
the sketch's first-pass form is superseded by clarification 1 above):

```python
class AgentIdentityRepository(ABC):
    """Agent identity (public keys) and replay-nonce persistence."""

    @abstractmethod
    async def enroll(
        self, tx: Transaction, *,
        agent_id: str, user_id: str, public_key: bytes,
        label: str | None, scopes: Sequence[str] | None,
        created_at: str, expires_at: str | None,
        owner_id: str, enrolled_by: str, max_active: int,
        possession_proof: bytes | None = None,
    ) -> AgentIdentityRecord: ...

    @abstractmethod
    async def get_agent_identity(self, tx: Transaction, agent_id: str) -> AgentIdentityRecord | None: ...

    @abstractmethod
    async def get_agent_identity_by_key_id(self, tx: Transaction, key_id: str) -> AgentIdentityRecord | None: ...

    @abstractmethod
    async def list_agent_identities(
        self, tx: Transaction, user_id: str, *,
        after: tuple[str, str] | None = None, limit: int = 100,
    ) -> list[AgentIdentityRecord]: ...

    @abstractmethod
    async def count_active_agent_identities(self, tx: Transaction, user_id: str, *, now: str) -> int: ...

    @abstractmethod
    async def revoke(self, tx: Transaction, agent_id: str, *, revoked_at: str) -> bool: ...

    @abstractmethod
    async def rotate(
        self, tx: Transaction, *,
        agent_id: str, public_key: bytes, rotated_at: str,
        rotated_by: str, possession_proof: bytes,
        expected_key_version: int, expires_at: str | None = None,
        scopes: Sequence[str] | None = None, label: str | None = None,
    ) -> AgentIdentityRecord: ...

    @abstractmethod
    async def record_nonce(
        self, tx: Transaction, *,
        agent_id: str, nonce: str, first_seen_at: str, expires_at: str,
    ) -> AgentNonceRecordResult: ...   # first_seen=True exactly once

    @abstractmethod
    async def prune_nonces(self, tx: Transaction, *, older_than: str, limit: int, now: str | None = None) -> int: ...
```

Facade exposure follows the existing pattern: each backend facade
(`SqliteBackend`, `PostgresBackend`, `OracleBackend`, `Db2Backend`,
`MysqlBackend`, `MariadbBackend`) owns an `agent_identities` repository
instance and advertises it through a `supports_agent_identities` flag.
Routes call the ABC through the facade; there is no raw `_lc._pool`
access anywhere in the new code, so the ABC-first ratchet guard
(`scripts/check_abc_first_guard.py`) stays green — the new files are
added to the guard's allowlist only if they legitimately need pool
access, which they do not.

Schema (one table, per engine, dialect-correct). Every engine's
revocation is the SAME fenced update, not a bare
``revoked_at IS NULL`` test: the update is fenced on
``revoked_at IS NULL OR revoked_at > :stamp`` (the current generation
AND every retained superseded generation of the same identity), and an
earlier-stamp move carries the full guard ``AND :stamp >= latest
rotation instant`` (the maximum of the chain's retained ``superseded_at``
instants) — a stamp earlier than a rotation that already happened
returns "no change" (``False``), never a move that would place the
revocation before the rotation (§ 3.3 clarification 9, § 3.7). The
rows-changed reading is never used for the ``revoke`` result; the
result is derived from the read-back state (§ 3.3 engine notes).

- **PostgreSQL** (`migrations/0083_agent_identities.sql`):
  `agent_identities` with `agent_id TEXT PRIMARY KEY`, `user_id TEXT
  NOT NULL REFERENCES users(id)`, `public_key BYTEA NOT NULL`,
  `label TEXT`, `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`,
  `expires_at TIMESTAMPTZ`, `revoked_at TIMESTAMPTZ`, `created_by
  TEXT`. Plus `agent_nonces` with `nonce TEXT NOT NULL`, `agent_id
  TEXT NOT NULL`, `PRIMARY KEY (agent_id, nonce)`, `expires_at TIMESTAMPTZ NOT NULL`, indexed on
  `expires_at`. The revoke fence is `UPDATE ... WHERE revoked_at IS
  NULL OR revoked_at > :stamp`, with the earlier-stamp move guarded on
  ``:stamp >= latest rotation instant`` (read back, never a row count);
  rows MATCHED is the engine's row count and is never read as the
  result.
- **SQLite** (`migrations_sqlite/migrations_v8_0_agent_identities_sqlite.sql`):
  same shape with `TEXT` timestamps (the existing SQLite convention),
  `BLOB` public key. Same revoke fence as PostgreSQL: `revoked_at IS
  NULL OR revoked_at > :stamp`, with the earlier-stamp move guarded on
  ``:stamp >= latest rotation instant``.
- **MySQL** (`migrations_mysql/0083_agent_identities.sql`) and
  **MariaDB** (`migrations_mariadb/0083_agent_identities.sql`):
  `VARBINARY(32)` public key, `TIMESTAMP` columns, explicit
  `utf8mb4_unicode_ci` collations per the MySQL 9 collation fix
  recorded in the CHANGELOG. No `RETURNING` clause; the
  first-creation write uses `INSERT ... ON DUPLICATE KEY UPDATE <pk> =
  <pk>` and then reads the row back by primary key in the same
  transaction (`INSERT IGNORE` is NOT acceptable: it downgrades a
  duplicate key to a warning, indistinguishable from any other ignored
  condition, § 3.3 engine notes). The revoke fence is `UPDATE ...
  WHERE revoked_at IS NULL OR revoked_at > :stamp`, with the
  earlier-stamp move guarded on ``:stamp >= latest rotation instant``;
  rows CHANGED is the engine's default row count and is never read as
  the result.
- **Oracle** (`migrations_oracle/0085_agent_identities.sql`):
  `RAW(32)` public key, `VARCHAR2(128 BYTE)` ids, instants as the one
  canonical `VARCHAR2(32 BYTE)` text form (no native timestamp type).
  Ids and instants compare by byte value (the default `NLS_COMP` and
  `NLS_SORT` are `BINARY`), which for the lowercase-ASCII id alphabet is
  code-point order, the SQLite/PostgreSQL order. The revoke fence is
  `UPDATE ... WHERE revoked_at IS NULL OR revoked_at > :stamp`, with
  the earlier-stamp move guarded on ``:stamp >= latest rotation
  instant`` (NOT a bare `revoked_at IS NULL` test — that shape would
  drop the earlier-stamp move and the scheduled-revocation carry,
  § 3.3 clarification 9); a unique-constraint violation maps from
  ORA-00001 only, and rows MATCHED is never read as the result. The page
  cap is the neutral trailing `LIMIT ?` rendered as `FETCH FIRST :pN ROWS
  ONLY` (a bound parameter, never `ROWNUM`). Oracle's READ COMMITTED
  isolation does not serialize writers and a primary key fences only the
  row it names, never a `COUNT`, so every cap-checked critical section
  (per-principal active cap, store identity ceiling, nonce budgets and
  global ceiling, the revoke critical section) first locks one row of the
  pre-seeded `agent_identity_fences` table with `SELECT ... FOR UPDATE WAIT
  30` and holds it to the end of the transaction. A lock wait that expires
  (ORA-30006) is the typed `AgentIdentityConflict`; a deadlock (ORA-00060) and
  every other driver error surface as themselves.
- **Db2** (`migrations_db2/0088_agent_identities.sql`): same shape as
  Oracle with Db2 dialect: `BLOB(32)` public key (the driver returns a
  `memoryview`, which the shared reader copies to exact `bytes` and
  length-checks), `?` positional binds, `FETCH FIRST ? ROWS ONLY` page
  caps, no `RETURNING` — read-back by primary key in the same
  transaction. Db2 compares `VARCHAR` case-sensitively and by code point
  (blank-padded for equality, which is why the repository refuses a
  trailing space), so ordering matches the reference. The fence is the same
  `agent_identity_fences` row lock, taken with `SELECT ... FOR UPDATE WITH
  RS USE AND KEEP EXCLUSIVE LOCKS` (a plain `FOR UPDATE` lock is released
  with the cursor under cursor stability); every handle-less scope and the first fence of each call on a caller's
  transaction bounds the wait with `SET CURRENT LOCK TIMEOUT`, and an expired
  wait (SQL0911N or SQL0913N, reason code 68) is the typed
  `AgentIdentityConflict`; a deadlock victim (reason code 2) is not a timeout
  and surfaces unchanged, the caller's transaction being already rolled back. Same revoke fence (`revoked_at
  IS NULL OR revoked_at > :stamp`, earlier-stamp move guarded on
  ``:stamp >= latest rotation instant``); a unique-constraint violation
  maps from SQLSTATE 23505 / SQLCODE -803 only, and rows affected is never
  read as the result. The SQL is Db2-native, so the same statements run on
  both the compatibility and the native cursor.

Nonce storage bounds:

- **Size bound**: `agent_nonces` rows are deleted by
  `prune_expired_nonces` (and by the existing retention worker, which
  gains an `agent_nonces` arm alongside `nats_dispatch_log` and
  `oauth_mcp_tokens`). A nonce row lives at most
  `2 × clock_skew_window + nonce_grace` seconds past its request
  timestamp (default 600 + 60): a request stamped up to one skew window
  in the future stays acceptable for two windows, so the row must
  outlive that. The table is bounded by (request rate × window), never
  unbounded.
- **Time bound**: the `expires_at` column and the prune sweep are the
  time bound; a nonce older than the window can never be replayed
  because the timestamp check (§3.2 step 5) rejects it first.

The nonce record is written in its **own short transaction that commits
before the route handler runs**, and `record_nonce` returns False when
the nonce already exists — a replay is therefore detected atomically,
with no race between check and insert. It must not share the
handler's transaction: if the handler rolls back, a rolled-back nonce
would make the same signed request replayable. A consumed nonce stays
consumed even when the request later fails. On engines without a native
upsert-conflict read (MySQL family, Oracle, Db2), the implementation
follows the existing lost-claim pattern: insert first, treat a
duplicate-key error as "already seen", never as a failure of the
request itself.

### 3.4 Replay protection

Two independent bounds, both fail-closed:

1. **Clock-skew window.** The request timestamp must satisfy
   `now - skew <= timestamp <= now + skew`, where `skew` defaults to
   300 seconds and is configurable
   (`MNEMOS_AGENT_SKEW_SECONDS`). `now` is read from the **server**
   clock, never from the client. A request outside the window is a 401
   (`agent timestamp outside window`). This alone bounds replay
   usefulness; the nonce store bounds replay **within** the window.
2. **Nonce store.** The nonce is recorded (§3.3) on first sight of a
   valid signature. A second request with the same nonce — even with a
   valid signature inside the window — is a 401 (same generic response
   as any other failure, §7). The store is bounded in size and time by
   the prune sweep and the retention worker.

The nonce is checked **after** signature verification, so a caller
without the private key cannot poison the nonce store by spraying
nonces (a spray would otherwise evict legitimate nonces or bloat the
table). Signature verification first, then the nonce insert in its own
committed transaction, then the handler.

Clock source: the server clock. The design deliberately does not
synchronize agent clocks; the skew window absorbs reasonable drift, and
operators who need tighter bounds run NTP on agent hosts. This matches
the audit chain's use of server-side `signed_at`.

### 3.5 Identity resolution and the auth path

`get_current_user` in `mnemos/api/dependencies.py` grows a third
branch, evaluated **before** the Bearer and cookie paths only when the
`Authorization` header carries the `Agent` scheme:

```
Authorization: Agent <agent_id>:<signature>
```

- The branch is gated on `MNEMOS_AGENT_IDENTITY_ENABLED`; when off,
  the `Agent` scheme is not recognized and the request falls through
  to the existing paths (and ultimately a 401). No behavior change for
  deployments that never enable the feature.
- On a verified signature, the branch builds a `UserContext` from the
  enrolled principal row (the `users` row the agent was enrolled for),
  so `role`, `namespace`, and `group_ids` are the principal's — the
  agent inherits the principal's ACL grants, namespace scope, and root
  status if and only if the principal has them. The context records
  `agent_id` (a new optional field on `UserContext`, additive) so
  audit and logging can name the acting agent distinctly from the
  principal.
- On any failure (unknown agent, revoked, expired, skew, nonce,
  signature), the branch raises 401 and never falls through to another
  credential. More than one `Authorization` header, or more than one
  timestamp or nonce header, is refused.
- **Failure budget.** The agent branch keeps its own limiter (it does not
  reuse a middleware). Two budgets are kept: one per (claimed id, source)
  pair (10 failures per minute by default, `MNEMOS_AGENT_AUTH_FAILURE_LIMIT`)
  and one per source across all ids (five times that). There is
  deliberately no budget keyed on the claimed id alone: with one, anyone who
  knows an agent id could spend its budget from anywhere and lock the real
  agent out. The tradeoff is that a caller with many source addresses is
  throttled per address, not per target. The budget is consulted BEFORE the
  identity read and the signature verification: a spent budget answers 429
  with `Retry-After` and the neutral body, and a valid signature does not
  bypass it. Each table is bounded; when full, expired entries and then the
  least recently updated entry are dropped. A verified request consumes
  nothing, and neither does a scope refusal or a store outage. The limiter
  is per process (workers do not share it) and resets on restart.
- **Source address and proxies.** The source is taken exactly as the HTTP
  rate limiter takes it (`mnemos/core/rate_limit.py`): the direct peer, or,
  only when `RATE_LIMIT_TRUST_PROXY` is on, the `X-Forwarded-For` entry the
  configured `RATE_LIMIT_TRUSTED_PROXY_HOPS` counts in from the right. The
  header is ignored by default. Deployment assumption: behind a reverse
  proxy, set both settings, otherwise every client shares the proxy's
  budget, and a burst of failures from the proxy address answers 429 to
  every agent behind it (the source budget is checked before the signature,
  so a valid request is not exempt). Operators should also assume the server
  clock does not step by more than the nonce lifetime and that workers stay
  within the 60 second grace of each other. IPv6 sources are aggregated to their /64; IPv4-mapped addresses
  use their IPv4 form.
- **Nonce store bounds.** Nonce rows expire `2 * skew + 60` seconds after
  first use, past the last instant a request carrying that nonce could pass
  the timestamp window, so a pruned nonce can never be replayed. The auth
  path prunes opportunistically: when a write finds the per-agent or
  store-wide bound reached it deletes one bounded batch of expired rows and
  retries once, and every 64th nonce write in a process deletes a smaller
  batch. Unexpired rows are never deleted. If the bound is still reached
  with only unexpired rows, the answer is the uniform 503, not counted
  against any budget. A holder of a valid key can still fill its own share
  with unexpired rows, so the per-agent bound limits that holder, not others,
  until the store-wide bound is approached.
- **Principal changes and audience.** The principal is read on every
  request, so a change to its role or groups applies to its agents
  immediately; scopes only narrow what the principal currently has. The
  audience defaults to the shared value `mnemos`: set
  `MNEMOS_AGENT_AUDIENCE` per deployment (recommended) so a signature made
  for one deployment never verifies on another.
- **Store outages.** When the identity store cannot answer (a database
  error on the identity read, the principal read or the nonce write, or a
  backend without the capability), the answer is 503 with one fixed body,
  never a 401, and it is not counted against any budget.
- The body must be hashed before the handler runs: the auth layer reads
  the body under a running byte cap (the server's configured maximum body
  size) after checking the declared `Content-Length`, and stops reading as
  soon as the cap is passed; a body over the cap is rejected before
  hashing. The accepted bytes are cached on the request so the handler
  reads the same bytes. Fail-closed: a malformed `Agent` header is not a
  "maybe this is also a valid Bearer token" situation.
- The existing auth cache (key-hash → UserContext, 30 s TTL) is
  **not** reused for agent identities in this slice: an agent request
  must re-verify the signature and the nonce every time, so caching
  would defeat replay protection. The per-request cost is one
  `get_agent_identity` read plus one `record_nonce` write, both
  through the ABC. A later slice may cache the public key only (never
  the nonce decision) behind an epoch bump.

### 3.6 Canonical-bytes versioning

The signed-bytes format carries a version marker so future changes are
additive, the same way the audit chain's payload versioning (V8-O02)
works:

```
signed_bytes = JCS({
  "v": 1,
  "agent_id": ...,
  "method": ...,
  "path": ...,
  "body_hash": ...,
  "timestamp": ...,
  "nonce": ...,
})
```

A version bump (e.g. adding a query-hash field) is detected by the
server and routed to the matching verifier; v1 verifiers never accept
v2 payloads. This keeps rotation forward-compatible.

### 3.7 Rotation and revocation

- **Rotation** is a re-enrollment: the agent generates a new key pair,
  submits a new `POST /admin/agents` with the same `agent_id` and a
  `replaces` marker (or the admin route accepts an explicit
  `PUT /admin/agents/{agent_id}`), and the server swaps the stored
  public key. The old public key stops verifying immediately. The
  agent's private key never transits the server.
- **Revocation** is `DELETE /admin/agents/{agent_id}` (root only),
  setting `revoked_at`. The repository's `revoke` returns a "did THIS
  call change the revocation state" boolean, exactly like
  `revoke_api_key`, so unknown-id and already-revoked-at-or-before-the-
  stamp both 404 without a second round-trip. A revocation stamped in
  the future is a SCHEDULED revocation and can be made immediate: a
  later `revoke` with an EARLIER stamp moves `revoked_at` earlier and
  returns `True`; a later stamp (or a repeat) returns `False` and changes
  nothing, so the revocation is never moved later. The retained history
  and any rotate successor carry the moved stamp consistently. A revoke
  stamp may not be earlier than the chain's latest rotation instant (the
  maximum of the retained generations' `superseded_at`): such a revoke
  returns `False` and changes nothing, because moving a revocation
  earlier than a rotation that already happened would place the
  revocation before the rotation, and moving a revocation earlier
  retroactively invalidates nonces accepted after the new stamp. Replay
  safety is unchanged: a replay always returns `first_seen=False` (the
  nonce row exists, never stored twice), so a moved revocation changes
  only whether the revocation gate reads the nonce's acceptance instant
  as revoked.
- **Fail-closed on both**: a revoked identity is a 401 on the next
  request; there is no grace period, no cache to expire (see §3.5),
  and no fallback credential. The revocation is effective on every
  worker immediately because the identity is read per request through
  the ABC, not cached.
- **Expiry** (`expires_at`) is checked on every request; an expired
  identity is a 401 with the same generic response.

### 3.8 How a verified identity feeds ACLs and the audit chain

- **ACLs** (`mnemos/api/routes/acl.py`): unchanged. The agent acts as
  its enrolled principal, and the principal's `memory_acl` grants and
  group memberships are exactly what the visibility predicate and the
  route-layer authorization already honor. A signed agent request
  cannot widen what the principal cannot do; the signature changes
  *who is proven to have sent the request*, not *what that principal
  may do*.
- **Namespace scoping** (`mnemos/core/security.py`): unchanged. The
  context's `namespace` is the principal's; `scope_namespace` and
  `scope_owner` behave identically.
- **Audit chain actor field**: the audit chain
  (`mnemos/audit/crypto.py`, `mnemos/audit/writer.py`,
  `mnemos/persistence/base.py::AuditChainRepository`) records
  `writer_id` and `writer_pubkey` per entry. With signed agent
  identity, mutation routes that run under a verified agent context
  record the **agent id** as the actor for the request, while the
  underlying write still carries the principal's ownership. Decision:
  the actor is a field of the **signed audit payload** (added under the
  payload version introduced by V8-O02), so it cannot be edited after
  the fact; an unsigned side column would let a database writer
  relabel who acted. `write_audit_entry` gains an optional `actor`
  argument filled from the request context. The point is that an audit
  entry can name the acting agent distinctly from the principal, which
  a bearer token never could. This makes V8-O08 depend on V8-O02.

### 3.9 MCP stdio and HTTP/SSE transports

- **stdio** (`mnemos serve mcp-stdio`): the bridge runs as a child
  process of the client and calls the REST backend with a bearer token
  today (`mnemos/mcp/tools/_runtime.py` sets
  `Authorization: Bearer <api_key>`). With agent identity enabled, the
  bridge signs each outbound REST call with the agent's private key
  instead: the key file path comes from an environment variable
  (`MNEMOS_AGENT_KEY_FILE`), the bridge signs the request tuple, and
  the server sees an `Agent`-scheme request. The stdio transport
  itself (JSON-RPC over stdin/stdout) is unchanged — signing happens
  on the HTTP leg to the backend.
- **HTTP/SSE** (`mnemos serve mcp-http`): the edge today accepts a
  bearer token on the SSE handshake when `MNEMOS_MCP_AUTH_ENABLED`.
  With agent identity enabled, the edge accepts the `Agent` scheme on
  the same headers and verifies it through the same ABC path, so the
  MCP principal is the enrolled principal. The per-user token list
  (`MNEMOS_MCP_TOKENS`) is unaffected; the two schemes coexist.
- Both transports keep working unchanged when the flag is off.

### 3.10 Error responses that leak nothing

Every agent-auth failure returns the same response shape and status:

```
HTTP/1.1 401 Unauthorized
{"detail": "agent authentication failed"}
```

The response does **not** distinguish:

- unknown `agent_id` vs. revoked vs. expired vs. bad signature vs.
  skew violation vs. nonce replay — all are the same 401 with the same
  body. A caller learns only "this credential was not accepted",
  never which check failed or whether the agent id exists.
- no key material, no public key, no principal id, no internal state
  appears in any error body, log line at default level, or response
  header.

Server-side logging (INFO level, matching the existing `[ADMIN]` log
style) records the failure class for operator diagnosis — the log is
the place for detail, never the response. This mirrors the API-key
path's "Invalid or revoked API key" 401, which is already generic.

## 4. Migration and rollout

- **Off by default.** `MNEMOS_AGENT_IDENTITY_ENABLED` defaults to
  `off`. When off: no `Agent` scheme is recognized, no new tables are
  read, and the deployment behaves exactly as today. Enabling is a
  per-deployment operator decision.
- **Coexists with API keys.** A deployment can run both modes
  simultaneously; clients pick per credential. There is no migration
  of existing API keys — they keep working untouched.
- **Schema migration** ships as numbered migrations per engine family
  (§3.3), additive only (new tables, no changes to existing tables
  except the additive `actor`/`agent_id` columns the audit slice may
  add). The migration is idempotent and safe to re-run, matching the
  existing migration convention.
- **Rollout order**: (1) ship migrations and the ABC on all six
  engines; (2) ship the auth branch and admin routes behind the flag;
  (3) operators enable the flag per deployment and enroll agents;
  (4) MCP bridges adopt the signing helper. Each step is independently
  revertible by turning the flag off.
- **No version numbers, no image changes.** This is a feature-flagged
  code path; the container images and pip extras are unchanged.

## 5. Threat model

### What signed agent identity protects against

- **Bearer-secret theft/replay from another host.** A stolen API key
  works from anywhere; a stolen signature does not, because each
  request is bound to method, path, body hash, timestamp, and nonce.
- **Replay of a captured request.** The nonce store and the
  clock-skew window together bound replay to "inside the window, once
  per nonce".
- **Unattributable writes.** The audit chain can name the acting agent
  distinctly from the principal, so "which agent wrote this" is
  answerable even when the principal is shared.
- **Credential sprawl.** Rotation swaps a server-side record; the
  operator never reissues a secret to every holder.

### What it does NOT protect against (explicit non-goals)

- **The server cannot prove an authorized agent told the truth.** A
  valid signature proves the holder of the private key sent the
  request. It does not attest the content's accuracy, the agent's
  reasoning, or human approval. This is the central non-goal and is
  stated plainly so no operator reads the feature as a truth guarantee.
- **Compromised agent host.** A caller who controls the agent's
  host can sign arbitrary requests with the private key until the key
  is rotated/revoked. Signature identity narrows the blast radius
  (per-agent, revocable, attributable) but does not eliminate host
  compromise.
- **Man-in-the-middle on the transport.** The signature is
  application-layer; it does not authenticate the TLS peer. Deployments
  that need transport-peer authentication still need mTLS or network
  controls.
- **Clock manipulation beyond the skew window.** An agent host with a
  badly wrong clock is rejected (fail-closed), but the design does not
  defend against an agent deliberately replaying inside its own window
  with fresh nonces — that is indistinguishable from a legitimate
  request and is bounded only by the principal's ACLs.
- **Nonce-store eviction pressure.** Spraying nonces without valid
  signatures cannot poison the store (verification precedes insertion,
  §3.4); a valid-signature spray is bounded by the principal's own
  rate and ACLs.

## 6. Test plan

Per the repository's testing conventions (contract tests under
`tests/persistence` that run on every engine whose DSN env var is set,
plus fake-based unit tests that run everywhere). The implementation suites
cover the items below; test paths use the names present in the repository:

1. **Crypto unit tests** (fake-free, pure):
   `tests/test_agent_identity_crypto.py`,
   `tests/test_agent_identity_auth_branch.py`, and
   `tests/test_agent_identity_keyfile.py` cover canonical-bytes
   construction (query canonicalization incl. reordered parameters, audience mismatch rejected), JCS ordering, version marker, Ed25519 sign/verify
   round-trip, tamper detection (each field of the tuple altered in
   turn), body-hash binding, empty-body case.
2. **Nonce-store contract tests** (`tests/persistence/test_agent_identity_contract.py`):
   `record_nonce` returns True on first sight, False on replay;
   `prune_expired_nonces` removes expired rows and counts them; the
   atomic insert-vs-duplicate-key behavior on each engine family
   (MySQL/MariaDB `INSERT ... ON DUPLICATE KEY UPDATE <pk> = <pk>` with
   read-back, Oracle/Db2 duplicate-key mapping). Runs on
   SQLite always; on postgres/mysql/mariadb/oracle/db2 whenever the
   matching DSN env var is set (`MNEMOS_TEST_POSTGRES_DSN`,
   `MNEMOS_TEST_MYSQL_DSN`, `MNEMOS_TEST_MARIADB_DSN`,
   `MNEMOS_TEST_ORACLE_DSN`, `MNEMOS_TEST_DB2_DSN`), following the
   `test_model_registry_contract.py` pattern. Engine-specific race and
   write-scope checks are in `test_agent_identity_fence_live.py` and
   `test_agent_identity_mysql_pool_live.py`.
3. **Agent-identity repository contract tests**
   (`tests/persistence/test_agent_identity_contract.py`): create/get/list/
   revoke/cap, revoked-vs-unknown indistinguishability at the
   repository layer, expiry honored, dialect-correct SQL per engine
   (fake-cursor shape checks that run everywhere).
4. **Auth-path unit tests** (fake backend,
   `tests/test_agent_identity_auth_branch.py`): `Agent` scheme recognized
   only when the flag is on; verified signature yields the principal's
   UserContext with `agent_id` set; every failure class (unknown,
   revoked, expired, skew, nonce, bad signature) is the same 401 with
   the same body; no fall-through to Bearer/cookie; cache not reused.
5. **Admin-route tests** (`tests/test_admin_agent_routes.py` and
   `tests/test_admin_agent_http.py`): root-only enrollment, 409 on duplicate,
   cap enforcement, public-key validation, revocation 404 semantics,
   error bodies leak nothing.
6. **Transport tests** (`tests/test_mcp_agent_stdio_signing.py` and
   `tests/persistence/test_agent_transport_contract.py`): stdio bridge signs
   the REST leg with the key file; HTTP/SSE edge accepts the `Agent` scheme
   through the ABC;
   both unchanged when the flag is off.
7. **Audit actor tests** (`tests/test_audit_actor.py` and
   `tests/persistence/test_audit_actor_contract.py`): a mutation under a verified agent context
   records the agent as actor; the principal's ownership is unchanged.
8. **Rollout tests** (`tests/test_agent_identity_auth_branch.py` and the
   existing auth suite): flag off → zero behavior change (existing auth
   suite passes untouched); flag on → signed path live, API keys still
   work.

J10 closeout runs the listed unit, route, transport, audit, and repository
suites with every configured engine DSN loaded. Fake-cursor dialect checks
run in `test_agent_identity_mysql_fake.py`, `test_agent_identity_oracle.py`,
`test_agent_identity_db2.py`, and `test_agent_identity_oracle_db2_units.py`.
The Db2 timeout classifier also has a wrapped-driver-error regression case in
`test_agent_identity_oracle_db2_units.py` and a live lock-timeout case in
`test_agent_identity_fence_live.py`.
The live arms are the repository factories in the contract suite, plus the
pool and fence tests; SQLite is always enabled, and PostgreSQL, MySQL,
MariaDB, Oracle, and Db2 run when their corresponding test DSNs are set.

## 7. Decomposition into implementation jobs

Sizes: S (≤ half day), M (1–2 days), L (3–5 days).

| Job | Scope | Size | Depends on |
|---|---|---|---|
| J1 | Crypto core: canonical bytes, version marker, sign/verify helpers in `mnemos/audit/` or a new `mnemos/agent_identity/` module; pure unit tests | M | — |
| J2 | `AgentIdentityRepository` ABC in `mnemos/persistence/base.py`; facade flags; migrations for all six engines; SQLite + Postgres implementations | L | J1 |
| J3 | MySQL + MariaDB implementations (first-creation write with `INSERT ... ON DUPLICATE KEY UPDATE <pk> = <pk>` + read-back — `INSERT IGNORE` is NOT acceptable, § 3.3 engine notes; explicit collations, no RETURNING) | M | J2 |
| J4 | Oracle + Db2 implementations (revoked_at shape, duplicate-key mapping, read-back pattern) | L | J2 |
| J5 | Nonce store + prune sweep + retention-worker arm on all six engines | M | J2, J3, J4 |
| J6 | Auth branch in `mnemos/api/dependencies.py` behind `MNEMOS_AGENT_IDENTITY_ENABLED`; UserContext `agent_id` field; fail-closed 401s | M | J1, J2 |
| J7 | Admin routes: enroll (with possession proof) / list / revoke / rotate; scopes; id validation; root-only; caps; error hygiene | M | J2, J6 |
| J8 | MCP stdio signing helper + HTTP/SSE edge acceptance; env-var key file | M | J6 |
| J9 | Audit actor in the signed payload (needs V8-O02 payload version) | M | J6, V8-O02 |
| J10 | Contract + unit test suites per §6; fake-cursor dialect checks; live DSN arms | L | J1–J9 |
| J11 | Docs: operator guide, connector updates, CHANGELOG line, BACKEND_PARITY regeneration if surfaces change | S | all |

Total: ~5 L + 5 M + 1 S. The jobs are ordered so each is independently
testable and revertible; J2–J5 are the persistence bulk and follow the
ABC-first rule (ABC method → implementation on all six backends →
facade exposure → route calls the ABC).

## 8. Review decisions

Resolved in revision 2 (best practice, no open items left for the
first slice):

- **Nonce store:** dedicated `agent_nonces` table keyed by
  `(agent_id, nonce)`, committed in its own transaction before the
  handler (section 3.3).
- **Audit actor:** part of the signed payload under the V8-O02 payload
  version, not an unsigned column (section 3.8).
- **Possession proof:** required at enrollment (section 3.1).
- **Query string and audience:** both signed in v1 (section 3.2).
- **Least privilege:** optional `scopes` on the agent, intersected with
  the principal's rights (section 3.1).
- **Existence oracle:** dummy verification for unknown ids and failure
  rate limiting (sections 3.2 and 3.5).

Still deferred on purpose: hardware-backed keys, agent-to-agent
federation, caching of public keys (section 3.5).

## 9. References

- `mnemos/persistence/base.py` — `OAuthRepository` (API-key and
  session contract this mirrors), `AuditChainRepository`,
  `RetentionRepository`.
- `mnemos/api/dependencies.py` — `get_current_user`, the auth cache,
  the Bearer and cookie paths.
- `mnemos/api/routes/admin.py` — the API-key admin routes whose shape
  the agent routes mirror.
- `mnemos/api/routes/acl.py`, `mnemos/core/security.py` — the
  authorization model the verified identity feeds.
- `mnemos/audit/crypto.py` — JCS-lite canonicalization and Ed25519
  primitives reused by the signing scheme.
- `mnemos/mcp/tools/_runtime.py`, `mnemos/mcp/http.py` — the MCP
  transports that adopt signing.
- `docs/v8-status/V8-PUNCHLIST.md` — V8-O08 row.
- `docs/AUDIT_CHAIN.md` — the audit chain this feeds.
