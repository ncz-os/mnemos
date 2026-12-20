# Source-intake connectors (V8-P11)

Status: design, with the persistence contract (job J1) implemented as an
in-memory reference; the engines, pipeline and surfaces are specified here
and decomposed into the implementation jobs in section 18.
Punch-list reference: `docs/v8-status/V8-PUNCHLIST.md` row V8-P11 —
"Source-intake connectors (pull external docs into raw/)", PINAKES
feature tree item 4.4 (`docs/PINAKES.md`), area `pinakes`, engines
sqlite, postgres, mysql, mariadb, oracle, db2, size M. The ledger
fragment is `docs/ledger/entries/v8-p11-source-intake-connectors-pull-external-docs.json`.

## 1. Problem

PINAKES compiles a corpus of raw source material into a cross-linked
wiki. Everything upstream of the compile — notes pasted by an agent,
files on disk, documents behind a URL — arrives today through manual
writes. There is no managed way to *pull* external documents into the
raw layer: an operator who wants a folder of notes, a single URL, a
repository path, or a feed ingested must script it by hand, and every
script that does so re-invents the same bounds (size, time, redirects,
address classes), the same dedup decision, and the same audit trail.

Concretely, on `master` today:

- `mnemos/persistence/base.py` has no intake repository: no connector
  registration, no per-source pull state, no content-hash index.
- `docs/BACKEND_PARITY.md` has no source-intake capability row.
- The engine files (`mnemos/persistence/sqlite.py`, `postgres.py`,
  `mysql.py`, `mariadb.py`, `oracle.py`, `db2.py`) have no intake
  column, table, repository, or facade accessor.
- The origin contract (V8-O01, `mnemos/domain/memory_origin.py`) can
  record that a memory came from a URL or document — kind, ref, title,
  retrieved_at, content_hash — but nothing produces those values
  automatically.
- The outbound-network hardening exists but is scoped to webhooks and
  federation (`mnemos/core/safe_http.py`, `mnemos/core/net_validation.py`);
  no intake path exists to consume it.

This design closes the gap: a **source-intake connector** pulls an
external document into the raw layer as an ordinary memory, with the
V8-O01 origin recorded, bounded, deduplicated, scheduled under a kill
switch, and visible in the audit chain — on all six shipped engines.

## 2. Goals and non-goals

### Goals

- Pull external documents into the raw layer through one bounded,
  auditable path, regardless of connector type.
- Record the V8-O01 `origin` block (kind, ref, title, retrieved_at,
  content_hash) on every ingested memory, written through the existing
  validated origin channel — no new schema for origin itself.
- Deduplicate by `content_hash`: a re-pull of unchanged content is a
  read, never a write.
- Incremental re-pull: only changed content produces a new memory
  revision; unchanged sources cost one fetch and one hash.
- Network fetch safety on the URL connector: private and link-local
  address classes are rejected, the resolved address is pinned, size
  and time are bounded, redirects are validated hop by hop, and no
  credentials appear in logs, records, or responses, or cross a
  redirect.
- A connector contract (ABC) with registration and per-connector
  config, so new connector types land without touching the intake
  engine.
- Scheduling with a kill switch, off by default, in the same shape as
  the scheduled MORPHEUS runs (V8-P07): the default deployment never
  pulls anything on its own.
- An audit-chain entry for every ingest decision — created, unchanged,
  skipped, failed — so "what did intake do and when" is answerable
  after the fact.
- Failure handling with bounded, idempotent retries: a failed pull
  never leaves a half-written memory and never double-writes on
  retry.
- REST, MCP, and CLI surfaces over the same engine; the CLI is a thin
  client of the REST surface, exactly like the other admin commands.
- A first connector set: local directory and single URL. The git
  repository path and feed connectors are specified at the contract
  level but shipped in a later slice (section 18, J7).

### Non-goals

- **Intake is pull, not crawl.** This design pulls named sources. It
  does not discover links, follow a sitemap, or roam a domain. A feed
  or repository connector enumerates its own fixed scope; nothing
  follows pointers outward beyond that scope.
- **No compile.** Intake writes raw memories only. The PINAKES compile
  (4.x) consumes them; it is out of scope here.
- **No trust tiering or review gate** (PINAKES section 7). Ingested
  content is untrusted raw material; the existing source-trust and
  review-lifecycle features decide what a corpus publishes. Intake
  frames every fetched text as untrusted data on the way in.
- **No binary-object store.** The first connector set handles text-ish
  documents (Markdown, text, HTML reduced to text). A binary document
  connector (PDF and friends) is a later slice and needs its own size
  and type policy.
- **No second persistence.** Intake does not invent a storage engine
  or a parallel index; it writes ordinary memories through the existing
  memory contract and keeps its own small state in the persistence
  layer.
- **No outbound traffic beyond the named source.** Intake never calls
  a third-party service to enrich, summarize, or verify a document.
- **Not a replacement for the `mnemos_sync` frontend bridge.** That
  bridge pushes a local corpus on demand; intake manages recurring
  pulls server-side.

## 3. Gap confirmed on master

Confirmed at the point this design was written (2026-12-12, base
`master`):

- `mnemos/persistence/base.py` declares no intake repository; the ABC
  list ends at `DeletionFenceRepository` with no connector, source, or
  pull-state contract.
- `docs/BACKEND_PARITY.md` lists no source-intake capability.
- None of the six engine files (`sqlite.py`, `postgres.py`,
  `mysql.py`, `mariadb.py`, `oracle.py`, `db2.py`) contains an intake
  table, column, repository, or facade accessor.
- The only `master` references to this feature are the punch-list row
  V8-P11, the PINAKES 4.4 feature-tree entry, and the ledger fragment.

So the feature does not exist and the design below starts from concepts
only. The shipped surfaces it builds on (origin contract, outbound
policy factories, memory repository, audit chain, facade pattern) are
referenced as contracts, not copied.

## 4. Architecture overview

One engine, four parts, one rule: **every fetch is bounded, every
write goes through the ABC, every decision lands in the audit chain.**

```
            ┌────────────────────────────────────────────────┐
            │                intake engine                   │
            │  schedule tick / manual trigger                │
            │        │                                       │
            │        ▼                                       │
            │  connector (ABC)  ──►  fetch (bounded, safe)   │
            │        │                     │                 │
            │        │              content_hash            │
            │        │                     │                 │
            │        ▼                     ▼                 │
            │  source state        dedup decision            │
            │  (pull history)      unchanged → skip          │
            │        │              changed   → write        │
            │        ▼                     │                 │
            │  audit-chain entry ◄─────────┘                 │
            └────────────────────────────────────────────────┘
                       │                 │
                       ▼                 ▼
                 memory create      state table
                 (origin recorded)  (bounded rows)
```

- The **connector** turns a source reference into bytes or text plus
  metadata. The local-directory connector reads a file; the URL
  connector fetches it through the safe outbound path; later connectors
  (git path, feed) enumerate entries inside a fixed scope and feed each
  through the same pipeline.
- The **pipeline** is one code path for every connector: validate →
  fetch bounded → hash → dedup → write memory with origin → audit.
- The **state** is a small per-source pull record (last pull, last
  hash, retry counters) in the persistence layer, not in connector
  memory, so every engine sees the same state and a restart loses
  nothing.
- The **surfaces** (REST, MCP, CLI) are clients of the same engine.

## 5. Connector contract

### 5.1 The ABC

A new repository contract in `mnemos/persistence/base.py`,
`SourceIntakeRepository`, owns the intake state. The connector itself is
a domain-level abstraction (`mnemos/domain/intake/connector.py`), not a
persistence object: it produces fetched documents; the repository
records what happened to them.

```python
class SourceIntakeRepository(ABC):
    """Source registration, per-source pull state and the content-hash
    index. Backend-agnostic; one implementation per engine family, exposed
    on every facade as ``backend.source_intake``."""

    # sources
    async def register_source(self, tx, *, source_id, connector, config,
                              namespace, owner_id, created_at, enabled,
                              schedule_minutes) -> SourceRecord: ...
    async def get_source(self, tx, source_id) -> SourceRecord | None: ...
    async def list_sources(self, tx, *, namespace=None, after=None,
                           limit=100, enabled=None) -> list[SourceRecord]: ...
    async def set_source_enabled(self, tx, *, source_id, enabled) -> SourceRecord: ...
    async def delete_source(self, tx, source_id) -> bool: ...
    async def update_source_state(self, tx, *, source_id, last_pull_at,
                                  last_content_hash, last_status,
                                  failure_count, last_error) -> SourceRecord: ...
    async def record_source_failure(self, tx, *, source_id, last_pull_at,
                                    last_status, last_error) -> SourceRecord: ...

    # content-hash index
    async def hash_seen(self, tx, *, content_hash) -> HashHit | None: ...
    async def record_hash(self, tx, *, content_hash, memory_id, source_id,
                          seen_at) -> RecordHashResult: ...
    async def release_hash(self, tx, *, content_hash,
                           memory_id=None) -> bool: ...
    async def prune_intake_history(self, tx, *, older_than, limit) -> int: ...
```

Records are frozen dataclasses: `SourceRecord`, `HashHit` (`content_hash`,
`memory_id`, `source_id`, `recorded_at`, `last_seen_at`) and
`RecordHashResult(hit, inserted)`.

Contract rules, matching the house conventions in
`mnemos/persistence/base.py`:

- **Typed records, fresh copies.** Reads and writes return frozen
  dataclasses, never bare mappings and never live views of stored state:
  the nested `config` is deep-copied on the way in and on the way out.
- **Config is JSON only.** A `dict` with `str` keys; values are `None`,
  `bool`, `int`, finite `float`, `str`, `list` or `dict`; at most 16 levels
  deep and 16 KiB as compact JSON. Tuples, NaN, infinities, non-string keys
  and anything else are refused with the typed invalid error.
- **Instants are caller arguments, with one clock read.** Every stored
  instant is an argument in the one canonical UTC form
  (`YYYY-MM-DDTHH:MM:SS.ffffffZ`). The single place an implementation reads
  a clock is `prune_intake_history`, which refuses an `older_than` later than
  now. Implementations take an injectable clock so tests are deterministic
  (the in-memory reference takes a `clock` constructor argument).
- **Bounded.** `limit` is 1 to 500 for `list_sources` and 1 to 10,000 for
  `prune_intake_history`; zero, negative and over-ceiling values are refused.
  The source store and the hash index each have a configured ceiling
  (`max_sources`, `max_hashes`); a new row past it raises `SourceIntakeFull`,
  distinct from `SourceIntakeInvalid`. A repeat of an existing hash never
  fails for a full store.
- **Errors.** `SourceIntakeError` (not a `ValueError`) with `Invalid`,
  `Duplicate`, `NotFound` and `Full` subclasses. Messages name the field and
  rule, never the rejected value.
- **Atomic units.** Each method is one atomic unit: a duplicate or
  exists check and its write never interleave with another caller's. Exactly
  one concurrent `register_source` wins a given id, and exactly one
  concurrent `record_hash` reports `inserted=True` for a given hash.
- **First source is the origin; a repeat is a decision, not an error.**
  `record_hash` on a seen hash never changes the stored `source_id` or
  `memory_id`, never changes `recorded_at` (first seen), and sets
  `last_seen_at = max(existing, seen_at)`, so it never moves backwards. The
  returned `hit` is always the winning row and `inserted` says whether this
  call created it. There is no last-writer-wins pointer (see section 8).
- **The hash index does not look up sources.** `source_id` in the hash index
  is an origin reference, not a foreign key: `record_hash` accepts an id with
  no registered source, and `delete_source` leaves the source's hash rows in
  place (the pruner reaps them). Dedup is global, so `hash_seen` takes no
  `source_id`.
- **Prune sweeps on `last_seen_at`.** A row is deleted only if its
  `last_seen_at` is strictly earlier than `older_than`; a row still being
  re-seen is kept however old `recorded_at` is.

Methods added beyond the first sketch, for the pipeline job (J6, sections
9 to 11): `list_sources(enabled=...)` and `set_source_enabled` (kill switch
and operator disable), `delete_source`, `record_source_failure` (an atomic
`failure_count` increment, saturating at 2,147,483,647, so two concurrent
failures cannot lose a count; success resets the count through
`update_source_state(failure_count=0)`), and `release_hash` (deletes a hash
row, optionally only if it still names a given memory, so a failed memory
write does not leave a dangling row that blocks re-ingest). There is no
due-sources query: the tick derives due sources from
`list_sources(enabled=True)` using `last_pull_at`, `schedule_minutes` and
`failure_count` (backoff, section 11), which keeps the contract
engine-neutral and the scheduling policy out of the SQL.

### 5.2 The connector interface

```python
class IntakeConnector(ABC):
    """Turns one registered source into bounded fetched documents."""

    name: ClassVar[str]                     # stable registry key

    @abstractmethod
    async def validate_config(self, config: Mapping[str, Any]) -> SourceConfig: ...

    @abstractmethod
    async def fetch(self, cfg: SourceConfig, *, since: FetchedAt | None,
                    limits: FetchLimits) -> FetchedDocument | FetchRefusal: ...
```

- `validate_config` refuses malformed configuration at registration
  time with a clear error; a source is never registered with a config
  the connector would fail on at pull time.
- `fetch` returns either one document or a typed refusal (size bound,
  time bound, address class, content type, transport failure). Refusals
  are values, not exceptions, so the pipeline handles them without
  exception-driven control flow.
- `since` carries the last successful pull's state (hash and time) so a
  connector can skip unchanged work cheaply; connectors that cannot
  cheaply detect change simply ignore it.

### 5.3 Registration and config

A source is registered with: `connector` (a registry key), `config`
(connector-shaped, validated at registration), `namespace` (the corpus
the raw memory belongs to), `owner_id`, `enabled`, and an optional
`schedule_minutes`. Registration goes through the REST/MCP surface, is
root-or-owner scoped like the other admin surfaces, and is stored
through the ABC.

The registry is a dict of connector name → class, populated at import
time. An unknown connector name at registration is a 422 naming the
registered set. Config validation errors are 422 with the field name;
the error never echoes the rejected value.

### 5.4 Facade exposure

Each backend facade (`SqliteBackend`, `PostgresBackend`,
`OracleBackend`, `Db2Backend`, `MysqlBackend`, `MariadbBackend`) owns a
`source_intake` repository instance and advertises it through a
`supports_source_intake` capability flag, following the pattern of the
other repositories. Routes call the ABC through the facade; there is no
raw pool access anywhere in the new code, so the ABC-first ratchet guard
stays green. `docs/BACKEND_PARITY.md` gains a `source_intake` row when
the surfaces land (section 18, J8).

## 6. Bounded fetch

Proposed policy constants: the `MNEMOS_INTAKE_*` names and defaults below are
this design's specification, not settings read by the current worker. The
intake worker as shipped today takes `concurrency` and `max_sources` as
constructor arguments (`mnemos/workers/intake.py`) and is gated only by
`MNEMOS_SOURCE_INTAKE_ENABLED`.

Every fetch obeys one policy object, per connector class:

- **Size bound.** The response body is read incrementally against a
  decoded-byte cap (`MNEMOS_INTAKE_MAX_BYTES`, default 8 MiB per
  document). The cap is measured over the decompressed stream, so a
  small compressed answer cannot expand past it. Exceeding the bound is
  a typed refusal, never a truncated write.
- **Time bound.** One fetch has a wall-clock budget
  (`MNEMOS_INTAKE_FETCH_TIMEOUT_SECONDS`, default 30). The client is
  constructed with that timeout; a fetch that exceeds it is a refusal.
- **Redirect policy.** Redirects are never followed blindly. Each hop
  is re-validated through the same address-class and scheme checks as
  the original URL, with a hop cap (`MNEMOS_INTAKE_MAX_REDIRECTS`,
  default 3). A hop beyond the cap or to a rejected address class stops
  the fetch. The first connector set runs with redirects disabled
  entirely (the simplest safe default); hop-by-hop validation is
  specified so the URL connector can opt in later without rework.
- **Content types.** The connector declares an accepted content-type
  set (for the URL connector: `text/plain`, `text/markdown`,
  `text/html`, `text/csv`). A response with any other declared type is
  a typed refusal before the body is read. The accepted set is
  registration config, not a global, so an operator can narrow it per
  source, never widen it past the connector's own cap.
- **Concurrent bound.** The engine runs at most
  `MNEMOS_INTAKE_CONCURRENCY` (default 4) fetches in flight per
  deployment, so a schedule tick cannot stampede the network or the
  pool.

The URL connector builds its client through the outbound policy factory
in `mnemos/core/safe_http.py` (`make_untrusted_client` shape — untrusted
peer, DNS pinned, redirects not followed), never by constructing a
client directly. This keeps the outbound-policy ratchet guard green and
reuses the shipped hardening instead of re-deriving it.

## 7. Network-fetch safety (URL connector)

The URL connector fetches an operator-named URL. The rules are the
shipped untrusted-peer posture, applied to intake:

1. **Scheme.** Only `http` and `https`. Anything else is refused at
   registration.
2. **Address classes.** The host is resolved once, and every resolved
   address is checked against the never-allowed class (link-local,
   loopback, multicast, reserved, unspecified — including the metadata
   service and its IPv6 spellings) and the private class. Private
   addressing stays closed by default; the existing allow-private
   setting is the only way to open it, and it never opens the
   never-allowed class. This is the same validation the webhook path
   uses (`mnemos/core/net_validation.py`), applied to intake URLs.
3. **Resolve, then pin.** After validation, the connection is pinned to
   the validated address through the pinned-DNS transport, so a name
   whose answer changes after validation cannot redirect the fetch to
   an internal endpoint.
4. **Credentials.** A URL carrying userinfo (credentials in the URL) is
   refused at registration: intake URLs are credential-free by
   contract. Any credential-like material that appears in fetched
   content is never written to the source record, the audit payload, or
   a log line; the record carries the URL without userinfo and the
   content hash. Log lines carry the source id and the refusal class,
   never the URL's query string or any header value.
5. **No credential forwarding across redirects.** With redirects
   disabled (default), this is structural. If an operator later enables
   hop-by-hop redirects, the rule is: no credential is attached to an
   intake fetch at all, so there is nothing to forward; and a hop that
   changes origin is re-validated from step 2 before the next request.
6. **Untrusted framing.** Fetched text is framed as untrusted data
   before it is written, matching how the wiki verbs frame source text
   today. The memory content is the fetched text; the framing is the
   existing convention, not new markup.

The design deliberately states no details of how a rejection is
produced beyond the neutral verbs: validate, bound, reject.

## 8. Dedup by content_hash

- Every fetched document is hashed (SHA-256 of the exact bytes written
  as memory content, after normalization — see below) and the hash is
  the dedup key.
- **Normalization is part of the hash contract.** The hash is taken
  over the content after a fixed, documented normalization (trim
  trailing whitespace per line, single trailing newline, UTF-8 NFC),
  so cosmetic differences do not create duplicate memories, and the
  normalization is versioned (`content_hash_v1`) so a change to the
  rule is a new version, never a silent re-hash.
- **Unchanged content is a read.** The hash index is global, so
  `hash_seen(content_hash)` finds a row whichever source recorded it. If
  the source's own `last_content_hash` already equals the fresh hash, the
  pipeline records an audit entry (`unchanged`), updates the source state
  (`last_pull_at`), and writes nothing. (A hash recorded by a different
  source is the cross-source case below.) A re-pull of an unchanged source costs one fetch and one
  hash lookup.
- **Changed content writes a new memory.** The new memory carries the
  same origin ref (the source) and a new content_hash; the source
  state's pointer moves to the new memory. Old memories are kept (they
  are raw history; the version contract keeps them resolvable).
- **Cross-source duplicate.** If two sources produce the same hash,
  the second write reuses the recorded memory id rather than creating a
  second copy. The pipeline calls `record_hash` after the memory write (or
  before it, with `release_hash` on failure): the call is atomic and
  returns `RecordHashResult(hit, inserted)`. `inserted=True` means this
  caller is the origin and its memory stands; `inserted=False` means the
  hash was already recorded, `hit` is the winning row (its `source_id` and
  `memory_id` are the origin and are never overwritten by a later source),
  and the pipeline records a `dedup_hit` audit entry naming both source ids.
  This is the "one content, one memory" rule: the origin is the first
  source that produced the content. `recorded_at` keeps the first-seen
  instant; `last_seen_at` is refreshed by every repeat and never moves
  backwards.
- **Failed memory write.** If the memory write fails after `record_hash`
  inserted the row, the pipeline calls `release_hash` with the memory id so
  the row does not block the next attempt; a retry then inserts again.
- The hash index lives in the intake tables (section 12), keyed by
  hash; the memory itself stays the content's home. No engine-specific
  hash function: SHA-256 through the standard library on every engine.

## 9. Incremental re-pull

- The source state carries `last_content_hash` and `last_pull_at`.
  A re-pull compares the fresh hash with the stored one before any
  write (section 8).
- Connectors that can cheaply detect change use `since`: the local
  directory connector can stat mtime and size first and skip a file
  whose stat matches the stored one (the stat is a hint, never proof —
  the hash is the proof, and a stat hit still costs one read before the
  hash decision is recorded as `unchanged_stat` vs `unchanged_hash`).
- A failed re-pull does not move `last_content_hash`: the next pull
  retries the same content, and because the write path is idempotent
  (section 11), a retry after a partial failure cannot double-write.
- Schedule shape: `schedule_minutes` per source (default: no schedule —
  manual trigger only). The scheduler is described in section 10.

## 10. Scheduling and kill switch

- **Off by default.** `MNEMOS_SOURCE_INTAKE_ENABLED` defaults to
  `off`. When off, the scheduler does not tick, manual triggers are
  refused with a clear 409 naming the setting, and the deployment
  behaves exactly as today. This is the same kill-switch shape as the
  scheduled MORPHEUS runs (V8-P07) and the agent-identity flag.
- **One global switch, one per-source switch.** The global flag gates
  the scheduler and the manual trigger; a source's own `enabled` flag
  gates that source. A disabled source is skipped with an audit entry,
  never silently dropped.
- **Scheduler tick.** When enabled, a worker tick (in-process on the
  server, like the other workers) walks registered sources whose
  `schedule_minutes` has elapsed, subject to the concurrency bound, and
  runs the pipeline for each. Ticks are idempotent: a tick that dies
  mid-source leaves that source's state untouched (no partial write),
  and the next tick retries it.
- **Kill switch semantics.** Turning the flag off stops future ticks
  and refuses manual triggers; it never aborts an in-flight fetch
  mid-write (the write path is transactional), and it never deletes
  state.
- **Budget.** Each tick is bounded by the concurrency cap and a
  per-tick source count (`MNEMOS_INTAKE_TICK_MAX_SOURCES`, default 50),
  so a large registration cannot starve the worker.

## 11. Failure handling and retries

- **Typed refusals are not failures.** A size-bound refusal, a content
  -type refusal, an address-class refusal: the pipeline records the
  refusal class in the source state (`last_status`) and an audit entry,
  and does not retry automatically (the operator fixes the source).
- **Transport failures retry with backoff.** A network or timeout
  failure increments `failure_count` and schedules the next attempt
  with exponential backoff capped at a ceiling (default: 5 attempts,
  backoff doubling from the source's schedule interval, ceiling 24 h).
  After the ceiling, the source is marked `failed` and stops
  auto-retrying until an operator re-triggers it; a manual trigger
  resets the counter.
- **Idempotent writes.** The memory write and the hash-index write
  happen in one unit of work. A retry after a failure before commit
  re-fetches and re-writes cleanly; a retry after a commit sees the
  hash already recorded and records `unchanged`. There is no path
  where a retry creates a second memory for the same content, and no
  path where a failed retry leaves a half-written memory.
- **Partial corpus failure.** One source failing never blocks the
  others: the tick continues, and the failed source's state carries the
  refusal class.
- **Audit on failure.** Every failure records an audit entry with the
  refusal or error class — never the raw exception text, which can
  carry URL query strings or peer detail.

## 12. Persistence: tables and the six engines

Two new tables per engine family, additive-only migrations following
the existing numbering convention (the next free numbers at the time of
writing; the implementation job re-checks at merge time):

- `intake_sources` — one row per registered source: `source_id` (PK),
  `connector`, `config` (JSON/text per engine convention), `namespace`,
  `owner_id`, `enabled`, `schedule_minutes`, `last_pull_at`,
  `last_content_hash`, `last_status`, `failure_count`, `last_error`
  (bounded, class only), created/updated instants.
- `intake_hashes` — the dedup index: `content_hash` (PK), `memory_id`,
  `source_id` (origin reference, no foreign key), `recorded_at` (first
  seen), `last_seen_at` (latest sighting, never moves backwards). Bounded
  by the retention worker: rows whose `last_seen_at` is older than the
  retention window are pruned by `prune_intake_history`, which the existing
  retention worker gains an arm for.

Per-engine notes (dialect-correct, read from the sibling repositories;
never invent syntax):

- **SQLite** (`migrations_sqlite/`): `TEXT` instants in the canonical
  form, `TEXT` JSON config, same shape as the other SQLite v8 tables.
  A seen hash uses the existing SQLite upsert convention
  (`ON CONFLICT ... DO UPDATE`) that touches only `last_seen_at`
  (to the larger of old and new), never the origin columns, with
  read-back of the winning row for `RecordHashResult`.
- **PostgreSQL** (`migrations/`): `TIMESTAMPTZ` instants, `JSONB`
  config, the existing `ON CONFLICT DO UPDATE` convention for the hash
  index (`last_seen_at = GREATEST(...)` only), `BYTEA` memory id like the audit tables.
- **MySQL** (`migrations_mysql/`) and **MariaDB**
  (`migrations_mariadb/`): explicit `utf8mb4_unicode_ci` collations
  per the MySQL 9 collation fix recorded in the CHANGELOG, `TEXT`
  config, `TIMESTAMP` instants in the canonical text form, no
  `RETURNING`: the first-write uses the insert-then-read-back pattern
  the MySQL-family repositories already use, and a duplicate-key error
  on the hash index maps to "already seen" (the `HashHit` path), never
  to a failure of the pull.
- **Oracle** (`migrations_oracle/`): `VARCHAR2` ids bounded per the
  Oracle convention, `CLOB` or the existing text convention for config,
  `TIMESTAMP` instants; unique-constraint violations map from ORA-00001
  only; read-back by primary key in the same transaction.
- **Db2** (`migrations_db2/`): same shape as Oracle with Db2 dialect;
  no `RETURNING` — read-back by primary key, exactly the pattern the
  Db2 repositories already use; unique-constraint violations map from
  SQLSTATE 23505 / SQLCODE -803 only. `FOR UPDATE` where a lock is
  needed follows the existing Db2 lock convention.

### 12.1 Deliberate deviations in the SQLite and PostgreSQL slice (J2)

The J2 implementation departs from the per-engine notes above in four
places. Each was reviewed and kept on purpose.

- **Instants are `TEXT` on PostgreSQL, not `TIMESTAMPTZ`.** Both engines
  share one SQL core, so one canonical fixed-width text form is stored,
  compared (the strictly-newer guard) and returned the same way on every
  engine. A fixed-width form sorts lexically in time order, and no
  driver-level timestamp conversion can change a stored value between
  engines. The MySQL family, Oracle and Db2 arms keep the same form.
- **A seen hash uses `ON CONFLICT DO NOTHING` plus a guarded `UPDATE`,
  not `DO UPDATE ... GREATEST(...)`.** The insert row count (or command
  tag) is the whole `inserted` decision, which names exactly one creator
  per hash; the follow-up `UPDATE ... WHERE new > last_seen_at` moves only
  `last_seen_at`, and only forward. Both writes run under the write fence
  (`BEGIN IMMEDIATE` on SQLite, a transaction-scoped advisory lock on
  PostgreSQL), so they cannot interleave with another writer's.
- **No `updated` column.** Nothing reads one: pull state carries its own
  instants (`last_pull_at`, `last_status`) and the audit chain records
  mutations. Adding one later is an additive migration.
- **The SQLite repository has two construction modes.** Production wiring
  passes the backend and runs on the backend's single serialized
  connection. The test arm passes a database path and opens one
  connection per call so that races across event loops and threads can be
  driven for real. The path mode serializes writers with a cross-thread
  gate that is polled without blocking the event loop (a blocking
  acquire in async code would stall every other task on the loop).

All six engines expose the repository through the facade with the
`supports_source_intake` flag; the contract suite (section 15) proves
the behavior on each.

## 13. Audit-chain entries

Every ingest decision writes an audit-chain entry through the existing
audit writer (`mnemos/audit/`), with the op vocabulary extended by one
intake family:

- `intake_created` — a new memory was written (payload: source id,
  content hash, memory id).
- `intake_unchanged` — the fetch matched the stored hash; no write.
- `intake_dedup_hit` — the content matched another source's memory.
- `intake_skipped` — the source is disabled or the kill switch is off.
- `intake_refused` — a typed refusal (class only: `size_bound`,
  `time_bound`, `address_class`, `content_type`, `redirect_cap`).
- `intake_failed` — a transport failure with the retry state
  (attempt, backoff deadline), class only.

The payload is the signed audit payload shape (metadata is part of the
signed hash), so an intake decision cannot be edited after the fact
without breaking chain verification, exactly like the memory entries
today. The entry names the acting writer (the intake worker or the
triggering principal), following the audit actor convention.

**As implemented.** The audit chain table constrains `op` to the five memory
operations (`create`, `update`, `delete`, `archive`, `replicate`), and widening
that constraint needs a migration on every engine. The shipped writer therefore
records each intake decision as a chain entry with op `create` under the stable
key `intake:<source_id>` (category `source_intake`), and carries the intake
operation name from the vocabulary above, together with the decision payload, in
the signed metadata. The entry is signed and chained like any other, so a
decision cannot be edited after the fact. Moving the names into the chain
vocabulary itself is a possible later migration; it changes no stored decision.

## 14. Surfaces

### 14.1 REST

New router `mnemos/api/routes/intake.py`, mounted under
`/v1/intake`, scoped like the other admin surfaces (registration and
manual trigger require root or the source owner):

- `POST /v1/intake/sources` — register a source (connector, config,
  namespace). 422 on unknown connector or invalid config; 409 on
  duplicate source id.
- `GET /v1/intake/sources` — list with bounded keyset paging.
- `GET /v1/intake/sources/{source_id}` — one source with its state.
- `POST /v1/intake/sources/{source_id}/pull` — manual trigger (refused
  409 while the kill switch is off; 202 with the pull outcome).
- `DELETE /v1/intake/sources/{source_id}` — unregister (state rows are
  removed; memories already written stay — they are raw history).
- `GET /v1/intake/status` — kill-switch state, scheduler state,
  in-flight count.

Absent subsystem behavior follows the house convention: routes for an
unavailable surface answer 503 with the exact enablement command; the
intake routes are always present and answer 409/503 through the same
capability check as the rest.

### 14.2 MCP

New tools in `mnemos/mcp/tools/intake.py`, registered in the shared
tool order, each a thin wrapper over the same engine the REST routes
call:

- `intake_list_sources`, `intake_get_source`, `intake_pull_source`,
  `intake_register_source`, `intake_unregister_source`.

Namespace fencing follows the wiki verbs: a non-root principal may name
only its own namespace; a transport with no principal may name none.
Fetched text returned by any verb passes through the untrusted-data
frame.

### 14.3 CLI

New subcommands under the unified CLI (`mnemos/cli/main.py`), thin
clients of the REST surface (the CLI never touches the database
directly):

- `mnemos intake list`, `mnemos intake pull <source_id>`,
  `mnemos intake register --connector <name> --config <json>`,
  `mnemos intake status`.

The CLI carries the bearer token like the other commands and reports
the same outcome shapes.

## 15. First connector set

Two connectors ship in the first slice; both are specified at the
contract level here and implemented in section 18's jobs.

### 15.1 Local directory connector

- **Config:** `path` (a directory), `glob` (an include pattern, e.g.
  `*.md`), `max_files` (a cap, default 500), `max_bytes` per file
  (bounded by the global cap).
- **Behavior:** enumerate the directory (bounded by `max_files`), read
  each matching file, and feed it through the pipeline as one source
  entry per file — the registered source is the directory; the pull
  record tracks the per-file state inside the source's config state so
  a re-pull only re-reads changed files (section 9).
- **Safety:** the path is resolved and bounded to the registered
  directory (no traversal outside it); symlinks are refused; files
  outside the glob or over the size bound are skipped with a refusal
  class, never read.
- **Origin:** kind `document`, ref the relative path inside the
  directory, title the file's first heading when present, retrieved_at
  the pull instant, content_hash the normalized hash.

### 15.2 Single URL connector

- **Config:** `url` (validated at registration per section 7),
  `accept` (content types, narrowed from the connector's cap).
- **Behavior:** one fetch per pull through the safe outbound path
  (section 6, 7); the document is the response body, normalized and
  hashed per section 8.
- **Origin:** kind `url`, ref the URL without userinfo, title the
  document's title when present, retrieved_at the fetch instant,
  content_hash the normalized hash.

### 15.3 Later connectors (specified, not shipped in slice 1)

- **Git repository path:** enumerate a fixed path inside a repository
  the operator already has checked out (or a read-only clone the
  operator manages); each file in the path becomes a source entry. The
  connector never runs git commands that write; it reads.
- **Feed:** fetch a feed document (RSS/Atom), enumerate its entries as
  fixed-scope items; each item is one source entry. The feed URL obeys
  the same URL safety rules.

## 16. Engine behavior summary

Every feature above behaves identically on all six engines; the
differences are confined to the persistence layer and are proven by the
contract suite:

| Feature | sqlite | postgres | mysql | mariadb | oracle | db2 |
|---|---|---|---|---|---|---|
| Connector ABC + registry | yes | yes | yes | yes | yes | yes |
| Source registration/state | TEXT instants, JSON config | TIMESTAMPTZ, JSONB | TEXT instants, explicit collations | same as mysql | VARCHAR2/CLOB, TIMESTAMP | Oracle shape, Db2 dialect |
| Dedup by content_hash | ON CONFLICT upsert | ON CONFLICT DO UPDATE | insert + duplicate-key = hit | same as mysql | ORA-00001 = hit | 23505/-803 = hit |
| Bounded fetch / safety | engine-independent (domain layer) | same | same | same | same | same |
| Audit entries | existing audit chain | same | same | same | same | same |
| Scheduler / kill switch | engine-independent | same | same | same | same | same |
| Surfaces (REST/MCP/CLI) | engine-independent | same | same | same | same | same |

The contract suite (section 17's test plan) proves the per-engine rows:
the hash-index atomicity, the state transitions, the paging stability,
and the prune bound run on every engine whose DSN env var is set; the
fake-based unit tests run everywhere.

## 17. Test plan

Per the repository's testing conventions: contract tests under
`tests/persistence` that run on every engine whose DSN env var is set
(pattern: `tests/persistence/test_model_registry_contract.py`), plus
fake-based unit tests that run everywhere.

1. **Repository contract suite**
   (`tests/persistence/test_source_intake_contract.py`): register,
   get, list (keyset stability under concurrent registration), state
   transitions, hash first-use vs hit (atomicity: concurrent
   `record_hash` calls for one hash produce one row, one `inserted=True`,
   and the first source as origin),
   prune bound (rows whose `last_seen_at` is older than the bound are
   pruned; a bound in the future is refused), store-full bounds, config
   deep-copy and JSON-only checks, canonical-instant refusal shapes, typed records
   returned as fresh copies. Runs against the in-memory reference
   everywhere and the live arms when the DSN env vars are set
   (`MNEMOS_TEST_POSTGRES_DSN`, `MNEMOS_TEST_MYSQL_DSN`,
   `MNEMOS_TEST_MARIADB_DSN`, `MNEMOS_TEST_ORACLE`,
   `MNEMOS_TEST_DB2_DSN`), following the model-registry pattern; the
   portability test asserts every factory entry runs every contract
   test.
2. **Dialect unit tests** (fake cursors, run everywhere): each engine
   repository's SQL shape — the MySQL-family insert-then-read-back and
   duplicate-key mapping, the Oracle ORA-00001 mapping, the Db2
   23505/-803 mapping, the SQLite/Postgres upsert forms.
3. **Pipeline unit tests** (fake connector + fake backend): dedup
   decision matrix (new hash → write; seen hash → skip; cross-source
   hit → reuse), refusal classes mapped to audit ops, retry backoff
   sequence and ceiling, idempotent retry after a simulated commit
   failure, tick concurrency bound.
4. **URL safety unit tests** (fake transport): scheme refusal, address
   class refusal (never-allowed and private), resolve-then-pin
   (a changing answer cannot redirect the fetch), redirect cap,
   credential-free URL rule, userinfo refusal, log lines carry no URL
   query or header values.
5. **Connector unit tests**: local directory (glob bound, traversal
   refusal, symlink refusal, size bound), single URL (content-type
   refusal, bounded read), registration config validation errors.
6. **Surface tests**: REST route auth and scoping, 409 on duplicate,
   422 on unknown connector, MCP tool namespace fencing, CLI output
   shapes; kill-switch-off refusals.
7. **Audit tests**: every op in the vocabulary is written with the
   right payload shape; the payload verifies through the existing chain
   verification.
8. **Rollout tests**: flag off → zero behavior change (existing suites
   pass untouched); flag on → scheduler ticks, manual trigger works,
   memories carry the origin block.

Tests run `ruff check --fix && ruff format` clean, and the relevant
modules before and after with failures not growing.

## 18. Implementation jobs

Sizes: S (≤ half day), M (1–2 days), L (3–5 days). Ordered; each job
is independently testable and revertible. J2–J5 are the persistence
bulk and follow the ABC-first rule (ABC method → implementation on all
six backends → facade exposure → route calls the ABC).

| Job | Scope | Files | Engines | Size | Depends on |
|---|---|---|---|---|---|
| J1 | Domain core: `SourceIntakeRepository` ABC + frozen records in `mnemos/persistence/base.py`; in-memory reference implementation; capability protocol + `require_source_intake` | `mnemos/persistence/base.py`, `mnemos/persistence/intake.py` | all (in-memory reference) | M | — |
| J2 | Migrations + SQLite and PostgreSQL implementations of the ABC | `mnemos/db_migrations/migrations_sqlite/`, `migrations/`, `mnemos/persistence/sqlite.py`, `postgres.py` | sqlite, postgres | M | J1 |
| J3 | MySQL + MariaDB implementations (insert-then-read-back, duplicate-key = hit, explicit collations) | `mnemos/db_migrations/migrations_mysql/`, `migrations_mariadb/`, `mnemos/persistence/mysql.py`, `mariadb.py` | mysql, mariadb | M | J2 |
| J4 | Oracle + Db2 implementations (ORA-00001 / 23505 mapping, read-back) | `mnemos/db_migrations/migrations_oracle/`, `migrations_db2/`, `mnemos/persistence/oracle.py`, `db2.py` | oracle, db2 | L | J2 |
| J5 | Facade exposure + `supports_source_intake` flags on all six facades; capability resolution tests | `mnemos/persistence/*.py` facades, `tests/persistence/test_db2_capability_resolution.py` pattern | all | S | J2–J4 |
| J6 | Pipeline: fetch → hash → dedup → write memory with origin → audit; retry backoff; tick worker with kill switch | `mnemos/domain/intake/`, `mnemos/workers/intake.py` | engine-independent | L | J1 |
| J7 | Connectors: local directory, single URL (safe outbound path); later git-path and feed connectors specified for a follow-up | `mnemos/domain/intake/connectors/` | engine-independent | M | J6 |
| J8 | Surfaces: REST router, MCP tools, CLI subcommands; BACKEND_PARITY regeneration | `mnemos/api/routes/intake.py`, `mnemos/mcp/tools/intake.py`, `mnemos/cli/main.py`, `docs/BACKEND_PARITY.md` | all | M | J6, J7 |
| J9 | Audit ops + retention-worker arm for intake history | `mnemos/audit/`, `mnemos/workers/retention.py` | all | S | J6 |
| J10 | Contract + unit suites per section 17; fake-cursor dialect checks; live DSN arms | `tests/persistence/test_source_intake_contract.py`, `tests/` unit modules | all | L | J1–J9 |
| J11 | Docs: CHANGELOG line, operator guide section, PINAKES 4.4 status flip, ledger fragment status | `CHANGELOG.md`, `docs/PINAKES.md`, `docs/ledger/entries/` | — | S | all |

Total: ~2 L + 6 M + 2 S. The design ships as one document; the jobs
decompose it.

## 19. Open questions

1. **Hash normalization versioning.** Section 8 fixes a v1
   normalization rule. Should a future rule change re-hash existing
   memories (a migration) or only apply to new writes (a version split
   in the index)? The design assumes version split; confirm at J6.
2. **Cross-source dedup ownership.** Section 8 lets the first source
   own the memory. An alternative is a per-source pointer to the shared
   memory with the origin naming both sources. Decide at J6 whether the
   origin records one ref or a bounded list.
3. **Feed connector scope.** The feed connector enumerates entries;
   should a re-pull re-ingest unchanged feed items (cheap skip) or
   track per-item state inside the source? Section 15.3 assumes
   per-item state; confirm at the follow-up slice.
4. **Git-path connector fetch model.** Read-only clone managed by the
   operator vs. a checked-out path the server already sees. This
   affects safety bounds (the connector must not run writing git
   commands) and is a follow-up decision.
5. **Binary document connector.** PDF and friends need their own size
   and content-type policy and a text-extraction step; out of slice 1.
   Decide whether extraction happens at intake or at compile.
6. **Schedule granularity.** `schedule_minutes` per source is coarse
   for a large registration. If tick budgets become a problem, a
   per-source jitter or a priority queue may be needed; measure at J10.
7. **Retrieval of intake state by non-owner principals.** Section 14
   scopes registration to root/owner. Decide whether read access to
   state is owner-only or namespace-wide.

## 20. References

- `mnemos/persistence/base.py` — the repository ABC pattern this
  mirrors (`ModelRegistryRepository`, `AgentIdentityRepository`,
  `DeletionFenceRepository`).
- `mnemos/domain/memory_origin.py` — the V8-O01 origin contract the
  ingested memories carry.
- `mnemos/core/safe_http.py`, `mnemos/core/net_validation.py` — the
  outbound policy factories and address-class validation the URL
  connector builds on.
- `mnemos/audit/` — the audit chain the intake decisions land in.
- `docs/PINAKES.md` — feature tree item 4.4 and the raw-layer model.
- `docs/v8-status/V8-PUNCHLIST.md` — row V8-P11.
- `docs/design/AGENT_IDENTITY.md` — house style for a design doc of
  this shape (numbered sections, explicit non-goals, engine notes,
  implementation jobs).
- `docs/BACKEND_PARITY.md` — the matrix that gains the `source_intake`
  row when the surfaces land.