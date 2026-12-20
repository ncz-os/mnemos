# Bounded, reversible, signed retrieval weight (V8-O07)

Status: design. No product code ships with this document. This is the
specification for the implementation jobs in section 16. Revision 3
folds in the review decisions listed in section 20.

Punch-list reference: `docs/v8-status/V8-PUNCHLIST.md`, row V8-O07 —
"bounded, reversible, signed retrieval-weight transitions (builds on
category decay and quality rating)". Engines: SQLite, PostgreSQL, MySQL,
MariaDB, Oracle and Db2. Size: M.

## 1. Gap confirmed on master

The feature is not implemented on `master` at the point this design was
written:

- `docs/BACKEND_PARITY.md` has no retrieval-weight capability row.
- `mnemos/persistence/base.py` has no retrieval-weight repository or
  transition method in `MemoryRepository`, `CorePersistence`,
  `AuditChainRepository`, or `AuditPersistence`.
- The engine files `mnemos/persistence/sqlite.py`,
  `mnemos/persistence/postgres.py`, `mnemos/persistence/mysql.py`,
  `mnemos/persistence/mariadb.py`, `mnemos/persistence/oracle.py`, and
  `mnemos/persistence/db2.py` have no retrieval-weight column,
  transition ledger, repository, or facade accessor.
- `mnemos/api/routes/memories.py` currently applies semantic floor,
  reranking, category decay and recall-counter bookkeeping, but it has
  no signed per-memory retrieval-weight factor.
- `mnemos/api/routes/admin_decay.py` controls category half-life, kind
  and floor only. It has no per-memory weight path.
- `mnemos/domain/search/decay.py` computes a category multiplier and
  reads `score` or `quality_rating` as the base score. It has no
  per-memory signed evidence weight.

The only `master` references are punch-list entries for this feature.

## 2. Goal and invariants

A memory keeps immutable content while a per-memory retrieval weight can
move within configured bounds as positive and negative outcome signals
arrive. Every move is signed, reversible, verifiable through the audit
chain, and observable without changing content or visibility.

Invariants:

1. **No content mutation.** A weight transition never changes
   `content`, `verbatim_content`, `compressed_content`, embedding,
   `owner_id`, `namespace`, permission mode, archived state, deletion
   state, or visibility.
2. **No hiding and no deletion.** A low weight reduces recall
   probability only. Weight never deletes, archives, suppresses, or
   filters a memory out of direct retrieval.
3. **Bounded.** Each transition lands in a configured interval and
   cannot exceed the configured per-step magnitude.
4. **Reversible.** Every accepted transition has a compensation
   transition that restores the prior value or advances the ledger to a
   verified target. Original rows remain append-only.
5. **Signed.** The transition record uses the existing MNEMOS audit
   writer and Ed25519 key derivation. Unsigned values are never
   applied to ranking.
6. **Verifiable.** A verifier can recompute canonical bytes, verify the
   signature, follow chain links, recompute the hash of the transition
   payload, confirm the current weight matches the verified ledger head,
   and confirm the configured bounds.
7. **Neutral ranking effect.** A low weight makes a memory less likely
   to be returned in ranked recall; it never changes direct `GET` by id,
   audit proof, export completeness, or the ability to find the record
   with an exact identifier.
8. **Off by default.** A deployment that does not enable the flag
   behaves exactly as `master` does today.

## 3. Current MNEMOS surfaces used by the design

### 3.1 Persistence contract

`mnemos/persistence/base.py` is the backend-neutral contract. It
currently exposes:

- `MemoryRepository` for memory reads, writes, recall counters and
  content-related mutations.
- `CorePersistence` for transaction, capability, category-decay reads
  and upserts, and facade repository accessors.
- `AuditPersistence` and `AuditChainRepository` for per-memory signed
  audit-chain entries and Merkle sealing.

The implementation must follow the ABC-first rule:

> ABC method -> implementation on all six engines -> facade exposure ->
> route calls the ABC.

Raw `_lc._pool` access is not part of this design.

### 3.2 Audit chain

`mnemos/audit/crypto.py` supplies JCS-lite canonicalization, Ed25519
key derivation, entry hashing, verification and Merkle helpers.
`mnemos/audit/writer.py` builds and signs one entry. `mnemos/audit/route_helper.py`
bridges a textual memory id to the 16-byte audit key and writes through
`AuditChainRepository`.

The existing audit op set is `create`, `update`, `delete`, `archive`,
`replicate`. The weight feature needs a new op value, `weight`, so
verification can distinguish content lifecycle operations from weight
evidence transitions.

### 3.3 Ranking surfaces

`mnemos/api/routes/memories.py::search_memories` currently:

1. resolves visibility and profile;
2. runs semantic or FTS search;
3. applies semantic floor and optional OOD gate;
4. converts rows;
5. optionally reranks;
6. applies category decay;
7. returns the result set;
8. schedules best-effort recall counters.

`mnemos/domain/search/decay.py::apply_decay` multiplies each candidate
score by a category multiplier and sorts by the result. It currently
uses `score` or `quality_rating` as the base score.

`mnemos/api/routes/admin_decay.py` writes per-category decay rows.

### 3.4 Recall evidence and KRONOS

`MemoryRepository` currently has `bump_recall_and_get_memory` and
`bump_recall_counts`; both update recall counters on the memory row.
The KRONOS repository reads a bounded recall series and prefers a
per-recall event table when present. This design introduces a separate
outcome ledger and weight ledger; it does not reinterpret recall count
as weight.

## 4. Data model

### 4.1 Current weight field on `memories`

Add one nullable numeric field to the memory row:

| Field | Meaning |
|---|---|
| `retrieval_weight` | Current verified ranking weight. `NULL` means unweighted/default. |

The default is `NULL`, not a stored neutral value. This avoids a mass
backfill and makes old rows behave exactly as they do before the
feature.

Default numeric interval:

| Setting | Default | Bounds | Meaning |
|---|---:|---:|---|
| `MNEMOS_RETRIEVAL_WEIGHT_ENABLED` | `off` | `off` / `on` / `required` | Feature switch. `required` makes a transition roll back when signing or persistence fails. |
| `MNEMOS_RETRIEVAL_WEIGHT_MIN` | `0.20` | `[0.05, 1.00]` | Lowest allowed weight. |
| `MNEMOS_RETRIEVAL_WEIGHT_MAX` | `1.00` | `[0.80, 1.25]` | Highest allowed weight. |
| `MNEMOS_RETRIEVAL_WEIGHT_DEFAULT` | `1.00` | inside `[MIN, MAX]` | Weight assumed when `retrieval_weight IS NULL`. |
| `MNEMOS_RETRIEVAL_WEIGHT_STEP` | `0.08` | `(0, 0.20]` | Maximum absolute movement from one accepted transition. |
| `MNEMOS_RETRIEVAL_WEIGHT_DECAY_HALFLIFE_DAYS` | `90` | `(0, 3650]` | Time bound on evidence freshness. |
| `MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY` | `10` | `[1, 100]` | Maximum accepted transitions per memory per UTC day. |
| `MNEMOS_RETRIEVAL_WEIGHT_SIGNAL_COOLDOWN_SECONDS` | `30` | `[0, 86400]` | Minimum interval between transitions from the same subject and signal source. |

The implementation validates that
`MIN <= DEFAULT <= MAX`, `0 < STEP <= MAX - MIN`, and the decay
half-life is positive. Invalid values log a warning and use defaults,
matching nearby feature-flag behavior.

The numeric type is portable and has enough precision for four decimal
places:

| Engine | Type |
|---|---|
| SQLite | `REAL` |
| PostgreSQL | `NUMERIC(6,4)` |
| MySQL | `DECIMAL(6,4)` |
| MariaDB | `DECIMAL(6,4)` |
| Oracle | `NUMBER(6,4)` |
| Db2 | `DECIMAL(6,4)` |

### 4.2 Transition ledger

Add `memory_retrieval_weight_transitions` as the append-only ledger. It
is the source of truth for evidence and verification; `memories.
retrieval_weight` is a verified materialized head for efficient ranking.

Logical fields:

| Field | Type intent | Meaning |
|---|---|---|
| `transition_id` | bytes(16) | UUIDv7 bytes generated once before the writes; primary key and the same value as the linked audit entry id. |
| `memory_id` | textual memory id | The MNEMOS memory id string. |
| `audit_memory_key` | bytes(16) | `sha256(memory_id)[:16]`, matching audit-chain lookup. The derivation is the BARE one -- no private context tag -- so the transition lands in the same audit chain as the memory it changes. |
| `owner_id` | text | Snapshot scope for authorization and namespace checks. |
| `namespace` | text | Snapshot scope for authorization and namespace checks. |
| `direction` | small text | `increase`, `decrease`, `reset`, `correction`; a strict classification derived from `delta`, not free metadata. |
| `signal_source` | text | Bounded source label, such as `operator`, `recall_outcome`, `quality_feedback`. |
| `subject_id` | text | Actor, task, session or evidence subject that produced the signal. |
| `observed_at` | UTC timestamp | When the evidence was observed. |
| `effective_at` | UTC timestamp | Server-recorded effective time. |
| `from_weight` | numeric | Prior stored weight when non-NULL; the configured default only for the first transition after `NULL`. |
| `to_weight` | numeric | New bounded weight. |
| `delta` | numeric | `to_weight - from_weight`. |
| `policy_version` | small integer | Version of bounds and step rules used. Stored as an integer column; serialized into the signed payload as canonical integer text (for example `"2"`), per §4.5 rule 9. |
| `reason_code` | text | Closed code, not free text. |
| `reverses_transition_id` | bytes(16), nullable | Compensated transition id when this transition reverses another. |
| `target_weight` | numeric, nullable | Explicit target for `reset` and `correction`; empty for ordinary increase/decrease. |
| `evidence_hash` | bytes(32) | SHA-256 of the canonical transition result fields; identifies the signed quantized outcome, not raw evidence input. |
| `payload_hash` | bytes(32) | SHA-256 of the full canonical transition payload. |
| `writer_id` | text | Existing audit writer identity. |
| `writer_pubkey` | bytes(32) | Existing derived Ed25519 public key. |
| `signature` | bytes(64) | Existing Ed25519 signature over canonical transition entry bytes. |
| `signed_at` | UTC timestamp | Server signing time. |
| `prev_entry_hash` | bytes(32), nullable | Listed here only because the linked audit row carries it; it is NOT a ledger field. The column keeps the existing chain semantics for `op='weight'` rows: the logical value is `entry_hash(prior_entry, prior_signature)` = SHA-256 over `canonical_entry_bytes(prior_entry) || prior_signature`, computed by the existing writer over the prior row. NULL for the first row of a memory chain, never an empty or zero value. No weight-specific digest formula exists in this design. |
| `global_root` | bytes(32), nullable | Existing audit-chain Merkle root stamp. |

Each bounded text field has its OWN bound, and the bound of one field is
never reused for another. The direction is a label from the closed
vocabulary of section 4.6 and is bounded as such; the timestamps are
bounded as the canonical instant spelling of section 4.4; the identity
fields are bounded as identities. A record whose field is longer than
that field's own bound is refused as a field failure, whichever field
it is.
| `global_seq` | bigint, nullable | Existing audit-chain global sequence stamp. |

The current head is selected through the same audit-memory key and
ordered by `signed_at DESC, transition_id DESC`, so equal timestamps
still have a deterministic order. The memory column is updated only
when the audit row, ledger row and memory update all succeed in one
transaction (§4.3 and §7.1).

`transition_id` generation is explicit:

1. the application generates UUIDv7 bytes before any row write;
2. the same bytes are used as `memory_audit_chain.entry_id` and as
   `memory_retrieval_weight_transitions.transition_id`;
3. no database-generated serial or identity is used for this link;
4. the audit row is inserted first in the transaction, then the ledger
   row is inserted with the same id;
5. if either insert fails, the transaction rolls back and no id is
   considered consumed.

This avoids a second update to the audit row and keeps the ledger and
audit chain one-to-one without a chicken-and-egg dependency.

### 4.3 Audit chain linkage

The transition writes two linked records in the caller's transaction:

1. one row in `memory_audit_chain` with `op='weight'`;
2. one row in `memory_retrieval_weight_transitions`.

The audit row remains the chain head for the memory. The ledger row
references the audit entry id through the shared
`transition_id = entry_id`. The id is generated once by the application
and used by both inserts in the same transaction, so neither table
depends on a database-generated value and the audit row never needs a
follow-up update.

The weight rows do NOT redefine the audit chain's `prev_entry_hash`.
Weight rows share `memory_audit_chain`, so that column keeps the
existing chain semantics for `op='weight'` rows exactly as it does for
every other op: the writer links a new row to the prior row of the same
memory chain by storing `entry_hash(prior_entry, prior_signature)`,
which is SHA-256 over `canonical_entry_bytes(prior_entry) ||
prior_signature` (`mnemos/audit/crypto.py`). That digest is part of the
prior row's signed payload, so the link is bound to the prior row's full
signed identity; any change to the prior row's canonical bytes or
signature changes its `entry_hash` and breaks the link of every
following row. No separate weight-chain hash formula exists anywhere in
this design: the ledger's logical `prev_entry_hash` is this same audit
column value, the chain uses NULL for the first row of a memory (not an
empty or zero value), and nothing stronger is required and nothing weaker
is permitted.

Source-of-truth rule: the signed transition chain is the authoritative
record of weight history. `memories.retrieval_weight` is a materialized
current-head value for efficient ranking. A verified transition and the
materialized head can differ only inside a transaction that has not
committed; once committed, the three writes are atomic. Readers either
see all three writes or none of them. A verifier therefore reports a
materialization mismatch separately from signature, chain or policy
failure, and ranking uses the materialized head only after the
transaction commits.

The audit `payload_hash` is the hash of the transition payload, not a
memory content hash. That is intentional: the signed event is a
retrieval-weight transition, and the existing content payload hash
continues to cover content mutations only.

The op constraint in audit migrations changes from:

```text
create, update, delete, archive, replicate
```

to:

```text
create, update, delete, archive, replicate, weight
```

The migration is additive: it only expands the accepted op set. Existing
entries remain valid.

### 4.4 Canonical transition payload

Use the existing JCS-lite canonicalization. The signed payload is:

```text
{
  "v": 1,
  "kind": "memory_retrieval_weight_transition",
  "transition_id": hex(16 bytes),
  "memory_id": memory id string,
  "audit_memory_key": hex(16 bytes),
  "owner_id": owner string,
  "namespace": namespace string,
  "direction": direction,
  "signal_source": signal source,
  "subject_id": subject,
  "observed_at": UTC ISO string,
  "effective_at": UTC ISO string,
  "from_weight": decimal string,
  "to_weight": decimal string,
  "delta": decimal string,
  "policy_version": canonical integer text (string, e.g. "2"),
  "reason_code": reason code,
  "reverses_transition_id": hex or empty string,
  "target_weight": decimal string or empty string,
  "evidence_hash": hex(32 bytes),
  "writer_id": writer,
  "writer_pubkey": hex(32 bytes),
  "signed_at": UTC ISO string
}
```

Canonical values are strings for byte-exact comparison across engines.
The canonical payload is encoded to UTF-8 bytes before hashing or
signing; the signature is over those exact UTF-8 bytes, not over
engine-specific numeric or database representations.

The canonical bytes are REAL JSON: the JCS-lite canonicalization of
`mnemos/audit/crypto.py` (`json.dumps` with sorted keys and compact
separators, encoded as UTF-8), so every key and every string value is
quoted and escaped. A separator character inside a value is therefore
carried as data and can never move a field boundary. The only two
numbers in the payload are `v` and `policy_version`; every other value
is text, and a field that is not text has no canonical bytes at all.

`evidence_hash` is SHA-256 over the canonical evidence subset. Every
numeric field in that subset is already the quantized four-decimal
string used by the transition; the hash is not computed over raw source
precision:

```text
{
  "memory_id": memory id string,
  "direction": direction,
  "signal_source": signal source,
  "subject_id": subject,
  "observed_at": UTC ISO string,
  "from_weight": decimal string,
  "to_weight": decimal string,
  "reason_code": reason code,
  "reverses_transition_id": hex or empty string,
  "target_weight": decimal string or empty string
}
```

This separates the signed transition result from mutable storage metadata
while keeping the signed bytes auditable. It is a result-integrity hash,
not a raw-input hash: distinct raw signals that normalize to the same
canonical transition fields intentionally produce the same
`evidence_hash`. If an implementation later needs raw-evidence identity,
that requirement must be introduced as a separate field and
`policy_version`; the current field does not claim to distinguish raw
inputs.

The evidence subset is the list above, verbatim. Section 11.2 mentions a
client-supplied `signal_id` as part of the signed evidence payload; the
§4.4 list does not carry it. **The §4.4 list wins**: the evidence hash
covers exactly the fields listed above, and the idempotency key is
enforced by the per-`(memory_id, subject_id, signal_id)` UNIQUE
constraint of the persistence job (J4-J7), not by the evidence hash. A
later revision that adds `signal_id` to the evidence subset must bump
the evidence form's version.

`evidence_hash` is part of the signed payload: it is one of the fields
of the canonical payload above, so it is covered by the signature and
by `payload_hash`. The evidence subset does not contain the evidence
hash itself, so the two are well defined: the evidence hash is computed
over the subset, and the result is bound into the payload.

The two hashes are the BARE SHA-256 digests of the canonical bytes:

```text
payload_hash  = SHA-256(canonical transition payload bytes)
evidence_hash = SHA-256(canonical evidence subset bytes)
```

No private context tag prefixes the hash input. The domain separation
is already inside the canonical bytes: the payload carries its `kind`
and `v` markers, so the same body relabelled as another kind or another
version is a different document with a different digest, and the audit
chain separates the transition from a content mutation through the
entry's `op='weight'`. A digest computed under this scheme therefore
cannot be read as a digest of another MNEMOS payload kind.

### 4.5 Numeric canonicalization and rounding

All numeric values use one decimal-string form before hashing, signing,
storage and comparison:

```text
decimal_string(value) = fixed-point string with exactly 4 decimal places
                        and no thousands separators
```

Examples:

```text
1      -> "1.0000"
0.2    -> "0.2000"
-0.08  -> "-0.0800"
```

Rounding is application-layer and SQL-free. The implementation must use
Python `decimal.Decimal` with `ROUND_HALF_UP` and a fixed `Decimal("0.0001")`
quantizer before any hash, signature, payload construction, bound check,
or database write. Engine-specific `ROUND()`, `CAST()`, or floating-point
behavior must not participate in candidate computation.

Rules:

1. parse configured bounds, default, and steps as `Decimal` values;
2. compute `current`, `candidate`, `to_weight`, and `delta` in Python
   using `Decimal`;
3. quantize every candidate and stored weight to exactly four decimal
   places with `ROUND_HALF_UP`;
4. serialize `from_weight`, `to_weight`, `delta` and `target_weight` in
   the canonical payload as these strings;
5. quantize the evidence subset using the same four-decimal strings
   before computing `evidence_hash`, so raw source precision cannot
   affect the signed transition;
6. never serialize `1.0`, `1.00`, `1`, `+1.0000`, a binary float, or an
   engine-native numeric type into signed bytes;
7. when reading a stored numeric value, convert it through `Decimal` to
   the same four-decimal string before hashing or verification;
8. persist the same quantized value to `DECIMAL(6,4)`,
   `NUMERIC(6,4)`, `NUMBER(6,4)`, or the SQLite equivalent only after
   the canonical payload and hash are produced;
9. `policy_version` is serialized in the signed payload as canonical
   integer text (for example `"2"`, never `"2.0000"` and never the JSON
   number `2`), because every canonical value in this payload is a
   string and JCS of `2` and `"2"` is different bytes; the verifier
   parses that string as an integer before comparison;
10. evidence source precision is normalized before transition creation;
    `evidence_hash` covers only the quantized transition values, not an
    independent raw signal payload.

The canonical form is checked TEXTUALLY, not numerically. A weight is
canonical when its text carries exactly four decimal places, no leading
plus sign, no exponent form, no thousands separator, no sign on zero,
ASCII digits only, no leading zeros on the integer part, and at most
three integer digits -- the documented cap, consistent with the
configured weight bounds: the policy maximum is ``1.25`` and the widest
storage form the design names is ``-99.9999``, so three integer digits
bound every weight the canonical form can carry. ``-0.080`` and ``0.92``
are numbers the canonical scale could hold, but they are not the
spelling the canonical form produces, so a signed record that carries
one of them is not the same document as the record that carries
``-0.0800`` and ``-0.9200``. A negative zero is not a distinct weight:
``-0.0000`` is refused, and exactly one canonical string exists per
weight -- ``"00.9200"``, ``"-00.0800"`` and ``"01.0000"`` are the same
weights as ``"0.9200"``, ``"-0.0800"`` and ``"1.0000"``, but they are
not the canonical text, the builder never writes them, and the verifier
refuses them.

This makes the signature and `payload_hash` stable across SQLite REAL,
PostgreSQL NUMERIC, MySQL/MariaDB DECIMAL, Oracle NUMBER and Db2
DECIMAL representations. The database is storage only; it is not the
rounding authority.

### 4.6 Direction, delta and target constraints

`direction` is a strict state-machine label derived from the transition,
not an independent human preference. A writer must set it by these
rules:

| Direction | Required delta | Required signed target | Required to_weight | Meaning |
|---|---:|---|---|---|
| `increase` | `delta > 0` | empty | result of ordinary bounded step | Ordinary positive evidence. |
| `decrease` | `delta < 0` | empty | result of ordinary bounded step | Ordinary negative evidence. |
| `reset` | any allowed delta | `configured_default` from policy snapshot | quantized default | Operator or policy reset to the default value recorded in the transition; bounded by the interval but not by the ordinary evidence step. |
| `correction` | any allowed delta | explicit target | signed target | Root/operator reconciliation to a target within bounds; bounded by the interval but not by the ordinary evidence step. |

`reset` is not an empty-target transition. It records the default value
in `target_weight` at write time, so verification does not need to fetch
current configuration after the fact. If the configured default changes
later, old `reset` rows remain verifiable against the default they
signed.

Verifier rules:

1. `delta == to_weight - from_weight`;
2. `increase` requires `delta > 0`, empty `target_weight`, and
   `abs(delta) <= configured_step`;
3. `decrease` requires `delta < 0`, empty `target_weight`, and
   `abs(delta) <= configured_step`;
4. `reset` requires non-empty `target_weight`,
   `target_weight == configured_default` (the quantized default value
   recorded in the row at write time, per the paragraph above),
   `target_weight == to_weight`, and `to_weight` inside
   `[configured_min, configured_max]`; the ordinary evidence step cap
   does not apply to a reset whose target equals the signed default;
5. `correction` requires non-empty `target_weight`,
   `target_weight == to_weight`, and `to_weight` inside
   `[configured_min, configured_max]`; the ordinary evidence step cap
   does not apply to a correction;
6. a row that violates these rules fails verification even if the
   signature is valid.

The step-cap waiver in rules 4 and 5 is conditional and applies only to
the target transitions defined above: for a `reset` row, only when its
signed target equals the recorded configured default; for a `correction`
row, only when it carries the root-only reason code and the
authenticated root authorization of §9.2. A row labelled `reset` whose
target is any other in-bounds value fails rule 4 and therefore fails
verification; the waiver can never be used to move a weight by more than
one configured step through the ordinary evidence path (invariant 3).

## 5. SQL-free versus dialect-specific parts

### 5.1 SQL-free behavior

These pieces are shared by every engine and should not contain engine
SQL:

- configuration validation;
- canonical transition payload construction;
- evidence hash construction;
- bound and step validation;
- direction and reason-code validation;
- compensation selection rules;
- ranking multiplication;
- response annotations;
- KRONOS reporting shape;
- signature and hash verification;
- error classification.

The route and domain layer call the repository ABC and receive backend-
neutral rows.

### 5.2 Dialect-specific persistence

Each engine owns its own DDL and statement spelling. The repository
contract is shared; the implementation uses only patterns already
present in sibling code.

#### SQLite

- Add `retrieval_weight REAL` to `memories` through a new SQLite
  migration using `ALTER TABLE ... ADD COLUMN`.
- Create `memory_retrieval_weight_transitions` with `BLOB` byte columns
  and `TEXT` timestamps, matching the existing SQLite audit chain shape.
- Use `?` binds and `ON CONFLICT` where sibling SQLite code already
  uses it.
- Use `CURRENT_TIMESTAMP` or the backend's normalized UTC instant helper
  according to existing SQLite conventions.
- Keep the current-head read ordered by `signed_at DESC, transition_id
  DESC` and limit one row.

#### PostgreSQL

- Add `retrieval_weight NUMERIC(6,4)` to `memories`.
- Create the ledger with `BYTEA`, `TIMESTAMPTZ`, `NUMERIC(6,4)`,
  `BIGINT`, check constraints, and partial indexes where useful.
- Use `ON CONFLICT` only for the current-head materialization if the
  implementation uses one; the ledger itself is append-only.
- Follow the existing audit-chain transaction behavior for `RETURNING`
  or post-insert reads.
- Existing PostgreSQL audit entries use the 16-byte memory-key mapping;
  the new ledger stores both the textual memory id and the audit key.

#### MySQL

- Add `retrieval_weight DECIMAL(6,4) NULL` to `memories`.
- Create the ledger with `VARBINARY`, `DATETIME(6)`, `DECIMAL(6,4)`,
  `BIGINT`, explicit `utf8mb4_unicode_ci` for text columns, and inline
  indexes.
- MySQL has no `RETURNING`; after an insert, read the current head by
  primary key in the same transaction.
- Use `%s` placeholders through the MySQL repository pattern.
- No partial index syntax.

#### MariaDB

- Mirror the MySQL schema and repository behavior, because the codebase
  already treats MariaDB as wire-compatible with the MySQL family.
- Keep the existing MariaDB timestamp convention (`DATETIME(6)` UTC) and
  explicit collations.
- Add a separate numbered MariaDB migration even when the DDL is
  identical, following `migrations_mariadb/0075_memory_audit_chain.sql`
  and later parity migrations.

#### Oracle

- Add `retrieval_weight NUMBER(6,4)` to `memories` through the existing
  PL/SQL column guard pattern.
- Create the ledger with `RAW`, `TIMESTAMP WITH TIME ZONE` or the
  existing Oracle timestamp convention, `NUMBER(6,4)` and `NUMBER(19)`.
- Use named binds, `FETCH FIRST`, and the existing Oracle audit-chain
  repository patterns.
- Oracle has no partial index syntax. If the unsigned-window index is
  needed, follow the existing Oracle function-based index pattern from
  `0029_memory_audit_chain.sql`.

#### Db2

- Add `retrieval_weight DECIMAL(6,4)` to `memories` through the Db2
  migration convention.
- Create the ledger with `VARBINARY`, `TIMESTAMP`, `DECIMAL(6,4)`,
  `BIGINT`, Db2-native `?` positional binds, and `FETCH FIRST` where
  sibling Db2 code uses it.
- Db2 has no `RETURNING`; read back by primary key in the same
  transaction.
- Use `FOR UPDATE SKIP LOCKED DATA` only where sibling Db2 code does.
- Keep both `Db2Backend` compatibility and `Db2BackendNative` working:
  native methods override Oracle inheritance where needed, following the
  current Db2 backend structure.

### 5.3 Migration numbering and idempotency

The implementation should add one migration per engine family. The
number depends on the next available number when the implementation
starts; this design does not choose a final number before branch state is
known. Required contents:

1. add the nullable `retrieval_weight` column;
2. create the transition ledger;
3. create indexes for current-head lookup and time-window scans;
4. expand the audit-chain op constraint to include `weight` where the
   engine uses a table constraint;
5. remain safe to re-run.

No existing content is rewritten. Existing rows keep
`retrieval_weight = NULL`.

## 6. Bounds and step rules

A proposed transition computes:

```text
current = memories.retrieval_weight
          if not null
          else configured default

candidate = current + signed_step_magnitude
candidate = clamp(candidate, configured_min, configured_max)
candidate = quantize(candidate, Decimal("0.0001"), ROUND_HALF_UP)
```

Rules:

1. `from_weight` is the verified current weight when the current column
   is non-NULL.
2. When the current column is `NULL`, the first accepted transition for
   that memory uses the configured default only as its transient
   `from_weight`; the transition then writes a non-NULL `to_weight` to
   `memories.retrieval_weight`. Later transitions use the stored
   non-NULL value. The configured default is not injected again after
   the first materialized transition.
3. `to_weight` is bounded by the configured interval for every
   transition.
4. Ordinary `increase` and `decrease` transitions are additionally
   bounded by the configured per-transition step.
5. `reset` and `correction` are target transitions. They must land
   inside `[configured_min, configured_max]`, but they are not limited
   to one ordinary evidence step.
6. A transition that would produce no numeric change is still allowed
   only as an explicit `correction` with a target weight; ordinary
   positive and negative signals with zero change are rejected as no-ops.
7. A transition is rate-limited by the per-memory daily cap and signal
   cooldown. Rejected transitions do not write a ledger row.
8. A `reset` transition signs the configured default as `target_weight`
   and sets `to_weight` to that same quantized value.
9. A `correction` transition moves to an explicitly signed target.
   It is root/operator-only and has a stronger reason code.
10. The numeric comparison uses decimal strings before persistence so
    engine rounding cannot change the accepted interval.

The initial step rule is intentionally simple. It makes bounded,
auditable changes possible without turning retrieval into an opaque
learning loop. More advanced evidence aggregation can be added later
under a new `policy_version`; old signed rows remain verifiable.

## 7. Signed transition record and verification

### 7.1 Writer

A transition writer:

1. validates feature flag and request scope;
2. locks the memory row through the ABC under visibility rules, using the
   engine's existing row-lock pattern (`FOR UPDATE` where available;
   SQLite's serialized writer makes the same transaction exclusive);
3. reads the locked current `memories.retrieval_weight`;
4. computes the current and candidate weights in Python from that locked
   value;
5. builds the canonical evidence hash and transition payload;
6. generates one UUIDv7 `transition_id` before any write;
7. derives the writer key using the existing audit key derivation;
8. signs the canonical entry bytes;
9. inserts the audit-chain row with `entry_id = transition_id` and
   `op='weight'`;
10. inserts the ledger row with `transition_id = entry_id`, the same
    payload hash and signature;
11. updates `memories.retrieval_weight` to `to_weight` on the same locked
    memory row;
12. commits or rolls back in the caller transaction.

Concurrency rule: the memory-row lock, current-weight read, ledger
inserts and materialized update are one transaction and one critical
section. The ABC read used by step 3 must be a locking read wherever the
engine supports row locks: PostgreSQL, MySQL, MariaDB, Oracle and Db2
use the sibling-code equivalent of `SELECT ... FOR UPDATE`; SQLite relies
on its serialized writer inside the same transaction. A non-locking read
is not allowed for transition writes. The repository contract exposes
this as the dedicated `lock_memory_for_weight_update` method of §14 (no
separate lock parameter exists on `get_current_weight`); callers cannot
accidentally use the ordinary read because the transition writer path
calls only the dedicated method.

The implementation may also include the locked `from_weight` in the
memory update predicate as a defensive check; if the row changed
underneath, the transaction fails and the caller retries or rejects the
transition.

When the flag is `required`, any failure in signing, audit insert,
ledger insert or current-weight update rolls back the entire transition
and propagates to the caller. When the flag is `on`, the feature is
best-effort at the API boundary: a failure may be logged and the caller
may continue. It does not permit a partial database write. Steps 9-11
remain one atomic transaction, so audit insertion, ledger insertion and
the materialized update commit together or all roll back together. There
is no partial-success state in which signed rows exist without the
materialized weight update.

Source-of-truth rule: the committed signed chain is authoritative for
weight history; the committed memory column is the materialized current
head for ranking. Because steps 9-11 are atomic, no committed state can
have one side without the other. A read sees either the prior head or the
new head, never a mixed state.

### 7.2 Verification checks

A verifier for one transition checks:

1. `transition_id` is 16 bytes and equals the linked audit `entry_id`.
2. `audit_memory_key` equals `sha256(memory_id)[:16]`.
3. `owner_id` and `namespace` match the memory row visible to the
   caller or root.
4. canonical transition bytes recompute from stored fields.
5. `payload_hash` recomputes from the canonical transition payload.
6. `evidence_hash` recomputes from the evidence subset.
7. the Ed25519 signature verifies against `writer_pubkey` and canonical
   entry bytes.
8. `from_weight`, `to_weight` and `delta` are finite decimal values with
   exactly four decimal places in canonical form.
9. `to_weight` is inside the configured bounds.
10. for `increase` or `decrease`, `abs(delta)` is inside the configured
    step; the step cap does not apply only to a `reset` whose signed
    target equals the recorded configured default (verifier rule 4 of
    §4.6) or to a `correction` (§4.6 rule 5, §9.2); any other
    `direction` value fails;
11. `policy_version` is known by the current verifier.
12. `direction`, `delta` and `target_weight` satisfy §4.6.
13. when `reverses_transition_id` is present, the referenced
    transition `T` exists, belongs to the same memory scope, and has a
    valid signature. The verifier replays the entire committed
    transition sequence for that memory from the first transition through
    the candidate, not only the immediate predecessor. It validates every
    adjacent `from_weight`/`to_weight` link, every audit `prev_entry_id`
    and `prev_entry_hash`, and every signature. It then isolates the
    candidate's own compensation run under the definitions of §7.2 — the
    maximal contiguous sequence naming `T` that the candidate belongs to
    — and rejects the candidate when that run is non-contiguous,
    non-monotonic, or interrupted before the candidate, and when the
    candidate names an already `Reached` `T`. A candidate that begins a
    fresh run after an interruption is evaluated on its own terms
    (§9.1 rule 3) and is not rejected merely because an earlier run for
    the same `T` was interrupted;
14. the linked audit-chain row has the same `entry_id`, memory key,
    payload hash, writer, signature and `signed_at`.
15. the prior audit row, when present, has a valid signature and matches
    `prev_entry_id`. The candidate's own `prev_entry_hash` equals
    `entry_hash(prior, prior.signature)` — SHA-256 over
    `canonical_entry_bytes(prior) || prior.signature`, the existing chain
    digest this design stores in that column (§4.3). The candidate's
    `prev_entry_hash` is the only value bound to the prior row; the prior
    row's own `prev_entry_hash` refers to the row before it and is
    validated by the same rule when that row is checked. The first row of
    a memory chain has NULL in both columns. This binds the candidate to
    the prior row's full signed identity. A missing or mismatched hash
    fails verification;
16. the committed `memories.retrieval_weight` equals the latest verified
    transition's `to_weight`, or is `NULL` when no verified transition
    exists and ranking uses the configured default. A mismatch is
    reported as a materialization failure, not as a signature failure.

A verifier also checks the Merkle inclusion metadata when the row has
been sealed:

- `global_root` is present in `memory_audit_roots`;
- `global_seq` lies inside the sealed window;
- the leaf inclusion proof recomputes to the published root.

Formal reversal terms used by check 13:

- **Compensated transition**: the transition named by
  `reverses_transition_id`.
- **Compensation**: a new `increase` or `decrease` transition whose
  `reverses_transition_id` names an existing transition and whose
  `to_weight` moves the current weight toward that transition's
  `from_weight`.
- **Compensation run**: a maximal contiguous sequence of committed
  transitions for the same memory that names the same
  `reverses_transition_id` (the compensated transition `T`) and is not
  broken by a committed transition between its members with an empty
  `reverses_transition_id`, a different `reverses_transition_id`, or
  direction `reset` or `correction`. Runs are per compensated
  transition: one memory can have several runs for different `T` values,
  and at most one run per `T` value at a time. A run is *interrupted*
  when a later committed transition for the same memory names the same
  `reverses_transition_id` but is not contiguous with the run's last
  row — the interruption is a property of the run, never of the new
  row. An interrupted run is invalid: a verifier must not treat its rows
  as a verified compensation, must not use it for any
  duplicate-compensation decision, and rejects a candidate that claims
  membership in it. The interruption itself starts a new run: the
  first committed transition naming `T` after the interruption begins a
  fresh run under the same rules, so compensation can resume after an
  interruption and a reversal that is interrupted part-way can always be
  completed (invariant 4). A restart row is a fresh row evaluated on its
  own — it must start from the current verified head and move toward
  `T.from_weight` without crossing it — and it never inherits validity,
  monotonicity or reached state from the interrupted run.
- **Monotonic compensation run**: within a compensation run, each
  transition starts from the prior transition's `to_weight`, remains
  bounded, and moves toward `T.from_weight` without crossing it. Every
  intermediate `to_weight` is distinct from `T.from_weight` until the
  final transition in the run. A run interrupted before any row reached
  `T.from_weight` stays interrupted: a restart row that lands on
  `T.from_weight` completes the new run and reaches `T`; a restart row
  that does not reach `T.from_weight` leaves the new run open, and the
  next committed row naming `T` either extends it monotonically toward
  `T.from_weight` or interrupts it the same way an unrelated transition
  would.
- **Reached**: `T` is reached at the last transition `P` in a verified,
  contiguous, monotonic compensation run when
  `P.reverses_transition_id == T.transition_id` (both compared as the
  32-character lowercase hex encoding used by the canonical payload's
  `reverses_transition_id` string; the underlying value is the same
  16-byte id), `P.direction` is `increase` or `decrease`, and
  `P.to_weight == T.from_weight`. Intermediate rows are not `Reached`;
  only the final row in the run satisfies the condition. A restart row
  that lands on `T.from_weight` in a fresh (post-interruption) run
  reaches `T` through that run, and the reached state then blocks
  further compensation naming `T` under the duplicate rule below,
  regardless of any interrupted run.
- **Duplicate compensation**: after a verified `Reached` row for `T`,
  another committed transition naming `T` fails verification. Root-only
  `correction` does not count as compensation, does not extend or reset
  a compensation run, and cannot make an already reached transition
  eligible for another compensation. A correction changes the current
  head only through its own signed explicit target and is checked
  independently under the correction rules.

Verifier complexity rule: single-transition verification is linear in
the number of committed transitions for that memory. This is acceptable
because the scan is bounded by the per-memory audit history and avoids
recursive look-ahead. A batch verifier may reuse one ordered scan per
memory.

#### 7.2.1 Fail-closed rules

The verifier FAILS CLOSED. These rules bind every implementation of the
checks above:

1. **The evidence inputs are required.** The signature, the writer
   public key, the canonical bytes, the payload hash and the evidence
   hash are required arguments for a valid result. Omitting any of them
   is a refusal, never a partial pass.
2. **A skipped check is never a pass.** The verification shape carries a
   machine-readable list of the checks that did NOT run. A caller reads
   that list to learn exactly what the verdict does not cover, and a
   valid result with a non-empty skipped list is only possible when the
   only skipped checks are the policy ones and the caller explicitly
   allowed a missing policy.
3. **The policy is required too.** Without the configured bounds and
   step, checks 9 and 10 and the policy-dependent §4.6 rules cannot
   run. They are reported as skipped, and the record is not valid unless
   the caller explicitly allows a missing policy.
4. **The verifying key is bound to the record.** The public key the
   signature is checked with must be the key the record carries. A
   record whose own `writer_pubkey` is empty, of the wrong width, of a
   non-canonical encoding or of small order is refused before the
   signature is checked at all.
5. **The writer key is screened before use.** A small-order (torsion)
   public key makes an Ed25519 verification meaningless, because a
   trivial signature verifies against such a key for any message. The
   screen rejects the eight small-order encodings and any
   non-canonical encoding before the key is used.
6. **The linkage compares the entry's own fields.** Check 14 compares
   the audit row's own `entry_id`, `memory_id`, `payload_hash`,
   `writer_id`, `writer_pubkey` and `signed_at` against the transition.
   A caller's expectation of the payload hash is an additional
   cross-check, never a substitute for the entry's own value.
7. **A missing or malformed input is a typed refusal.** A missing audit
   entry, a value that is not an audit entry, a byte field of the wrong
   width and a hex field of the wrong width are all typed results with
   their own reason codes, never exceptions.
8. **A check that cannot run reports its own code, not another's.**
   A record whose canonical form cannot be rebuilt -- a weight spelled
   other than in the one canonical text of §4.5, a field the canonical
   form cannot carry -- has no canonical bytes, so the byte comparison,
   the payload-hash recomputation and the signature have nothing to run
   over. The refusal names `canonical_bytes_unbuildable` plus the
   field-level codes that say what is wrong with the record; it never
   names `canonical_bytes_mismatch`, `payload_hash_mismatch`,
   `evidence_hash_mismatch` or `signature_unchecked` beside it, because
   those name checks that did not run over any bytes. A weight spelling
   that is not canonical is refused as `weight_not_canonical` with the
   unbuildable code: the spelling is the reason the bytes cannot be
   rebuilt, and the two are one refusal, not two. The codes of a check
   that did not run are reported in the skipped list, never as reason
   codes. The full vocabulary is one table in the
   `mnemos/domain/retrieval_weight/payload.py` module docstring.

### 7.3 Public verification shape

The implementation can extend the existing audit proof surface or add a
root-only weight verification route. The response should name:

- transition id;
- memory id;
- from and to weights;
- delta;
- policy version;
- reason code;
- signal source;
- subject id;
- observed and effective times;
- audit entry id;
- signature and payload hashes;
- current verified weight;
- verification status and failure reason, when invalid;
- the checks that did not run, when any, so a caller can never mistake
  a partial check for a pass.

The response does not expose key material beyond the public key already
available through the audit surface.

## 8. Ranking integration

### 8.1 `mnemos/api/routes/memories.py`

Add the weight after row conversion and before category decay, or pass
it into one shared post-recall scoring function. The exact location must
preserve the current semantic floor and reranker behavior.

For each memory:

```text
base = existing score or quality_rating base used by apply_decay
decay_multiplier = existing category multiplier
weight_multiplier = verified retrieval weight when present and flag is on
final = base * decay_multiplier * weight_multiplier
```

Rules:

1. `retrieval_weight IS NULL` uses the configured default `1.00`.
2. A low weight lowers the final score; it does not remove the row.
3. The semantic floor and OOD gate continue to operate before weight, so
   weight cannot revive a result the relevance floor rejected.
4. Deep-profile reranking continues to operate on raw content before
   weight and decay, matching today's order.
5. If weight data cannot be read while the flag is on, search logs the
   condition and uses the default `1.00`; it does not fail recall.
   Ranking never verifies signatures per recall. It reads the
   `retrieval_weight` column that the signed transition wrote in the same
   transaction. Verification runs at write time, on demand through the
   verify verb (V8-O06) and in a bounded background sweep; a memory whose
   ledger head fails verification is ranked at the neutral default `1.00`
   until an operator resolves it, and the mismatch is counted in health
   output.
6. If the flag is off, no weight column is read for ranking and the
   response remains unchanged.

`MemoryItem` gets additive optional fields:

- `retrieval_weight: Optional[str]`
- `retrieval_weight_source: Optional[str]` (`configured_default`,
  `verified_ledger`, `disabled`)
- `retrieval_score: Optional[float]`

`retrieval_weight` is a decimal string by definition: the canonical
four-decimal string such as `"1.0000"`, never a JSON number. Clients
must treat it as a string and must not parse it as a JavaScript number
or compare it against the float threshold semantics used elsewhere; any
numeric comparison happens only after an explicit `Decimal`/string
parse. The search response shape follows the same rule: the weight is
emitted as this string in every response that carries it, and
`retrieval_score` is the only numeric field in the group. Ranking
internally converts that string to `Decimal` for the multiplication; any
float score already produced by the existing search pipeline remains
float, but the signed weight value itself is never round-tripped through
IEEE 754.

These fields are new in this change, so for clients that never read
them the response is unchanged apart from the added keys, and the rest
of the response contract is untouched. But `retrieval_weight` is not an
untyped extra: it is a typed decimal string from day one, and a client
implementation that assumes a JSON number for a field of this name will
be wrong. The type is part of the contract, documented here so the first
client does not have to guess.

### 8.2 KRONOS

KRONOS should report weight transitions without becoming the source of
truth for the memory row.

Add a bounded read or extend the recall-series repository with a second
source:

- count of transitions by direction and reason code in a UTC window;
- count of verified and rejected signals;
- current weight distribution for a namespace;
- latest transition head for a memory;
- count of transitions whose audit verification failed.

KRONOS reads only through the new repository ABC. The existing recall
series remains unchanged. This keeps anomaly and drift analysis free of
raw dialect SQL and allows the same bounded read on all six engines.

## 9. Reversal rules

A transition can be reversed in two ways.

### 9.1 Compensation transition

The preferred form is a new `decrease` or `increase` transition whose
`reverses_transition_id` names the prior transition. It starts from the
current verified weight and moves toward the prior transition's
`from_weight`.

Rules:

1. compensation is bounded by the same interval; ordinary compensation
   steps are also bounded by the configured step;
2. if one step cannot reach the prior weight, each accepted step creates
   a ledger row that names the same original transition until the
   current verified weight matches the original `from_weight`;
3. all rows in one compensation run are contiguous in the committed
   memory chain; any unrelated transition or correction interrupts the
   run and invalidates later duplicate-compensation decisions based on
   that run. An interrupted run stays invalid, but the interruption does
   not permanently block compensation: after the interruption, a new
   committed transition naming the same original `T` starts a fresh run
   under these same rules, so a reversal interrupted part-way can always
   be completed later (invariant 4). A fresh run is judged only on its
   own rows — contiguity, monotonicity toward `T.from_weight`, and the
   reached/duplicate rules below — and never inherits state from the
   interrupted run. The verifier distinguishes the two cases by run
   membership, not by row shape: rows of an interrupted run are not part
   of any verified run, and the first row naming `T` after the
   interruption begins the replacement run;
4. each compensation row starts from the immediately prior verified
   weight and moves monotonically toward `T.from_weight` without
   crossing it;
5. the original transition remains in the ledger;
6. each compensation row carries its own writer, signature and audit
   linkage;
7. multiple compensations for the same original transition are allowed
   only while the verified current head is short of the original
   `from_weight`, whether they continue one unbroken run or belong to a
   fresh run started after an interruption (§7.2, "Compensation run");
   once any verified row for `T` has reached `from_weight`, no further
   compensation naming `T` is allowed, interrupted run or not;
8. a compensation whose `to_weight` equals the original `from_weight` is
   the final row of its run and blocks later duplicate compensations for
   that original id, in every run that names `T`;
9. a compensation that names an already reached original id fails
   verification. A root-only correction neither satisfies nor resets the
   reached state; it is evaluated separately and cannot bypass the
   duplicate-compensation rule.

A compensation is not a rewrite or delete. It is a new signed transition
that changes the current head toward the prior head.

### 9.2 Correction transition

Root-only `correction` can set an explicit target when the ledger needs
reconciliation after policy changes or verified evidence correction. A
correction names `target_weight`, must be inside configured bounds, and
must be signed. It is not silent: the reason code and operator subject
are part of the signed payload.

Correction is distinct from compensation. Compensation points back to
one original transition through `reverses_transition_id` and must belong
to a contiguous, monotonic compensation run. Correction states the
explicit target through `target_weight`, uses a root-only writer
credential checked against the configured root policy, and carries a
root-only reason code. A correction may name an original transition for
operator context, but the verifier treats `target_weight == to_weight`
and the authenticated root authorization as the operative rule. It does
not use that optional reference to extend, reset or satisfy a
compensation run.

### 9.3 Invalid or failed transitions

A rejected transition does not change current weight. If a crash occurs
after audit insertion but before ledger insertion or current-weight
update, the transaction rolls back because all three writes share one
transaction. No partial signed weight state becomes visible to ranking.

## 10. Interaction with category decay and quality rating

### 10.1 Category decay

Category decay remains time-based and category-scoped. Retrieval weight
is memory-scoped and evidence-based. They compose multiplicatively:

```text
final_score = base_score * category_decay(age) * retrieval_weight
```

Category decay can lower an old memory regardless of evidence. Retrieval
weight can lower a specific memory regardless of age. Neither replaces
the other.

Admin decay routes stay under `mnemos/api/routes/admin_decay.py` and
continue to manage half-life, kind and floor. Weight routes use the new
repository and are separate from category-decay administration.

### 10.2 `quality_rating`

`quality_rating` remains a content-quality field already present on the
memory row. It is not overwritten by retrieval weight.

Allowed relationship:

- quality feedback can propose a weight transition through a bounded
  signal source;
- the proposal still goes through bounds, rate limits, signing and the
  ledger;
- ranking uses quality rating only through the existing base-score
  behavior;
- weight never edits quality rating.

This keeps the existing quality field stable while giving retrieval a
separate, reversible signal path.

## 11. Risk cases and mitigations

The design describes risk classes and controls only.

### 11.1 A subject repeatedly raising its own memories

Risk: one subject repeatedly sends positive signals for memories it
wrote.

Controls:

- subject identity is signed and recorded;
- **no self-promotion:** a positive transition whose subject is the
  memory's own writing principal (or an agent acting for it) is rejected
  with a reason code; only a different subject, a configured trusted
  source, or a root `correction` may raise a weight. Negative signals
  from the owner are allowed (an owner may demote its own memory);
- signal cooldown and per-memory daily cap;
- source allow-list;
- weight capped at configured maximum;
- root/operator correction is separate from ordinary signals;
- KRONOS reports per-subject transition rates;
- future policy can lower trust per source, without changing v1 signed
  rows.

### 11.2 Replayed signals

Risk: a valid prior signal is submitted again.

Controls:

- every transition has a unique `transition_id`;
- observed time, subject, source and evidence hash are signed;
- signal cooldown rejects immediate repeats;
- **idempotency key is mandatory in v1:** every signal carries a
  client-supplied `signal_id` (bounded string) that is part of the signed
  evidence payload and carries a UNIQUE constraint per
  `(memory_id, subject, signal_id)` on every engine; a repeat returns the
  original transition and writes nothing;
- the current verified weight changes only through ledger rows; a
  replayed request that does not create a new valid transition has no
  ranking effect.

**Clarification (J2):** "part of the signed evidence payload" is read
here as "part of the signed TRANSITION payload", not as "a field of the
§4.4 evidence subset". The §4.4 evidence list does not carry a
`signal_id` field, and the §4.4 list wins for the evidence HASH (see
§4.4). The idempotency guarantee itself rests on the UNIQUE constraint
per `(memory_id, subject_id, signal_id)`, which the persistence job
installs on every engine. Adding `signal_id` to the §4.4 evidence
subset would change the evidence hash of every signed row, so it is a
separate, versioned revision of the canonical form rather than a
clarification of it.

### 11.3 Cross-scope signal injection

Risk: a signal targets a memory outside the caller's owner or namespace.

Controls:

- transition reads the memory under the same visibility rules as search;
- signed payload carries owner and namespace;
- verification rejects a scope mismatch;
- root cross-namespace corrections remain visible in the ledger.

### 11.4 Unbounded accumulation

Risk: frequent signals grow the table or keep moving weights.

Controls:

- bounded numeric interval;
- daily transition cap;
- signal cooldown;
- retention worker can prune old superseded transition evidence after a
  configured horizon while preserving the audit chain and current head;
- current weight remains a small column on `memories`.

### 11.5 Malformed or partially written records

Risk: a transition exists without a matching audit row or current head.

Controls:

- one transaction writes audit row, ledger row and current weight;
- verifier compares audit linkage and current head;
- ranking uses only verified rows;
- health output reports mismatch counts.

## 12. Failure modes

| Failure | Behavior |
|---|---|
| Flag off | No read, write, ranking or KRONOS behavior changes. |
| Invalid config | Log warning and use documented defaults. |
| Missing column on old schema | Feature remains disabled; route returns a reason-bearing 503 for explicit transition write only if flag is on but schema is incomplete. |
| Audit signing failure | `required` rolls back; `on` rejects the transition and does not update current weight. |
| Current-weight update fails | Roll back audit and ledger rows in the same transaction. |
| Verification mismatch | Ranking ignores the bad row and reports it to health/KRONOS; forensic row remains. |
| Read failure | Search falls back to configured default weight and logs the condition. |
| Clock skew | Server-recorded `effective_at` and `signed_at` are authoritative; observed time is evidence only. |
| Concurrent transitions | Lock the memory row, then read and update current weight in one transaction; conditional predicate rejects a stale `from_weight`. |
| Materialization mismatch | Report separately from signature failure; ranking uses the committed materialized head and health/KRONOS expose the divergence. |
| Repaired old row | Correction transition, signed and audited, reconciles the head. |

## 13. Configuration and rollout

### 13.1 Flags

Primary flag:

```text
MNEMOS_RETRIEVAL_WEIGHT_ENABLED=off|on|required
```

- `off`: default. No behavior change.
- `on`: the caller may treat a transition-write failure as non-fatal,
  but every attempted transition remains atomic; audit, ledger and
  materialized weight commit together or not at all. Ranking uses
  verified weights when available.
- `required`: transition write failure rolls back the transition.
  Ordinary search still falls back to default if reads fail, because
  search availability is higher priority than evidence completeness.

Supporting settings are listed in section 4.1.

### 13.2 Rollout sequence

1. Ship additive migrations and repository methods on all six engines.
2. Ship writer and verifier behind `off`.
3. Run contract and fake tests on every configured engine.
4. Enable `on` for one namespace or deployment.
5. Monitor transition counts, verification failures and ranking drift.
6. Enable `required` only after live verification passes on the target
   engine.
7. Keep `off` as the safe rollback path. Existing content and audit
   chains are unaffected by disabling the flag.

### 13.3 Compatibility

- Existing memory rows keep `retrieval_weight = NULL`.
- Existing audit entries remain valid.
- Existing search behavior is unchanged when the flag is off.
- Existing recall counters are unchanged.
- Existing category decay and quality rating semantics are unchanged.
- Export and portability code can omit the new fields until a later
  design adds provenance for weight history.

## 14. Repository contract and facades

Add a repository contract in `mnemos/persistence/base.py`, for example:

```python
class RetrievalWeightRepository(ABC):
    @abstractmethod
    async def lock_memory_for_weight_update(
        self, tx: Transaction, *, memory_id: str
    ) -> MemoryWeightRow: ...

    @abstractmethod
    async def get_current_weight(self, tx: Transaction, *, memory_id: str) -> Row | None: ...

    @abstractmethod
    async def append_transition(
        self,
        tx: Transaction,
        *,
        record: RetrievalWeightTransitionRecord,
        signature: bytes,
    ) -> RetrievalWeightTransitionRow: ...

    @abstractmethod
    async def latest_transition(
        self,
        tx: Transaction,
        *,
        audit_memory_key: bytes,
    ) -> Row | None: ...

    @abstractmethod
    async def list_transitions(
        self,
        tx: Transaction,
        *,
        audit_memory_key: bytes,
        since: Any | None,
        until: Any | None,
        limit: int,
    ) -> list[Row]: ...

    @abstractmethod
    async def transition_window(
        self,
        tx: Transaction,
        *,
        namespace: str,
        since: Any,
        until: Any,
        limit: int,
    ) -> list[Row]: ...

    @abstractmethod
    async def verify_head(self, tx: Transaction, *, memory_id: str) -> RetrievalWeightVerification: ...
```

`lock_memory_for_weight_update` is the dedicated locking read of §7.1
and the only read the transition writer may use for step 3. Contract:

- it locks the `memories` row for the duration of the caller's
  transaction (`FOR UPDATE` on PostgreSQL, MySQL, MariaDB, Oracle and
  Db2 per the sibling-code pattern; SQLite's serialized writer makes the
  same transaction exclusive) and returns `MemoryWeightRow`, the locked
  memory row projected to the fields the writer needs — at least
  `retrieval_weight` (nullable), plus the scope fields (`owner_id`,
  `namespace`) the writer re-checks. It is never `None`;
- when the memory does not exist, or exists but is not visible to the
  caller under the §7.1 visibility rules, it raises the typed
  not-found/visibility error (the same error class the memory read path
  already uses) instead of returning `None`. A transition write for a
  missing or invisible memory therefore fails loudly and rolls back;
- the returned row is the memory row the writer reads
  `retrieval_weight` from; `get_current_weight` has no `lock` parameter
  and is an ordinary non-locking read used only by readers (ranking,
  verification, KRONOS). The two methods never overlap: the writer path
  cannot reach the non-locking read by accident.

Facade exposure:

```python
@property
def retrieval_weights(self) -> RetrievalWeightRepository: ...
```

The facade pattern mirrors the existing audit and KRONOS repositories:

- `SqliteBackend` owns `SqliteRetrievalWeightRepository`;
- `PostgresBackend` owns `PostgresRetrievalWeightRepository`;
- `MysqlBackend` owns `MysqlRetrievalWeightRepository`;
- `MariadbBackend` inherits or owns the MariaDB implementation according
  to the existing inheritance shape;
- `OracleBackend` owns `OracleRetrievalWeightRepository`;
- `Db2Backend` owns `Db2RetrievalWeightRepository` for both compatibility
  and native paths, following the current Db2 repository structure.

Routes and domain code call the facade. No raw pool access is allowed.

## 15. Test plan

### 15.1 Pure unit tests

Run everywhere:

1. configuration parsing, validation and defaults;
2. canonical transition payload construction;
3. decimal canonicalization for `1`, `1.0`, `1.00` and negative weights;
4. evidence hash and payload hash over quantized values only;
5. bound, ordinary-step, reset-target, correction-target and
   policy-version validation;
6. current-weight default behavior;
7. direction, delta and target consistency;
8. compensation target selection, contiguous monotonic runs,
   interruption by unrelated transitions or corrections, restart of a
   fresh run after an interruption, and duplicate compensation
   rejection;
9. `prev_entry_hash` coverage: each candidate row's column recomputes as
   `entry_hash(prior, prior.signature)` over the existing canonical entry
   bytes, and a tampered prior signature breaks the following row;
10. `required` failure propagation and atomic `on` mode behavior;
11. ranking multiplication with missing, default and verified weights;
12. category-decay and weight composition;
13. failure classification and reason-bearing errors;
14. flag off produces no retrieval-weight reads.

### 15.2 Fake-based dialect tests

Run everywhere:

1. SQLite, PostgreSQL, MySQL, MariaDB, Oracle and Db2 SQL shape checks;
2. no `RETURNING` on MySQL, MariaDB, Oracle and Db2 paths where the
   sibling engine does not support it;
3. `FETCH FIRST` on Oracle and Db2;
4. named binds on Oracle and `?` binds on SQLite, MySQL family and Db2
   native;
5. current-head ordering with equal timestamps;
6. bounded decimal serialization;
7. row-lock or serialized-writer behavior before reading current weight;
8. no raw pool access outside persistence.

### 15.3 Persistence contract tests

Add tests under `tests/persistence` following
`test_model_registry_contract.py`:

1. live arms run on every engine whose DSN environment variable is set;
2. fake arms run everywhere;
3. append transition and current head agree;
4. audit `entry_id` and ledger `transition_id` match for every written
   transition;
5. second transition follows the first through audit linkage;
6. multi-step compensation reaches the prior weight only through a
   contiguous monotonic run;
7. interruption by an unrelated transition or correction invalidates the
   run and prevents duplicate compensation; compensation restarted after
   the interruption forms a fresh run that is judged on its own rows and
   can still complete the reversal;
8. duplicate compensation after the prior weight is reached fails;
9. correction updates the head and remains signed without resetting the
   reached state;
10. concurrent writers cannot both use the same `from_weight`;
11. rate limits reject without writing;
12. verifier rejects tampered payload, signature, prior signature link,
    scope, bound or step;
13. bounded window read returns rows in deterministic order;
14. migration applies and replays cleanly on each configured engine.

### 15.4 Route tests

1. search with flag off returns prior response shape;
2. search with flag on multiplies by verified weight;
3. missing weight uses configured default;
4. low weight lowers rank but direct id retrieval still works;
5. semantic floor remains applied before weight;
6. decay and weight compose predictably;
7. transition write respects owner and namespace;
8. `required` mode rolls back failed signing or persistence;
9. `on` mode keeps audit, ledger and current-weight writes atomic even
   when the caller treats the operation as non-fatal;
10. KRONOS reports transition counts and verification failures.

### 15.5 Commands for implementation

The eventual product change must run the relevant tests and linters
before and after, with failures not growing:

```bash
ruff check --fix && ruff format
python3 scripts/generate_backend_parity_matrix.py
python3 -m pytest tests/persistence/test_retrieval_weight_contract.py
python3 -m pytest tests/domain/test_retrieval_weight_ranking.py
python3 -m pytest tests/api/test_memories_retrieval_weight.py
```

Exact test file names may change during implementation, but the
contract suite must cover every engine whose DSN environment variable is
set and the fake suite must cover all six engines in every run.

## 16. Decomposition into implementation jobs

Sizes: S (up to half day), M (1-2 days), L (3-5 days).

| Job | Scope | Size | Depends on |
|---|---|---|---|
| J1 | Add configuration parser and pure bound/step rules | S | none |
| J2 | Add canonical transition payload, decimal canonicalization, hash and verifier primitives in `mnemos/audit/` or a dedicated domain module | M | J1 |
| J3 | Add `RetrievalWeightRepository` ABC and dataclasses in `mnemos/persistence/base.py` | M | J2 |
| J4 | Add migrations and SQLite/PostgreSQL repositories | L | J3 |
| J5 | Add MySQL/MariaDB repositories and migrations | M | J3 |
| J6 | Add Oracle repository and migration | M | J3 |
| J7 | Add Db2 compatibility/native repositories and migration | L | J3 |
| J8 | Extend audit op constraint and audit writer bridge for `weight`; implement shared `entry_id`/`transition_id` linkage | M | J2, J4-J7 |
| J9 | Add route/domain ranking integration and additive response fields | M | J2, J4-J8 |
| J10 | Add KRONOS transition-window read and reporting | M | J3, J4-J7 |
| J11 | Add pure, fake and live contract tests across all six engines | L | J1-J10 |
| J12 | Regenerate parity matrix, update CHANGELOG, operator docs and review | S | J1-J11 |

The delivery order keeps the feature disabled until migrations, ABC,
writer, verifier and ranking integration are complete. Each engine
implementation can be tested independently, but the final contract suite
must prove parity before the flag is enabled.

## 17. Review requirement

This design received a structured review and an orchestrator pass
(section 19). It must also receive a structured zoder review before
implementation begins. The reviewer model must name a non-author family. Failed, empty
or unstructured review output is not approval. Lane C merges only after
an approved review.

## 18. References

- `docs/v8-status/V8-PUNCHLIST.md` — V8-O07 row.
- `docs/BACKEND_PARITY.md` — current backend capability surface.
- `mnemos/persistence/base.py` — repository ABC and persistence
  contracts.
- `mnemos/persistence/sqlite.py`, `postgres.py`, `mysql.py`,
  `mariadb.py`, `oracle.py`, `db2.py` — engine implementations and
  dialect patterns.
- `mnemos/audit/crypto.py`, `writer.py`, `route_helper.py` — canonical
  bytes, Ed25519 signing, audit-chain bridge.
- `mnemos/api/routes/memories.py` — search ranking path.
- `mnemos/api/routes/admin_decay.py` — category-decay administration.
- `mnemos/domain/search/decay.py` — category multiplier behavior.
- `mnemos/persistence/kronos_repository.py`,
  `mnemos/persistence/kronos_series.py` — bounded KRONOS reads.

## 19. Review decisions (revision 2)

- Replay fence is part of v1: mandatory `signal_id` with a per-memory,
  per-subject UNIQUE constraint (section 11.2).
- Self-promotion is rejected: the writing principal cannot raise its own
  memory's weight (section 11.1).
- Ranking trusts the column written inside the signed transaction and
  falls back to neutral on a failed head verification; it never verifies
  per recall (section 8.1).
- This feature depends on V8-O02 (audit payload version) and uses the
  verify verb of V8-O06 for operator checks.

## 20. Review decisions (revision 3)

The revision-3 review found eight defects in this document; all eight
are resolved here:

- `prev_entry_hash` (sections 4.2, 4.3, 7.2 check 15): the weight rows
  no longer define a second digest formula for the shared audit column.
  The column keeps the existing chain semantics — `entry_hash(prior,
  prior.signature)` over the canonical entry bytes — and the verifier
  check now binds the candidate's own column to the prior row instead of
  re-evaluating the prior row's own (earlier) link. The first chain row
  uses NULL, matching the column's existing encoding.
- Reset verifier rule (section 4.6): rule 4 again requires
  `target_weight == configured_default` (the value recorded in the row),
  and the section 7.2 check-10 step-cap waiver is scoped to a reset
  whose target equals the signed default, or to a correction under
  section 9.2. A labelled reset with any other in-bounds target fails
  verification, so the per-step invariant cannot be bypassed through the
  ordinary evidence path.
- Check 15 (section 7.2): rewritten so the link formula is evaluated
  against the candidate's own `prev_entry_hash`, the value that actually
  binds the candidate to the prior row.
- `Reached` (section 7.2): the undefined symbol is replaced with
  `T.transition_id`, and the id encoding is stated — compared as the
  32-character lowercase hex string used by the payload's
  `reverses_transition_id`.
- `policy_version` (sections 4.2, 4.4, 4.5 rule 9): one form now —
  canonical integer text serialized as a string (for example `"2"`,
  never the JSON number `2`), consistent with every other canonical
  string value in the payload; the stored column stays an integer.
- Interrupted compensation runs (sections 7.2, 9.1): "interrupted" is a
  property of a run, never of a row. An interrupted run stays invalid
  and is never used for duplicate-compensation decisions, but the
  interruption starts a fresh run: the first committed transition naming
  the same original `T` after the interruption begins a new run judged
  only on its own rows. A reversal interrupted part-way can therefore
  always be completed, preserving invariant 4; section 9.1 rules 3, 7
  and 8 and the section 7.2 run definitions state the same rule.
- Locking read (sections 7.1, 14): the contract offers one option — the
  dedicated `lock_memory_for_weight_update` method; `get_current_weight`
  has no lock parameter. Section 14 spells out the return type
  (`MemoryWeightRow`, the locked memory row projected for the writer),
  the never-`None` guarantee, and the typed not-found/visibility error
  when the memory does not exist or is not visible.
- `MemoryItem.retrieval_weight` (section 8.1): the field is documented
  as a typed decimal string by definition (for example `"1.0000"`, never
  a JSON number), clients must not parse it as a JavaScript number, and
  the search response emits the same string form; `retrieval_score` is
  the only numeric field in the group.

## 21. Clarifications from the J2 review (revision 3)

The J2 implementation was reviewed against this document, and the
review found several places where the code and the document disagreed.
The document wins; the clarifications below record which reading was
chosen and where it was applied.

### 20.1 The canonical payload is real JSON

§4.4 already said "use the existing JCS-lite canonicalization". The
implementation now does exactly that -- the canonical bytes are
`mnemos/audit/crypto.py`'s JCS-lite output, quoted and escaped -- and
§4.4 states it in as many words.

### 20.2 The hashes are the bare digests

§4.2, §4.4 and §7.2 check 2 name the BARE derivations:
`sha256(memory_id)[:16]` for the audit memory key, and SHA-256 of the
canonical bytes for the two hashes. The implementation now uses those
deriverations; the private context tags the first implementation used
are gone, and the domain separation is the `kind`/`v` markers inside the
canonical bytes plus the audit entry's `op='weight'` (see §4.4).

### 20.3 The evidence subset is the §4.4 list

§11.2 mentions a `signal_id` in the signed evidence payload; the §4.4
evidence list does not carry it. **The §4.4 list wins.** See §4.4 and
§11.2 for the full statement and for where the idempotency guarantee
actually rests.

### 20.4 The evidence hash is part of the signed payload

§4.4 lists `evidence_hash` among the signed fields and §7.2 check 6
makes it mandatory. The implementation now binds it into the canonical
payload, so it is covered by the signature and by `payload_hash`. The
evidence SUBSET does not contain the evidence hash, so the two are well
defined.

### 20.5 The verifier fails closed

§7.2's checks do not say what happens when an input is missing. The
implementation now refuses: the evidence inputs are required, the
policy is required unless the caller allows its absence, the verifying
key is bound to the record, and the writer key is screened for
small-order points and non-canonical encodings before it is used. §7.2.1
states the rules.

### 20.6 One instant has one spelling

§4.4 calls the timestamps "UTC ISO string" without fixing the offset
spelling. The implementation pins the canonical spelling to the one the
builder writes (`+00:00`, with a fractional part only when it is
non-zero), and the verifier accepts only that spelling.

### 20.7 The direction is derived on both sides

§4.6 makes the direction a label derived from the transition. The
builder and the verifier now derive it the same way, so a record the
builder refuses -- a `correction` whose target is the configured
default, which `derive_direction` classifies as a `reset` -- is a
record the verifier refuses too.

### 20.8 Each field has its own bound

Section 4.3 calls the direction "small text" and the timestamps "UTC
timestamp" without fixing their lengths. The implementation gives each
bounded field its own bound -- a direction, a timestamp, a memory id, a
writer id -- and the field-length check compares a field against its own
bound. A field that is inside another field's bound but outside its own
is still a field failure.

### 20.9 Scope of the J2 module

The J2 module is PURE: it reads no database and holds no state. The
§7.2 checks it does NOT own, because they need the repositories or the
chain, are:

- **check 3** -- the scope match against the memory row visible to the
  caller (needs the memory repository);
- **check 13** -- the compensated transition's existence, signature and
  duplicate-compensation rule (needs the ledger);
- **check 15** -- the prior audit row's signature and chain link (needs
  the chain);
- **check 16** -- the materialized `memories.retrieval_weight` against
  the latest verified transition (needs the memory repository);
- **the Merkle checks** -- the sealed-window inclusion proof (needs the
  sealer).

Those checks belong to the persistence job that owns the repositories
(J3-J8) and to the route job that owns the surface (J9). The J2 module
owns checks 1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12 and 14.
