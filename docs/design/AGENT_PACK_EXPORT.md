# Agent-pack export (V8-P10, PINAKES 6.3)

Status: shipped. All five implementation jobs merged on master:
J1 `d8644647a`, J2 `dc9dc5d73`, J3 `de758cb1f`, J4 `b8d6e0576`
(with follow-ups `1dd851bd7` and `123990c0e`), and J5. This document is
the specification the jobs decompose into; the shipped code lives in
`mnemos/domain/pinakes/agent_pack.py`, `mnemos/api/routes/pinakes.py`,
`mnemos/mcp/tools/pinakes.py`, `mnemos/tools/agent_pack.py` and the
`agent-pack` group in `mnemos/cli/main.py`. There is no new
gating flag: the export is a read surface governed by the same
capability gate and the same visibility rules as the shipped tiered read
verb, and the import rides the existing write gate and the existing
admission rule (an imported record lands in `compiled`, never in a
published state).

Cross-links: the MCP tools `export_agent_pack` and `import_agent_pack`
are documented in [docs/MCP_TOOLS.md](../MCP_TOOLS.md); the roadmap row
(PINAKES 6.3) and the P6 roadmap slice are in
[docs/PINAKES.md](../PINAKES.md); the punch-list row V8-P10 is merged.

Punch-list reference: internal punch list row V8-P10 —
"Agent-pack export (index and entry points for file-aware agents)",
engines sqlite, postgres, mysql, mariadb, oracle, db2, size M. Roadmap
reference: `docs/PINAKES.md` section 6.3 ("Agent-pack export (index +
entry points for any file-aware agent)"). Architecture reference:
`docs/ID_EGO_ARCHITECTURE.md` sections 3 (compiled record), 4
(lifecycle), 5 (integrity, staleness), 6 (reads). Read-verb reference:
the tiered, token-budgeted read of V8-P04
(`mnemos/domain/pinakes/tiered_read.py`,
`GET /v1/pinakes/records/read`).

## 1. Problem

The PINAKES compiled-record layer (the Ego of
`docs/ID_EGO_ARCHITECTURE.md`) is served through API verbs: the
tiered, token-budgeted read (V8-P04) returns JSON items under a token
budget over REST and MCP. That is the right shape for a caller that can
make a request. It is the wrong shape for a file-aware agent — a coding
agent, a local LLM harness, or any consumer whose native interface is a
directory of documents it can list, open, grep, and carry — and there is
no way today to hand such an agent a bounded, reviewable snapshot of a
compiled corpus as files.

Two existing surfaces do not cover this:

1. **MPF export** (`/v1/export`, `mnemos/api/routes/portability.py`)
   exports *raw memories* — the Id layer — as a transport envelope. It
   is not a directory an agent can browse, and it carries verbatim
   source content, which a compiled-record artifact must not.
2. **The tiered read verb** serves compiled records, but over the API:
   a token-budgeted JSON response, not a set of stable files, and not a
   durable artifact a caller can keep, diff, or verify offline.

The goal is the artifact PINAKES 6.3 names: an **agent pack** — an
export of compiled records as a directory containing an index file,
per-concept entry files, and a manifest with content hashes — with
these properties:

- **Deterministic**: the same input gives byte-identical output;
  entries are sorted and identified by stable ids; no wall-clock, no
  randomness inside the pack.
- **Bounded**: record-count, per-entry-size, total-size and file-name
  bounds are validated before anything is written; an export that
  cannot honor them is rejected with a reason, never truncated while
  claiming to be whole.
- **Honest about visibility**: namespaces, ACLs and the secret vault are
  respected; a pack never contains a record the caller cannot read.
- **Citation-faithful**: claims keep their origin references (source
  memory id, version, hashes) so a reader can verify a claim against
  the exact source version; raw source content is never embedded.
- **Tiered**: the detail served matches the V8-P04 read verb's tier
  vocabulary (0 index, 1 summaries, 2 full cited records).
- **Reachable from every surface**: REST, MCP and CLI, all thin
  transports over one domain implementation.
- **Round-trip checkable**: a pack can be verified offline, imported
  back through the existing fenced write path, and re-exported to prove
  content equality.

Engine reality framing: compiled-record *storage* already ships on all
six engines (V8-P01, V8-P02; the `compiled_records` row of
`docs/BACKEND_PARITY.md`), behind the `CompiledRecordRepository` ABC in
`mnemos/persistence/base.py` and the `require_pinakes_records` facade
gate. The first slice of this feature therefore adds **no new SQL, no
new ABC method, no migration and no facade flag**: it is a read-only
consumer of the existing ABC plus a writer through the existing fenced
`replace_record` path. That keeps dialect risk at zero and leaves
`docs/BACKEND_PARITY.md` unchanged.

## 2. Goals and non-goals

### Goals

- A directory-shaped pack: `manifest.json` (machine), `INDEX.md`
  (agent/human-readable catalog), `entries/<safe-name>.md` (one file
  per exported concept).
- Byte-level determinism for a given input, on every engine, with the
  sort order and identifiers fixed by content, never by row arrival
  order or engine collation.
- A manifest with a SHA-256 content hash per entry file and a pack
  digest over the whole manifest, so any copy can be verified offline.
- Selection that never widens what the caller can read: the namespace
  fence of the read paths, the vault exclusion applied even for root,
  servable lifecycle states only, and a fail-closed evaluation of the
  record's permission document.
- Path-safe file names derived from slugs: no traversal, bounded
  length, reserved names refused, collisions resolved deterministically.
- Tiered detail (0/1/2) matching the read verb's tiers and entry
  shapes.
- Citations kept as origin references; the pack never carries raw
  source memory content.
- REST, MCP and CLI surfaces over one shared domain implementation.
- An import path that re-materializes records through the existing
  fenced single write path, an offline verify command, and a
  round-trip contract test (export → import → re-export → identical
  entry bytes).
- Contract tests under `tests/persistence` that run on every engine
  whose DSN env var is set (the `test_model_registry_contract.py` /
  `test_pinakes_tiered_read_contract.py` pattern), plus fake-based unit
  tests that run everywhere.

### Non-goals

- **Not an MPF export.** The pack is a compiled-record (Ego) artifact.
  It never carries raw memory content, versions, or tombstones; an
  operator who wants the Id layer uses `/v1/export`.
- **Not a database backup or restore format.** A pack is a read
  surface for one corpus at one tier; restoring a deployment is MPF
  federation/import territory.
- **Not a replacement for the tiered read verb.** The verb stays the
  API-native path; the pack is the file-native view of the same rows.
- **Not a publish path.** Imported records land in `compiled` and go
  through the review lifecycle like any other compile (ID_EGO section
  4); an import never auto-publishes and never skips admission.
- **Not a multi-namespace pack.** One pack covers one corpus namespace,
  scoped by the read paths' fence. Cross-corpus packs are out of scope.
- **Not sharded or multi-pack export** in this slice (open question 1).
- **Not server-side pack storage.** The first slice does not add an
  MPF-v0.3-style snapshot store for packs; MCP delivers a pack inline
  only when it fits the documented inline bound and otherwise points
  the caller at the CLI/REST path (open question 2).
- **Not a new persistence surface.** No ABC method, migration or
  facade flag ships in this slice, so the parity matrix is untouched;
  if a later job needs bulk fetch or window paging on the ABC, that is
  a separate six-engine job with a matrix regeneration.
- **Not a signed artifact.** A signature over the pack digest could
  ride the agent-identity work (V8-O08) later; this slice reserves no
  signature field (open question 5).
- **Not a token-budgeted export.** Tokens are the read verb's
  currency; the pack's currency is bytes and record counts. A
  token-budgeted pack variant is an open question (7), not a goal.

## 3. Design

### 3.1 Pack shape

One pack is one directory:

```
<pack>/
  manifest.json      machine-readable manifest: format, options,
                     namespace, tier, per-entry table with hashes,
                     pack digest, counts
  INDEX.md           agent/human-readable sorted catalog: one section
                     per entry naming slug, title, path and (tier >= 1)
                     the gist
  entries/
    <safe-name>.md   one file per exported concept (compiled record),
                     rendered at the requested tier
```

- The format version is a constant, `agent-pack-v1`, carried in
  `manifest.json`. A pack whose format version is unknown to the
  reader is rejected before any further parsing (validate, bound,
  reject).
- Entry files carry record *content* only. Storage-local identity and
  lifecycle facts (namespace, revision, state, content hash, options,
  counts) live in `manifest.json` and `INDEX.md`'s ordering, never in
  entry bytes (sections 3.2, 3.7, 3.9). This is what makes the import
  round trip checkable: entry files are a pure function of record
  content, so re-exporting imported content reproduces them byte for
  byte.
- `INDEX.md` and the entries never contain a wall-clock timestamp, a
  request id, a snapshot id, or anything else that varies between two
  exports of the same input.

**Engines and proof.** Pack shape is pure Python rendering over ABC row
mappings; it behaves identically on sqlite, postgres, mysql, mariadb,
oracle and db2. Proven by the fake-based unit suite (runs everywhere)
and, per engine, by the export contract suite of section 5.

### 3.2 Determinism: sorted, stable ids, byte-identical

The determinism rule is: **the same record set, the same export
options, and the same caller visibility decisions produce byte-identical
pack files on every engine.** The rules that enforce it:

1. **No clock, no randomness inside the pack.** Export time, snapshot
   ids and request ids never appear in pack bytes. Record-owned
   provenance instants (`compiled_at`, validity bounds) are stored
   data, passed through, and normalized to one canonical instant text
   (section 3.8) — they are part of the record, not of the export
   event.
2. **Canonical order, computed in Python.** Entries are sorted by slug
   in canonical byte order (UTF-8 code-point order) by the exporter,
   never by trusting the engine's row order or its collation: the ABC's
   `list_records` returns slug order under whatever collation the
   engine renders, and MySQL-family and Db2 collations are not
   guaranteed to agree with SQLite's binary order. The same canonical
   order drives `INDEX.md` sections and the `entries` array of the
   manifest. Claims keep their stored ordinal order (`claim_index`);
   order-insensitive multi-valued fields (entities, a claim's source
   memory id list, a record's provenance list) are canonically sorted
   before rendering.
3. **Canonical serialization.** Every JSON document in the pack is
   canonical JSON: keys sorted, compact separators, UTF-8, no NaN.
   Markdown templates have a fixed section order and fixed headings;
   LF line endings; no trailing whitespace on any line; exactly one
   trailing newline per file.
4. **Value normalization before rendering.** Engine drivers hand back
   native types (Oracle `NUMBER` as `Decimal`, Db2 `TIMESTAMP` as a
   datetime object, MySQL strings under a server collation). The
   exporter normalizes every value to one canonical wire form *before*
   rendering: canonical instant text, canonical decimal text for
   confidence, canonical re-serialization of stored JSON documents. No
   driver-native type reaches pack bytes, so the same logical record
   renders identically on all six engines.
5. **Visibility decisions are part of the input.** Redaction and
   framing at retrieval are deterministic functions of caller and
   content (the same gates the read verb applies), so they do not break
   the rule: the same caller reading the same records always gets the
   same bytes.
   When the caller's read policy frames retrieved text, the frame is
   part of the delivered entry bytes, so the manifest `sha256` of each
   entry and the pack digest are computed over the framed text and
   verify passes on exactly what the caller receives. The record
   `content_hash`, `revision` and every other manifest field are
   unchanged; only the delivered-bytes hash and the digest differ
   between a framed and an unframed export of the same corpus.

The pack identity is the **pack digest** (section 3.7), derived from
content — two deployments exporting the same corpus with the same
options and the same producer version compute the same digest without
ever exchanging an id.

**Engines and proof.** Rules 2–4 are the cross-engine guarantee: the
normalizers are pure Python, so engine differences are absorbed at the
repository layer (already proven by the compiled-records contract
suite) plus normalization. Proof: fake-based unit tests pin the
canonical forms (instants, decimals, document re-serialization, sort
order, collision of two spellings of the same record rendering to the
same bytes); the per-engine contract suite exports the same fixture
corpus twice on each engine arm and asserts byte-identity of the two
packs, and asserts the manifest entry table and digests.

### 3.3 Selection: what may be exported

A record is exported only when it passes **every** gate below. A record
that fails any gate is skipped and counted in the response envelope's
accounting; it is never exported, and the skip is never silent. All
gates fail closed: an unreadable, malformed or ambiguous record is
skipped, not guessed at.

1. **Namespace fence.** Exactly the read paths' fence
   (`resolve_read_scope`): a non-root principal may name only its own
   namespace (a cross-namespace request is refused, never silently
   narrowed); root may name any namespace; a transport with no
   principal names none and the export is refused. The vault namespace
   is excluded even for root, by the same subtraction the memory read
   paths apply — a record in the vault namespace is never exported.
2. **Lifecycle state.** Only the servable states the read verb serves
   (`compiled`, `verified`, `published`). `candidate` (not attested
   through the review lifecycle) and `quarantined` (a do-not-serve
   marker) are never exported. A record whose state is `stale`, or
   whose `stale_at` marker is set, is skipped: a stale record is not
   served as fresh (ID_EGO section 5); the caller recompiles or narrows
   the export instead.
3. **Permission document (ACL).** Each record carries the permission
   document computed at compile time — never broader than the most
   restricted source. The exporter evaluates the document against the
   caller, fail closed:
   - no document stored: no recorded narrowing; the record is
     namespace-servable and exports within the namespace fence;
   - a document whose scope is namespace-visible: exports within the
     namespace fence;
   - a document whose scope is private with a principals list:
     exports only when the caller's principal is listed, or the caller
     is root (root resolves to the same bypass the visibility filters
     give root on reads);
   - a document that is malformed, has an unknown scope spelling, or
     cannot be evaluated: skipped and counted (`permission_unreadable`),
     never default-allow.

   The evaluation is stricter than "whatever the verb happens to
   return" on purpose: a pack is a durable artifact that leaves the
   server's live fence, so every record in it must be one the caller
   may hold. Where the compiler layer (V8-P03) finalizes the document
   vocabulary, the evaluator is re-pinned to it before the surfaces
   ship (open question 3).
4. **Source vault state.** A record whose provenance rows record a
   vaulted source is skipped, even though the stale machinery should
   normally have caught a source that moved to the vault: the
   permission document narrows, the stale marker fences the window, and
   this re-check is the bounded backstop. The source memory is also
   read as stored now, at every tier, so one that has become vault data
   since the record was written skips it too. Skips are counted
   (`source_vaulted`).

Skip accounting lives in the **response envelope**, never in pack
bytes: the manifest stays a pure function of the exported set, so an
unrelated record going stale between two exports cannot change the
bytes of the entries that did export.

**Engines and proof.** All four gates evaluate stored row fields
(namespace, state, `stale_at`, the decoded permission document, the
per-source `vault_state` column) through ABC reads; the evaluation is
pure Python over decoded documents, identical on all six engines.
Proof: per-engine contract cases — a vault-namespace corpus exports
nothing even for root; a cross-namespace request is refused for a
non-root caller; `candidate`/`quarantined`/`stale` records are skipped
and counted while servable neighbors export; a private document with a
principals list exports for a listed principal and is skipped for
another; a malformed document is skipped, never exported; a
vault-vaulted source row skips its record. Fake-based unit tests run
the same gate logic everywhere without a server.

### 3.4 Tiered detail matching the V8-P04 read verb

The pack serves the same tier vocabulary and the same per-record shapes
as the tiered read verb, minus the fields that are storage-local
identity (which live in the manifest) and minus the token budget (the
pack's bound is bytes, section 3.6):

- **Tier 0 — index.** An entry carries the slug and the subject (or the
  slug when no subject is stored). `INDEX.md` lists every entry with
  its path. This is the routing tier: an agent can see the whole corpus
  map without any record body.
- **Tier 1 — summaries.** Tier 0 plus the one-line gist. `INDEX.md`
  carries the gist per entry.
- **Tier 2 — full cited records.** Tier 1 plus the record body, the
  cited claims (ordinal, text, origin references), the entities, the
  validity window, the confidence, the compiler provenance, and the
  per-source provenance references (section 3.8). Claims are read only
  at this tier. Every tier reads the source references and the source
  memories for the vault check of gate 4.

The tier is a request parameter bounded to the read verb's accepted
set; anything else is refused before any read. The served tier is
echoed in the manifest and the envelope.

**Engines and proof.** Tier selection and entry shaping are pure
Python over the same ABC rows the verb reads; identical on all six
engines. Proof: per-engine contract cases assert each tier's entry
content (tier 0 carries no gist/body/claim text anywhere in the pack
bytes; tier 1 adds the gist; tier 2 adds body, claims and provenance),
and assert that a tier-0 export issues no claim reads (fake-backend
counting in the unit suite).

### 3.5 Path-safe file names

File names are derived from the record slug, never from a caller-supplied
string. The slug grammar is already enforced on write
(`normalize_slug`: lowercase alphanumeric segments separated by `-`,
`_`, `.`, `/`, at most 200 characters), and the mapping to a file name
is:

1. Replace every `/` with `__` (double underscore), keeping every entry
   one level deep under `entries/`.
2. Validate the derived name: non-empty; at most 96 bytes of UTF-8;
   characters only from `[a-z0-9._-]`; not starting or ending with a
   dot or a space; not equal, case-insensitively, to a reserved name —
   `entries`, `manifest.json`, `INDEX.md`, `.`, `..` — or to a Windows
   device name (`CON`, `PRN`, `AUX`, `NUL`, `COM1`–`COM9`,
   `LPT1`–`LPT9`), with or without the `.md` extension.
3. A name that fails validation, or that collides with another entry's
   derived name in this pack, gets the deterministic fallback: `e` plus
   the first 16 hexadecimal characters of the SHA-256 of the original
   slug (the fallback itself is validated; a collision of a fallback is
   resolved by the next 16-character window of the same digest, and a
   name that cannot be resolved within a bounded number of attempts
   fails the export with reason `name_collision` — fail closed, never
   overwrite).
4. The writer never joins caller input into a path. After building,
   every final path's canonical form is checked for containment inside
   the pack root, and a violation rejects the export. Callers navigate
   by the manifest and `INDEX.md`, which map slug → path; they never
   guess a file name from a slug.

**Engines and proof.** The mapping is a pure function of the slug, so
it behaves identically on all six engines. Proof: fake-based unit
tests pin the mapping, the reserved-name set (including case variants),
the length bound, the traversal rejection (a slug-shaped string that
tries to escape), collision resolution and the bounded fallback; the
per-engine contract suite exports a corpus whose slugs include `/`
segments, reserved-name lookalikes and two slugs that collide under the
mapping, and asserts the same safe names and the same manifest mapping
on every engine arm.

### 3.5.1 Rendering safety notes

These apply to every text field that reaches an entry, and are the
documented limits of the masking and neutralization layers.

- **Supplementary masking layer.** Before the shared credential helper
  runs, a linear key/value scanner masks values that follow a
  credential keyword (password, secret, token, api key, authorization
  and similar), after repeated separators, URL-encoded whitespace
  (`%20`, `%09`) and optional quotes, and the password part of
  `scheme://user:password@host` URLs whatever precedes the scheme.
  Keywords may be split by `.`, `_`, `-`, `/` or `:` (`pass.word`);
  the splitting applies to keyword matching only, so the rest of the
  text is never rewritten. A detection copy (HTML unescape, NFKC,
  confusable letters, invisible characters removed) decides whether
  something is masked; the output keeps the original text.
- **Over-masking.** The layer prefers hiding too much to leaking.
  Keys that merely contain a keyword (author, auth, tokenizer) and
  `keyword=prose` lines lose their value text. Measured: 28.5% of a
  keyword-heavy adversarial set loses text, 0 of 200 natural prose
  samples.
- **Slugs.** A slug that looks like a credential is skipped
  (`record_unreadable`), never renamed.
- **Device names.** The stricter file-name rule rejects a reserved
  Windows device name with any extension or trailing dot or space, not
  only the bare name (section 3.5).
- **Markdown.** The first structural character of each line is escaped,
  and a line indented four columns or more (a tab counts as four) is
  re-indented to two spaces, so no field can open an indented code
  block. Inline emphasis inside a line is not neutralized.
- **Duplicates, truncation, early stops.** The first readable record
  for a slug wins; an unreadable earlier record does not suppress a
  later readable one, and each skipped record is counted as
  `record_unreadable`. Rendering stops at the first survivor past the
  record bound (`truncated`) and as soon as the running total passes
  the total bound (`pack_too_large`).
- **Hostile objects.** Any `Exception` raised while one record is read
  or rendered (a mapping whose `get` fails, a list whose iteration
  fails, a string subclass whose methods fail) skips only that record
  as `record_unreadable`. `MemoryError`, `KeyboardInterrupt` and
  `SystemExit` propagate. The result's `unreadable_detail` counts the
  exception class names only, never messages or values; a debug log
  line carries the class name alone. A name is reported only when it
  matches `[A-Za-z_][A-Za-z0-9_]{0,63}` and resolves back to the same
  class in builtins or its own module; any other (built at run time,
  oversized, a `__name__` that fails) is reported as `Exception`.

### 3.6 Bounds

Every bound is validated before the first byte is written; an export
that cannot honor a bound is rejected with a reason code and the
measured size, never delivered as a partial pack that claims
completeness. Constants live in one module and are env-configurable
with documented defaults:

| Bound | Default | Hard cap | On exceed |
|---|---|---|---|
| Record window (`MNEMOS_AGENT_PACK_MAX_RECORDS`) | 1000 | 10000 | window exhausted → `truncated: true` in the envelope; the ABC `limit` is a bound, never a completeness promise |
| Per-entry file (`MNEMOS_AGENT_PACK_MAX_ENTRY_BYTES`) | 4 MiB | 16 MiB | that record is skipped and counted (`entry_too_large`); records are served whole or not at all |
| Total pack (`MNEMOS_AGENT_PACK_MAX_TOTAL_BYTES`) | 32 MiB | 256 MiB | the whole export is rejected (`pack_too_large`, measured bytes reported) |
| File name | 96 bytes | — | deterministic fallback, then rejection (section 3.5) |
| Text field (`AGENT_PACK_MAX_FIELD_BYTES`) | 32 KiB | not tunable | that record is skipped and counted (`field_too_large`), never truncated; checked before any masking, and again after the detection copy grows |
| Fields of one record (`AGENT_PACK_MAX_RECORD_INPUT_BYTES`) | 256 KiB | not tunable | same skip; a cheap size sum over every field runs before any masking, so an oversized record costs nothing |
| Unbroken word run (`AGENT_PACK_MAX_WORD_RUN`) | 128 characters | not tunable | same skip |
| Masking work per export (`MNEMOS_AGENT_PACK_MAX_WORK_BYTES`) | 6 MiB work units | 64 MiB | processing stops, the pack is marked `truncated`, and the unprocessed records are counted under `budget_exhausted`; never an exception |
| Masking work per record | 25% of the export budget | not tunable | that record is skipped and counted (`record_too_costly`); later records still run |
| Entries in the manifest | same as the record window | — | rejection |

- The work budget is cumulative across every record, including ones
  skipped later, and is charged before any masking. One unit is one
  byte of text sent to masking, plus 8 units per word and 100 units for
  each credential keyword or token prefix, counted on the text as
  written and on its normalized form (an anchor hidden behind a
  character reference is charged). The shared helper's cost follows
  anchors and word boundaries, so a byte-only count under-charged text
  split into short pieces by about 9x. No single record may spend more
  than 25% of the export budget; it is skipped as `record_too_costly`
  and the export continues. Records are processed in slug order, so
  which records are kept before the budget runs out is deterministic
  (the same on every run and for any input order). A few hostile
  records with low slugs can use up the budget and starve later
  legitimate records; the per-record share bounds how much any one of
  them takes (at most four such records at full share). Measured
  worst case on the build host, 200 records of hostile text at the
  field caps with 4 claims each and the default budget: about 4.3 s
  for `api_key` text and about 9.5 s for random 6-letter words
  separated by spaces and newlines, both with the pack truncated. The
  module docstring carries the same figures.
- The window is the record cap the ABC's `list_records` enforces; when
  the returned rows fill the window, the envelope says `truncated:
  true` and the pack does not claim the corpus was read whole. Because
  the ABC has no offset today, a truncated pack cannot be completed by
  a follow-up call except by narrowing the state filter (open question
  1); the honesty flag is the first slice's answer, documented on the
  route like the MPF snapshot's consistency note.
- The total bound is measured cumulatively while building; crossing it
  rejects the export. Tier 0 and tier 1 packs are small by construction;
  tier 2 is the case the bound exists for.
- Import enforces the same bounds before the first write statement: an
  over-cap, over-length or oversized pack is refused whole, and a
  refused import writes nothing (validate before write, mirroring the
  `replace_record` contract).

**Engines and proof.** Bounds are arithmetic over rendered bytes and
row counts; identical on all six engines. Proof: fake-based unit tests
pin every boundary (at-cap accepted, one-over refused, reason codes,
measured sizes) and the import preflight; per-engine contract cases
export a fixture corpus at a reduced cap and assert the rejection or
the truncation flag exactly.

### 3.7 Manifest and content hashes

`manifest.json` is canonical JSON with, at minimum:

- `format`: `agent-pack-v1`;
- `namespace`, `tier`, and the bounded echo of the request options
  (state filter, window limit);
- `producer`: `{"name": "mnemos", "version": <package version>}` —
  data, not a clock reading; the same install always renders the same
  bytes;
- `entries`: the sorted entry table, one object per entry:
  - `path` (`entries/<name>.md`, exactly one level deep),
  - `slug` (the original, canonical slug — the stable id),
  - `sha256`: the hex SHA-256 of the entry file's exact bytes under the
    fixed prefix `mnemos.agent-pack.v1.entry` and a newline (`entry_sha256`;
    file integrity, pack layer),
  - `content_hash`: the stored record content hash, passed through
    exactly as stored (`content_hash`; record identity, compiler
    layer — the pack never recomputes or redefines it),
  - `revision`, `state`, `subject` (storage-local identity, kept out
    of entry bytes so the round trip is checkable);
- `counts`: `{"entries": <n>}`;
- `pack_digest`: the hex SHA-256, under the fixed prefix
  `mnemos.agent-pack.v1.pack-digest` and a newline, of the canonical JSON of
  the whole manifest with the `pack_digest` field removed. A verifier strips the
  field, re-canonicalizes, re-hashes and compares; no self-reference
  problem, and the digest is the pack's stable identity (section 3.2).

Two hash layers, deliberately distinct and separately named: `entry
sha256` answers "are these the bytes that were exported", `content_hash`
answers "is this the record the compiler built". The manifest never
contains a wall-clock, a caller identity, or skip accounting.

**Engines and proof.** Hashing and canonicalization are pure Python
(`hashlib`, canonical JSON); identical on all six engines. Proof:
fake-based unit tests pin the digest construction (strip, canonicalize,
hash), the two hash layers, and manifest ordering; per-engine contract
cases recompute every hash from the exported files and verify the
digest on each engine arm.

### 3.8 Citations kept as origin references

At tier 2, every claim in an entry file carries:

- the claim ordinal (stored `claim_index` order, which is canonical);
- the claim text, passed through the same redact-at-retrieval gate the
  read paths apply (credential spans masked) and the same untrusted-data
  frame when the caller's read policy frames retrieved text — the entry
  file shows exactly what the API would serve the caller, no more;
- the **origin references**: the claim's source memory ids (canonically
  sorted), and, when stored, the quoted span with its quote hash and
  source hashes.

The record's provenance block carries the per-source references
(`source_memory_id`, `source_version`, `content_hash`) and the
record-level compiler provenance (`compiler_version`, `compiled_at`).
Raw source memory content is **never embedded**: a citation is a
reference a reader resolves through the API (fetch the memory by id)
or through an operator-run MPF export — the pack stays a compiled-record
artifact, which is also what keeps it out of the vault's reach.

Canonical instants: `compiled_at`, `valid_from` and `valid_until` are
normalized to one canonical UTC text form — the repo's existing
canonical-instant convention (`YYYY-MM-DDTHH:MM:SS.ffffffZ`, UTC only,
six fractional digits) — so an Oracle or Db2 datetime object, a MySQL
datetime string and a SQLite text column all render identically.
Confidence is normalized through the float the repository materializes
(the same value every engine's row converter hands back) and rendered
with Python's shortest round-trip representation, which is
deterministic for a given value.

**Engines and proof.** The normalization and the citation shaping are
pure Python over decoded ABC rows; identical on all six engines. Proof:
fake-based unit tests pin the canonical instant forms (including the
driver-native types each engine family returns), the decimal rendering,
the redaction and framing gates, and that no raw source content field
can reach an entry; per-engine contract cases seed a record with
claims and provenance on each engine arm and assert the entry bytes —
instants, decimals, citations — are identical to the golden rendering.

### 3.9 Import round-trip check

Two pieces, plus the contract check that ties them together.

**Verify (offline integrity).** Given a pack directory (or an export
envelope), the verifier: checks the format version is known; recomputes
every entry's SHA-256 and compares to the manifest; recomputes the pack
digest; checks the entry set matches the manifest exactly (no missing
file, no extra file under `entries/`); re-validates every listed path
with the section 3.5 rules. Result: `ok`, or drift with reason codes
(`missing_entry`, `extra_file`, `hash_mismatch`, `digest_mismatch`,
`unsafe_name`, `unknown_format`). Verify needs no server for files;
the CLI runs it offline against a directory.

**Import (re-materialization).** An import accepts the export envelope
and writes records through the **existing fenced single write path** —
`replace_record`, the same write the compiler uses:

- everything is validated before the first write statement (format,
  hashes, names, bounds, claim and source shapes — the same validation
  `replace_record` performs); a refused import writes nothing;
- first creation uses `expected_revision=None` in the conflict-safe
  form; a rebuild against an existing record names the expected
  revision; a fence conflict (`StaleContentHash`) skips that record and
  counts it (`conflict_skipped`) — an import never overwrites a newer
  build;
- `state` is written as `compiled`: an imported pack never publishes
  and never skips the review lifecycle (ID_EGO section 4);
- `compiled_at` and the claims/sources are passed through from the
  pack, so re-export reproduces them;
- writes proceed in bounded batches, each batch one transaction; a
  failed batch rolls back that batch only, and the envelope reports
  per-record outcomes (`imported`, `conflict_skipped`, `refused`);
- the records come only from the verified entries: each entry is parsed back into a record and must
  render to the exact entry bytes (after removing the untrusted-data frame an export adds for a
  framing caller; the verify preflight covers the delivered bytes). Record permissions are not part
  of a pack, so an imported record carries none. Entries are held to the export size bounds before
  anything is hashed or parsed, and only tier 2 packs (which carry claims and provenance) import;
- a pack carries no permissions and no per-source vault state, so a stored record that has a permission
  document or a source that is not open is never rebuilt by an import (`conflict_skipped`,
  `stored_restricted`). Hash-shaped values the export masked (a 64-hex source hash reads as a
  credential) are not recoverable: the import stores them empty, never the marker, and writes every
  imported source with the open vault state (an export skips records with a vaulted source). A
  re-export therefore shows `unknown` for those hashes, which is the one documented difference from the
  first export. The entry file name must be the one its slug maps to. The record `content_hash` is a
  compiler value the entry text does not carry, so it is bound only by the pack digest;
- an existing record with the pack's `content_hash` is left alone; one with other content is rebuilt
  only when the pack's revision is newer than the stored one, otherwise it is skipped as
  `conflict_skipped`;
- authorization: the existing write gate applies; a non-root caller
  imports only into its own namespace, root into any. The manifest's
  namespace is a recorded fact, not a write fence — importing into a
  different namespace writes the caller's own records.

**Round trip (the contract check).** Export a corpus → import the pack
into a target namespace → re-export the target → the entry files are
byte-identical, and the manifest entry tables match on `slug` and
`content_hash`. Two documented differences are expected and asserted
as such, not hidden: `revision` may differ (a rebuild legitimately bumps
the revision — ID_EGO section 3; revision is storage-local identity and
is not part of entry bytes), and `namespace`/`pack_digest` differ when
the target namespace differs. The check proves the pack is lossless for
record *content*, which is the claim the format makes.

**Engines and proof.** Verify is pure Python (runs anywhere). Import
writes through the ABC's fenced path, whose dialect-correct behavior on
all six engines is already contract-tested (the compiled-records
contract suite pins the conflict-safe first creation and the
compare-and-set rebuild per engine). Proof: the per-engine contract
suite runs the full round trip on every engine arm — export, import,
re-export, byte-compare — plus a conflict case (import twice; the
second reports `conflict_skipped` for records whose revision moved) and
a refuse-before-write case (a tampered entry hash aborts with nothing
written).

### 3.10 Surfaces: REST, MCP, CLI

All three surfaces are thin transports over one domain module
(`mnemos/domain/pinakes/agent_pack.py`), exactly as the read verb's
REST route and MCP tool share `tiered_read.py`.

**REST** (added to the existing `/v1/pinakes` router):

- `GET /v1/pinakes/packs/export` — query parameters `namespace`,
  `tier`, `state`, `limit`, all bounded as in sections 3.3–3.6. Returns
  the JSON envelope: `{format, manifest, entries: [{path, content}],
  accounting: {skipped: {reason: count}, truncated, window}}`. An
  over-cap export answers 413 with the reason and the measured size; a
  refused scope answers the same 403/400 shapes as the read verb.
- `POST /v1/pinakes/packs/import` — body is the export envelope.
  Returns per-record outcomes and accounting. The existing write gate
  applies.
- `POST /v1/pinakes/packs/verify` — body is an envelope; returns the
  verify result (section 3.9) so a client can check a pack before
  import or after transport.

**MCP** (tools added to `mnemos/mcp/tools/pinakes.py`, documented in
`docs/MCP_TOOLS.md` next to `read_records`):

- `export_agent_pack(namespace?, tier?, state?, limit?)` →
  `{found, namespace, tier, manifest, entries?, accounting}`. Entries
  are inlined only when the total pack bytes fit the documented MCP
  inline bound; otherwise the tool returns the manifest and
  `{oversized: true, measured_bytes}` with guidance to the CLI/REST
  path. `found` follows the read verb's convention: true when the
  resolved corpus holds an exportable record.
- `import_agent_pack(manifest, entries)` → per-record outcomes. A
  write tool: flagged as such in `docs/MCP_TOOLS.md`, and it runs the
  verify preflight first, refusing a drifted pack.

**CLI** (a new `agent-pack` command group in `mnemos/cli/main.py`,
backed by a new `mnemos/tools/agent_pack.py` module following the
`memory_export` tool pattern; the CLI authenticates like every other
command through `MNEMOS_BASE` and its token):

- `mnemos agent-pack export --namespace NS [--tier 0|1|2] [--state S]
  [--limit N] --out DIR` — materializes the directory; exits nonzero
  with the reason on a rejection;
- `mnemos agent-pack verify DIR` — offline integrity check; exit 0 on
  `ok`, 1 on drift with reason codes; no server needed;
- `mnemos agent-pack import --in FILE|DIR` — posts the envelope and
  prints the per-record accounting.

A deterministic zip transport for REST is deliberately deferred (open
question 6): the JSON envelope plus the CLI materialization cover the
file-aware-agent use case in this slice.

**Engines and proof.** The surfaces add no SQL; engine behavior is the
domain module's behavior (sections 3.2–3.9), identical on all six
engines, and a backend that does not advertise the compiled-record
capability answers the standard capability error through
`require_pinakes_records`, never an attribute error — all six shipped
engines advertise it. Proof: fake-backend route tests (no server), MCP
tool tests, CLI tests; per-engine behavior is proven by the
persistence contract suite of section 5, which drives the same domain
code through each engine arm.

### 3.11 Persistence: ABC-first and the six engines

The governing rule (repo `AGENTS.md`, F-14) is unchanged by this
feature: a storage capability is delivered as ABC method → six-backend
implementation → facade exposure → route calls the ABC. This slice
delivers **no new storage capability**, so the rule is honored by
construction:

- Reads go exclusively through `require_pinakes_records(backend)` and
  the existing `CompiledRecordRepository` methods: `list_records`
  (windowed, state-narrowed), per exported record `list_claims` at tier 2
  only, and `list_record_sources` plus the source memories at every
  tier. The per-record reads are bounded by the record window
  (section 3.6).
- Writes (import) go exclusively through the existing fenced
  `replace_record` — the single write path with the conflict-safe first
  creation and the compare-and-set rebuild already contract-tested on
  all six engines.
- No raw `_lc._pool` access, no driver import, and no `conn.fetch`
  anywhere outside `mnemos/persistence/`: the ABC-first ratchet guard
  (`scripts/check_abc_first_guard.py`, baseline
  `tests/abc_first_baseline.json`) is untouched by this feature, and
  the new domain module is pure Python over row mappings.
- `docs/BACKEND_PARITY.md` is **not** regenerated by this slice: no
  capability row changes, because no repository surface changes. If a
  follow-up job adds an ABC method (bulk claim fetch, offset/keyset
  window paging — open question 1), that job implements it on all six
  engines and regenerates the matrix in the same change.

Per-engine behavior summary — identical pack bytes on every engine:

| Engine | Read path | Write path | Engine-specific absorption |
|---|---|---|---|
| sqlite | `list_records` + claim/source reads (bundled driver) | `replace_record` | none beyond the repository layer |
| postgres | same, via the Postgres repository | same | same |
| mysql | same, via the MySQL repository | same | collation-neutral sorting done in Python (3.2) |
| mariadb | same, via the MariaDB repository | same | same as mysql |
| oracle | same, via the Oracle repository | same | `Decimal`/datetime normalization in Python (3.2, 3.8) |
| db2 | same, via the Db2 repository | same | same as oracle |

**Engines and proof.** The six-engine claim is proven the way every
storage-adjacent capability in this repo is proven: a contract suite
under `tests/persistence` parametrized over the engines, each arm
gated on its DSN env var (sqlite always runs; postgres, mysql, mariadb,
oracle, db2 run when `MNEMOS_TEST_POSTGRES_DSN`,
`MNEMOS_TEST_MYSQL_DSN`, `MNEMOS_TEST_MARIADB_DSN`,
`MNEMOS_TEST_ORACLE_DSN`, `MNEMOS_TEST_DB2_DSN` are set and skip with a
reason naming the variable otherwise), plus fake-based unit tests that
run everywhere without a server.

## 4. Failure semantics and error hygiene

Every refusal is a typed reason code plus a bounded message; messages
name the setting, the bound and the measured value, and never name
another tenant's records, internal paths, or connection details. The
vocabulary, fixed by this design:

- Export rejections: `scope_denied` (namespace fence), `pack_too_large`
  (measured bytes reported), `name_collision`, `unknown_format`
  (import side), `capability_missing` (backend does not advertise the
  compiled-record layer).
- Per-record skips, counted in the envelope's accounting:
  `unservable_state`, `stale`, `vault_namespace`, `permission_denied`,
  `permission_unreadable`, `source_vaulted`, `entry_too_large`.
- Import outcomes per record: `imported`, `conflict_skipped`,
  `refused` (with the validation reason); batch-level rollback is
  reported, and a refused import writes nothing.
- Verify drift codes: `missing_entry`, `extra_file`, `hash_mismatch`,
  `digest_mismatch`, `unsafe_name`, `unknown_format`.

Validation precedes every side effect: an export writes no file unless
the whole pack will honor the bounds; an import writes no row unless
every envelope field, hash and name validates first. Each transport
maps the domain errors onto its native shape (REST status codes and
detail, MCP result dictionaries with `found: false` for scope problems,
CLI exit codes with the reason on stderr) without inventing a second
vocabulary.

## 5. Test plan and the contract suite

Per the repository's testing conventions: contract tests under
`tests/persistence` that run on every engine whose DSN env var is set
(the `test_model_registry_contract.py` pattern), plus fake-based unit
tests that run everywhere.

1. **Fake-based unit suite** — `tests/test_agent_pack_export.py` (runs
   everywhere, no server, no database):
   - determinism: two builds of the same fixture corpus are
     byte-identical; sort order is canonical (a fixture inserted in
     reverse slug order exports in canonical order); no wall-clock or
     random value appears in any file;
   - normalization: canonical instant forms for each driver-native
     type shape (str, datetime, Decimal-backed), canonical confidence
     rendering, canonical re-serialization of stored documents;
   - name safety: the `/`→`__` mapping, reserved names (case variants,
     with and without extension), length bound, traversal rejection,
     collision resolution, bounded fallback, containment check;
   - bounds: every table boundary in section 3.6 (at-cap passes,
     one-over refuses with the reason and the measured size), window
     truncation flag, import preflight refuses before writing;
   - gates: each section 3.3 gate, including fail-closed permission
     evaluation and skip counting;
   - tiers: each tier's exact content; tier 0/1 issue no claim reads
     (counted on a fake repository);
   - manifest: digest construction (strip/canonicalize/hash), the two
     hash layers, ordering; verify detects each drift code;
   - templates: fixed section order, LF endings, single trailing
     newline, no trailing whitespace.
2. **Per-engine contract suite** —
   `tests/persistence/test_agent_pack_export_contract.py`, parametrized
   over the six engines, each arm gated on its DSN env var following
   `test_pinakes_tiered_read_contract.py` (sqlite always; the other
   five skip with a reason naming the variable):
   - byte-identical double export of the same fixture corpus;
   - every gate of section 3.3 on live rows (vault namespace,
     cross-namespace refusal, unservable states, stale marker, private
     document allow/deny/skip, malformed document skip, vaulted-source
     skip);
   - tier content per engine, including identical entry bytes against
     the golden rendering;
   - name safety on live slugs (including `/`-bearing slugs and
     colliding slugs);
   - manifest hashes and digest recomputed from the exported files;
   - the full import round trip: export → import → re-export →
     byte-identical entries and matching `slug`/`content_hash` tables,
     the documented revision difference asserted, double-import
     conflict skip, tampered-hash refusal with nothing written;
   - the capability gate: a backend that does not advertise
     `pinakes_records` answers the capability error.
   Live-database fixtures follow the existing compiled-records suite:
   every created row is removed in a `finally`, namespaces are reset
   before and after each test, and the suite never overrides
   `MNEMOS_EMBEDDING_DIM` against a live DSN.
3. **Surface tests** — route tests with a fake backend (export/import/
   verify shapes, status codes, the 413 over-cap shape, the 403/400
   scope shapes matching the read verb), MCP tool tests (inline bound,
   `oversized`, `found` semantics, write-tool flag), CLI tests (exit
   codes, offline verify, reason on stderr).
4. **Hygiene** — `ruff check --fix && ruff format` clean; the relevant
   modules run before and after with failures not growing; the ABC-first
   ratchet guard passes untouched (`python3
   scripts/check_abc_first_guard.py`); `docs/BACKEND_PARITY.md` is not
   regenerated because no surface changes (the generator is re-run only
   if a follow-up job adds an ABC method).

## 6. Rollout

- **No feature flag.** The export is additive and read-only, governed
  by the same capability gate as the read verb; a deployment that never
  calls it behaves exactly as today. The import rides the existing
  write gate and writes records only in the `compiled` state, so it
  cannot change what any read surface serves without the review
  lifecycle running first.
- **Docs on ship:** `docs/PINAKES.md` roadmap row 6.3 moves 📋 → 🔨 →
  ✅ as the jobs land; the internal punch list status moves
  queued → dispatched → merged (the `.md` is regenerated from the
  JSON); `docs/MCP_TOOLS.md` gains the two tools; a CHANGELOG line
  accompanies each shipped slice.
- **Ordering:** the jobs below are ordered so each is independently
  testable and revertible; J2–J3 are the engine-bound bulk and follow
  the ABC-first rule (no new SQL in this slice; a job that discovers it
  needs a new ABC method stops and is rescheduled as a six-engine job
  with a matrix regeneration).

## 7. Open questions

Things this design could not settle; each needs an operator or
follow-up-job decision before the related slice ships:

1. **Completing a truncated pack.** `list_records` has no
   offset/keyset, so a window-exhausted export cannot be continued by
   a follow-up call except by narrowing the state filter. Settling this
   needs a new ABC method on all six engines (offset or keyset paging,
   or a dedicated export listing), a decision on what "the window"
   means under concurrent recompiles (the fence reads are
   read-committed per row), and a parity-matrix regeneration. Deferred
   to a follow-up job; the first slice reports `truncated` honestly.
2. **MCP delivery of large packs.** Whether to build a server-side pack
   snapshot store (the MPF v0.3 pattern) so MCP can fetch entries by
   path in bounded chunks. The first slice inlines only under the MCP
   bound and points at the CLI/REST path otherwise.
3. **Permission-document vocabulary ownership.** The evaluator in
   section 3.3 is pinned to the stored document shape the compiled-
   records contract fixtures use (`scope` + `principals`). The compiler
   layer (V8-P03) is still landing; whether the evaluator lives in the
   pinakes domain or in a shared permission module, and whether the
   compiler finalizes a wider vocabulary, must be settled before the
   import surface ships.
4. **Staleness visibility inside entry bytes.** An agent holding a pack
   offline cannot tell, from entry files alone, that a record was
   rebuilt later (revision and state live in the manifest only). An
   alternative is a manifest copy inside `entries/`; that complicates
   the round-trip byte-identity, so it is unsettled.
5. **Signing the pack.** Whether the format should reserve a signature
   field over the pack digest (agent identity, V8-O08, or the audit
   chain) so an importer can verify the artifact's provenance. Reserving
   a field changes the canonical manifest shape, which is a format-
   version decision; this slice reserves nothing.
6. **Deterministic zip transport.** Whether file-aware agents consume
   archives more often than directories; a deterministic zip (fixed
   entry order, fixed epoch timestamps) is a small addition but was
   deferred to keep the first slice's surface minimal.
7. **A token-budgeted pack variant.** The read verb cuts records under
   a token budget and names the cuts. Whether an export should offer
   the same budget semantics (with a cut list in the envelope) or stay
   byte-bounded only is unsettled; this slice has no token budget.

## 8. References

- `mnemos/persistence/base.py` — `CompiledRecordRepository` (the ABC
  this feature reads and writes through), `COMPILED_RECORD_STATES`,
  `require_pinakes_records`, `StaleContentHash`.
- `mnemos/domain/pinakes/tiered_read.py` — the V8-P04 read verb: tier
  vocabulary, entry shapes, scope fence, servable states.
- `mnemos/domain/pinakes/agent_pack.py` — the shipped domain module:
  export builder, verify, import and the size bounds (V8-P10 J1–J3).
- `mnemos/api/routes/pinakes.py` — the existing read route whose fence,
  redaction and framing gates the export mirrors, plus the shipped
  `/v1/pinakes/packs/export`, `/packs/import` and `/packs/verify` routes.
- `mnemos/mcp/tools/pinakes.py` — the MCP tools `export_agent_pack` and
  `import_agent_pack`; documented in `docs/MCP_TOOLS.md`.
- `mnemos/tools/agent_pack.py` and the `agent-pack` CLI group in
  `mnemos/cli/main.py` — `export`, `verify` (offline) and `import`.
- `mnemos/persistence/visibility.py`, `mnemos/api/read_policy.py`,
  `mnemos/core/secret_detection.py` — the visibility model the export
  reuses (root bypass, vault subtraction, redact-at-retrieval).
- `mnemos/domain/pinakes/__init__.py` — `normalize_slug`, the slug
  grammar the safe-name mapping derives from.
- `docs/ID_EGO_ARCHITECTURE.md` — sections 3–6: the compiled record,
  lifecycle, staleness, reads.
- `docs/PINAKES.md` — roadmap row 6.3 (this feature, now shipped), the
  P6 roadmap slice and the locked
  design decisions (derived-not-authoritative; one MCP front-end).
- `docs/MCP_TOOLS.md` — the `export_agent_pack` and `import_agent_pack`
  tool rows (parameters, write-tool flags, examples).
- `docs/design/mpf-v0.3-resumable-export.md` — the snapshot/cursor
  pattern and the honest-consistency-note convention this design
  follows for the truncation flag.
- `docs/design/AGENT_IDENTITY.md` — house style for a V8 design
  document (numbered sections, per-engine persistence notes, test plan,
  job decomposition).
- `docs/BACKEND_PARITY.md` — the `compiled_records` row (all six
  engines advertise the surface this feature consumes).
- Internal punch list — row V8-P10 (merged).
- `docs/ledger/entries/v8-p10-agent-pack-export-index-and-entry.json` —
  the ledger entry this design answers.

## 9. Implementation jobs

Sizes: S (≤ half day), M (1–2 days), L (3–5 days). Ordered; each job
lists its files, the engines it touches, and the tests that prove it.

| Job | Scope | Size | Depends on |
|---|---|---|---|
| J1 | Domain core: selection gates, canonical normalization, entry templates, safe-name mapping, manifest + digest, bounds, verify — pure Python over ABC row mappings | M | — |
| J2 | Read path wiring: export builder over `require_pinakes_records`, redaction/framing gates, REST export route, capability gate, skip accounting | M | J1 |
| J3 | Import + round trip: fenced `replace_record` writes, validate-before-write, batched transactions, per-record outcomes, verify preflight | M | J1 |
| J4 | MCP + CLI surfaces: two MCP tools, `docs/MCP_TOOLS.md` rows, `agent-pack` CLI group, tool module | S | J2, J3 |
| J5 | Docs and changelog: roadmap/punch-list status, CHANGELOG lines, cross-links | S | J2, J3, J4 |

All five jobs are merged on master: J1 `d8644647a`, J2 `dc9dc5d73`,
J3 `de758cb1f`, J4 `b8d6e0576` (follow-ups `1dd851bd7`, `123990c0e`),
J5 with the documentation and changelog status update. The punch-list
row V8-P10 is `merged` and PINAKES row 6.3 is shipped.

**J1 — domain core** (`mnemos/domain/pinakes/agent_pack.py`, new;
bounds constants in `mnemos/core/config.py` env layer). Engines: none
directly — pure functions over row mappings. Tests:
`tests/test_agent_pack_export.py` (fake-based, runs everywhere): the
§5 item 1 suite in full — determinism, normalization, name safety,
bounds, gates, tiers, manifest/digest, verify drift codes, template
hygiene.

**J2 — read path wiring** (`mnemos/domain/pinakes/agent_pack.py`;
`mnemos/api/routes/pinakes.py` gains the export route; reads only
through `require_pinakes_records`). Engines: all six (sqlite, postgres,
mysql, mariadb, oracle, db2) via the existing `compiled_records`
repository — no new SQL, no facade change, no migration. Tests:
`tests/persistence/test_agent_pack_export_contract.py` (per-engine DSN
arms, sqlite always) — double-export byte-identity, every gate, tier
content, live name safety, manifest recomputation; fake-backend route
tests for shapes and status codes.

**J3 — import + round trip** (`mnemos/domain/pinakes/agent_pack.py`;
import and verify routes in `mnemos/api/routes/pinakes.py`; writes only
through the existing fenced `replace_record`). Engines: all six via the
existing repository write path. Tests: contract-suite round-trip cases
per engine arm (export → import → re-export → byte-identical entries;
conflict skip; tampered-hash refusal with nothing written); fake-based
unit cases for batch rollback and per-record outcomes.

**J4 — MCP + CLI surfaces** (`mnemos/mcp/tools/pinakes.py`;
`docs/MCP_TOOLS.md`; `mnemos/cli/main.py` `agent-pack` group;
`mnemos/tools/agent_pack.py`, new). Engines: none directly — transports
over J2/J3. Tests: MCP tool tests (inline bound, `oversized`,
`found`, write-tool flag), CLI tests (exit codes, offline verify,
reason on stderr), `docs/MCP_TOOLS.md` consistency with the tool
registry.

**J5 — docs and changelog** (`docs/PINAKES.md` row 6.3;
the internal punch list; `CHANGELOG.md`;
cross-links from this document to the shipped modules). Engines: none.
Tests: none (documentation); `docs/BACKEND_PARITY.md` is regenerated
only if J2/J3 turned out to need an ABC method, which this design
forbids silently — that is a stop-and-reschedule decision, not a job
side effect.

Total: ~3 M + 2 S. J2–J3 are the engine-bound bulk; J1 is the pure
core both depend on; J4 and J5 are thin. Every job is independently
revertible: removing J2–J4 leaves J1's pure module and its unit suite
harmless, and removing the routes leaves the CLI and MCP tools (J4)
unable to reach a server, which their tests detect.
