# Audit Chain — Operator Guide

**Schema migrations**: `mnemos/db_migrations/migrations*/0029_memory_audit_chain.sql`
and `0030_memory_audit_roots.sql` (PostgreSQL, Oracle, Db2), plus
`mnemos/db_migrations/migrations_sqlite/migrations_v6_2_audit_chain_sqlite.sql`.

---

## What it does

Cryptographically verifiable signed audit entries for the mutation paths listed below. Per-memory linear chain via `prev_entry_hash`; per-window Merkle tree across the global write log, sealed by a periodic worker.

| Component | Module / file |
|---|---|
| Crypto primitives (Ed25519, HKDF, JCS, Merkle) | `mnemos/audit/crypto.py` |
| Entry builder (signed payload, chain linkage) | `mnemos/audit/writer.py` |
| Route-handler bridge (mem_id<->bytes, write_audit_entry) | `mnemos/audit/route_helper.py` |
| Repository protocol | `mnemos/persistence/base.py::AuditChainRepository` |
| Postgres impl | `mnemos/persistence/postgres.py::PostgresAuditChainRepository` |
| SQLite impl | `mnemos/persistence/sqlite.py::SqliteAuditChainRepository` |
| Oracle impl | `mnemos/persistence/oracle.py::OracleAuditChainRepository` |
| Db2 impl (subclasses Oracle) | `mnemos/persistence/db2.py::Db2AuditChainRepository` |
| Sealer worker | `mnemos/workers/audit_sealer.py::AuditSealer` |
| Route wiring (create / update / delete) | `mnemos/api/routes/memories.py` |
| Federation replicate-op wiring | `mnemos/domain/federation.py::_store_memories` |
| HTTP endpoints | `mnemos/api/routes/audit.py` |

---

## Coverage and transaction policy

`MNEMOS_AUDIT_CHAIN=required` makes an audit append a prerequisite for the covered mutation to commit. Missing signing secrets, missing backend repositories, malformed payloads and append failures roll back the caller transaction. `on` keeps best-effort behavior: audit-local errors (constraint violations, signing failures, encoding errors) are logged and isolated with a savepoint so the data transaction continues. However, transaction-fatal errors (deadlocks, lock timeouts, aborted-transaction states) are NOT swallowed in `on` mode: these errors mean the server already rolled back the transaction, so continuing would commit orphan audit rows and lose data. In both modes, transaction-fatal errors cause the entire transaction to fail. The runtime default is disabled; a fresh installer run on a systemd host turns it on (see [New installs](#new-installs)).

Covered paths include API create/update/bulk-create/delete, document import, exact deduplication, PERSEPHONE archive/restore/sweeps, version revert and branch merge into main, deletion-request soft/hard/restore operations, federation replica mutations, CHARON import (MIF bundle), and MORPHEUS phase operations (consolidate/synthesise). Lifecycle audit entries use the same transaction as the memory mutation. A source journal event and a receiver cursor also roll back on required-audit failure.

This is not a database-wide write interceptor. Direct SQL remains uncovered by the signed chain. Required mode enforces participating paths; it does not make those other paths audited. All six engines (PostgreSQL, SQLite, Oracle, Db2, MySQL, MariaDB) have audit repositories. Db2 emits native SQL (`?` positional binds, `FETCH FIRST n ROWS ONLY`, `CURRENT TIMESTAMP`) that works on both the compat and native cursor dialects.

The signed payload contains ID, content, category, subcategory, metadata and an embedding hash, and (payload version 2, see [Payload versions](#payload-versions)) the owner, namespace and permission mode of the memory. It does not attest every lifecycle column. Driver JSON/list vectors are normalized to little-endian float32 bytes before hashing. Signed hashes retain no recoverable deleted content, but audit identifiers and signatures remain after deletion.

## Configuration

Enable best-effort signing with `on`, or require covered mutations to be audited with `required`:

```bash
export MNEMOS_AUDIT_CHAIN=required
export MNEMOS_AUDIT_ROOT_PRIVKEY="$(python -c 'import os, base64; print(base64.b64encode(os.urandom(32)).decode())')"
```

`MNEMOS_AUDIT_CHAIN` accepts `off` (the runtime default), `on` and `required`. The
boolean spellings `1` / `true` / `yes` mean **on** and `0` / `false` / `no`
mean **off**, so an operator who writes `MNEMOS_AUDIT_CHAIN=1` gets an
audited deployment rather than a silently disabled one. An unrecognised
value logs a warning naming the accepted values and is treated as `off`.

Set `MNEMOS_REQUIRE_AUDIT_CHAIN_KEY=YES` to refuse API startup when the
chain is enabled but `MNEMOS_AUDIT_ROOT_PRIVKEY` is missing or invalid.
Without this opt-in, startup emits a warning and `/v1/audit/health` reports
`chain_configured: true`, `chain_enabled: false`, and a `chain_error` so a
best-effort deployment remains available without claiming the chain is
operational.

The root privkey is loaded at sealer init via
`mnemos.audit.crypto.load_root_keypair`. The API validates it independently at
startup and in `/v1/audit/health`; an unset or malformed value warns by default
or fails startup when `MNEMOS_REQUIRE_AUDIT_CHAIN_KEY=YES`.

`MNEMOS_SESSION_SECRET` is shared with the existing session-cookie path — already mandatory when auth is in use. Per-writer Ed25519 keys derive from `(session_secret, writer_id)` via HKDF-SHA256.

---

## New installs

`python -m mnemos.installer` turns the chain on for a NEW install and leaves
every existing install alone.

- **Fresh** means the installer found no trace of an earlier install before it
  wrote anything: no `config.toml` (at the configured path, in the repo or in
  `/etc/mnemos`), no service env file or unit, no repo `.env`, no SQLite
  database at the configured path, and, for a server profile, no database of
  that name on the local PostgreSQL. An externally managed database (a DSN
  setting, or `MNEMOS_CREATE_DB=false`), a remote or unreadable database, and
  any path or state the installer cannot read all count as an existing install.
  `--upgrade` never changes audit settings.
- On a fresh install on a systemd host with the service enabled, the installer
  generates, once, from the operating system random source, the root signing
  key (`MNEMOS_AUDIT_ROOT_PRIVKEY`) and a session secret
  (`MNEMOS_SESSION_SECRET`, from which the per-writer signing keys derive),
  and writes them with `MNEMOS_AUDIT_CHAIN=on` to the service env file
  (`/etc/mnemos/mnemos.env`, the file the unit loads with `EnvironmentFile=`).
  The values are staged in a mode 0600 file, installed root-owned with mode
  0640 (readable by the service group), and are never printed or logged.
  Nothing is written to `config.toml`: the chain is configured from the
  environment only.
- Installs that do not load that env file (service not created, no systemd, or
  macOS launchd) are not switched on, because the key could not reach the
  process. Set the variables yourself there.
- Setting any of `MNEMOS_AUDIT_CHAIN`, `MNEMOS_AUDIT_ROOT_PRIVKEY`,
  `MNEMOS_REQUIRE_AUDIT_CHAIN_KEY` or `MNEMOS_SESSION_SECRET` in the
  installer's environment means you decided: the installer then generates and
  writes nothing for the chain.
- Re-running the installer never replaces an existing key: a rewrite of the
  service env file carries over its audit lines, and refuses to rewrite when
  the file exists but cannot be read.
- To opt out, set `MNEMOS_AUDIT_CHAIN=off` before installing, or change the
  line in the env file and restart. `off` stays the behavior of any
  install made before this default.

Keep the generated values: entries signed with a key cannot be verified
without it, so back up `/etc/mnemos/mnemos.env` with your other secrets.

### Write cost (SQLite)

Measured with `scripts/bench_audit_chain_latency.py` (Python 3.13.5, x86_64
Linux, SQLite on local SSD, `--writes 2000 --warmup 50`, two consecutive runs).
Each write is one transaction: insert a memory row, then the audit hook. The
script checks that every write produced a signed chain row.

| Mode | Mean ms/write | Median | p95 | Writes/s |
|---|---|---|---|---|
| off | 2.232 / 2.215 | 2.156 / 2.134 | 3.106 / 3.114 | 448.0 / 451.5 |
| on | 2.658 / 2.647 | 2.572 / 2.517 | 3.613 / 3.662 | 376.1 / 377.7 |

The chain adds about 0.43 ms per write on this host (about 19 percent of this
transaction). The host was not idle (load average near 4 to 5 on another
workload), so treat the figures as indicative. PostgreSQL, MySQL, MariaDB,
Oracle and Db2 are not measured.

---

## Running the sealer

The sealer is a periodic asyncio loop. One `AuditSealer` owns exactly one task
(`sealer.run()` starts it, `sealer.aclose()` stops and drains it); every
supported entry point goes through that object, so a deployment cannot end up
with two sealers sharing one process by accident.

### Embedded in the mnemos-api process (default)

The API lifespan registers the worker automatically
(`mnemos/api/lifecycle_hooks.py::_audit_sealer_worker`, registered as
`audit_sealer_worker`). It starts only when all of the following hold:

- `MNEMOS_AUDIT_CHAIN` is `on` or `required`;
- the general worker switch (`worker.enabled`) is not off and
  `MNEMOS_AUDIT_SEALER_ENABLED` does not disable the service
  (`services.audit_sealer_worker`);
- the active backend exposes an `audit_chain` repository;
- `MNEMOS_AUDIT_ROOT_PRIVKEY` loads (fail-loud only with
  `MNEMOS_REQUIRE_AUDIT_CHAIN_KEY=YES`, otherwise the worker reports
  `unavailable` and the API keeps serving).

On shutdown the lifespan cancels the tracked task; the worker stops the loop and
drains it, so nothing is left half-written. A cancelled window either commits or
rolls back — never half-applies.

```python
from mnemos.workers.audit_sealer import AuditSealer

sealer = AuditSealer(backend, window_seconds=60, batch_size=1000, poll_interval=60)
task = sealer.run()          # owned background task
...
sealer.stop()
await sealer.aclose()        # drain; cancels only if still running
```

### Standalone service (separate process, or HA replicas)

Run the same worker without the API:

```bash
mnemos worker audit-sealer --window-seconds 60 --batch-size 1000 --poll-interval 60
# equivalent: python -m mnemos.workers.audit_sealer
```

It honors exactly the same configuration as the embedded worker: unless
`MNEMOS_AUDIT_CHAIN` is `on` or `required`, it starts nothing (any existing
signed entries remain unsealed until a later sealer runs), and a missing root
key is a startup error.

Seal cadence is read from `MNEMOS_AUDIT_SEALER_WINDOW_SECONDS`,
`MNEMOS_AUDIT_SEALER_BATCH_SIZE` and `MNEMOS_AUDIT_SEALER_POLL_INTERVAL`
(defaults 60 / 1000 / 60), so the embedded worker and the standalone service
can be tuned from one place; the CLI flags override them for a single run.

Run N instances against the same Postgres / Oracle / Db2 / MySQL / MariaDB
backend for HA — the claim path takes a row lock, so only one sealer commits any
given window. On SQLite (single writer) run exactly one sealer per database:
the standalone service holds an exclusive advisory lock on
`<db>.audit-sealer.lock` next to the database file and refuses to start a second
one; the fence is the advisory lock, so the marker file may be left in place
after a clean exit and its presence alone does not mean a sealer is running. If
the marker cannot be created (for example a read-only database directory) the
service stops with an error naming the path. Do not run the embedded worker and
the standalone service against the same SQLite file at the same time.

---

## HTTP endpoints (all require bearer-token auth)

### `GET /v1/audit/pubkey`

Returns the per-instance root Ed25519 public key. Optionally returns a per-writer pubkey when `?writer_id=<id>` is set:

```bash
curl -H "Authorization: Bearer $TOKEN" http://mnemos:5002/v1/audit/pubkey
# {"root_pubkey":"<base64>","algorithm":"Ed25519"}

curl -H "Authorization: Bearer $TOKEN" 'http://mnemos:5002/v1/audit/pubkey?writer_id=alice'
# {"root_pubkey":"<b64>", "writer_id":"alice", "writer_pubkey":"<b64>", "algorithm":"Ed25519"}
```

503 when `MNEMOS_AUDIT_CHAIN` is off. 400 when `writer_id` is empty.

### `GET /v1/audit/proof?memory_id_str=mem_xxx`

Returns the chain head for one memory: entry_id, op, signature, payload_hash, signed_at, prev_entry chain, plus sealed-window metadata (global_root, global_seq) when stamped:

```bash
curl -H "Authorization: Bearer $TOKEN" \
  'http://mnemos:5002/v1/audit/proof?memory_id_str=mem_1779637500000_abc123'
```

Replicas use this to look up the containing root in `memory_audit_roots`.

**Tenant scoping (CF-22).** The audit chain is keyed by memory id, not by
tenant, so the endpoint resolves the memory first under the standard read
visibility predicate (`VisibilityFilter.for_read` — the same one behind
`GET /v1/memories/{id}`). A memory the caller cannot read returns the
**same 404** as a memory that does not exist:

```
no audit entries for memory_id=<id>
```

so the response is not an existence oracle across tenants. `root` bypasses
the predicate, and — mirroring the `GET /v1/memories/{id}` explicit-fetch
contract — may fetch the proof of a vault-namespace memory by exact id,
while the vault stays subtracted for every non-root caller. Archived
memories remain provable by their owner. A soft-deleted memory is invisible
to everyone, `root` included: its proof is an operator job, not an API
surface, and keeping it readable would re-open the oracle through the
delete path.

### `GET /v1/audit/lineage?memory_id_str=mem_xxx`

Verifies the lineage of one memory end to end and returns a structured
report. Read-only: no row is locked and nothing is written. Also
available as `mnemos audit verify-lineage MEMORY_ID` (exit 1 when the
lineage does not verify) and as the MCP tool `verify_memory_lineage`.

```bash
curl -H "Authorization: Bearer $TOKEN" \
  'http://mnemos:5002/v1/audit/lineage?memory_id_str=mem_1779637500000_abc123'
# {
#   "memory_id": "mem_1779637500000_abc123",
#   "verified": true,
#   "failures": [],
#   "warnings": ["entries_not_yet_sealed"],
#   "chain":    {"status": "ok", "length": 3, "complete": true, "entries": [...]},
#   "merkle":   {"status": "ok", "sealed_entries": 2, "unsealed_entries": 1, "windows": [...]},
#   "origin":   {"status": "ok", "signed": true, "origin": {"kind": "url", "ref": "..."}},
#   "current_state": {"status": "matches_head", "payload_version": 2},
#   "versions": {"status": "ok", "branch": "main", "count": 3, "first": 1, "last": 3, "gaps": []}
# }
```

Four independent checks, plus the trust comparison behind the verdict:

| Section | What is checked |
|---|---|
| `chain` | Walks the memory's chain from the newest entry back to the first. Every entry's signature must verify (payload version 1 or 2) and every entry must name the hash of the entry before it. Every entry's stored writer key is compared against the key derived from the deployment's session secret for that writer id; an entry signed under another key fails with `entry_writer_untrusted`. |
| `merkle` | For every sealed entry: the window's Merkle root recomputes from its leaves, an inclusion proof for the entry verifies against it, and the stored root signature verifies against the current audit root key. A window sealed by another key fails with `merkle_root_signed_by_foreign_key`. Unsealed entries are reported as pending. |
| `origin` | When the memory carries an `origin` block: the head entry's signed payload covers the row as stored now, so the origin is attested by a signature. `absent` when there is no origin. |
| `versions` | Version numbers on the `main` branch are contiguous: no gaps, no duplicate version numbers. |
| `trust` | Names every writer key and every seal signer the report compared and whether each matched the deployment's keys. Informational: the verdict already fails through `chain`/`merkle` when a comparison fails. |

A report whose chain is longer than 5000 entries is bounded, not
unusable: the newest 5000 entries are walked and reported, `chain`
carries `"truncated": true`, and `chain_too_long` is both a failure
(the lineage did not verify) and a warning (the walked part is still
shown) so operators see what was checked. Each entry's signature is
verified once on the chain walk and the result reused for the Merkle
leaves; each window's inclusion proofs are built once per window and
reused for its entries.

`verified` is true when no check failed — meaning every entry
signature verifies under the deployment's writer keys, every entry
links to the entry before it, every sealed window verifies against
the current root key, the stored row still hashes to the head payload
hash, the origin (when present) is covered by that signature, and the
version history has no gaps or duplicates. The row check is a failure,
not a warning: a chain that is otherwise intact but whose stored row
(content or permission mode) was edited without a new audit entry
fails with `current_row_differs_from_head_payload`, because the valid
signature no longer covers the row as stored. `verified` does not
claim the content is true, the origin reference is itself genuine, or
that no entries were removed from the END of the chain (the newest
stored entry is taken as the head).

`verified` is true when no check failed. A lineage that does not verify
is still a 200; read `failures`. `?entries=false` omits the per-entry
listing. Visibility is the same as `/v1/audit/proof` (404 when the
memory is not readable by the caller).

Failure codes: `chain_absent`, `entry_signature_invalid`,
`entry_writer_untrusted`, `chain_link_broken`, `chain_entry_missing`,
`chain_entry_of_another_memory`, `chain_cycle`, `chain_too_long` (more
than 5000 entries), `merkle_root_mismatch`,
`merkle_entry_not_in_window`, `merkle_inclusion_invalid`,
`merkle_root_record_missing`, `merkle_root_signature_invalid`,
`merkle_root_signed_by_foreign_key`,
`current_row_differs_from_head_payload`,
`origin_malformed`, `origin_not_covered_by_head_signature`,
`version_gap`.

Warning codes (do not fail the report on their own):
`entries_not_yet_sealed`, `current_row_differs_from_head_payload`
(also a failure, kept as a warning so older readers still see it),
`window_sealed_by_another_root_key` (kept for compatibility; a foreign
seal now fails through `merkle_root_signed_by_foreign_key`),
`root_key_not_loaded`,
`version_history_does_not_start_at_one`, `chain_too_long` (also a
failure; marks the report as truncated).

Limits: the report takes the newest stored entry as the head, so it
cannot show that newer entries were removed from the end of a chain; a
memory written while the chain was off reports `chain_absent`; a
soft-deleted memory is not readable through this route.

### `POST /v1/audit/receipt/verify`

Checks a signed recall receipt (the optional `receipt` of a search
response, see [RECALL_RECEIPTS.md](RECALL_RECEIPTS.md)) against this
instance's root key. Body: `{"receipt": {...}, "results": [...]}`;
`results` is optional. Stateless and read-only. 503 when the chain is off
or the root key is not loaded.

### `GET /v1/audit/health`

Per-backend audit-chain health snapshot. Use for operator dashboards + alerts:

```bash
curl -H "Authorization: Bearer $TOKEN" http://mnemos:5002/v1/audit/health
# {
#   "chain_configured": true,
#   "chain_enabled": true,
#   "chain_error": null,
#   "backend_has_audit_chain": true,
#   "total_entries": 12453,
#   "unsealed_count": 7,
#   "oldest_unsealed_signed_at": "2026-05-24T18:32:01.123456+00:00",
#   "sealed_root_count": 412,
#   "last_sealed_at": "2026-05-24T18:33:00.456789+00:00",
#   "oldest_unsealed_age_seconds": 84.3
# }
```

Returns the snapshot with `chain_enabled=False` when the env var is off or a
signing key is unusable, while `chain_configured` preserves the requested flag
state and `chain_error` explains a broken configuration. The tables remain
inspectable in either case. Returns 503 if a backend exposes no `audit_chain`
repository (all six shipped backends — PostgreSQL, SQLite, Oracle, Db2,
MySQL, and MariaDB — implement `AuditChainRepository`).

**Recommended alerts:**

| Metric | Threshold | Severity |
|---|---|---|
| `oldest_unsealed_age_seconds` > 300 (5 min) | sealer wedged or sealer worker not running | warning |
| `oldest_unsealed_age_seconds` > 1800 (30 min) | sealer disk/auth failure | page |
| `unsealed_count` growth rate > sealer batch rate | sealer falling behind write traffic | warning; bump `batch_size` |
| `sealed_root_count` stops increasing for > 5 min while `unsealed_count` > 0 | sealer halted | page |
| `chain_enabled` flips false unexpectedly | env config drift / restart with missing env | warning |

### `GET /v1/audit/inclusion_proof?entry_id=<hex>`

Returns a full Merkle inclusion proof for one sealed entry — sibling-hash path from the entry's leaf up to the published global_root:

```bash
curl -H "Authorization: Bearer $TOKEN" \
  'http://mnemos:5002/v1/audit/inclusion_proof?entry_id=08aa20ae...d92'
# {
#   "entry_id": "08aa20ae...",
#   "leaf_hash": "<hex sha256(entry_id||signature)>",
#   "leaf_index": 2,
#   "window_size": 5,
#   "global_root": "<hex>",
#   "global_seq": 3,
#   "proof": [
#     {"sibling": "<hex>", "position": "R"},
#     {"sibling": "<hex>", "position": "L"},
#     {"sibling": "<hex>", "position": "R"}
#   ]
# }
```

422 when entry is not yet sealed (sealer hasn't claimed its window). 404 when entry_id unknown.

Verifier-side using stdlib:

```python
from mnemos.audit.crypto import verify_inclusion

ok = verify_inclusion(
    leaf=bytes.fromhex(response["leaf_hash"]),
    proof=[(bytes.fromhex(p["sibling"]), p["position"]) for p in response["proof"]],
    expected_root=bytes.fromhex(response["global_root"]),
)
```

---

## What gets audited

| Operation | Write path | op = |
|---|---|---|
| Create | `POST /v1/memories` | `"create"` |
| Update | `PATCH /v1/memories/{id}` | `"update"` |
| Delete | `DELETE /v1/memories/{id}` | `"delete"` |
| Federation replicate (inbound) | `_store_memories` in federation pull | `"replicate"` |
| Archive | `POST /admin/persephone/archive/{memory_id}` | `"archive"` |

Each entry signs over: `entry_id, memory_id (16-byte SHA-256-of-mem-id-str), prev_entry_id, prev_entry_hash, op, payload_hash, writer_id, writer_pubkey, signed_at`. The signature does NOT cover `global_root`, `global_seq`, or `signature` itself — the sealer stamps those columns post-sign without invalidating the entry.

`payload_hash` covers `(id, content, category, subcategory, metadata, embedding_hash)` and, for payload version 2, `(payload_version, owner_id, namespace, permission_mode)`, and for payload version 3 also `actor`. Embedding is included as SHA-256 of its float32 bytes, not the bytes themselves, so reshipping the same memory under v6.1 F-1 `copy_embeddings` does NOT perturb the audit hash for unchanged models.

### Payload versions

The signed payload has a version, so the set of attested fields can grow without invalidating entries that were signed earlier.

| Version | `payload_hash` covers | Signed entry bytes |
|---|---|---|
| 1 | `id, content, category, subcategory, metadata, embedding_hash` | the nine columns listed above |
| 2 | version 1 plus `payload_version, owner_id, namespace, permission_mode` | the nine columns plus `payload_version: 2` |
| 3 | version 2 plus `actor` | the nine columns plus `payload_version: 3` and `actor` |

- **Version 1** is every entry signed before payload versions existed. Its canonical bytes carry no version key, so those entries verify exactly as they did when they were written and new entries chain onto them. No migration and no re-signing is needed, and the chain tables are unchanged.
- **Version 2** was written by earlier builds before payload version 3 added `actor`. The entry attests who owned the memory, which namespace it was in and its permission mode, as the audited mutation left them. An absent owner or namespace is signed as the empty string; the permission mode is signed as a plain integer (or `null` when the row has none), so the same row signs to the same bytes on every engine.
- **Version 3** is what current builds write (`CURRENT_PAYLOAD_VERSION = 3`). It adds `actor`: the agent id of the signed request that caused the mutation, or the empty string when no signed agent acted (API key, OAuth, daemon, federation). The actor is stored in the `memory_audit_chain.actor` column (migration `0085_memory_audit_actor` on SQLite, PostgreSQL, MySQL and MariaDB, `0086` on Oracle, `0089` on Db2) and is part of the signed bytes, so a stored value cannot be relabeled: an entry is rebuilt with exactly the stored actor, and a changed, erased or added value fails verification. Oracle stores the empty string as NULL, so its column is nullable and a NULL reads back as the empty string; every engine therefore treats no actor the same way.
- **Which writers record an actor.** The memory create, update, delete and bulk-create routes and the session-ingest route pass the request's agent id. The other audit writers record no actor (the empty string) until a follow-up threads the acting agent through them: admin archive and restore, document import, deduplication, Persephone, Morpheus, federation and Charon/portability import. They run from workers or take only a user id, so no signed-agent request context reaches them today.
- **An agent request is never recorded without its actor.** If the access fields cannot be established (no memory row and none supplied) a version 3 entry cannot be built, and the version 1 fallback carries no actor. For a request with an actor the write is refused with `AuditActorUnattestableError` in every audit mode (`on` as well as `required`; `write_configured_audit_entry` re-raises it instead of logging), so the mutation fails instead of landing with the agent missing; a write with no actor still falls back to version 1.
- **Older peers cannot verify version 3 entries.** A build that predates payload version 3 does not know the version and cannot verify those signatures, and a federation peer on such a build will report them as unverifiable. The same holds for a rollback to a build that predates version 3: it cannot verify entries written after the upgrade. Upgrade every peer that verifies the chain before turning the signed agent identity on, and do not roll back past this change once version 3 entries exist. Version 1 and version 2 entries are unchanged and keep verifying everywhere.
- The version number is part of both the payload hash and the signed entry bytes. An entry therefore verifies under exactly one version: a version 2 entry cannot be presented as a version 1 entry (or the reverse) without breaking its signature.
- The version is not a column. A verifier recovers it by checking the stored signature against each supported version's canonical bytes; `mnemos.audit.verified_audit_entry_from_row(row)` does this and returns the signed entry with its `payload_version`, or `None` when the row verifies under no supported version. `GET /v1/audit/proof` reports the head entry's `payload_version`.
- Where the access fields come from: a caller that holds them passes them (a delete signs the row image it locked before the mutation, because the row may be gone when the entry is written); otherwise the writer reads them from the `memories` row inside the same transaction, so the entry reflects the mutation being audited. If neither is available (no row and nothing supplied) the entry is written as version 1, which attests the content fields only, and a warning is logged.

Verifier-side, for an entry whose version is 2:

```python
from mnemos.audit import canonical_payload_hash

assert entry.payload_hash == canonical_payload_hash(
    memory_id=memory["id"], content=memory["content"], category=memory["category"],
    subcategory=memory["subcategory"], metadata=memory["metadata"], embedding=embedding_bytes,
    payload_version=2, owner_id=memory["owner_id"], namespace=memory["namespace"],
    permission_mode=memory["permission_mode"],
)
```

---

## Failure modes + recovery

| Symptom | Likely cause | Recovery |
|---|---|---|
| Sealer logs `MNEMOS_AUDIT_ROOT_PRIVKEY is unset; required when MNEMOS_AUDIT_CHAIN is on` | Env not loaded into sealer process | Set env + restart; `load_root_keypair` is loud by design |
| `[AUDIT] write_audit_entry failed for op=create memory=mem_xxx` in api logs | Backend hiccup on insert_audit_entry | In `on` mode the memory commits without that audit entry; in `required` mode the covered mutation rolls back. A sealer cannot reconstruct a missed signed entry from its hash alone. |
| 422 from `/v1/audit/inclusion_proof` | Sealer hasn't run yet for this entry | Wait one `poll_interval` cycle; entries seal in batches per `window_seconds` cadence |
| 500 from `/v1/audit/inclusion_proof` saying "computed root drift" | Sealer ↔ proof routine mismatch (bug) | File issue with the entry_id + global_root; bisect against any recent crypto-module commits |
| Federation replicas with mismatching global_root for same window | Split-brain or compromised peer | The Ed25519 root_signature on `memory_audit_roots` is the source of truth; reject peers whose pubkey doesn't match |

---

## Known limitations

1. **Schema memory_id is RAW(16)/BYTEA(16)/BLOB**, not the production string `mem_<ts>_<hex6>`. The route helper bridges via `SHA-256(memory_id_str)[:16]` (`memory_id_to_audit_bytes`). A schema refactor to a VARCHAR2(128) memory_id would let `memory_audit_chain` JOIN directly with the `memories` table without the hash bridge.

2. **JCS-lite**: production uses Python's `json.dumps(sort_keys=True, separators=(',', ':'), ensure_ascii=False)`. Bytewise identical to RFC 8785 for ASCII-only object keys (our case). Non-ASCII key surrogate-pair edge cases not handled. Swap in `rfc8785` PyPI when/if non-ASCII keys enter the canonical set.

3. **Cross-peer chain validation is passive.** The primary publishes `audit_latest_entry_id` + `audit_latest_entry_hash` per row in `/v1/federation/feed`. Replicas log primary's claimed chain head on inbound but **don't yet actively reject mismatched feeds** — hardening to halt-on-mismatch follows after the chain has been fielded at scale (risk: a transient peer bug could DoS a replica's pull loop if rejection is too aggressive).

4. **Coverage is explicit, not universal.** Archive/restore audit appends now share the mutation transaction; `required` rolls both back on append failure. CHARON import and MORPHEUS phases now write audit entries. Arbitrary SQL remains uncovered. See the coverage policy above.

---

## Testing

```bash
.venv/bin/python -m pytest tests/test_audit_crypto.py tests/test_audit_writer.py \
  tests/test_audit_sealer.py tests/test_audit_route_helper.py \
  tests/test_audit_endpoints.py tests/test_audit_merkle_proof.py \
  tests/test_audit_repo_methods.py tests/test_audit_payload_version.py -v
```

`tests/persistence/test_audit_payload_version_contract.py` runs the payload-version contract (version 2 attestation, a pre-version entry that keeps verifying, chaining across the two) on SQLite and on every engine whose `MNEMOS_TEST_*_DSN` variable is set.

For an end-to-end SQLite, sealer, and inclusion-proof example, see the usage
block in the `mnemos/audit/__init__.py` docstring.

---
