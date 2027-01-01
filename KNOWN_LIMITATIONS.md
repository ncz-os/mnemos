# Known limitations — v8.1.1

This file lists known operational caveats that aren't bugs in the strict
sense but are worth surfacing for self-hosting operators. Each entry gives
the trigger conditions and the recovery path, so a deployment that hits one
of these can be unstuck without filing an issue.

## MCP direct-database write quota is process-local

**Where:** `mnemos/mcp/tools/dag.py`.

**Trigger:** MCP tools run inside an in-process MCP server rather than
behind a REST route protected by SlowAPI middleware.

**Symptom:** REST-backed writes are covered by route-layer limits. The
direct `branch_memory` database path keeps a per-user tool guard
(`_mcp_enforce_write_rate_limit`), but that bucket is process-local, so a
deployment running several MCP processes multiplies the effective ceiling
by the process count.

**Recovery:** prefer the REST-backed MCP transport for multi-process
deployments, keep edge and API rate limits enabled, and do not expose
direct-database MCP workers to untrusted clients.

**Proper fix:** a distributed quota bucket keyed by authenticated caller
and tool name, backed by the same shared rate-limit storage as the HTTP
route limiter.

## GDPR right-to-be-forgotten — write fence and verify-loop retries

**Where:** `mnemos/persistence/deletion_fence.py`,
`mnemos/persistence/worker_lifecycle.py`, and
`mnemos/workers/deletion_request_worker.py`.

**Behavior:** A target-scope write fence is active across all six backends
(`lock_deletion_scope` + `DeletionFenceRepository.active_for_scope`) so guarded
memory, KG, journal, state, entity, and session writes order against an active
deletion sweep rather than racing the final verify pass.

If sustained concurrent writes still exhaust the bounded verify-pass attempts
during a sweep, the worker resets the request back to `status = 'confirmed'` so
the next dequeue retries automatically rather than leaving the row stuck in
`status = 'sweep_verifying'`.

**Operational notes:**
- `POST /admin/deletion-requests/{request_id}/cancel` only cancels `requested`
  or `confirmed` requests and returns HTTP 409 for `soft_deleted` or
  `hard_deleted` requests. To wipe newly written data after a deletion request
  has already completed, create a new deletion request.
- Direct manual SQL writes that bypass MNEMOS write paths are outside the
  application write fence.

## Parts of the HTTP surface still require a PostgreSQL pool

**Where:** call sites of
`mnemos.api.persistence_helpers.require_postgres_pool_or_503` and
`mnemos.api.routes._postgres_only._require_postgres_backend`.

**Symptom:** the routes below hand-roll PostgreSQL SQL against the Postgres
pool rather than going through the persistence ABC. On SQLite, MySQL, MariaDB,
Oracle and Db2 each returns **HTTP 503** with an explanatory detail. They fail
loudly, not silently.

| Module | Routes |
|---|---|
| `api/routes/admin.py` | `POST`/`GET /admin/users`; `POST`/`GET`/`PATCH`/`DELETE /admin/oauth/providers`; `GET /admin/oauth/identities` |
| `api/routes/memories.py` | `GET /v1/memories/{id}/compression-manifests`, `POST /v1/memories/rehydrate` |
| `api/routes/entities.py` | `POST`/`GET /entities`, `GET`/`PATCH`/`DELETE /entities/{entity_id}`, `POST /entities/{entity_id}/link`, `GET /entities/{entity_id}/related` |
| `api/routes/morpheus.py` | `GET /v1/morpheus/runs`, `GET /v1/morpheus/runs/{run_id}/clusters` |

`POST`/`GET /admin/users` need their own migrations first — SQLite's `users`
table has no `display_name`/`email` and requires a NOT NULL UNIQUE `username`,
and MySQL's has no `created_at`. Webhooks, KG triples, memory versions and
reverts, DAG branches/log/merge, memory restore (`?restore=true`), KRONOS
recall series, `POST /admin/morpheus/runs`, `GET /v1/morpheus/runs/{run_id}`,
and `DELETE /admin/morpheus/runs/{run_id}` route through the persistence ABC.

**Recovery:** run the `server` profile on PostgreSQL if a deployment depends on
these surfaces. Memory CRUD, search, sessions, webhooks, KG, versioning/DAG,
KRONOS, API-key admin routes, and the CHARON `/v1/export` and `/v1/import`
routes work on every backend.

**Note:** the machine-generated [docs/BACKEND_PARITY.md](docs/BACKEND_PARITY.md)
tracks capability groups at the persistence layer. It does not track which HTTP
routes bypass that layer, which is what this entry records.

## MCP tool audit persistence is best effort

**Where:** `mcp_audit_log` on all six backends.

Tool calls emit a process log and schedule a separate audit row. When the
store is unavailable or the audit queue is full, the process log remains
available.

## SQLite version snapshots cost extra statements per write (NG2-MN-019)

**Where:** `mnemos/persistence/sqlite.py::_write_version_snapshot`,
called by memory inserts and updates, MORPHEUS consolidation and rollback,
and federation consolidation.

**Symptom:** an unsuppressed write emits extra statements in the
caller's transaction. The create path (`insert_memory`) emits 6 (1
INSERT + 3 SELECTs + 1 version INSERT + 1 branch UPSERT — no gate
SELECT, since the trigger's INSERT branch snapshots unconditionally).
A versioned-field update (`update_memory`) emits 7 (1 pre-write SELECT
for the IS DISTINCT FROM gate + 1 UPDATE + 3 SELECTs + 1 version INSERT
+ 1 branch UPSERT) when main history exists. The first edit of a legacy
memory also inserts its pre-edit snapshot and advances its branch head.
A non-versioned write emits 1. The usual write costs are
pinned by `tests/test_ng2_mn_019_sqlite_versions.py`. The Postgres
equivalent fires server-side in the trigger, so it is invisible to
statement recorders — any recorder/double wrapping SQLite
`insert_memory`/`update_memory` (e.g. the emitted-SQL golden in
`tests/persistence/test_list_paging_tiebreaker_20261103.py`) sees the
extra statements unless the seed insert is wrapped in
`set_suppress_version_snapshot` inside a savepoint scope. The snapshot
and the row update share the caller's transaction, so a snapshot-write
failure rolls both back.

**Recovery:** no operator action needed; this entry exists so the
per-write cost is a known trade-off rather than an accident.

## Version snapshots on MySQL, MariaDB, Oracle and Db2 are written by the repository

**Where:** `mnemos/persistence/version_snapshot.py::VersionSnapshotMixin`,
called by memory inserts and updates, MORPHEUS consolidation and rollback,
and federation consolidation on those four backends.

**Symptom:** these engines have no snapshot trigger, so the repository
writes the version row and moves the `main` branch HEAD inside the
caller's transaction, following the same rules as SQLite (a version on
create, a version when a versioned value changes, nothing otherwise,
nothing while `set_suppress_version_snapshot` is in force). The extra
statements are visible to statement recorders, as on SQLite. Differences
that remain between engines:

- MORPHEUS consolidation and rollback and federation consolidation record
  changes to versioned fields. Consolidation pointer releases record a
  snapshot through the memory reference repository. On PostgreSQL, the
  trigger also covers direct memory writes from MORPHEUS synthesis, ordinary
  federation replica writes, and manual SQL.
- `snapshot_by` is NULL for these writes, as on SQLite. PostgreSQL fills it
  from `mnemos.current_user_id` when row-level security is enabled.
- The first versioned edit of a memory without main history records the
  pre-edit state as version 1 and the edited state as version 2. Versions
  recorded earlier by a restore or a supersession remain. PostgreSQL's
  consolidation, rollback and supersession writers record the pre-edit
  state. Other PostgreSQL updates start with the post-edit state
  when there is no main history.
- On Oracle and Db2 a legacy NULL body is recorded as `[No recorded content]`.
  The live value stays NULL until replaced. A NULL owner or namespace becomes
  `[mnemos-unresolved]` in that version column. This reserved value excludes
  the snapshot from ordinary history and exports, even with a group or ACL
  grant. Root can inspect it by version. Verify the missing values against
  records from the time of the snapshot before replacing the markers in
  `memory_versions` by version ID. Leave unverified values in place.
- Deleting a memory differs by engine: PostgreSQL records a `delete`
  version and keeps the history; SQLite removes the history with the row;
  MySQL, MariaDB, Oracle and Db2 mark the row deleted and keep the history
  without a `delete` version.
- On MySQL, updates use locking reads for the next version number and its
  parent, even when the transaction has an older read view. MariaDB with
  strict snapshot isolation can refuse a concurrent edit of the same memory
  (error 1020) before any version is written.

**Recovery:** no operator action needed.

## SQLite version-number derivation is not atomic across concurrent writers (NG2-MN-019)

**Where:** `mnemos/persistence/sqlite.py::_write_version_snapshot`.

**Symptom:** `next_num` is read with
`SELECT COALESCE(MAX(version_num), 0) + 1 FROM memory_versions WHERE
memory_id = ? AND branch = ?` and then INSERTed in a separate statement.
The repository's write transactions start with `BEGIN IMMEDIATE`, so writers
that use them are serialized and cannot read the same maximum. A program that
writes the store through its own deferred transaction can still collide, and
receives a unique-constraint error.

**Recovery:** retry in a new transaction.

## SQLite live-memory visibility renderer still uses the bare ``0`` falsifier (NG2-MN-019 follow-up)

**Where:** `mnemos/persistence/sqlite.py` — `_render_sqlite_visibility`
(READABLE path).

**Symptom:** the versions renderers introduced by NG2-MN-019
(`_version_visibility_clause` in `mnemos/persistence/sqlite.py`, plus the
MySQL/Oracle/Db2 versions renderers) use an explicit ``0=1`` boolean literal
for an empty group list, but the pre-existing SQLite live-memory renderer
still emits the bare ``group_clause = "0"`` literal in the same
``AND group_id IS NOT NULL AND {group_clause}`` position. This is
semantically correct on SQLite — an integer is cast to boolean — but it
is inconsistent with the convention now pinned across every other
renderer in the persistence layer and in
`tests/test_db2_dialect_parity.py`.

**Impact:** none observed; SQLite evaluates `0` as false. This entry
documents the residual inconsistency so a future normalization pass does
not mistake the live-memory renderer for already-fixed code. The
versions renderers are the ones exercised by
`test_version_visibility_empty_groups_render_explicit_falsifier` and
`test_version_visibility_nonempty_groups_render_in_clause_all_backends`.

**Recovery:** normalize `_render_sqlite_visibility` to `0=1` in a
follow-up task; no behavior change is required on SQLite.

## Memory audit chain: MySQL/MariaDB live-engine validation pending

**Where:** `mnemos/persistence/mysql.py::MysqlAuditChainRepository` (served by
both `MysqlBackend` and the inheriting `MariadbBackend`), with chain tables
provisioned by `mnemos/db_migrations/migrations_mysql/0075_memory_audit_chain.sql`
and the DDL-identical `mnemos/db_migrations/migrations_mariadb/0075_memory_audit_chain.sql`
(also created by `MysqlBackend.open()`).

**Status:** the backend now serves a real `AuditChainRepository`. Signed
entries are written in the caller's transaction (so a required-audit append
failure rolls the memory row back with it), the sealer claims unsealed
entries with `FOR UPDATE SKIP LOCKED` so concurrent sealers never take the
same rows, seals them under one Merkle root, and the proof/health reads are
available. Behaviour against a live server has **not** been validated in CI:
the SQL shape, transaction plumbing, rollback and sealing are covered by
`tests/test_mysql_audit_chain.py` against a recording connection, and the
concurrent-sealer and live-rollback cases there run only when
`MNEMOS_TEST_MYSQL` / `MNEMOS_TEST_MARIADB` names a reachable server.

**Coverage of required mode:** `MNEMOS_AUDIT_CHAIN=required` covers the
ordinary memory CRUD/bulk/import paths, document import, deduplication,
federation replication, MORPHEUS phase operations
(`mnemos/domain/morpheus/runner.py`), and the archive/restore and
deletion-worker paths described in [AUDIT_CHAIN.md](docs/AUDIT_CHAIN.md). It
is not a universal database-write interceptor: arbitrary SQL and portability
restoration do not all have signed-entry enforcement. The existing signed
payload also does not attest every ACL or lifecycle field. PostgreSQL and
SQLite mutation rollback behavior has live integration coverage;
Oracle/Db2 definitions require their own live engine validation.

**Recovery / rollback:** disabling `MNEMOS_AUDIT_CHAIN` stops new writes and
seals on every backend while leaving the chain tables and their history in
place; the audited mutation paths then proceed without an audit append. A
deployment that must keep signing audits should stay on PostgreSQL, Oracle,
Db2 or SQLite until MySQL/MariaDB have live-engine coverage.

---

If you hit one of these in your own deployment, please open an issue at
<https://gitlab.com/ncz-os/mnemos/-/issues> with the specific scenario.
Operational edge cases benefit from real-world reports, not synthetic ones.
