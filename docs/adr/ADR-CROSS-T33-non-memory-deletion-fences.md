# ADR — CROSS-T33: non-memory deletion fences (scope decision)

Status: accepted (design-first, 2026-12-09). Base rechecked at `master`
`a055e802e` before any edit.

## The gap this closes

The GDPR write fence (`mnemos/domain/deletion_fence.py`, backed by
`mnemos.persistence.worker_lifecycle.active_deletion_for_scope`) probes a
`(target_user_id, target_namespace)` scope against `deletion_requests` and
refuses a write with 409 while a request is in `sweep_verifying`,
`soft_deleted` or `hard_deleting`.

On `master` that probe runs on the memory write paths only:

| write path | fenced today |
| --- | --- |
| `POST /v1/memories`, bulk create, ingest, document import, MPF/CHARON import | yes |
| `POST /v1/kg/triples`, `PATCH /v1/kg/triples/{id}` | **no** |
| `POST /journal` | **no** |
| `PUT /state/{key}` | **no** |
| `POST /entities`, `PATCH /entities/{id}`, `POST /entities/{id}/link` | **no** |
| `POST /v1/sessions`, `POST /v1/sessions/{id}/messages` | **no** |

The soft-delete and hard-delete sweeps in `mnemos/persistence/deletion_ops.py`
and `mnemos/persistence/worker_lifecycle.py` already cover
`kg_triples`, `journal`, `entities`, `state` and `sessions` (plus
`memory_versions`, `memory_branches`, `session_messages`,
`session_memory_injections`, `graeae_consultations`, `graeae_audit_log`). So
the *erasure* side names these tables; the *write* side does not consult the
request at all. That is the contract gap: erasure covers the tables, the fence
does not protect them.

## Decision: the fence is principal + namespace scoped, with object scope as a refinement

The question the task poses — principal, namespace, or object — has one answer
per surface, and it is not the same answer everywhere:

1. **Scope unit is the deletion request's own scope: `(principal, namespace)`.**
   `target_user_id` is the principal; `target_namespace` NULL means "every
   namespace of that principal". This is not a new idea — it is exactly the
   scope the memory fence already probes, and exactly the scope the soft-delete
   sweep writes with (`_OWNER_TABLES` / `_scope()` in `worker_lifecycle`). A
   fence that used any other unit would disagree with the sweep that erases
   the rows, and a fence that disagreed with the sweep is worse than no fence.

2. **KG, journal, state, entities: principal + namespace.** All five carry an
   `owner_id`/`user_id` + `namespace` column pair and are erased by that pair.
   Nothing finer is needed: a confirmed deletion of a scope means *no* row of
   that scope may exist afterwards, so any insert into that scope is wrong,
   not just an insert that reuses a deleted id.

3. **Sessions: principal + namespace for creation; the session object itself for
   continuation writes.** `sessions` is keyed on `user_id` + `namespace` for
   creation. But `session_messages`, `session_memory_injections` and the
   per-turn metrics update are writes *onto an existing session object*, and
   the repositories already fence those by `(session_id, user_id, namespace)`
   and raise `SessionNotFound` on a scoped miss. So the object scope for
   sessions is the session row: a session that a confirmed deletion has
   tombstoned is no longer a live object, and appending to it must fail. The
   object-level half is already implemented and tested; the missing half is the
   *principal/namespace* probe at creation and at the start of a turn.

4. **Object scope alone is rejected as the primary unit.** A memory-id-shaped
   fence cannot express "this principal's whole namespace is being erased":
   there is no object id to compare against until a row exists, which is
   precisely the row we are trying to prevent. Object scope is a *refinement*
   (sessions, and the existing `memory_id` fence), never the base.

5. **Root keeps the documented bypass on its own scope**, unchanged from the
   memory fence: operators may need to inject tombstone / restoration rows
   mid-deletion. The bypass is the caller's decision, exactly as
   `deletion_fence.assert_no_active_deletion_for_scopes(skip=...)` documents.

## Consequences

* Writes into a scope with an active deletion request are refused with **409**
  before any row lands. Unrelated owner/namespace writes are untouched — the
  probe is per scope, so a second principal or a second namespace on the same
  host is never affected.
* The probe joins the write's OWN transaction: every route call site passes
  the write transaction to `assert_scope_not_deleting(..., tx=...)`, so the
  fence read and the write are one unit of work and no confirmation can land
  between them. Object-level routes (KG triple PATCH, entity PATCH/link)
  probe the TARGET row's resolved `(owner, namespace)` — never the caller's —
  so root editing another tenant's mid-deletion row is fenced by that
  tenant's deletion state; root keeps the tombstone-injection bypass on its
  own scope only.
* The probe is a *storage* capability, so it is delivered ABC-first:
  `DeletionFenceRepository.active_for_scope(tx, ...)` on
  `mnemos/persistence/base.py`, one backend-neutral implementation in
  `mnemos/persistence/deletion_fence.py` rendered per dialect through the
  existing `_Ops` template renderer, exposed on every facade as
  `backend.deletion_fence`. Six engines, one implementation, no raw `_lc._pool`.
* The existing `worker_lifecycle.active_deletion_for_scope` keeps its shape (it
  is patched by existing tests and used by the workers); the domain helper now
  prefers the facade repository and falls back to it. The guard is preserved,
  not deleted: an unavailable probe is still a 503 with `Retry-After`, never a
  silently-accepted write.
* `PUT /state/{key}` already returns 409 when the key is reserved by a
  tombstoned row; the fence adds the scope-level refusal ahead of it, so the
  two 409s are not confused: scope-fence first, reserved-key second.

## Scope locking and its 8.0 limits

A guarded write and the deletion sweep are ordered by a scope lock taken in the
write's own transaction (`lock_deletion_scope` in
`mnemos/persistence/worker_lifecycle.py`). The sweep asks for the lock without
waiting and skips an owner whose write is in flight, so a busy owner never holds
up the rest of the sweep.

| Engine | Lock | Granularity |
|---|---|---|
| PostgreSQL | transaction advisory lock on a hash of the owner: shared for writes, exclusive try-lock for the sweep | per owner |
| MySQL, MariaDB | `GET_LOCK` named lock on a hash of the owner, held to the end of the transaction | per owner, exclusive |
| Oracle, Db2 | `LOCK TABLE deletion_requests IN SHARE MODE` for each guarded write | whole table |
| SQLite | the database writer lock | whole database |

Two limits ship in 8.0. Neither affects correctness; both affect throughput only
under contention:

1. **MySQL and MariaDB serialize writes of one owner.** `GET_LOCK` has no shared
   mode, so two guarded writes for the same owner run one after the other. A
   write waits up to 10 seconds for the lock and then answers 503 with
   `Retry-After`. Writes of other owners are not affected.
2. **Oracle and Db2 lock the whole `deletion_requests` table.** Guarded writes
   take a SHARE table lock, which they share with each other, so writes do not
   block writes. While any guarded write is open, though, creating a deletion
   request or the sweep's status update waits for it, for every owner.

Follow-up: replace both with per-owner lock rows (one small row per owner hash,
locked in the write's transaction) if the six-engine live run (V8-E16) or
production measurements show contention. Until then the coarser locks stay:
they are simple, and the transactions they cover are short.

## Verification plan

* `tests/persistence/test_deletion_fence_contract.py` — the contract suite, run
  on SQLite always and on every engine whose DSN environment variable is set
  (`MNEMOS_TEST_POSTGRES_DSN`, `MNEMOS_TEST_MYSQL_DSN`,
  `MNEMOS_TEST_MARIADB_DSN`, `MNEMOS_TEST_ORACLE_DSN`, `MNEMOS_TEST_DB2_DSN`),
  following `tests/persistence/test_model_registry_contract.py`. Race fence
  activation against a write in the caller's own transaction, on all six
  engines. Skips name the missing variable; nothing passes silently.
* `tests/test_non_memory_deletion_fences.py` — fake/recording-transaction unit
  tests that run everywhere: refusal shape, per-scope isolation, root bypass,
  session object scope, and the dialect rendering per engine.
* Existing deletion lifecycle and memory-import fence tests must not regress.