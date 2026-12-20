# PINAKES compiled-record audit and anti-staleness (V8-P06)

Status: design. This document specifies the audit and stale-read contract for
compiled records; it does not claim that the proposed audit events or refusal
gate are implemented.

Cross-feature switches, canonical event names, the shared write lock, and the
merged build order are owned by
[`PINAKES_LIFECYCLE.md`](PINAKES_LIFECYCLE.md). This design owns the P06
repository and stale-read details below.

## 1. Grounded current behavior

`PinakesCompiler` reads raw memories and compiled provenance through
`MemoryRepository` and `CompiledRecordRepository`. Provenance records source
memory id, version, content hash, permission and vault state. The compiler's
incremental planner considers a source changed when its hash differs and
considers it deleted when the live-row lookup returns no row. The compiler
then replaces a dirty record, or deletes a record when all its cited sources
are gone. `CompiledRecordAdapter` stores a reverse index in
`pinakes_record_sources`; `mark_records_stale_for_sources` stamps `stale_at`
on matching records, preserving an existing first stamp. A successful
`replace_record` clears `stale_at` and advances the record revision.

These repository operations run in the caller's transaction. The generic
audit writer in `mnemos.audit.route_helper` can append a signed, chained
entry for a memory mutation when audit is enabled. Compiled-record writes do
not currently invoke that writer; PINAKES records also have no dedicated
audit table. This design therefore proposes audit coverage for compiled
record operations and raw-source changes that affect them.

## 2. Goals and scope

- Record each accepted compiled-record mutation and each source mutation that
  can affect compiled records in the existing audit chain.
- Make stale status observable and prevent stale compiled content from being
  returned as current.
- Detect both changed and deleted sources using the stored provenance index.
- Keep audit, source mutation and stale marking atomic where they share a
  database transaction.
- Preserve the six-engine repository facade contract: SQLite, PostgreSQL,
  Oracle, Db2, MySQL and MariaDB.

The record is derived data. Audit events describe actions and decisions; they
do not make a compiled record authoritative or replace its source provenance.

## 3. Mutations and audit entries

Append an audit-chain event for each successful operation below. Refused,
no-op, and failed attempts do not append success events. Any API that needs
decision history for those outcomes should emit an explicit outcome event
after its result is known, with a stable operation and reason code.

| Operation | Event content (bounded metadata only) |
| --- | --- |
| Compile creates a record | operation, namespace, slug, new revision and content hash, source ids and hashes, compiler version |
| Compile replaces/rebuilds a record | prior and new revision/hash, source ids and hashes, compiler version, stale reason if present |
| Concept merge replaces canonical record and removes inputs | canonical slug, prior/new revision/hash, ordered merged-from slugs, unioned source ids |
| Explicit record deletion | namespace, slug, prior revision/hash, deletion reason |
| Raw source content or version changes | source memory id, old/new version and hash, affected record identities/count |
| Raw source is deleted or soft-deleted | source memory id, deletion form, affected record identities/count |
| Stale marker is first applied | source ids/reason and records marked; repeated marking is a no-op |
| Stale record is rebuilt and accepted | prior/new revision/hash and source snapshot identifiers |

Do not copy source bodies, claim text, quoted spans, credentials, or model
prompts into audit metadata. Use the repository's canonical payload hashing
and chain writer. Audit append and the corresponding persistence mutation
must commit or roll back together. If an audit write is required by policy
and cannot be completed, refuse the mutation; if audit is optional, follow
the existing audit failure policy and expose the failure in operational
telemetry.

## 4. Stale detection and source deletion

The source table is the reverse index from raw memory id to compiled record.
Every raw source update must compare the prior live row to the accepted new
row and mark dependent records stale when version or content hash changes.
Permission or vault-state changes also affect the provenance snapshot and
must mark records stale, even if body hash is unchanged. A no-op update does
not stale records.

Deletion must use the same reverse index before provenance is lost. In the
same transaction as soft deletion or hard deletion, collect affected record
keys and stamp their `stale_at`; retain provenance until the dependent record
is rebuilt or explicitly deleted. If source deletion currently cascades or
clears provenance, change the operation ordering so the stale decision is
made first. Deleted sources remain a distinct planner outcome from changed
sources; if every source is gone, remove the compiled record rather than
rebuilding without evidence.

The synchronous mutation hook is the primary detector. A bounded repair scan
is also required for out-of-band database edits or interrupted legacy
workflows: page compiled records and their provenance, fetch each source via
the live-memory ABC, compare version/hash/permission/vault state, and mark
changed or missing sources. The scan is idempotent and keyset-paged. It must
not treat a missing source as unchanged.

## 5. Marking, refusal, and refresh

`stale_at` is a durable marker, not a record state transition. Preserve the
first marker timestamp until a successful fenced replacement clears it.
Reads that present compiled content as current must check `stale_at` and
refuse it (a typed stale response with record identity and timestamp), or
route to an explicit refresh path. They must not silently serve stale claims.
Administrative inspection may return stale records only when the response
labels them stale.

Refresh re-reads the current source snapshots, runs the existing incremental
planner, and writes through `replace_record` with the expected record
revision. A changed source rebuilds the record from current sources. A
deleted source is excluded; a record with no surviving source is deleted.
Revision conflicts cause a fresh read and re-plan, not an overwrite. The
accepted replacement and its audit entry are one atomic unit; it clears
`stale_at` only after the new record and provenance have been written.

## 6. Per-engine behavior

All engines use `CompiledRecordRepository` and `MemoryRepository` ABCs through
their backend facade. Keep stale marking as a repository method using the
reverse index and caller transaction; do not add route-level SQL or pool
access. Use the engine's existing audit-chain repository and transaction
semantics for event append.

| Engine | Required implementation behavior |
| --- | --- |
| SQLite | Update matching `pinakes_records` rows from `pinakes_record_sources`; append audit row in the same transaction. |
| PostgreSQL | Same ABC semantics; parameterized reverse-index update and chained audit append in the transaction. |
| Oracle | Same behavior with the shared SQL adapter rendering and Oracle transaction; retain bounded source-id batches. |
| Db2 | Same behavior with Db2 rendering and transaction; retain bounded batches and report source deletion before provenance removal. |
| MySQL | Same behavior through the MySQL facade and transaction; preserve first `stale_at` and audit ordering. |
| MariaDB | Same behavior through the MariaDB facade and transaction; match MySQL's mutation and audit contract. |

Engine-specific SQL syntax may differ, but observable outcomes, first-stale
timestamp, revision fencing, rollback behavior and audit payload schema must
match. Contract tests should run against SQLite by default and every configured
live engine.

## 7. Kill switch and default

Introduce `MNEMOS_PINAKES_COMPILED_AUDIT_ENABLED`, default `true`, subordinate
to the global `MNEMOS_PINAKES_LIFECYCLE_ENABLED` switch (default `off`; see
[`PINAKES_LIFECYCLE.md`](PINAKES_LIFECYCLE.md) §4), so newly
deployed systems record the required history. `false` disables only the new
compiled-record and source-impact event writes; it must not disable existing
memory audit behavior, stale marking, or stale-read refusal. Report the
effective setting at startup and in `mnemos doctor`. This is an operator
compatibility switch, not a mode that changes freshness guarantees.

Audit required/optional failure behavior remains controlled by the existing
audit-chain policy. With audit required, a mutation whose chain append fails
rolls back. With audit optional, the configured best-effort behavior applies
and the mutation result remains visible through telemetry. The switch defaults
on; disabling it is explicit. Event names map to the canonical vocabulary in
[`PINAKES_LIFECYCLE.md`](PINAKES_LIFECYCLE.md) §3.

## 8. Test plan

- Unit test mutation-to-event mapping, bounded payload fields, stable reason
  codes, and that payloads omit source text and claim quotes.
- Repository contract test create, replace, merge, delete and stale-mark
  operations; assert audit row and data change commit or roll back together.
- Test update cases: body hash changed, version-only changed, permission-only
  changed, vault-state-only changed, and a true no-op.
- Test hard and soft deletion: dependent records are marked before source
  provenance is removed; missing sources are detected by the repair scan.
- Test repeated stale marking preserves the first timestamp; successful
  fenced refresh clears it; a losing revision fence does not clear it.
- Test all-stale read surfaces refuse or explicitly label stale data, and an
  explicit refresh uses current sources or removes a record with no survivors.
- Test kill switch default-on and off behavior, including that off does not
  weaken staleness checks or suppress existing memory audit events.
- Run the repository contract on SQLite and all configured PostgreSQL,
  Oracle, Db2, MySQL and MariaDB DSNs; verify transaction rollback and audit
  chain continuity on each available engine.

## 9. Numbered implementation jobs

J1. Define typed compiled-record audit operations, payload schema and policy
    switch; document stable event names and bounded metadata.
J2. Extend the compiled-record repository ABC/facades with the atomic
    mutation-plus-audit contract, keeping repository ownership on all six
    backends.
J3. Hook compile, replace, merge and explicit delete operations to append
    their events in the mutation transaction.
J4. Hook raw memory content, version, permission, vault-state and delete
    mutations to mark reverse-index dependents stale before source state is
    lost; add bounded repair scan.
J5. Add stale-aware read refusal/labeling and explicit refresh handling with
    revision fencing and no-source deletion behavior.
J6. Implement and verify equivalent behavior for SQLite, PostgreSQL, Oracle,
    Db2, MySQL and MariaDB, including migrations only if the chosen audit
    payload requires schema changes.
J7. Add unit, repository contract, per-engine and switch tests; update
    operator documentation and `mnemos doctor` reporting.
