# PINAKES lifecycle reconciliation

Status: design reconciliation for V8-P03, P05, P06, P07, and P09. This
document owns the cross-feature contracts and build order. The feature designs
remain authoritative for their detailed algorithms and schemas.

## 1. Lifecycle and implementation boundary

The lifecycle is one directed flow:

1. Raw memories are stored through `MemoryRepository` and read under their
   namespace, permissions, and vault state.
2. Scheduled MORPHEUS runs discover candidate clusters by using the existing
   queue and runner; they do not write compiled records.
3. The PINAKES compiler (P03, [docs/PINAKES.md](../PINAKES.md), feature tree
   4.5/4.6) turns eligible clusters or explicit compile requests into cited
   records. `compiler.py` completes citations, hashes sources, and plans
   incremental changes; `persistence/pinakes_compiler.py` writes through
   `CompiledRecordRepository`.
4. Staleness handling (P06, [compiled-record audit](COMPILED_RECORD_AUDIT.md),
   §4–5) detects changed/deleted sources, marks dependent records, and permits
   fenced refresh or refusal of stale reads.
5. Rejection feedback (P09) is attached to the revision reviewed and enters
   only the next compile context for that record via
   `PinakesLifecycle.compile_context`.
6. Evaluation (P05, [compiled retrieval evaluation](COMPILED_RETRIEVAL_EVAL.md),
   §1–5) compares raw search and compiled reads over the same fixed fixture.

The evaluation is a measurement lane, not a production lifecycle write. P03
currently has two usages that must not be conflated: the older markdown wiki
substrate described in `docs/PINAKES.md`, and compiled records implemented in
`mnemos/domain/pinakes/compiler.py`. P05/P06/P07 refer to the latter. The
shared lifecycle does not change the markdown frontend's source-of-truth.

Code boundary: `mnemos/domain/pinakes/compiler.py` owns pure planning and
citation rules; `mnemos/domain/pinakes/lifecycle.py` owns review transitions
and bounded revision-scoped feedback; `mnemos/domain/morpheus/jobs.py` and
`runner.py` own queued run execution and phase audit; persistence ABCs and
facades own queue, memory, compiled-record, review, and transaction operations.
`mnemos/workers` owns long-running worker loops. Cross-feature implementations
must use those ABCs/facades, not route-level SQL or driver internals.

## 2. Shared budgets

Every automated lifecycle task has one persisted `LifecycleBudget` envelope:
`deadline_at`, `reserved_tokens`, `consumed_tokens`, `accounting_unit`,
`write_batch_limit`, and `attempt_limit`. MORPHEUS owns provider token
reservation and its existing 600-second queue timeout ceiling; the scheduler
may lower but not extend it. Providers without usage reports are charged the
reserved maximum. Lock wait counts against deadline. A task cannot begin a
provider call that exceeds its remaining token reservation or a write batch
that exceeds its remaining batch allowance. Status/audit finalization time is
reserved before calls begin.

Compiler, stale repair/refresh, and retention work do not spend provider
tokens unless they explicitly invoke a model. They use the same deadline,
bounded-write count, and attempt fields; any compile model call reserves from
the same token balance. P05 token estimates describe serialized evidence
context only and are evaluation measurements, never production budget charges.
The envelope and its unit names are shared; feature-specific limits remain
configurable beneath repository-enforced hard ceilings. Persist counters with
the owning job/record state so restart does not reset them.

## 3. Audit vocabulary

Use the existing audit chain and its configured required/best-effort policy.
The canonical lifecycle event names are `schedule.decision`,
`morpheus.run.transition`, `pinakes.record.mutation`,
`pinakes.source.stale`, `pinakes.record.refresh`, and
`pinakes.review.rejection`. Each entry carries bounded identifiers, revision,
reason/category, and budget counters as applicable. A decision event uses one
of `admitted`, `deferred`, `skipped`, `started`, `completed`, `failed`,
`cancelled`, `exhausted`, or `rejected`; repeated delivery is idempotent by
operation identity. Never include prompts, generated bodies, source text,
quoted claim spans, credentials, or environment-specific paths. Successful
state mutation and required audit append share a transaction. Audit disablement
does not disable existing MORPHEUS phase auditing or freshness guarantees.

P06 §3's operation table maps to `pinakes.record.mutation`,
`pinakes.source.stale`, and `pinakes.record.refresh`; P07 §6 maps schedule and
run outcomes to `schedule.decision` and `morpheus.run.transition`. P09 rejection
is `pinakes.review.rejection`, with the reviewed revision as its identity.
Evaluation reports are deterministic artifacts, not audit events.

## 4. Global switch, feature flags, and concurrency

`MNEMOS_PINAKES_LIFECYCLE_ENABLED` is the global kill switch for automated
scheduled admission, repair scans, and background refresh. It defaults off
until the shared lock and all six persistence implementations pass acceptance.
It is checked before every tick, enqueue, repair page, and refresh batch. It
does not disable manual queue/compile/review operations, stale-read refusal,
or MORPHEUS lease safety. Feature switches may narrow behavior but never
override the global switch:

| Scope | Switch | Default | Effect |
| --- | --- | --- | --- |
| Global | `MNEMOS_PINAKES_LIFECYCLE_ENABLED` | off | Stops automated lifecycle admissions and maintenance writes |
| Scheduler | `MNEMOS_MORPHEUS_SCHEDULED_ENABLED` | off | Stops scheduled run admissions; manual runs remain available |
| Compiled audit | `MNEMOS_PINAKES_COMPILED_AUDIT_ENABLED` | on | Controls only proposed compiled/source-impact audit events |
| Per schedule | schedule `enabled` / `paused` | disabled | Gates that schedule only |

Disabling audit never disables raw memory audit, stale markers, stale refusal,
or fencing. Scheduler feature-off is effective even when the global switch is
on. Operator controls cannot raise hard deadlines, token reservations, batch
size, or concurrency ceilings.

There is exactly one cross-worker write-lock domain for MORPHEUS commit
sections, PINAKES compile/merge writes, stale mark/refresh writes, and retention
deletes that affect their inputs. Acquire shared lock, then the MORPHEUS
per-engine execution slot if needed, then open a short transaction; release in
reverse order. No transaction or shared lock is held during provider calls or
read-only cluster scans. Use bounded write batches and bounded lock acquisition;
wait consumes deadline. Persistence exposes a distributed lock through an ABC
and every engine facade. A process-local asyncio lock is insufficient.
Existing MORPHEUS execution leases fence queue ownership but do not replace this
shared lock. A worker that misses its lock deadline records `deferred` or
`timeout` and starts no mutation.

## 5. Cross-document interfaces and ownership

| Interface | Producer → consumer | Contract owner | Evidence in code |
| --- | --- | --- | --- |
| Cluster run admission/result | scheduler → MORPHEUS queue/runner → compile request | P07 for schedule policy; `mnemos/persistence/morpheus_queue.py` for queue contract | `jobs.py`, `runner.py`; cluster outputs remain discovery, not published records |
| Cited record and provenance | compiler → compiled-record storage/readers | P03 (`mnemos/domain/pinakes/compiler.py`) | citation completion, incremental plan, `CompiledRecordRepository` |
| Source-change notification/reconciliation | memory mutation or repair scan → reverse provenance index | P06 (`mnemos/persistence/base.py`, compiled adapter) | `mark_records_stale_for_sources`, `list_records(after_slug=…)`, `stale_at`, `pinakes_record_sources` |
| Stale response and fenced refresh | record read/refresh → compiler/repository | P06 | `replace_record` revision fence; agent-pack stale filtering |
| Revision-scoped rejection context | review reject → next compile | P09 (`PinakesLifecycle`) | `transition`, rejection repository, bounded `compile_context` |
| Raw/compiled evidence adapters | fixture runner → raw article search and tiered reader | P05 | `mnemos/mcp/tools/pinakes.py`, `tiered_read.py` |
| Cross-worker lock | scheduler/compiler/staleness/retention → facade | this reconciliation; persistence ABC owns mechanics | transaction/repository architecture in `mnemos/persistence` |
| Audit chain | lifecycle mutation/decision → audit persistence | this vocabulary; existing audit-chain policy owns failure mode | `runner._write_morpheus_audit_entry`, audit repository and `pinakes_audit_payloads` |

When an implementation changes an interface, update its owner and this table
in the same change. P07 may enqueue compilation, but cannot call compiler
storage directly. P06 may mark stale and request refresh, but refresh always
re-enters P03 and its revision/content-hash fences. P09 feedback is never
copied into an unrelated run. P05 reads the behavior as implemented and does
not add production retrieval behavior.

## 6. Contradictions and resolutions

1. **P07 says P06 is absent.** It exists. Replace that premise with P06's
   reverse-index `stale_at` interface and point to its §4–5; no new opaque
   notification API is assumed.
2. **Separate switches and inconsistent defaults.** P07's scheduler switch
   remains default off. P06's audit switch remains default on. They are
   subordinate to one global lifecycle switch, default off pending acceptance.
   Existing manual operations and freshness protections stay active.
3. **Lock ownership/order was underspecified across P06 and P07.** P07 §4's
   lock becomes the single shared domain for P06 marking/refresh, P03 writes,
   and relevant retention deletes. The order and transaction boundary are
   specified in §4 here; engine queues' leases are not substitutes.
4. **Audit vocabularies differ.** P06 operation descriptions and P07 outcome
   labels now map into the canonical events and decision categories in §3.
   Existing MORPHEUS phase audit events remain governed by current audit mode.
5. **P06 says version/hash changes; compiler planner compares hash/deletion.**
   Version, permission, and vault changes still stale provenance as policy
   inputs; planner refreshes from the current snapshot. A deleted source remains
   distinct, and a record with no surviving source is removed.
6. **P03 markdown wiki and compiled-record lifecycle share a name.** The
   older wiki substrate is not the compiled-record store. Lifecycle references
   to P03 mean cited compilation in `compiler.py`; frontend Markdown remains
   its own source-of-truth.
7. **P05 estimated tokens and P07 runtime budgets measure different things.**
   P05 estimates exact serialized evidence and reports it; P07 reserves
   provider usage. Only actual model calls consume the shared runtime token
   budget.

## 7. Ordered build plan and acceptance tests

Dependencies are explicit; “per engine” means SQLite, PostgreSQL, Oracle,
Db2, MySQL, and MariaDB through their backend facades and ABC contracts.
SQLite runs in required offline CI. Each engine requires the listed contract
tests when configured; no engine is accepted based only on SQL rendering.

1. **Interfaces and shared policy.** Define lifecycle budget/event schemas,
   global/feature flag precedence, and distributed shared-lock ABC/facade.
   Depends on none. Tests: pure policy/default tests; facade capability tests
   on all six engines; bounded acquire/release, cancellation and cross-process
   exclusion contract per engine.
2. **P05 deterministic evaluation.** Add fixture/schema, raw and compiled
   adapters, paired deterministic metrics and reports. Depends on existing P03
   compiler/read contracts. Tests: offline byte-stable fixture regeneration,
   output schema, metric calculations, paired resampling determinism, smoke
   run with no database/network; no performance gate from tiny fixture.
3. **P06 audit/provenance storage.** Extend ABC and all six facades for atomic
   record mutation audit and source-impact stale marking. Depends on step 1.
   Tests per engine: create/replace/merge/delete, audit rollback, changed hash,
   version/permission/vault-only change, no-op, soft/hard delete, repeated
   marker preserves first timestamp, repair pagination and audit chain.
4. **P06 stale reads and refresh.** Add typed stale refusal/label, repair scan,
   and fenced refresh through P03. Depends on step 3. Tests per engine: stale
   surfaces, revision conflict/replan, refresh clears marker only on accepted
   write, all-sources-deleted removes record, and audit atomicity.
5. **P07 scheduler policy and claims.** Implement schedule definitions,
   due-window claims, lease fencing, global and feature switches, existing
   queue admission, budgets/deadlines, audit decisions and safe retry. Depends
   on step 1; acceptance of scheduling remains off until steps 6–7. Tests per
   engine: duplicate claim, renewal/expiry/fencing, admission conflict,
   persisted budget restart, deadline, kill between ticks/enqueues, retries,
   cancellation, partial-run inspection and audit failure.
6. **Shared-lock integration and retention coordination.** Put all MORPHEUS
   mutation, P03 compile/merge, P06 stale/refresh, and relevant retention
   batches under the shared lock in the prescribed order. Depends on steps
   3–5. Tests per engine: races between each writer pair, no overlapping
   critical sections, lock timeout/deadline, bounded fairness, cleanup on
   cancellation/error; no transaction held over provider calls.
7. **P07-to-P03-to-P06-to-P09 handoff.** Enqueue cited compilation after
   discovery, reconcile source changes, refresh through P03, and feed
   revision-bound rejection context. Depends on steps 4–6. Tests: end-to-end
   lifecycle contract with fake provider and SQLite, plus repository contract
   on each configured engine; confirm unrelated records/revisions receive no
   feedback and scheduler never writes records directly.
8. **Enablement and operator acceptance.** Add status/doctor reporting,
   controls, shutdown behavior, docs and CI wiring. Depends on steps 1–7.
   Tests: full SQLite offline suite; all six configured engine contract suites;
   switch matrix; manual operations while automation is off; startup/shutdown
   and status/audit boundedness. Keep the global switch off until every engine
   gate passes.

This order merges P06 J1–J7, P07 jobs 1–9, and P05 J1–J5 by dependency rather
than preserving conflicting local numbering. Feature-specific test details
remain in each source design.

## 8. Source designs

- [PINAKES compiler notes](../PINAKES.md) — P03 substrate and compilation
  context (feature tree 4.5/4.6 and review 5.4).
- [Compiled retrieval evaluation](COMPILED_RETRIEVAL_EVAL.md) — P05.
- [Compiled record audit and anti-staleness](COMPILED_RECORD_AUDIT.md) — P06.
- [MORPHEUS scheduled runs](MORPHEUS_SCHEDULED_RUNS.md) — P07.
- P09 rejection feedback is implemented by `PinakesLifecycle` and the
  persistence review repository; its owning design is the PINAKES review
  contract referenced in [PINAKES.md](../PINAKES.md#feature-tree).
