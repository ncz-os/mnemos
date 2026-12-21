# MORPHEUS scheduled runs

## 1. Status and scope

This is a design for the V8-P07 scheduler. Scheduled execution is **off by
default** and has an independent global kill switch. It discovers clusters
through the existing MORPHEUS run pipeline; the PINAKES compiler (V8-P03)
turns eligible clusters into cited compiled records. PINAKES staleness handling
(V8-P06) then marks or refreshes records whose recorded raw-source revisions
change. Reviewer rejection feedback (V8-P09) is supplied to the next compile
through the existing revision-scoped compile-context interface.

The repository has manual MORPHEUS queue admission and bounded queue workers
(`mnemos/domain/morpheus/jobs.py`, `runner.py`, and `docs/MORPHEUS_JOBS.md`).
Since 8.0 it also has a periodic scheduler, `mnemos/workers/pinakes_scheduler.py`:
its `morpheus-discovery` task admits one queued MORPHEUS run per namespace
through the normal admission path, and its `compile-new` task compiles memories
no record cites yet. It is off by default, obeys the lifecycle kill switch and
a daily token budget, and keeps run history in an in-memory store, so a
restart forgets when each task last ran. A database-backed store and refresh
of stale records are the remaining parts of this design. The source intake
worker (`mnemos/workers/intake.py`) is a scheduling precedent: it has an
explicit off-by-default environment switch, bounded concurrency, due-time
selection, and exponential retry spacing. This proposal adds scheduling policy
around the existing queue and runner; it does not change cluster semantics.

V8-P06 is specified in
[`COMPILED_RECORD_AUDIT.md`](COMPILED_RECORD_AUDIT.md) §§4–5. Its reverse
provenance index identifies affected compiled records and marks them stale;
refresh re-enters the compiler under its write fence. A scheduled MORPHEUS run
must not directly rewrite compiled records. The compiler must retain its
content-hash write fence (`PinakesLifecycle.write_content`), and compile
context must remain bound to feedback for the revision being compiled
(`PinakesLifecycle.compile_context`). Shared policy is in
[`PINAKES_LIFECYCLE.md`](PINAKES_LIFECYCLE.md).

## 2. Schedule and admission model

The scheduler is a separate worker loop. Each tick reads enabled schedule
definitions in a bounded page, calculates due time from the last terminal
attempt plus the configured interval/backoff, and requests a queued MORPHEUS
run through the same queue admission contract used by
`POST /admin/morpheus/runs`. It does not call phases directly. A schedule key
is stable and unique per namespace/configuration; a unique due-window key
prevents duplicate enqueues when multiple scheduler processes observe the same
tick. Manual runs remain available when periodic scheduling is disabled.

Each schedule has an interval, namespace (or explicit all-namespace scope),
enabled flag, and bounded run policy. A schedule may request only options
already accepted by the MORPHEUS run configuration. It cannot override hard
runtime caps. Existing API admission limits (16 outstanding jobs and one per
namespace, with all-namespace conflict behavior) remain authoritative. Scheduler
admission conflicts are deferred to a later tick and recorded as `deferred`,
not treated as execution failures.

The feature switch is `MNEMOS_MORPHEUS_SCHEDULED_ENABLED`, default `off`,
subordinate to the global `MNEMOS_PINAKES_LIFECYCLE_ENABLED` switch (default
`off`; see [`PINAKES_LIFECYCLE.md`](PINAKES_LIFECYCLE.md) §4). The worker
checks both before every tick and before each enqueue. Turning either off stops
new admissions immediately; already queued/running jobs follow normal lease
and cancellation policy. Per-schedule pause stops that schedule without
disabling manual jobs.

## 3. Token and time budgets

Every scheduled run carries a hard wall-clock deadline and a token budget. The
initial policy should be conservative and configurable, with documented hard
ceilings enforced at admission. The budget is charged across all generation
calls in the run, including retries within one phase; a call that cannot be
reserved within the remaining budget is skipped and the run ends with a
budget-exhausted outcome. Providers that do not report usage are charged their
reserved maximum. Budget counters and the accounting unit (input, output, or
combined tokens) are persisted with the run so restart does not reset them.

The current queue worker defaults to a 600-second execution timeout and renews
its lease while active (`mnemos/domain/morpheus/jobs.py`). Scheduled jobs use
that existing timeout as an outer ceiling unless an operator configures a
lower bound; they cannot extend it beyond the existing worker maximum. The
scheduler reserves time for final status/audit writes and never starts a new
provider call after the run deadline. Queue lease renewal remains independent
of token accounting. The shared persisted budget envelope and
runtime/evaluation accounting distinction are defined in
[`PINAKES_LIFECYCLE.md`](PINAKES_LIFECYCLE.md) §2.

## 4. Concurrency and shared write lock

There is one shared write-lock domain for scheduled MORPHEUS commits, PINAKES
compiler writes, staleness transitions/refresh writes, and retention deletes
that can affect their source or compiled-record inputs. Lock acquisition order
is fixed: acquire the shared write lock, then acquire the per-engine MORPHEUS
execution slot, then open the short transaction for a mutation. Release in
reverse order. Do not hold a database transaction open while calling an
engine/provider. The cross-feature lock contract is owned by
[`PINAKES_LIFECYCLE.md`](PINAKES_LIFECYCLE.md) §4.

The scheduler has a small global concurrency cap and a per-engine cap. The
shared lock serializes only conflicting write sections; clustering reads and
provider waits may proceed concurrently if their implementation is read-only.
Compiler and retention workers must use the same lock around their relevant
write batches, with bounded batches so neither starves the other. Lock waiting
counts against the wall-clock budget. A worker that cannot acquire the lock
before its deadline records a deferred/timeout result without beginning writes.

The existing PostgreSQL MORPHEUS queue holds a session advisory execution slot;
other engines use persisted leases. Those locks protect MORPHEUS job ownership,
not the cross-worker PINAKES/retention write domain, so a new backend-neutral
shared-lock contract is required. It must be exposed by each persistence
facade, have bounded acquisition, and provide equivalent process coordination
for each supported engine. A process-local asyncio lock alone is insufficient
when multiple service processes share a database.

## 5. Per-engine locking

The scheduler claims each due-window key atomically in the persistence layer.
The claim is fenced by engine identity, owner, token, and expiry; renewal and
release require the same owner/token. No engine may run two scheduled runs for
one schedule concurrently. Different schedules may compete only within the
global/per-engine limits and shared write-lock policy. Expired claims become
eligible for scheduler recovery, but a MORPHEUS run with partial committed
phases is surfaced for inspection according to the existing queue contract;
an expired worker lease is not permission to replay destructive partial work.

Backend implementations must use each engine's existing serialization
primitive (transaction writer serialization or row/advisory lock where
available) behind the ABC. Claim, due-window uniqueness, and heartbeat must be
atomic. This follows the existing lease queue's backend-specific implementations
and avoids depending on one driver's pool internals.

## 6. Audit and lifecycle links

Write one audit-chain decision for each schedule tick outcome using the
canonical `schedule.decision` event and outcome vocabulary in
[`PINAKES_LIFECYCLE.md`](PINAKES_LIFECYCLE.md) §3: admitted, deferred,
skipped, started, completed, failed, cancelled, or exhausted. Include schedule ID, run ID when
available, namespace, due window, attempt number, elapsed time, configured and
consumed token budget, and terminal category. Do not include prompts, generated
content, credentials, or raw source text. Audit state transitions in the same
transaction as the associated scheduler-state mutation when possible.

MORPHEUS phase mutations already use `_write_morpheus_audit_entry` in
`mnemos/domain/morpheus/runner.py`, subject to the configured audit-chain mode.
Scheduler audit entries are additive and use the same audit-chain policy;
required mode fails closed if its audit write cannot be committed. The audit
record does not replace the queue's persisted run status or lease fence.

Successful discovery hands eligible clusters to the PINAKES compile queue; it
does not claim that a cluster has become a published record. The compiler
produces cited records with source IDs, revisions, and hashes. V8-P06 consumes
raw-source change notifications (or bounded hash/revision reconciliation) and
marks affected records stale before refresh. Refresh is another compiler job
under the same write lock and stale-content fence. V8-P09 rejection feedback
is queried via `PinakesLifecycle.compile_context` for the target record and
revision; feedback is not copied into the MORPHEUS run or applied to unrelated
records.

## 7. Failure, retry, and operator controls

Transient provider/engine/lock failures use bounded exponential backoff with
jitter and a maximum attempt count. Admission conflicts and lock contention
are deferred without consuming a provider attempt. Invalid configuration,
budget exhaustion, or a permanent provider refusal is terminal until operator
action. Retry resumes only from a checkpoint that the runner can prove safe;
otherwise it creates a fresh run after inspection/rollback. It never
automatically retries a partially committed run as if it were new.

Timeout and graceful cancellation use the queue worker's lease fencing and
terminal-state behavior. If execution cannot drain, the worker leaves the
lease to expire and surfaces the run for inspection, matching
`docs/MORPHEUS_JOBS.md`. Scheduler recovery does not release or steal a live
lease. Audit and schedule attempt rows are idempotent by run ID and due-window
key.

Operator controls:

1. Global scheduled-run enable/kill switch (default off); immediate stop of new
   admissions.
2. Per-schedule enable, pause, interval, namespace, token budget, deadline,
   concurrency cap, retry cap, and next-due inspection.
3. Manual enqueue through the existing admin surface, unaffected by the global
   schedule switch.
4. Inspect queue/run state, budget use, audit decisions, lock wait, and last
   failure; cancel a queued job or request bounded cancellation of a running
   job.
5. Explicit recovery/rollback for an interrupted partial run; no silent replay.

## 8. Test plan and numbered job breakdown

1. **Schedule policy and default-off switch.** Deterministic clock tests cover
   due/not-due calculation, interval bounds, switch default, immediate stop,
   pause, and malformed schedule handling.
2. **Due-window claim parity.** Persistence contract tests cover concurrent
   duplicate claims, lease renewal, expiry, owner/token fencing, and facade
   exposure on all six backends.
3. **Admission integration.** Verify scheduler uses existing queue admission,
   observes namespace/global conflicts and capacity, and records conflict as
   deferred without running phases.
4. **Budgets and deadlines.** Fake provider usage tests cover reservation,
   reported versus estimated usage, exhaustion before a new call, deadline
   enforcement, and persisted counters after restart.
5. **Shared write-lock integration.** Race MORPHEUS commit, compiler write,
   staleness update, and retention batch; assert no overlapping critical
   sections, bounded acquisition, and lock release on cancellation/error.
6. **Audit contract.** Verify each scheduler outcome has one idempotent audit
   decision, required-chain failure prevents associated state advancement, and
   audit payload excludes generated/raw content.
7. **Retry and recovery.** Test bounded backoff, permanent versus transient
   classification, safe checkpoint resume, partial-run inspection, expired
   claim recovery, and no replay while a run lease is live.
8. **PINAKES lifecycle handoff.** Verify cluster discovery enqueues cited
   compilation, raw-source changes reach V8-P06 staleness handling, refresh
   honors content-hash fencing, and V8-P09 rejection context is revision
   scoped.
9. **Worker lifecycle and operator controls.** Test shutdown, kill switch
   between ticks and before enqueue, manual jobs while scheduling is off,
   cancellation, and bounded status/audit inspection across engines.

The first delivery can implement jobs 1–4 and 6–7 behind the new interfaces;
cross-engine shared locking and the PINAKES handoff are acceptance gates before
enabling the worker by default. The worker remains off by default regardless.
