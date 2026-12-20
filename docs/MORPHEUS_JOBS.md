# MORPHEUS queued execution

`POST /admin/morpheus/runs` returns **202 Accepted** with a persisted run whose
phase is `queued`. Poll `GET /v1/morpheus/runs/{id}` for completion (served on every engine that
serves the queue). `GET /v1/morpheus/runs` (the list) and the cluster listing
remain PostgreSQL-only until the repository gains a list method. The API
requires root access, the MORPHEUS extra, and a backend whose MORPHEUS
repository serves the queue. It no longer keeps the request open while
executing the pipeline.

Admission allows at most 16 outstanding queued/running API jobs, with one
outstanding job per namespace. An all-namespace job conflicts with every
namespace. Full or conflicting admission returns 429 with `Retry-After: 30`.
The queue is engine-neutral: it is declared on `MorpheusRepository` and
orchestrated by `mnemos/persistence/morpheus_queue.py`, with each engine
supplying its own SQL. The lease queue is served on SQLite, on the MySQL
family (MySQL 8+ and MariaDB 10.6+, whose InnoDB supports
`SELECT ... FOR UPDATE SKIP LOCKED`; the lease table ships in migration
0079), on Oracle and on Db2 (native Db2 SQL: CURRENT TIMESTAMP
and a table lock held across the claim).
PostgreSQL serves the lease queue contract and continues to execute workers
under its session advisory slot (`mnemos/persistence/morpheus_jobs.py`). These
fences are cumulative during the transition: rollback checks the live lease
and takes the matching transaction advisory lock, so it returns 409 while a
lease worker or a still-running advisory-slot worker is active. The
transaction lock also prevents a worker from acquiring the slot between the
check and rollback commit.

SQLite lease times come from the clock of the process that touches the file.
SQLite is a single-host store, so every process using one database shares one
clock; running the queue against a database file shared across hosts with
skewed clocks is not supported. Oracle liveness checks
(`verify_execution_lease`, `rollback_blocked_by_lease`) are evaluated
against the database clock (`SYSTIMESTAMP`) at the point of each check, so
a transaction that waits on a lock past the deadline sees the expiry rather
than the instant it began. The Oracle checks normalise that clock with
`CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)` before comparing it to
the naive-UTC `expires_at` column, so they stay correct even if the pool
session callback's `ALTER SESSION SET TIME_ZONE = '+00:00'` pin fails to
apply on a given connection. The claim, heartbeat and release statements
compute instants in SQL from the database clock (`CAST(SYSTIMESTAMP AT
TIME ZONE 'UTC' AS TIMESTAMP) + NUMTODSINTERVAL(:lease, 'SECOND')`) — never
a worker-side `datetime.now` bind — so a client clock that differs from the
database clock cannot make the liveness checks disagree.

On Oracle the claim runs as one serialized unit: the transaction's
connection holds the `LOCK TABLE morpheus_run_leases IN EXCLUSIVE MODE` lock
across the whole claim sequence (busy probe, candidate select, lease insert,
phase flip, orphan-lease delete). A busy-probe cursor executes the lock and
liveness SELECT, then closes; the claim loop opens a fresh cursor per pass
and closes each in its own `finally`. A unique violation on the lease INSERT
closes the failed cursor and the next pass opens a fresh one automatically.
The table lock persists for the transaction lifetime regardless of cursor
close, so two concurrent claimants cannot each take a different queued run.

On the MySQL family the lease clock is the
server clock (`UTC_TIMESTAMP(6)`), read inside the statement that compares
it, so liveness is judged at the check itself and not at transaction start.
Lease deadlines are written as `DATE_ADD(UTC_TIMESTAMP(6), INTERVAL n
MICROSECOND)`: the interval is carried in microseconds, not whole seconds,
so a fractional lease (`0 < lease_seconds < 1`) keeps its fraction against
the `DATETIME(6)` column instead of being truncated to a deadline that is
already expired.

On the lease queue (SQLite and the MySQL family) all workers coordinate
through the database, not through a session held open for the run: only one
queued job executes at a time across processes, because a claim writes a
lease row (`run_id`, `owner`, `token`, `expires_at`) and no second worker
claims while another lease is live. No connection is reserved for the
duration of the job, so no minimum pool size is required and there is no
undersized-pool 503. The PostgreSQL queue keeps its previous requirements (a
session advisory lock held for the run and a pool large enough to hold it).

On the MySQL family the claim first takes the single `morpheus_claim_gate`
row `FOR UPDATE` and holds it until the claim transaction commits, so the
liveness read ("is another lease live?") and the lease insert that follows
are one serialized unit across processes: the liveness read is not a lock on
its own, and without the gate two concurrent claimers could both observe
"no live lease" and each take a different queued run, leaving two live leases
at once. InnoDB has no transaction-scoped advisory lock that survives the
pool hand-off, so the dedicated lock row is the serialization point (the
table ships in migration 0079 and the inline startup DDL, with its single
row seeded). The claim candidate read then takes the write lock with
`FOR UPDATE SKIP LOCKED`, but InnoDB locking reads do not honor `LIMIT` under
`SKIP LOCKED`, so the lock is not the win condition: the atomic gate is the
conditional phase `UPDATE ... WHERE phase = 'queued'`. Exactly one claimer's
update matches a row; every other claimer's matches zero rows and moves to
the next candidate. A candidate whose lease insert reports an unexpected
lease row is excluded from the claimer's remaining passes: the transaction
already holds that row's lock and `SKIP LOCKED` does not skip locks held by
the same transaction, so without the exclusion the loop would re-select the
same run instead of looking further down the queue. The fence reads
(`verify_execution_lease`, `rollback_blocked_by_lease`) lock the lease row
with `FOR UPDATE`, so a release or re-claim cannot commit between the check
and the writes it guards.

Oracle uses one clock frame for the whole
lease contract — the database clock. Every expiry is computed in SQL
(`CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP) + NUMTODSINTERVAL(:lease,
'SECOND')`) and every liveness comparison (the claim busy probe, heartbeat,
release, `verify_execution_lease`, `rollback_blocked_by_lease`) reads that
same UTC-normalized `SYSTIMESTAMP` at the point of each check — no lease
statement binds a worker-side instant. A worker clock that differs from the
database clock therefore cannot make the busy probe and the liveness checks
disagree and admit a second execution, and a transaction that waits on a lock
past the deadline sees the expiry rather than the instant it began.

The lease fence guarantees that no write lands while another owner holds or
may claim the run; it does not promise a commit time relative to the wall
clock. Liveness is evaluated inside the writing transaction (at its start and
again just before commit) against the engine clock — the process clock on
SQLite, the server clock on the MySQL family — and SQLite's single writer
lock / the MySQL family row locks exclude any competing claim for the life of
that transaction.

The execution limit is 600 seconds. The worker renews its lease periodically
while it runs; a heartbeat that finds its lease expired returns `False` and
the worker stops instead of writing without a fence. Graceful cancellation
and timeout mark the run failed and release the lease when the lease is still held. Already committed
phase work can remain and must be inspected before retrying. Queued rows
survive restarts, but a process killed mid-phase leaves a claimed run with an
expired lease for operator recovery. The queue does **not** silently replay
destructive partial work: an expired lease is never reclaimed, and the
claimed row surfaces for inspection until an operator rolls it back using the
existing run rollback endpoint. An expired lease does not hold the execution
slot, so a crashed worker cannot stall the queue; every write of the stale run
is fenced and refused once its lease has expired. A worker that cannot stop
its execution within `CANCEL_DRAIN_SECONDS` leaves its lease row in place
instead of releasing it, and records nothing for the run.

Rollback returns 409 while a live, unexpired lease owns the run, preventing a
live worker from writing after rollback; once the lease expires the worker
can no longer heartbeat and the rollback proceeds. This is durable admission
with explicit recovery, not automatic exactly-once completion.

This worker and queue apply to API-triggered jobs. Existing external scripts
that call the phase runner directly must be scheduled separately; they do not
participate in the queue's admission contract. The standalone PERSEPHONE
archival worker uses the configured persistence backend and always closes it.

Compression fidelity work also has a resource boundary: the deterministic
judge admits four running/queued jobs on one worker thread. Inputs over 20,000
characters or one million edit-distance cells, and saturated admission, cause
that judge to abstain. Existing contest fallback scoring then applies; an
abstention is not proof of lossless fidelity. Cancellation does not free a
running computation's permit early. This limits event-loop blocking and
queued memory, without claiming additional CPU throughput from Python threads.
