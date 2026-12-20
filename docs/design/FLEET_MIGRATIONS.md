# Fleet migrations

Status: design and reporting foundation. The current migration runner is a
per-cell startup/installer mechanism, not a fleet coordinator. A fleet operator
must address each cell independently and retain the report for that cell.

## Per-cell operation

The coordinator should maintain one durable record per cell and release:

```json
{"cell_id":"cell-123","status":"applied","version":"8.6","started_at":"...","finished_at":"...","error":null}
```

`status` is `pending`, `running`, `applied`, or `failed`; `version` is the
schema version observed after the attempt. A failed record retains the last
known version and a concise error suitable for operations. The coordinator
persists the record outside the cell so an unreachable cell remains visible.
Retries are idempotent: completed migrations are skipped using a durable
per-migration ledger, and failed work resumes at the first unapplied migration.
The current runner lacks that ledger, so until it is added, its idempotent SQL
replay behavior is the only recovery mechanism and the report cannot claim an
applied version.

Acquire a database-scoped migration lock before inspecting or applying schema
changes, and hold it through version recording. A second runner waits or exits
with `running`; it must never execute the same migration concurrently. The
Postgres runtime already uses a session advisory lock. Equivalent locking and
durable status recording are required for SQLite, MySQL, MariaDB, Oracle, and
Db2 before unattended fleet execution is considered complete.

Dry-run reads the current version, migration inventory, and target release,
then reports the ordered pending steps without changing the cell. Fleet dry-run
aggregates these reports and does not contact tenant data paths.

## Recovery and version skew

Migrations are forward-only by default. Each migration must declare whether it
is transaction-safe, replay-safe, and has a tested rollback. Rollback is
allowed only when that explicit reverse operation is supported; otherwise the
operator repairs the cause and applies a forward fix. Do not edit a migration
that has been applied to any cell.

Use expand/contract changes for rolling API deployments. The old API and new
API must both work against the expanded schema during the rollout. Contract
migrations run only after every cell has moved past the old API version. A cell
whose schema is newer than an API's declared maximum is not served by that API;
a cell below its minimum is upgraded before routing traffic.

## Six-engine behavior

Migration inventories and SQL remain engine-specific where required; one
logical change must keep parity across SQLite, PostgreSQL, MySQL, MariaDB,
Oracle, and Db2. The coordinator uses the same status and dry-run contract for
all engines, but each engine adapter owns version reads, locking, transaction
boundaries, and application. PostgreSQL's existing advisory lock is the
reference behavior. SQLite needs a write lock, MySQL and MariaDB need a shared
named lock, and Oracle and Db2 need their engine-native serialization. These
adapters and a durable migration ledger are not implemented by the reporting
foundation in this change; live six-engine verification remains required before
fleet-wide unattended application.

## Current implementation boundary

`mnemos db migration-report` reports SQLite's ordered migration inventory and
labels the applied version as `untracked`. The helper can render a plan when a
caller supplies a known current version, but current MNEMOS schema setup does
not persist one. This command is a read-only preview, not an apply, rollback,
or fleet dispatch command.
