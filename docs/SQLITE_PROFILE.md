# SQLite Profile

The SQLite persistence backend is the MNEMOS lite profile for laptops, edge
devices, single-user development, and small offline deployments. It implements
the same persistence interface as `PostgresBackend`, but uses SQLite storage,
FTS5, JSON1-compatible JSON text, and `sqlite-vec` when the extension is
available.

For profile selection and the server/edge/dev deployment matrix, start with
the "Choose Your Profile" section in [`DEPLOYMENT.md`](../DEPLOYMENT.md#choose-your-profile).

## When To Use It

Use SQLite when you want a local MNEMOS node with minimal operational surface:

- Developer laptop or CI smoke tests.
- Single-user personal memory store.
- Edge profile targets such as Pi-class systems or phone-adjacent sync tools.
- Offline-first testing before promoting data to a Postgres deployment.

Use Postgres when you need multi-user hard isolation, concurrent writers across
processes, LISTEN/NOTIFY, advisory locks, pgvector indexing, streaming
replication, or production HA.

## Storage Mapping

The SQLite migration chain lives in `mnemos/db_migrations/migrations_sqlite/`
and mirrors the canonical Postgres migration list.

- `UUID` -> `TEXT`
- `JSONB` -> JSON text, queried through SQLite JSON1 where needed
- `TIMESTAMPTZ` -> ISO-8601 `TEXT`
- `TEXT[]` / `UUID[]` -> JSON text arrays
- `pgvector vector({{embedding_dim}})` (default `1024`) -> `sqlite-vec` `vec0`
  when available, plus a JSON fallback table for portable tests
- PostgreSQL full-text search -> SQLite FTS5
- Partial unique indexes -> SQLite partial unique indexes

## Deliberate Differences

SQLite has no row-level security. The profile is single-user or
single-namespace by deployment convention; tenancy is enforced at the
application layer through the same visibility predicate used by non-RLS reads.

SQLite has no LISTEN/NOTIFY. Federation workers use polling.

SQLite has no advisory locks. The backend serializes transactions through one
connection mutex, matching SQLite's serialized-write model.

### Webhooks and API keys

SQLite supports the [webhook delivery lifecycle](WEBHOOK_PERSISTENCE_CONTRACT.md).
The backend advertises `supports_webhooks` and provides a webhook repository.
The installer and admin route can create API keys through `OAuthRepository`.

### MPF export and import now run here

The CHARON `/v1/export` and `/v1/import` path reached the database through a
raw-asyncpg module and was gated behind a PostgreSQL pool check. It now uses the
persistence ABC throughout and runs on this profile. The export's consistency
guarantee is real here but is **reached by a different mechanism than on the
other five backends**, and that is worth understanding before relying on it:

- SQLite has no `READ COMMITTED` / `REPEATABLE READ` vocabulary — only
  `DEFERRED` / `IMMEDIATE` / `EXCLUSIVE` locking modes. In **WAL mode** (which
  this profile enables) a read transaction sees a snapshot taken at its first
  read and nothing committed afterwards, which is the property the export needs.
- A `BEGIN DEFERRED` does not take that snapshot until the first actual read, so
  the implementation issues a trivial `SELECT` immediately after `BEGIN` to pin
  it at transaction entry. Without that, rows committed in between would be
  visible and the guarantee would be quietly weaker.
- `readonly=True` is enforced on SQLite via `PRAGMA query_only=1` (restored in
  `finally`), so writes issued inside a `readonly=True` transaction fail with
  `sqlite3.OperationalError` and roll back.

Round-tripping (export, restore into a second empty database, idempotent
re-import, tenant/vault scoping, and a concurrent-write snapshot test) is
live-tested on this profile.

### Repository coverage

SQLite supports memory version reads and [KRONOS](KRONOS.md) recall
series. Check the [backend matrix](BACKEND_PARITY.md) for individual
repository methods.

## Configuration

From the GitLab checkout, install the SQLite dependencies and start the
edge profile on loopback.

```sh
python -m pip install -e '.[sqlite]'
MNEMOS_SQLITE_PATH=mnemos.db mnemos serve --profile edge --host 127.0.0.1
```

An explicit SQLite DSN takes precedence over the profile. See
[backend selection](INSTALL.md#backend-selection-precedence).

The legacy `personal` profile name resolves to `edge`.

## Operational Notes

Keep one MNEMOS process writing to the SQLite database. WAL mode is enabled on
open, and foreign keys are enabled for every connection.

Back up the `.sqlite3` file and its WAL/shm companions together, or checkpoint
before copying. For large multi-user deployments, migrate to Postgres instead
of stretching SQLite beyond its intended profile.
