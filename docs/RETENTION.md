# Bounded log retention

MNEMOS keeps six durable log/state stores that grow without bound unless pruned:
`federation_sync_log`, `webhook_deliveries`, `nats_dispatch_log`, the MCP OAuth
token table, `agent_identity_nonces`, and source-intake history. The retention
worker (`mnemos/workers/retention.py`) removes old rows in bounded batches
through `backend._retention` (`mnemos/persistence/retention.py`) for the first
five stores and `backend.source_intake.prune_intake_history(...)` for intake
history. Every engine implements the same contract; only the SQL spelling
differs.

## Tables and safety floors

| Table | Ages on | Extra floors |
|---|---|---|
| `federation_sync_log` | `started_at` | never deletes rows inside the replay/dedup horizon, even when the policy window is shorter |
| `webhook_deliveries` | `status_updated_at` (when the attempt became terminal), not `created_at` | only the dispatcher's terminal statuses (`succeeded`/`abandoned`); no live lease at deletion time; `superseded = 1` so no live retry chain can still replay the attempt |
| `nats_dispatch_log` | `dispatched_at` | same replay/dedup horizon floor as the sync log |
| `oauth_mcp_tokens` | `expires_at` | only rows already expired; unexpired tokens always survive |

SQLite has no `mcp_oauth_tokens` table (its OAuth store is `oauth_mcp_*`),
so its retention returns an empty result for that table instead of
touching an unrelated one.

Every method deletes oldest-first, at most `batch_size` rows per call, and
returns how many rows were deleted, how many candidates remain, and whether
more work is left — so a large backlog drains as a series of short
transactions. The count and the delete share one predicate, so
`deleted + remaining_candidates` is the number of rows that were eligible
before the call.

## Per-engine implementations

| Engine | Module | Binds | Bounded delete |
|---|---|---|---|
| sqlite | `mnemos/persistence/sqlite_retention.py` | `?` | ordered key subquery with `LIMIT ?` |
| postgres | `mnemos/persistence/postgres_retention.py` | `$n` (asyncpg), tz-aware datetimes | ordered key subquery with `LIMIT $n` |
| mysql / mariadb | `mnemos/persistence/mysql_retention.py` | `%s` (aiomysql), naive UTC datetimes | ordered key subquery through a derived table (MySQL forbids selecting directly from the deleted table) |
| oracle / db2 | `mnemos/persistence/oracle_retention.py` | `:name` (rewritten to positional `?` by the Db2 cursor layer) | ordered key subquery with `FETCH FIRST :batch_size ROWS ONLY` |

MariaDB reuses the MySQL implementation (`MariadbRetentionRepository`
extends `MysqlRetentionRepository`); Db2 reuses the Oracle implementation
(`Db2RetentionRepository` extends `OracleRetentionRepository`).

## Configuration

Set `MNEMOS_RETENTION_ENABLED=true` to start bounded retention through the
API lifespan. Retention defaults to disabled and honors the general worker
switch and read-only replica mode.

The agent-identity nonce sweep (`agent_identity_nonces`, aged on
`expires_at`, strict bound, oldest first) uses
`MNEMOS_RETENTION_AGENT_NONCE_MAX_AGE_SECONDS` (default 900) and
`MNEMOS_RETENTION_AGENT_NONCE_BATCH_SIZE` (default 1000).

The source-intake history sweep (`backend.source_intake.prune_intake_history`)
uses `MNEMOS_RETENTION_INTAKE_MAX_AGE_SECONDS` and
`MNEMOS_RETENTION_INTAKE_BATCH_SIZE`.

Each table has a max-age and a
batch-size setting in `mnemos/core/config.py` (the `retention_*`
settings) and a shared sleep interval between passes. The worker reads
the core retention repository from the backend's `_retention` attribute and
prunes intake history via `backend.source_intake`, so it runs unchanged on
every engine.
