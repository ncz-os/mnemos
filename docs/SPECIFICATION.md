# NCZ MNEMOS Specification

**Version**: v8.1.1 current (major release; continues the v6.0.0
split-distribution line and supersedes the v5.0.1 / v5.0.0 GA line from
2026-05-02). Oracle AI Database 26ai, IBM Db2 12.1.5, MySQL and MariaDB
backends sit behind the EPIMONE `PersistenceBackend` ABC alongside PostgreSQL and SQLite.

> **Packaging note (updated 2026-09-18).** Where this spec says "the `mnemos/`
> package," that is the **`mnemos-core`** distribution (including CHARON
> portability, migration, ingest, adapters, and STYX) plus separately installable
> namespace distributions (`mnemos-graeae`, `mnemos-pantheon`, `mnemos-knemon`)
> and the standalone **STIPHOS** hive service (`mnemos-stiphos`).
> The subsystems described below are unchanged in behavior; they are simply shipped
> as separate, optionally installed layers. See
> [MNEMOS_CORE_BOUNDARY.md](MNEMOS_CORE_BOUNDARY.md), [INSTALL.md](INSTALL.md), and
> [LAYERED_INSTALL.md](LAYERED_INSTALL.md).

**Status**: Authoritative for MNEMOS 8.1.1.
The persistence surface is PostgreSQL, SQLite, Oracle AI Database 26ai,
IBM Db2 12.1.5, MySQL and MariaDB — six backends. Behavior
not described here is either undefined (report as a bug) or scoped to a
future release via `ROADMAP.md`.
**Purpose**: supply enough structural detail that a scoping tool
(human or LLM) can estimate effort to build MNEMOS from scratch, or
to re-implement any named subsystem. Not a marketing doc. Not a
roadmap. Not an API reference; see README, ROADMAP.md, and
API_DOCUMENTATION.md respectively.

---

## 1. Abstract

MNEMOS is a memory operating system for agentic software. It is a Python
3.13+ package (`mnemos/`) exposing a FastAPI service on port 5002, MCP stdio
and HTTP/SSE transports, background workers, installer helpers, and one
operator CLI (`mnemos`). It runs in three deployment profiles:

- `server`: Postgres + pgvector + Redis, suitable for multi-worker production.
- `edge`: SQLite + sqlite-vec, single-worker, suitable for laptops, Pi-class
  hosts, local appliances, and Termux-style installs.
- `dev`: SQLite + sqlite-vec with debug logging and development defaults.

The system is operating-system-shaped rather than library-shaped:
hash-chained reasoning audit logs, content-addressed DAG versioning on every
memory, a plugin compression contest with a persisted per-decision audit trail,
SSRF-hardened outbound webhooks, cross-instance federation, owner+namespace
tenancy, shared read-visibility predicates across live and historical memory
surfaces, a model registry with scheduled sync from provider APIs and Arena.ai
Elo rankings, request-scoped observability, and an OpenAI-compatible gateway
that injects memory context on the fly.

The runtime provides a `PersistenceBackend` abstraction over six database
backends, deployment profiles, a unified CLI, and Redis-coordinated
multi-worker support, plus GDPR
deletion-request workers, the closed MORPHEUS divergent dream-state pipeline,
PERSEPHONE archival, PANTHEON, KRONOS, NATS routing-audit substrate, DAG wiring
for compression derivations, and MCP cross-tenant security gates.
**Oracle AI Database 26ai**, **IBM Db2 12.1.5**, **MySQL** and **MariaDB** are
first-class persistence backends behind the same `PersistenceBackend` ABC,
exercised by the shared parity test suite. Apache-2.0.

## 2. System Scope

### 2.1 In scope

- **Memory**: CRUD, search, DAG versioning with branch/merge, knowledge-graph
  triples, categories + namespaces, background compression with persisted audit.
- **Persistence**: `mnemos.persistence.base.PersistenceBackend` with six
  concrete backends, swapped at startup based on `MNEMOS_DATABASE_DSN` /
  `MNEMOS_PERSISTENCE_BACKEND` / `MNEMOS_PROFILE`:
  - `PostgresBackend` (asyncpg + pgvector HNSW + RLS + LISTEN/NOTIFY) —
    `mnemos/persistence/postgres.py`
  - `SqliteBackend` (aiosqlite + sqlite-vec + FTS5 + JSON1 + WAL) —
    `mnemos/persistence/sqlite.py`
  - `OracleBackend` (oracledb + Oracle AI Database 26ai `VECTOR({{embedding_dim}}, FLOAT32)`
    exact cosine scan + JSON Duality + optional TDE) — `mnemos/persistence/oracle.py`
  - `Db2Backend` (ibm_db + Db2 12.1.5 EAP `VECTOR({{embedding_dim}}, FLOAT32)` + DiskANN
    vector index — functionality validated using `EUCLIDEAN`, the metric
    supported by the 12.1.5 EAP vector index). **Runs through Db2 Oracle Compatibility
    Mode** (`DB CFG ORA_COMPATIBILITY ON`) — subclasses `OracleBackend` and
    inherits the Oracle SQL surface verbatim, with cursor-level token
    translation (`SYSTIMESTAMP`→`CURRENT TIMESTAMP`, `:name` binds → `?`
    positional, etc.) at query time. This carries parse-time overhead and
    prevents the Db2 optimizer from seeing native dialect tokens directly;
    a full **native Db2 dialect port** is planned in
    `docs/native-db2-port-plan.md` and will A/B native vs Oracle-compat on the
    same DiskANN index. `Db2MemoryRepository.semantic_search` is already
    overridden with native Db2 SQL (`VECTOR_DISTANCE(..., EUCLIDEAN)` +
    `FETCH APPROX FIRST`) so the DiskANN index actually engages on the
    user-facing query path. Module: `mnemos/persistence/db2.py`
  - `MysqlBackend` (aiomysql + MySQL 9.0+ `VECTOR` columns and
    `VECTOR_DISTANCE` / `TO_VECTOR`). `VECTOR_DISTANCE` ships in MySQL
    Enterprise / HeatWave and the managed services built on them, not in
    Community Edition — this is the Enterprise/cloud MySQL-family backend.
    Module: `mnemos/persistence/mysql.py`
  - `MariadbBackend` (aiomysql + MariaDB 11.7+ `VECTOR` columns,
    `VEC_DISTANCE_COSINE` / `VEC_FromText`, HNSW `VECTOR INDEX`). MariaDB
    Community ships native vector search, making this the default
    open-source self-hosted backend. It reuses the MySQL pool, transaction,
    cursor, and repository machinery and overrides only the vector DDL and
    the JSON-binding paths (MariaDB has no native `CAST(... AS JSON)`).
    Module: `mnemos/persistence/mariadb.py`
- **Reasoning (GRAEAE)**: multi-LLM consultation across registered providers
  with cryptographic hash-chain audit, Custom Query lineup selection,
  routing-strategy modes (`auto`, `local`, `external`, `all`), reasoning-shape
  modes (`single`, `debate`, `majority`), and Redis-backed reliability
  primitives for multi-worker operation.
- **Gateway**: OpenAI-compatible `/v1/chat/completions` + `/v1/models` with
  registry-backed provider resolution, memory context injection, propagated
  generation controls, request-level memory-injection opt-out, SSE streaming,
  and explicit pass-or-400 handling for provider-specific
  tool/format/multimodal support.
- **PANTHEON**: `/pantheon/v1` unified LLM facade with adaptive routing,
  route explanation, agentic-tier caps, and routing-log feedback into MNEMOS.
- **Sessions**: multi-turn conversation state with memory injection at turn
  boundaries. Legacy session compression columns were removed in v3.5.
- **Tenancy**: per-user `owner_id` + `namespace` two-axis gate; root bypasses
  both. Live memory reads use owner/federation/world/group visibility; version
  and DAG history use per-snapshot visibility.
- **Auth**: Bearer API keys (`/admin/users/{id}/apikeys`), OAuth/OIDC browser
  login (authlib), and RLS-capable schema on the Postgres profile.
- **Federation**: pull-based cross-instance sync with Bearer-auth peers,
  schema-compat preflight, compound feed cursor, per-memory opt-in, and
  loop-prevention via `federation_source`.
- **Webhooks**: SSRF-hardened outbound delivery with HMAC signing, persisted
  leases, retry-chain convergence, and terminal-success database guard.
- **Portability**: MIF v1.5.0 and MPF export/import with sidecars, migrate-in
  adapters, universal ingest, and STYX encrypted backups. Docling-based
  document conversion remains an optional extra.
- **Observability**: request-ID ContextVar, Prometheus `/metrics`,
  OpenTelemetry spans (opt-in), structured JSON logs (opt-in).
- **MORPHEUS**: operator-triggered dream-state runs with REPLAY / CLUSTER /
  CONSOLIDATE (optional, between CLUSTER and SYNTHESISE) / SYNTHESISE /
  EXTRACT / COMMIT phases, cluster introspection, namespace scoping, and
  rollback by `morpheus_run_id`.
- **PERSEPHONE**: cold-set archival with zstd-compressed archive storage and
  eligibility forecasting.
- **Deletion lifecycle**: GDPR right-to-be-forgotten deletion-request lifecycle
  with target-scope write fencing across all six backends, bounded verify
  retries (resetting to `confirmed` on verify exhaustion), and soft-delete /
  hard-delete workers.
- **KRONOS**: CPU recall-pattern anomaly detection, namespace drift detection,
  recall-load forecasting, and PERSEPHONE eligibility forecast.
- **NATS substrate**: bounded v0.2 slice for PANTHEON routing-log publication
  and optional audit consumer.
- **Two-protocol surface**: REST over HTTP plus MCP over stdio and HTTP/SSE
  from one tool registry.

### 2.2 Explicitly out of scope

- Federation per-peer ACL beyond the current peer credentials, namespace
  filters, category filters, and feed role gate.
- Redis-backed PANTHEON cap buckets, KRONOS Tesseract GPU integration, Hatchet
  workflow-engine integration, web UX in `mnemos-web`, mobile native clients,
  hosted MNEMOS Cloud, and broader Rust rewrites. These are v5.1+ tracks unless
  `ROADMAP.md` says otherwise.

### 2.3 Non-goals (permanent)

- General-purpose key-value store. Use Redis.
- Blob storage. Memory content is text; binary handling is upstream of MNEMOS.
- Inference engine. MNEMOS routes to providers (OpenAI, Together, Groq, local
  vLLM/Ollama); it does not serve model weights.
- Application framework. MNEMOS is the memory kernel that agents call; agent
  logic lives in callers.

## 3. Architecture And Subsystem Inventory

The source tree is organized by boundary:

```text
mnemos/
  api/routes/      FastAPI route adapters
  core/            config, lifecycle, visibility, pool, resilience primitives
  db/              repository functions and SQL access helpers
  db_migrations/   ordered SQL migration chains, one per dialect
  domain/          business logic: compression, GRAEAE, MORPHEUS, portability
  persistence/     backend ABC plus the six concrete backend implementations
  audit/           audit-chain key material and proof generation
  federation/      cross-instance pull client and schema preflight
  nats/            routing-audit publication and consumer
  portability/     MPF reader/writer and sidecar handling
  runtime/         embedder backends and hardware probing
  mcp/             stdio + HTTP/SSE transports and tool registry
  webhooks/        validation, dispatcher, delivery/recovery/repair workers
  workers/         out-of-process background workers
  installer/       install wizard, db bootstrap, service generation
  tools/           CHARON/MPF utilities and adapters
  cli/             unified Typer command surface
```

Eight import-linter contracts enforce the architecture in CI: layered
api -> domain -> persistence/db -> core; API routes do not call `mnemos.db`
directly; domain modules remain sibling-independent; MCP does not call route
handlers as functions; routes do not import each other's private names;
webhooks are independent from domain; persistence has no upward dependencies;
core has no upward dependencies.

### 3.1 Storage layer

| ID | REST router | DB tables | Role |
|----|-------------|-----------|------|
| memories | `mnemos/api/routes/memories.py` | `memories` | Core CRUD + search; hot-path compression-variant reads via three-tier COALESCE |
| versions | `mnemos/api/routes/versions.py` | `memory_versions`, `memory_branches` | Read-only view over the DAG with per-snapshot visibility |
| dag | `mnemos/api/routes/dag.py` | `memory_versions`, `memory_branches` | Git-like operations: log, branch, merge, revert; same-memory parent guards |
| kg | `mnemos/api/routes/kg.py` | `kg_triples` | Knowledge-graph triples with subject/predicate/object |
| entities | `mnemos/api/routes/entities.py` | `entities` | Named-entity registry with tenancy gates |
| state | `mnemos/api/routes/state.py` | `state` | Arbitrary key/value state attached to memories |
| journal | `mnemos/api/routes/journal.py` | `journal` | Append-only operational log |

### 3.2 Reasoning layer

| ID | REST router / module | DB tables | Role |
|----|----------------------|-----------|------|
| consultations | `mnemos/api/routes/consultations.py` + `mnemos/domain/graeae/engine.py` | `graeae_consultations`, `graeae_audit_log`, `consultation_memory_refs` | Multi-LLM reasoning with hash-chain audit (GRAEAE add-on) |
| providers | `mnemos/api/routes/providers.py` + `mnemos/domain/graeae/provider_sync.py` | `model_registry`, `model_registry_sync_log` | Provider inventory + model registry + scheduled sync (GRAEAE add-on) |

GRAEAE reliability modules live under `mnemos/domain/graeae/`. Redis-backed
rate limiter, circuit breaker, and concurrency limiter coordinate multi-worker
server deployments; the in-process fallback is retained for edge/dev and logs a
warning when used with multiple workers.

### 3.3 Access, auth, and cross-instance layers

| ID | REST router / module | DB tables | Role |
|----|----------------------|-----------|------|
| openai_compat | `mnemos/api/routes/openai_compat.py`, `mnemos/domain/openai_compat/` | `model_registry`, `session_messages` | OpenAI-compatible gateway with memory injection and provider capability validation |
| sessions | `mnemos/api/routes/sessions.py` | `sessions`, `session_messages`, `session_memory_injections` | Multi-turn conversation state |
| health | `mnemos/api/routes/health.py` | `memory_stats` | Liveness, readiness, profile, and statistics |
| admin | `mnemos/api/routes/admin.py` | `users`, `api_keys`, `oauth_providers`, `groups`, `user_groups` | User/key/group/provider provisioning |
| oauth | `mnemos/api/routes/oauth.py` | `oauth_identities`, `oauth_sessions` | OAuth/OIDC browser login |
| visibility | `mnemos/core/visibility.py` | - | Live and historical read predicates; `MN001` conflict mapping |
| federation | `mnemos/api/routes/federation.py` | `federation_peers`, `federation_sync_log` | Pull-based peer sync and schema preflight |
| webhooks | `mnemos/api/routes/webhooks.py`, `mnemos/webhooks/` | `webhook_subscriptions`, `webhook_deliveries` | Outbound delivery, leases, repair/recovery |
| portability | `mnemos/api/routes/portability.py`, `mnemos/domain/portability/`, `mnemos/portability/charon.py` | - | Core `/v1/export` + `/v1/import`; MPF orchestration and MIF bundle adapter |
| ingest | `mnemos/api/routes/ingest.py` | - | Core universal ingest; Docling-based PDF/DOCX/HTML conversion uses the optional `docling` extra |

### 3.4 Persistence feature matrix

| Capability | Postgres | SQLite | Oracle | Db2 | MySQL | MariaDB |
|---|---|---|---|---|---|---|
| Module | `persistence/postgres.py` | `persistence/sqlite.py` | `persistence/oracle.py` | `persistence/db2.py` | `persistence/mysql.py` | `persistence/mariadb.py` |
| Driver | asyncpg | aiosqlite | oracledb (thin by default) | ibm_db | aiomysql | aiomysql |
| Minimum server | PostgreSQL 16 to 19 with pgvector (CI runs 16 and 19) | SQLite 3.35.0 (enforced at open by `_check_sqlite_version`) | Oracle AI Database 26ai | Db2 12.1.5 EAP | MySQL 9.0+ (Enterprise / HeatWave) | MariaDB 11.7+ |
| Vector search | pgvector HNSW (`vector`) | sqlite-vec when available, cosine fallback otherwise | Exact cosine scan (`VECTOR({{embedding_dim}}, FLOAT32)`, default `1024`) | DiskANN (`VECTOR({{embedding_dim}}, FLOAT32)`, default `1024`, `EUCLIDEAN`) — see note | `VECTOR` + `TO_VECTOR` / `VECTOR_DISTANCE` | `VECTOR` + `VEC_FromText` / `VEC_DISTANCE_COSINE`, HNSW `VECTOR INDEX` |
| Full-text search | tsvector / `plainto_tsquery` | FTS5 | Oracle Text (LIKE/INSTR fallback today) | LIKE/INSTR fallback | `FULLTEXT` + `MATCH … AGAINST` | `FULLTEXT` + `MATCH … AGAINST` |
| JSON | `jsonb` | JSON text + JSON1 | JSON Duality View | JSON BSON | native `JSON` columns | `LONGTEXT` + `JSON_VALID` CHECK (no `CAST(… AS JSON)`) |
| Placeholders | `$n` numeric | `?` positional | `:name` named | `?` positional (translated from `:name`) | `%s` positional | `%s` positional |
| Transactions | ACID, row locks, advisory locks | WAL, serialized writer mutex | ACID, row locks | ACID, row locks | InnoDB ACID, row locks | InnoDB ACID, row locks |
| Tenancy enforcement | application predicates + optional RLS | application predicates only | application predicates (visibility renderer) | application predicates (visibility renderer) | application predicates (visibility renderer) | application predicates (visibility renderer) |
| Notifications | LISTEN/NOTIFY | polling | AQ (planned) | event queue (planned) | polling | polling |
| Multi-worker profile | supported with Redis | not recommended; edge/dev are single-worker | supported with Redis | supported with Redis | supported with Redis | supported with Redis |
| TDE / column encryption | optional via pgcrypto | n/a | Oracle TDE | Db2 native encryption | InnoDB tablespace encryption | InnoDB tablespace encryption |

Db2 vector note: `Db2MemoryRepository.semantic_search` is overridden with native
Db2 SQL (`VECTOR_DISTANCE(..., EUCLIDEAN)` + `FETCH APPROX FIRST K ROWS ONLY`)
so the DiskANN index engages on the user-facing query path.
`MNEMOS_DB2_VECTOR_INDEX=approx|exact` toggles index engagement, and
`Db2Backend.open` probes the `DB2_VECTOR_INDEXING=YES` registry variable and
warns when it is missing.

### 3.5 Workers, compression, and client protocols

| Surface | Entry point | Role |
|---|---|---|
| API | `mnemos.api.main:app` via `mnemos serve` | REST service on port 5002 |
| CLI | `mnemos.cli.main:app` | `serve`, `install`, `worker`, `export`, `import`, `consult`, `health`, `version` |
| MCP | `mnemos.mcp.stdio`, `mnemos.mcp.http` | 48 tools from `mnemos/mcp/tools/` |
| Distillation worker | `mnemos/workers/distillation.py` | Drains `memory_compression_queue`; runs APOLLO + ARTEMIS contests |
| Registry sync | `scripts/sync_provider_models.py` | Scheduled provider + Arena/LMArena sync |

Compression engines live under `mnemos/domain/compression/`: ARTEMIS is
CPU-only extractive compression; APOLLO is schema-aware dense encoding with
optional LLM fallback. Contest orchestration, scoring profiles, and persistence
live in that package and the backend repositories.

## 4. Data Model

### 4.1 Core tables (32 core tables shown; 95 tables across full migration set)

The table below lists the 32 core tables; subsequent migrations add tables for
deletion requests/log, PERSEPHONE archival, PANTHEON routing/budget/cooldowns,
KNEMON usage ledger/plans, audit chain, ACLs, PINAKES compiled records/review/
scheduler, export snapshots, agent identities, source intake, retrieval weights,
MCP OAuth/audit, federation journal/tombstones, and MORPHEUS queues/leases (95
tables total across the Postgres migration set).

| # | Table | Tenancy | Purpose |
|---|-------|---------|---------|
| 1 | `memories`                       | owner_id, namespace | Core memory content + FTS + embedding |
| 2 | `memory_versions`                | (inherits)          | DAG version history; `commit_hash`, `parent_version_id`, `merge_parents UUID[]`, `branch` |
| 3 | `memory_branches`                | (inherits)          | Branch HEAD pointers |
| 4 | `memory_compression_queue`       | owner_id            | Work queue for `mnemos/workers/distillation.py` |
| 5 | `memory_compression_candidates`  | —                   | Full contest audit (winner + losers + reject_reason + scores) |
| 6 | `memory_compressed_variants`    | —                   | Current winning variant per memory (hot-path read target) |
| 7 | `memory_stats`                   | —                   | Cached aggregates for `/stats` |
| 8 | `kg_triples`                     | owner_id, namespace | Subject/predicate/object with embeddings on each leg |
| 9 | `entities`                       | owner_id, namespace | Named entity registry |
| 10 | `state`                         | owner_id, namespace | Arbitrary k/v |
| 11 | `journal`                       | owner_id, namespace | Append-only operational log |
| 12 | `users`                         | —                   | Accounts (role: user / root / federation), `namespace` column |
| 13 | `api_keys`                      | (FK user_id)        | Hashed Bearer tokens |
| 14 | `groups`                        | —                   | Group memberships |
| 15 | `user_groups`                   | (FK user+group)     | Join table |
| 16 | `oauth_providers`               | —                   | OIDC provider configuration |
| 17 | `oauth_identities`              | (FK user_id)        | Linked external identities |
| 18 | `oauth_sessions`                | (FK user_id)        | Active OIDC sessions |
| 19 | `sessions`                      | user_id, namespace  | Chat session metadata |
| 20 | `session_messages`              | (FK session)        | Per-turn messages |
| 21 | `session_memory_injections`     | (FK session)        | Which memories were injected into which turn |
| 22 | `graeae_consultations`          | owner_id, namespace | GRAEAE consultation rows (prompt + consensus + cost + latency) |
| 23 | `graeae_audit_log`              | (FK consultation)   | Hash-chained audit (prev_hash → current_hash) |
| 24 | `consultation_memory_refs`      | (FK consultation)   | Memories referenced by a consultation |
| 25 | `model_registry`                | —                   | Provider × model catalog with Elo, cost, deprecated flags |
| 26 | `model_registry_sync_log`       | —                   | Scheduled-sync operational history |
| 27 | `federation_peers`              | —                   | Bearer-authenticated peer instances |
| 28 | `federation_sync_log`           | (FK peer)           | Pull history + error log |
| 29 | `webhook_subscriptions`         | owner_id            | URL + events + HMAC secret (per-subscription) |
| 30 | `webhook_deliveries`            | (FK subscription)   | Delivery attempts + status + retries |
| 31 | `compression_quality_log`       | —                   | Per-decision compression-quality records |
| 32 | `morpheus_runs`                 | owner_id, namespace | MORPHEUS/APOLLO S-IVB run state and rollback contract |

**Primary key types**: string (memory IDs follow `mem_...` +
`fed:peer:...` federated prefix conventions), UUID (`gen_random_uuid`)
for version IDs and per-row surrogates.

**Vector column**: `vector({{embedding_dim}})` on `memories.embedding` (pgvector
extension). Default embedding dimension is `1024` (`bge-m3`); configurable via
`MNEMOS_EMBED_MODEL` and `MNEMOS_EMBEDDING_DIM` when swapping models.

**Content-addressed column**: `memory_versions.commit_hash` (SHA-256
of memory_id + version_num + content + snapshot_at). Unique index.

### 4.2 Migrations

SQL migrations live under `mnemos/db_migrations/`, are idempotent, and are
ordered per dialect: the Postgres chain at the top level of that directory plus
`mnemos/db_migrations/migrations/`, and dialect mirrors in
`mnemos/db_migrations/migrations_sqlite/`, `migrations_oracle/`,
`migrations_db2/`, `migrations_mysql/`, and `migrations_mariadb/`.

The canonical Postgres order is the 92-entry `mnemos/db_migrations/postgres_manifest.txt`
(loaded by `postgres_migration_paths()` in `mnemos/persistence/schema.py` and
consumed by `mnemos/installer/db.py`), mirrored by the `docker-compose.yml` and
`docker-compose.staging.yml` initdb mounts. Component-scoped installs apply a
subset of it via `selected_migration_groups()`; the order within the subset is
preserved because later migrations assume earlier schema. Entries 1–76 below
cover the historical v1–v5.4 + initial numbered baseline; entries 77–92 extend
it through v8.1 (see `mnemos/db_migrations/postgres_manifest.txt` for the full
92-entry list).

1. `migrations.sql` (v1 baseline)
2. `migrations_v1_multiuser.sql` (users, api_keys, groups, RLS policies)
3. `migrations_v2_versioning.sql` (memory_versions + trigger)
4. `migrations_v2_sessions.sql` (sessions stack)
5. `migrations_model_registry.sql` (provider/model catalog)
6. `migrations_v3_dag.sql` (DAG columns, branches, octopus-merge support)
7. `migrations_v3_graeae_unified.sql` (consultations + hash-chain audit)
8. `migrations_v3_webhooks.sql` (subscriptions + deliveries)
9. `migrations_v3_oauth.sql` (OIDC provider/session tables)
10. `migrations_v3_federation.sql` (peers + federation role)
11. `migrations_v3_ownership.sql` (ownership / permission comments)
12. `migrations_v3_1_compression.sql` (queue + candidates + variants)
13. `migrations_v3_1_versioning_fix.sql` (convert_to UTF8 bytea cast)
14. `migrations_v3_1_2_kg_tenancy.sql` (KG tenancy)
15. `migrations_v3_1_2_audit_log_columns.sql` (audit column backfill)
16. `migrations_v3_2_user_namespace.sql` (`users.namespace`)
17. `migrations_v3_2_entities_namespace.sql` (`entities.namespace`)
18. `migrations_v3_2_2_version_snapshot_new_values.sql` (UPDATE snapshots record NEW)
19. `migrations_v3_3_morpheus.sql` (MORPHEUS runs)
20. `migrations_v3_3_morpheus_namespace.sql` (MORPHEUS namespace)
21. `migrations_v3_3_recall_tracking.sql` (recall counters)
22. `migrations_charon_trigger_guard.sql` (trigger suppression guard)
23. `migrations_v3_4_federation_compat.sql` (schema preflight fields)
24. `migrations_v3_5_trigger_same_memory_parent.sql` (same-memory branch HEAD guard; `MN001`)
25. `migrations_v3_5_rls_group_select_unix_bits.sql` (RLS group-read parity)
26. `migrations_v3_5_webhook_retry_terminal_state.sql` (retry terminal-state repair)
27. `migrations_v3_5_webhook_attempt_lease.sql` (persisted webhook leases)
28. `migrations_v3_5_webhook_writer_revision.sql` (current-writer marker)
29. `migrations_v3_5_webhook_status_updated_at.sql` (status transition timestamp)
30. `migrations_v3_5_webhook_superseded_marker.sql` (superseded audit marker)
31. `migrations_v3_5_webhook_attempt_unique.sql` (live successor uniqueness)
32. `migrations_v3_5_webhook_succeeded_unique.sql` (single succeeded chain peer)
33. `migrations_v3_5_webhook_succeeded_terminal_trigger.sql` (terminal success guard)
34. `migrations_v3_5_entities_namespace_unique.sql` (entity uniqueness includes namespace)
35. `migrations_v3_5_state_journal_namespace.sql` (state/journal namespace columns)
36. `migrations_v3_5_session_compression_ratio_drop.sql` (drop fiction ratio columns)
37. `migrations_v3_5_session_compression_legacy_drop.sql` (drop legacy session compression fields)
38. `migrations_v3_5_sessions_consultations_namespace.sql` (sessions/consultations namespace)
39. `migrations_v4_2_users_username.sql` (`users.username`)
40. `migrations_v4_2_compression_candidates_nullable_tokens.sql` (nullable token counts)
41. `migrations_v4_2_state_value_text.sql` (widen `state.value` to text)
42. `migrations_v4_2_document_import_chunk_idempotency.sql` (per-chunk import idempotency)
43. `migrations_v4_2_deletion_requests.sql` (GDPR deletion-request table)
44. `migrations_v4_2_deletion_requests_blank_namespace_cleanup.sql` (blank-namespace backfill)
45. `migrations_v4_2_deletion_requests_soft_delete_columns.sql` (soft-delete columns)
46. `migrations_v4_2_deletion_requests_sweep_verifying.sql` (sweep/verifying states)
47. `migrations_v4_2_compression_dag.sql` (compression-derivation DAG wiring)
48. `migrations_v4_2_morpheus_consolidate.sql` (MORPHEUS CONSOLIDATE phase)
49. `migrations_v4_2_morpheus_extract.sql` (MORPHEUS EXTRACT phase)
50. `migrations_v4_2_persephone.sql` (PERSEPHONE archival tables)
51. `migrations_v4_2_pantheon_routing_audit.sql` (PANTHEON routing audit)
52. `migrations_v5_0_consolidated_at.sql` (`consolidated_at` marker)
53. `migrations_v5_0_morpheus_extract_run_memories.sql` (extract-run ↔ memory join)
54. `migrations_v5_0_2_artemis_dedup.sql` (ARTEMIS candidate dedup)
55. `migrations_v5_0_3_timestamp_tz_upgrade.sql` (timestamptz upgrade)
56. `migrations_v5_1_0_deletion_log.sql` (append-only deletion log)
57. `migrations_v5_2_0_nats_outbox_idempotency.sql` (NATS outbox idempotency)
58. `migrations_v5_2_2_fts_gin_index.sql` (FTS GIN index)
59. `migrations_v5_3_3_deletion_log_export_index.sql` (deletion-log export index)
60. `migrations_v5_3_4_mcp_audit_log.sql` (MCP audit log)
61. `migrations_v5_3_5_model_registry_capabilities_gin.sql` (registry capabilities GIN)
62. `migrations_v5_4_0_mcp_oauth.sql` (MCP OAuth client/token tables)
63. `migrations_v5_4_1_morpheus_extract_failures.sql` (extract failure records)
64. `migrations/0021_hive_agents.sql` (hive agent registry; created before entry 69 alters it)
65. `migrations/0032_usage_ledger.sql` (usage ledger)
66. `migrations/0033_subscription_plans.sql` (subscription plans)
67. `migrations/0034_usage_ledger_session_tracking.sql` (per-session usage tracking)
68. `migrations/0035_subscription_plans_date_aware.sql` (date-aware plan limits)
69. `migrations/0036_hive_agents_subscription_pools.sql` (agent ↔ subscription pools)
70. `migrations/0037_deepseek_direct_provider_seed.sql` (registry provider seed)
71. `migrations/0038_oauth_sessions_consultations.sql` (OAuth session ↔ consultation link)
72. `migrations/0039_knemon_dispatch_rule_refresh.sql` (dispatch-rule refresh)
73. `migrations/0039_subscription_plan_current_limits.sql` (current plan limits)
74. `migrations/0043_memory_acl.sql` (per-principal memory ACL grants)
75. `migrations/0048_memory_versions_visibility.sql` (per-snapshot visibility columns)
76. `migrations/0054_memory_tags.sql` (memory tags)

Entries 1–63 sit at the top level of `mnemos/db_migrations/`; entries 64–76 are
relative to `mnemos/db_migrations/migrations/`.

All migrations pattern: `BEGIN; <add-column>/<backfill>/<set-default>
/<set-not-null>/<add-constraint>; COMMIT;`. Idempotent via
`IF NOT EXISTS` and `ADD COLUMN IF NOT EXISTS`. A migration that is absent on
disk is skipped rather than failing; the first migration that errors aborts the
run, because later migrations assume earlier schema.

### 4.3 Referential integrity

22+ foreign-key edges across the schema. Each edge declares an
explicit `ON DELETE` semantic (`CASCADE`, `SET NULL`, or `RESTRICT`) —
no loose string joins. The FK from `memory_branches.head_version_id` can
prove the target version exists; the v3.5 trigger replacement proves it
belongs to the same memory before ordinary UPDATE/DELETE writes.

### 4.4 Data-model invariants (must always hold)

| # | Invariant |
|---|-----------|
| I1 | Every `memory_versions` row has a `commit_hash`; the hash is deterministic (same content → same hash). |
| I2 | `memory_versions` has FK-less memory_id (versions survive memory deletion). |
| I3 | `memory_branches` HEAD pointer on `main` is strictly increasing in `version_num` per memory. |
| I4 | `memory_compressed_variants` has at most one current winning row per memory_id (primary key on `memory_id`). |
| I5 | `memory_compression_candidates` records every attempt per contest; a completed contest selects one winner into `memory_compressed_variants`, while historical winning candidates remain in the candidate log. |
| I6 | `graeae_audit_log` is a hash-chain: each row's `prev_hash` equals the previous row's `commit_hash` within the same consultation. |
| I7 | Non-root live-memory reads use the shared owner/federation/world/group predicate from `mnemos/core/visibility.py`; writes remain owner+namespace scoped. |
| I8 | Non-root historical reads use the snapshot's own `owner_id`, `namespace`, and `permission_mode`; live-memory visibility does not authorize hidden old snapshots. |
| I9 | DAG walks and branch-head joins are same-memory scoped; `parent_hash` is only emitted for an immediate parent that is also visible. |
| I10 | Ordinary trigger-driven UPDATE/DELETE must resolve an existing non-NULL same-memory branch HEAD or raise SQLSTATE `MN001`. |
| I11 | `federation_source IS NOT NULL ⇒ owner_id='federation'`. |
| I12 | Non-root writes on tenant-scoped tables filter by `owner_id = current_user.owner_id AND namespace = current_user.namespace`. Root role bypasses both. |
| I13 | Webhook URLs are validated at subscribe time and delivery time, including DNS resolution and metadata-host denial. |
| I14 | Webhook retry chains have at most one live successor attempt per attempt number and one terminal succeeded row per `(subscription_id, event_type, payload_hash)` chain. |
| I15 | API keys persisted as `sha256(token)`; tokens never stored plaintext. |
| I16 | `memory.metadata` may carry the reserved key `origin` — a bounded block validated by `mnemos/core/memory_origin.validate_origin` (kind, ref, optional title, retrieved_at, content_hash). A malformed `origin` written through the generic `metadata` field is refused with 4xx at the edge, never silently dropped. |

## 5. Interface Contracts

### 5.1 REST (155 route declarations, 28 core routers)

Core surface breakdown, one row per core router module mounted unconditionally
in `mnemos/api/main.py` (from `mnemos/api/routes/`):

| Router | Routes | Representative path |
|--------|--------|---------------------|
| `admin.py` | 27 | `POST /admin/users`, `POST /admin/users/{id}/apikeys`, `POST /admin/compression/enqueue-all` |
| `federation.py` | 18 | `POST /v1/federation/peers`, `GET /v1/federation/feed`, `GET /v1/federation/schema` |
| `memories.py` | 11 | `POST /v1/memories/search`, `GET /v1/memories/{id}`, `POST /v1/memories/rehydrate` |
| `intake.py` | 8 | `POST /v1/intake/sources`, `POST /v1/intake/sources/{id}/pull` |
| `entities.py` | 7 | `POST /entities`, `GET /entities/{id}`, `POST /entities/{id}/link` |
| `audit.py` | 6 | `GET /v1/audit/pubkey`, `GET /v1/audit/proof`, `GET /v1/audit/inclusion_proof` |
| `dag.py` | 5 | `GET /v1/memories/{id}/log`, `POST /v1/memories/{id}/branch`, `POST /v1/memories/{id}/merge` |
| `kg.py` | 5 | `POST /v1/kg/triples`, `GET /v1/kg/triples`, `GET /v1/kg/timeline/{subject}` |
| `morpheus.py` | 5 | `GET /v1/morpheus/runs`, `POST /admin/morpheus/runs`, `GET /v1/morpheus/runs/{id}/clusters` |
| `oauth.py` | 5 | `GET /auth/oauth/{provider}/login`, `GET /auth/oauth/{provider}/callback` |
| `pinakes.py` | 5 | `POST /v1/pinakes/records/compile`, `GET /v1/pinakes/records`, `POST /v1/pinakes/packs/export` |
| `portability.py` | 5 | `GET /v1/export`, `POST /v1/import`, `POST /v1/export/snapshots` |
| `sessions.py` | 5 | `POST /v1/sessions`, `POST /v1/sessions/{id}/messages` |
| `webhooks.py` | 5 | `POST /v1/webhooks`, `GET /v1/webhooks/{id}/deliveries` |
| `admin_agents.py` | 4 | `POST /admin/agents`, `GET /admin/agents`, `PUT/DELETE /admin/agents/{id}` |
| `openai_compat.py` | 4 | `POST /v1/chat/completions`, `GET /v1/models` |
| `state.py` | 4 | `GET /state/{key}`, `PUT /state/{key}` |
| `versions.py` | 4 | `GET /v1/memories/{id}/versions`, `GET /v1/memories/{id}/diff`, `POST /v1/memories/{id}/revert/{n}` |
| `acl.py` | 3 | per-principal memory grants |
| `admin_decay.py` | 3 | category-decay administration |
| `journal.py` | 3 | `GET /journal`, `POST /journal` |
| `kronos.py` | 3 | `GET /admin/kronos/anomalies`, `GET /admin/kronos/drift`, `GET /admin/kronos/forecast` |
| `tunnels.py` | 3 | `GET /admin/tunnels/status`, `POST /admin/tunnels/start`, `DELETE /admin/tunnels/stop` |
| `document_import.py` | 2 | `POST /v1/documents/import`, `POST /v1/documents/batch-import` (501 without `docling` extra) |
| `health.py` | 2 | `GET /health`, `GET /stats` |
| `ingest.py` | 1 | `POST /ingest/session` |
| `mcp_audit.py` | 1 | `POST /v1/internal/mcp_audit` |
| `narrate.py` | 1 | `GET /v1/memories/{id}/narrate` (APOLLO dense-form narration) |

CHARON (`portability`, `ingest`, and `document_import`) is mounted
unconditionally in `mnemos-core`. Add-on distributions mount further routers on
top of these when installed and enabled: GRAEAE adds `consultations` and
`providers`, PANTHEON adds `/pantheon/v1`, and KNEMON adds the ledger,
dashboard, router, and utilization surfaces. Core boots and serves the table
above with none of them present; the Prometheus `/metrics` router is mounted
separately from `mnemos/core/observability.py`.

All REST endpoints use Pydantic request/response models (defined in
`mnemos/domain/models.py`). All non-public endpoints require Bearer auth or
session cookie. Non-root writes are owner+namespace gated; memory reads
use the live or per-snapshot visibility predicates described in §10.2.

Rate limiting: SlowAPI, on by default (300/minute); disable with `RATE_LIMIT_ENABLED=false`.

Body size: default 5 MB, `MAX_BODY_BYTES` override. Chunked-transfer
aware streaming limiter (not just Content-Length check).

Semantic search fallback (`POST /v1/memories/search`, `semantic=true`).
The semantic branch applies a relevance floor (`min_score`; default
`DEFAULT_SEMANTIC_FLOOR`) and, after the floor, an out-of-distribution
gate (relative margin + lexical anchor). Either gate can EMPTY a semantic
result set that the repository returned as candidates. When that happens,
the SAME request retries the lexical (FTS/ILIKE) path once and serves the
lexical hits, so an exact rare token (a made-up identifier such as
`quokka-zebra-4471`) is still found by an exact-token query even though a
lexical match exists. The retry runs only when the semantic branch actually
ran (an embedding existed and `semantic_search` did not raise); the
pre-filtering zero-row retry and the exception fallback each consume the
one retry, so FTS is never run twice. When the retry serves rows, the
response carries the additive field `semantic_fallback_served: true` (on
`MemoryListResponse`) so callers can tell the hits are lexical, not vector;
the field is `null` on every other path and `semantic_boosted_order` stays
false on the fallback path. The floor is NOT lowered and the OOD gate is
NOT disabled by the fallback. If the lexical retry also finds nothing, the
response is empty — no fabricated hits. Covered by
`tests/test_search_fts_after_floor_q03.py` (fake, runs everywhere) and
`tests/persistence/test_search_fts_after_floor_contract.py` (live arm per
engine whose DSN env var is set).

### 5.2 MCP (stdio and HTTP/SSE, 48 canonical tools + 3 opt-in Hive tools)

Entry points: `mnemos.mcp.stdio` and `mnemos.mcp.http`. Both use the shared
tool registry under `mnemos/mcp/tools/` (`_TOOL_ORDER` in
`mnemos/mcp/tools/__init__.py`, 48 canonical tools, plus 3 opt-in Hive job
tools when `MNEMOS_MCP_HIVE_TOOLS` is enabled). Full parameter reference:
`docs/MCP_TOOLS.md`.

| Tool | Maps to REST / module |
|------|-----------------------|
| `search_memories` | `POST /v1/memories/search` |
| `update_memory` | `PATCH /v1/memories/{id}` |
| `supersede_memory` | `POST /v1/memories/{id}/supersede` |
| `unsupersede_memory` | `DELETE /v1/memories/{id}/supersede` |
| `get_memory` | `GET /v1/memories/{id}` |
| `create_memory` | `POST /v1/memories` |
| `delete_memory` | `DELETE /v1/memories/{id}` |
| `list_memories` | `GET /v1/memories` |
| `read_article` | PINAKES page lookup by slug (`mnemos/mcp/tools/pinakes.py`) |
| `list_articles` | PINAKES page listing |
| `search_articles` | PINAKES corpus search |
| `get_concept` | PINAKES page + outbound links |
| `trace_lineage` | PINAKES backlinks |
| `list_sources` | PINAKES corpus sources |
| `answer_question` | PINAKES cited answer |
| `read_records` | PINAKES token-budgeted compiled records |
| `compile_records` | PINAKES compile memories into records |
| `export_agent_pack` | PINAKES agent-pack export |
| `import_agent_pack` | PINAKES agent-pack import |
| `get_source_trust` | PINAKES source trust tier |
| `attribute_source` | PINAKES trust-tier attribution plan |
| `get_stats` | `GET /stats` |
| `kg_create_triple` | `POST /v1/kg/triples` |
| `kg_search` | `GET /v1/kg/triples` |
| `kg_timeline` | `GET /v1/kg/timeline/{subject}` |
| `update_triple` | `PATCH /v1/kg/triples/{id}` |
| `delete_triple` | `DELETE /v1/kg/triples/{id}` |
| `bulk_create_memories` | `POST /v1/memories/bulk` |
| `log_memory` | `GET /v1/memories/{id}/log` |
| `branch_memory` | `POST /v1/memories/{id}/branch` |
| `diff_memory_commits` | DAG commit diff helper |
| `checkout_memory` | `GET /v1/memories/{id}/commits/{commit}` |
| `list_memory_versions` | `GET /v1/memories/{id}/versions` |
| `get_memory_version` | `GET /v1/memories/{id}/versions/{n}` |
| `verify_memory_lineage` | `GET /v1/audit/proof` / lineage verification |
| `recommend_model` | `GET /v1/providers/recommend` |
| `pantheon_list_models` | in-process PANTHEON catalog — capability-filtered (needs `pantheon`) |
| `pantheon_route_explain` | in-process PANTHEON router — capability-filtered (needs `pantheon`) |
| `graeae_consult` | in-process engine (`/v1/consultations` path) — capability-filtered (needs `graeae`) |
| `graeae_get_consultation` | in-process consultation recall — capability-filtered (needs `graeae`) |
| `list_deletions` | `GET /admin/deletion-log` |
| `intake_list_sources` | `GET /v1/intake/sources` |
| `intake_get_source` | `GET /v1/intake/sources/{id}` |
| `intake_pull_source` | `POST /v1/intake/sources/{id}/pull` |
| `intake_register_source` | `POST /v1/intake/sources` |
| `intake_unregister_source` | `DELETE /v1/intake/sources/{id}` |
| `kronos_anomalies` | `GET /admin/kronos/anomalies` — capability-filtered (needs `kronos`) |
| `kronos_forecast` | `GET /admin/kronos/forecast` — capability-filtered (needs `kronos`) |

Opt-in Hive job tools (enabled via `MNEMOS_MCP_HIVE_TOOLS`, `mnemos/mcp/tools/hive.py`):
`hive_job_list`, `hive_job_get`, `hive_job_create` (bringing the maximum to 51).

The 6 capability-filtered tools above are removed from the registry at
startup (`_filter_unavailable_tools` in `mnemos/mcp/tools/__init__.py`)
when their backing extra isn't installed.

MCP contract-wire regression test: `tests/test_mcp_stdio_wire.py`.

### 5.3 Inter-subsystem

- **Consultation ↔ Provider**: reliability stack guards every
  per-provider HTTP call (circuit breaker + rate limiter + semaphore).
- **Gateway ↔ Registry**: `_resolve_provider_for_model` queries
  `model_registry` first for chat routing, falls back to substring
  heuristic, and 400s on complete miss. `/v1/models` discovery is
  stricter: list/detail responses are registry-only and
  `GET /v1/models/{model_id}` returns 404 for unregistered IDs.
- **Gateway ↔ Provider controls**: `temperature`, `max_tokens`, and
  `top_p` flow through `graeae.route(..., generation_params=...)`.
  OpenAI-style adapters pass `stop`, `n`, penalties, `response_format`,
  and supported tool calls; Anthropic/Gemini map equivalent native
  generation fields. Unsupported tools, response formats, penalties, or
  multimodal content blocks fail at the gateway with HTTP 400.

OpenAI-compatible field support matrix:

| Field | OpenAI-style | Anthropic | Gemini | Unsupported providers |
|-------|--------------|-----------|--------|-----------------------|
| `temperature`, `max_tokens`, `top_p` | Native (`max_completion_tokens` for GPT-5) | Native Messages fields | `generationConfig` | Provider default only if no explicit field |
| `stream` | Native SSE | Single-shot SSE fallback | Single-shot SSE fallback | Single-shot SSE fallback |
| `tools`, `tool_choice` | OpenAI provider passthrough | Claude tool schema mapping | 400 | 400 |
| `response_format` | Passthrough | 400 | JSON MIME mapping for `json_object` | 400 |
| `stop`, `n`, penalties | Passthrough | `stop` only; penalties/n rejected | Native `generationConfig` | 400 |
| content blocks / images | OpenAI vision-capable models | Claude vision | Gemini vision | 400 |
- **Gateway ↔ Memories**: `_search_mnemos_context` left-joins
  `memory_compressed_variants` and COALESCEs winner → raw content.
- **Worker ↔ Queue**: `process_contest_queue` dequeues with
  `FOR UPDATE SKIP LOCKED`, runs engines in parallel, persists via
  `persist_contest` in a single transaction. Stranded-running sweep
  at batch head (`_sweep_stale_running`, default 600s threshold).
- **Worker ↔ Engines**: plugin `CompressionEngine` ABC with
  `supports()` pre-filter and `compress()` async method.
- **Federation ↔ Memories**: pulled memories stamped
  `owner_id='federation'` with `federation_source={peer_url}`; non-root
  reads include them via `(owner_id=$1 OR federation_source IS NOT NULL)`.
- **Webhooks ↔ Events**: internal event bus emits deltas; delivery
  worker drains `webhook_deliveries` with exponential backoff +
  HMAC-SHA256 signing.

## 6. State Machines

### 6.1 GPU circuit breaker (`mnemos/domain/compression/gpu_guard.py`)

Per-endpoint, Redis-backed when configured and in-process otherwise. States:
`CLOSED → OPEN → HALF_OPEN → CLOSED` with:

- Failure threshold (N consecutive) → open.
- Probe identity handshake on `HALF_OPEN` (v3.2): each probe carries
  a token; only the token holder's success/failure transitions state,
  preventing stale probes from corrupting recovery.
- Cooldown timer drives `OPEN → HALF_OPEN`.
- `is_available()` returns `(admitted, probe_token)`; callers use
  `record_success` / `record_failure`.

### 6.2 Compression queue

| State | Transition | Trigger |
|-------|------------|---------|
| `pending`  | `→ running` | `FOR UPDATE SKIP LOCKED` dequeue |
| `running`  | `→ done`    | Engine contest finishes, winner persisted |
| `running`  | `→ failed`  | All engines error OR attempts exceeded |
| `running`  | `→ pending` | Stale sweep (v3.1.1): `started_at < NOW() - threshold AND attempts < max` |
| `running`  | `→ failed`  | Stale sweep terminal: `attempts >= max`, stamped `error='stranded_running: ...'` |

Forward-progress invariant: sweep failure is caught + logged; never
blocks the dequeue. Negative-threshold footgun guarded by
`_parse_stale_threshold_secs()` (v3.2 tail).

### 6.3 Memory DAG

Git-like: `memory_versions` with `parent_version_id` (single parent)
or `merge_parents UUID[]` (octopus merge). `memory_branches` tracks
HEAD per branch per memory_id. `commit_hash = sha256(memory_id |
version_num | content | snapshot_at)`; unique index.

Linear invariant on `branch='main'`: `version_num` strictly
increasing per memory. Non-main branches may share version numbers
with main.

Read contract:

- A caller must first be allowed to read the live memory through
  `read_visibility_predicate` unless root.
- Each historical row is then filtered by `version_visibility_predicate`
  against the snapshot's own `owner_id`, `namespace`, `permission_mode`
  and `group_id` (the group the memory had when the version was taken),
  plus any grant on the memory in `memory_acl`. `memory_versions` does not
  carry `federation_source`, so federation historical visibility is
  intentionally not inferred.
- Commit logs follow only undeleted parents of the same memory. PostgreSQL
  stops once it finds the requested number of visible commits. A log includes
  `parent_hash` only when the immediate parent is in the returned page.

Write contract:

- Branch creation and merging use the branch repository on all six
  backends. The write transaction locks the live memory and rechecks write
  access before selecting the starting version or changing a branch head.
- On PostgreSQL, `merge_branch` and feature-branch `revert_memory` take
  the same `(memory_id, branch)` advisory lock before locking the live row.
- Main-branch revert mutates `memories` under the trigger after checking
  live row drift against the current main HEAD.
- Feature-branch revert is a pure `memory_versions` insert and advances
  only that branch's `memory_branches` row.
- Merge commits copy content/provenance from source and
  owner/namespace/permission from target.
- Trigger-driven UPDATE/DELETE resolves branch HEADs under
  `FOR UPDATE OF mb`; broken branch state raises `MN001` and maps to
  HTTP 409.

### 6.4 OAuth state

Two cookies:
- `mnemos_oauth_state`: Starlette SessionMiddleware cookie; carries
  PKCE verifier + CSRF nonce across the authorize→callback roundtrip;
  `max_age=600`.
- Application session cookie: set after successful login, longer
  lifetime.

### 6.5 Consultation audit hash chain

Each consultation has N audit entries; each entry's `prev_hash`
equals the previous entry's `commit_hash`. `commit_hash = sha256(
prev_hash | prompt | response | provider | quality_score |
timestamp)`. Chain-verify endpoint: `GET /v1/consultations/audit/verify`
(rate-limited 5/min because chain walks are O(N) on a large log).

## 7. Failure Modes

| Subsystem | Failure | Handling |
|-----------|---------|----------|
| Provider outage | Circuit breaker opens | `fast-fail` on subsequent requests; consult() falls back to other providers |
| All providers fail on a consultation | `_compute_consensus` returns `""/0.0/None/0.0/0` | Consultation row still persists with empty consensus; audit chain unbroken |
| GPU endpoint down | `gpu_guard` opens circuit | gpu_required engines return `error='gpu_guard circuit open ...'`; contest records reject_reason='error'; gpu_optional falls back to CPU path |
| Worker dequeues and crashes mid-run | Row stuck in `running` | Next batch's stranded-running sweep reclaims: reset-to-pending if `attempts < max`, terminal-fail otherwise |
| Postgres unreachable at startup | Fail-fast with clear log | No silent degraded mode; service does not start |
| Rate-limit exceeded | `429 Too Many Requests` | With `X-Request-ID` header correlating to server logs (middleware outermost since v3.2 tail) |
| Body too large | `413 Payload Too Large` | Pure-ASGI streaming limiter handles chunked uploads (no in-memory buffering) |
| OAuth state cookie absent | `400 invalid_request` | Typically caused by `MNEMOS_SESSION_SECRET` rotation mid-flight |
| Federation peer lies | Size caps (1 MB/memory, 64 KB metadata) | Bounded blast radius; cap tripped logs peer identity |
| Federation peer sends a huge response | Outbound response cap (`FEDERATION_MAX_RESPONSE_BYTES`, default 64 MiB) | The peer body is read as a stream and abandoned at the cap; the sync fails transiently, nothing is applied, the byte count is in the peer's `last_error` |
| Webhook URL resolves to private IP | Delivery blocked | URL is validated at subscribe and delivery time, including DNS resolution |
| Memory branch state corrupt | `409 Conflict` | Trigger raises `MN001`; API returns branch reconciliation guidance |
| MCP tool call errors out | Structured error response | MCP contract preserved; client sees `is_error=True` + message |

## 8. External Dependencies

### 8.1 Required runtime

- **Python 3.13+** (`requires-python` in `pyproject.toml`).
- **A supported database**: PostgreSQL 16 to 19 with `pgvector` (CI runs 16 and 19) on the `server`
  profile, SQLite on `edge` / `dev`, or one of the Oracle / Db2 / MySQL /
  MariaDB backends. Latency target: <5 ms for the worker's dequeue path.
- **Filesystem**: ~1 KB/row for memory text; ~1.5× row count at
  ~2 KB/row for compression candidates; rolling backups 2× live
  corpus.
- **Network (outbound)**: whatever the caller's LLM providers need
  (OpenAI, Together, Groq, etc.); optional GPU inference endpoint for
  APOLLO LLM fallback (`GPU_PROVIDER_HOST`).

### 8.2 Python dependencies (required core runtime)

The 28 entries in `[project].dependencies` (`pyproject.toml`):

```
fastapi>=0.163.2,<0.170          # HTTP surface
uvicorn[standard]>=0.30.0        # ASGI server
gunicorn>=27.0.0                 # Multi-worker process manager
starlette>=1.10.0                # Middleware + session cookie
pydantic>=2.8.0                  # Models / validation
pydantic-settings>=2.0.0,<2.12   # Settings singleton; upper bound preserves env-over-init precedence
python-multipart>=0.0.34         # File upload handling
cryptography>=50.0.2             # Ed25519 / audit-chain signing
asyncpg>=0.29.0                  # Postgres async driver (primary)
httpx>=0.27.0                    # Outbound HTTP (providers, federation, webhooks)
llama-cpp-python>=0.3            # In-process GGUF embedding generation
slowapi>=0.1.9                   # Rate limiting
limits>=3.6.0                    # SlowAPI backend
python-dotenv>=1.0.0             # .env loading
mcp>=1.30.0,<2                   # MCP stdio + HTTP/SSE server
authlib>=1.9.0                   # OAuth/OIDC
PyJWT>=2.15.0                    # Token signing/verification
anyio>=4.14.2                    # Async runtime primitives
certifi>=2026.10.18              # TLS CA bundle
idna>=3.15                       # IDNA hostname handling
itsdangerous>=2.2.0              # Starlette session signing
typer>=0.9.0                     # Unified CLI
jsonschema>=4.0.0                # MIF / MPF schema validation (CHARON)
PyYAML>=6.0                      # MIF frontmatter parsing (CHARON)
pyrage>=1.1                      # Age encryption (STYX)
boto3>=1.34                      # S3 / R2 backup target (STYX)
google-api-python-client>=2.100  # Google Drive backup target (STYX)
google-auth>=2.23                # Google auth (STYX)
```

`pydantic-settings` is pinned `<2.12` because 2.12 inverted the precedence
between `validation_alias` env vars and init kwargs; MNEMOS constructs
`_DatabaseSettings(**db_section)` from TOML and relies on `PG_BACKEND` /
`PG_DSN` env vars overriding those values. Lift the pin only after the runtime
override path is re-verified.

`psycopg` / `psycopg2` are deliberately not dependencies: both are LGPL-3.0 and
the runtime closure is kept on permissive licenses. The installer's API-key path
uses asyncpg against a real Postgres and otherwise shells out to the operator's
own `psql` binary.

Every other embedder backend — the OpenVINO / optimum-intel path, the
transformers/torch path, fastembed — is an opt-in extra. `mnemos/runtime/embedder.py`
imports them lazily and falls back to llama-cpp when absent.

### 8.3 Python dependencies (optional extras)

34 extras on the `mnemos-core` distribution (`pyproject.toml`). Bundle extras
recurse through `mnemos-core[...]`, so they require pip >= 21.2 or uv.
First-party add-ons (`mnemos-pantheon`, `mnemos-graeae`, `mnemos-knemon`,
`mnemos_hot`) are not published on PyPI and are pinned to GitLab VCS URLs.

```
[project.optional-dependencies]
# Infrastructure
redis      = [redis >=5.0.0]                    # shared rate-limit / resilience counters
tracing    = [opentelemetry-api >=1.27.0, opentelemetry-sdk >=1.27.0,
              opentelemetry-exporter-otlp-proto-http >=1.27.0]
structlog  = [structlog >=25.0.0]
metrics    = [prometheus_client >=0.20.0]       # real /metrics scrape output
docling    = [docling >=2.5.0, docling-core >=2.0.0, pillow >=13.0.0]

# Backends
sqlite     = [aiosqlite >=0.20.0, sqlite-vec >=0.1.6]
oracle     = [oracledb >=4.0.1]                 # thin mode; no Instant Client required
db2        = [ibm_db >=3.2.4]                   # pulls the Db2 CLI driver at build time (amd64 only)
mysql      = [aiomysql >=0.2.0]                 # MySQL 9.0+ and MariaDB 11.7+
enterprise = [mnemos-core[oracle,db2,mysql]]

# Feature layers
morpheus   = [numpy >=1.24]
persephone = [zstandard >=0.25]
pantheon   = [mnemos-pantheon @ git+https://gitlab.com/ncz-os/pantheon.git@<sha>,
              mnemos-graeae @ git+..., mnemos-knemon @ git+...]
kronos     = [numpy >=1.24]
kronos-gpu = [cupy >=12]
knossos    = []
apollo     = []
artemis    = [networkx >=3.3, scipy >=1.11]
nats       = [nats-py >=2.14.0]
hot        = [mnemos_hot @ git+https://gitlab.com/ncz-os/mnemos-hot-rs.git@<sha>]
knemon     = [mnemos-knemon @ git+https://gitlab.com/ncz-os/knemon.git@<sha>]
graeae     = [mnemos-graeae @ git+https://gitlab.com/ncz-os/graeae.git@<sha>,
              mnemos-knemon @ git+...]

# Deployment bundles
edge       = [aiosqlite >=0.20.0, sqlite-vec >=0.1.6]
server     = [mnemos-core[nats,persephone,pantheon,knemon,graeae]]
ml         = [mnemos-core[morpheus,kronos,apollo,artemis,hot]]
interop    = [mnemos-core[knossos]]
full       = [mnemos-core[morpheus,persephone,kronos,knossos,apollo,artemis,nats,hot,edge],
              mnemos-pantheon @ git+..., mnemos-knemon @ git+..., mnemos-graeae @ git+...]

# Embedder acceleration
semantic   = [fastembed >=0.3.0]                # CPU embeddings, ONNX, no torch
gpu        = [fastembed-gpu >=0.3.0]            # NVIDIA CUDA EP via fastembed-gpu
phi        = [openvino-genai >=2024.4.0, fastembed >=0.3.0]  # Intel iGPU via OpenVINO
openvino   = [openvino >=2025.0, optimum-intel[openvino] >=1.20, transformers >=4.40]
cuda       = [torch >=2.3, transformers >=4.40]  # install with the PyTorch CUDA index
amd        = [torch >=2.3, transformers >=4.40]  # install with the PyTorch ROCm index

dev        = [import-linter >=2.0.0, aiosqlite >=0.20.0, sqlite-vec >=0.1.6,
              numpy >=1.24, zstandard >=0.25, nats-py >=2.14.0, aiomysql >=0.2.0,
              pytest >=8.0.0, pytest-asyncio >=0.23.0, pytest-cov >=5.0.0,
              hypothesis >=6.100.0, ruff >=0.5.0]
```

The `semantic` / `gpu` / `phi` runtime extras are deliberately **torch-free**.
`fastembed` uses ONNX runtime for the same MiniLM/Nomic embedding model family
that `sentence-transformers` exposes via torch, but ships ~10–20 MB instead of
~700 MB–1 GB of torch + NVIDIA binary weight. The `openvino` / `cuda` / `amd`
extras are the heavier transformers-based alternatives for hosts that want them.

GPU acceleration is gated behind the ``[gpu]`` extra (NVIDIA CUDA EP)
or ``[phi]`` extra (Intel iGPU OpenVINO). Apple Silicon hosts use
``[ml]`` (CPU fastembed); MLX / CoreML EP integration is a v4.3+
candidate. Tegra hosts use ``[ml]`` as well; TensorRT / TRT-LLM
integration is out of scope.

Use ``python -m mnemos.runtime.hardware`` (or ``mnemos doctor``)
on the target host to print the suggested extra before running
the pip install.

### 8.4 External service dependencies

- **LLM providers** (any subset): OpenAI, Anthropic-compatible
  proxies, Google Gemini, Groq, Together, Perplexity, local Ollama,
  local vLLM. At least one required for GRAEAE; zero required for
  memory-only use.
- **OpenTelemetry collector** (OTLP/HTTP): optional.
- **Prometheus scraper**: optional.
- **OIDC provider** (Google, GitHub, Okta, etc.): optional, for the
  OAuth login flow.
- **Peer MNEMOS instances**: for federation; zero required.

## 9. Configuration

### 9.1 Environment-variable surface (~105 `MNEMOS_` vars)

`mnemos/core/config.py` declares roughly 160 settings aliases, ~105 of them
`MNEMOS_`-prefixed; the rest are per-subsystem standards (`PG_*`, `OTEL_*`,
`GPU_PROVIDER_*`). The groups below are the load-bearing ones.

**Bind + DB**
- `MNEMOS_BIND` (127.0.0.1), `MNEMOS_PORT` (5002)
- `MNEMOS_DATABASE_DSN` — **preferred** single-DSN backend selector.
  Scheme determines backend. Accepted prefixes, per
  `mnemos/core/lifecycle.py`: `postgres:` / `postgresql:`, `sqlite:`,
  `oracle:` / `oracle+oracledb:`, `db2:` / `ibm_db2:` / `db2+ibm_db:`,
  `mysql:` / `mysql+aiomysql:`, `mariadb:` / `mariadb+aiomysql:`.
  Overrides the per-backend env vars below.
- `MNEMOS_PERSISTENCE_BACKEND` / `PG_BACKEND` — explicit backend selector, used
  when no DSN is set. Accepted names: `postgres` / `postgresql` / `pg`,
  `sqlite` / `sqlite3`, `oracle` / `oracledb` / `oracle+oracledb`, `db2` /
  `ibm_db2` / `ibmdb2` / `db2+ibm_db`, `mysql` / `mysql+aiomysql`, `mariadb` /
  `mariadb+aiomysql`, or `auto`. Anything else fails startup with
  "expected postgres, sqlite, oracle, db2, mysql, mariadb, or auto".
- `PG_HOST`, `PG_PORT`, `PG_DATABASE`, `PG_USER`, `PG_PASSWORD`
  (the `_DatabaseSettings` class in `mnemos/core/config.py`
  uses `env_prefix="PG_"`)
- `ORACLE_DSN` — Oracle AI Database 26ai connection string,
  e.g. `oracle://user:pass@host:1521/service_name`
  (consumed by `_parse_oracle_dsn` in `mnemos/persistence/oracle.py`).
- `DB2_DSN` — IBM Db2 12.1.5 connection string,
  e.g. `db2://user:pass@host:50000/dbname`
  (consumed by `_parse_db2_dsn` in `mnemos/persistence/db2.py`).
- MySQL and MariaDB are selected through `MNEMOS_DATABASE_DSN` only,
  e.g. `mysql://user:pass@host:3306/mnemos` or
  `mariadb://user:pass@host:3306/mnemos`. Selecting either backend without a
  matching DSN fails startup with the scheme it expected.
- `PG_POOL_MIN` (5), `PG_POOL_MAX` (20)

**Oracle pool + vector knobs**
- `MNEMOS_ORACLE_POOL_MIN` (2), `MNEMOS_ORACLE_POOL_MAX` (10),
  `MNEMOS_ORACLE_POOL_INCREMENT` (1) — `oracledb.create_pool_async`
  sizing.
- `MNEMOS_ORACLE_STMT_CACHE_SIZE` (20) — per-session cursor cache.
- `MNEMOS_ORACLE_POOL_ACQUIRE_TIMEOUT` (60s) — seconds before
  `pool.acquire()` gives up; explicit so a saturated pool fails fast
  instead of blocking forever.
- `MNEMOS_ORACLE_PDB` — optional; when set and the DSN targets
  `CDB$ROOT`, the per-session callback issues
  `ALTER SESSION SET CONTAINER = <pdb>`.
- `MNEMOS_ORACLE_DRCP=YES` — opt-in to Database Resident Connection
  Pooling (`cclass='MNEMOS'`, `purity=SELF`); requires
  `EXECUTE DBMS_CONNECTION_POOL.START_POOL` on the server side.
- `MNEMOS_ORACLE_THICK=YES` — call `oracledb.init_oracle_client()`
  before pool creation. Fails loud when Instant Client is missing.
- `MNEMOS_VECTOR_DIM_MAX` (4096) — cap on `embedding` length accepted
  by the Oracle / Db2 `semantic_search` paths. NaN / Inf are always
  rejected; the cap protects against accidental giant-array binds.

Backend selection precedence, resolved by `_select_persistence_backend()` in
`mnemos/core/lifecycle.py` (highest first):

1. An explicitly set `MNEMOS_DATABASE_DSN` — its scheme decides
2. An explicitly set `MNEMOS_PERSISTENCE_BACKEND` / `PG_BACKEND` other than `auto`
3. `ORACLE_DSN` → oracle, then `DB2_DSN` → db2
4. Explicit Postgres connection config (`PG_HOST` / `PG_PORT` / `PG_USER` …) → postgres
5. An inherited (non-explicit) backend name other than `auto`
6. An inherited DSN's scheme
7. `MNEMOS_PROFILE` defaults (`edge` / `dev` → sqlite, otherwise postgres)

**Auth**
- `MNEMOS_API_KEY` (default root), `MNEMOS_KEYS_PATH`
- `MNEMOS_SESSION_SECRET`, `MNEMOS_SESSION_HTTPS_ONLY`

**Compression / queue / workers**
- `MNEMOS_CONTEST_ENABLED` (true)
- `MNEMOS_CONTEST_MIN_CONTENT_LENGTH` (0)
- `MNEMOS_CONTEST_STALE_THRESHOLD_SECS` (600)
- `MNEMOS_APOLLO_ENABLED` (true)
- `MNEMOS_APOLLO_LLM_FALLBACK_ENABLED` (true)

**Observability**
- `MNEMOS_STRUCTURED_LOGS` (false)
- `OTEL_EXPORTER_OTLP_ENDPOINT` (via env, standard OTel)

**GRAEAE / consultations**
- `MNEMOS_GRAEAE_URL`
- Per-provider env vars for API keys (consumed by registry)

**Misc**
- `MNEMOS_PROFILE` (`server`|`edge`|`dev` — deployment profile;
  legacy `personal` normalizes to `edge`)
- `MNEMOS_CONFIG`, `MNEMOS_INSTALL_DOCLING`
- `MNEMOS_CREATE_DB`, `MNEMOS_CREATE_SERVICE`, `MNEMOS_SERVICE_USER`
- `MNEMOS_REDIS_URL` (optional SlowAPI backend)
- `MNEMOS_LISTEN_PORT` (registry-sync sub-process)
- `MNEMOS_INSTALLER_CLAUDE_MODEL`
- `MNEMOS_BASE`, `MNEMOS_CLIENT_*` (client-side config for MCP)

Plus non-`MNEMOS_`-prefixed standards: `GPU_PROVIDER_HOST`,
`GPU_PROVIDER_PORT`, `GPU_PROVIDER_TIMEOUT`, `MAX_BODY_BYTES`,
`CORS_ORIGINS`, `RATE_LIMIT_ENABLED`, `OTEL_*`.

### 9.2 On-disk config files

- `~/.config/mnemos/api_keys.json` (Provider Registry File; MNEMOS-
  native format; per-vendor env-var fallback)
- `~/.mnemos/compression_scoring.toml` (scoring profile overrides)

## 10. Security

### 10.1 Authentication

- **Bearer API keys** for programmatic clients; hashed-at-rest
  (`sha256(token)`); rotatable per-user.
- **OAuth / OIDC** for browser login (authlib); pluggable providers.
- **Session cookie** post-login; `httponly`, `same_site=lax`,
  `secure` via `MNEMOS_SESSION_HTTPS_ONLY`.

### 10.2 Authorization

- **Live memory visibility**: non-root reads pass when the caller owns
  the memory, the row is federated, the world-read bit is set, or the
  group-read bit is set for one of the caller's groups; namespace still
  pins non-root reads. Root bypasses.
- **Snapshot visibility**: `memory_versions` reads pass only when the
  snapshot itself is owned by the caller, world-readable, group-readable
  for one of the caller's groups (by the group recorded on the snapshot)
  or covered by a grant on the memory, in the caller's namespace. This is
  narrower than live memory visibility because historical rows lack
  `federation_source`.
- **Role allowlist**: `user`, `root`, `federation`. Federation role
  bounded to cross-instance-pull calls.
- **Per-memory federation opt-in**: pulls land under
  `owner_id='federation'` and are read-accessible via the loop-guard
  clause `(owner_id=$1 OR federation_source IS NOT NULL)`.

### 10.3 Defense-in-depth

- Pgvector query sanitization (`float()` cast on every component).
- FTS via `plainto_tsquery` (not `to_tsquery`) — operator metacharacters
  treated as literals.
- Federation size caps (1 MB/memory, 64 KB/metadata, 256 chars/name).
- Outbound federation response cap (`FEDERATION_MAX_RESPONSE_BYTES`,
  default 64 MiB): a peer response is read as a stream and abandoned at
  the cap, so a peer cannot answer a pull with an unbounded body. This is
  the outbound counterpart of the inbound body streaming limiter.
- Body streaming limiter (chunked-transfer aware).
- Audit endpoint rate limits (5/min chain-verify, 30/min list).
- SSRF validation on webhook URLs at subscription and delivery time,
  including asynchronous DNS resolution and cloud-metadata deny lists.
- HMAC-SHA256 signing on webhook delivery.
- Hash-chained audit log on every GRAEAE consultation.
- DAG trigger conflict mapping: SQLSTATE `MN001` becomes HTTP 409 with
  reconciliation guidance instead of a silent cross-memory parent write.
- RLS group-select policy uses the same Unix group-read bit math as
  application visibility after
  `mnemos/db_migrations/migrations_v3_5_rls_group_select_unix_bits.sql`.

Namespace-scoped deletion removes API keys in the requested namespace. Legacy
keys without a separate namespace use the account namespace. OAuth sessions,
linked sign-in identities, and group memberships are account-wide and are
removed with the account during full deletion.

### 10.4 Known gaps (as of v8.1.1)

- Direct manual SQL writes outside MNEMOS write paths bypass the GDPR
  target-scope write fence; see `KNOWN_LIMITATIONS.md`.
- Federation per-peer ACLs beyond bearer identity, role gate, namespace
  filters, and category filters remain future work.
- No in-process secrets encryption layer (values read from env + config
  files directly).

## 11. Operational Requirements

### 11.1 Runtime footprint

| Tier | CPU | RAM | Disk | GPU |
|------|-----|-----|------|-----|
| Server      | 8+ cores  | 16+ GB | 50+ GB SSD | CUDA 12+, 8+ GB VRAM recommended |
| Workstation | 4+ cores  | 8 GB   | 20 GB SSD  | Optional (4+ GB VRAM) |
| Edge        | 2 cores   | 4 GB   | 10 GB      | None (contest disabled) |

### 11.2 Throughput baseline

- API request latency (cached path): 5–30 ms.
- API request latency (DB path): 20–100 ms.
- Vector search: <50 ms for corpus <=100k rows with HNSW on Postgres; SQLite
  profile performance depends on sqlite-vec availability and local storage.
- Compression contest throughput depends on APOLLO fallback/judge use;
  ARTEMIS and APOLLO schema matches are CPU-cheap.

### 11.3 Horizontal scaling

Single-worker remains the default for `edge` and `dev`. Multi-worker is
supported for `server` with Redis via
`RATE_LIMIT_STORAGE_URI=redis://host:6379/1`; in-process `memory://` fallback
logs a startup warning when `MNEMOS_WORKERS > 1` because rate-limit,
circuit-breaker, and concurrency state can drift between processes.
When Redis is selected, provider admission fails closed if Redis is unavailable.
`MNEMOS_RESILIENCE_ALLOW_IN_PROCESS_FALLBACK=true` is an explicit development
or single-worker opt-out and is unsafe for horizontally scaled production.

### 11.4 Backup / restore

- `pg_dump` + rolling storage for Postgres (see `mnemos/tools/backup/`).
- SQLite profile backups must include the `.sqlite3`, WAL, and shm files or
  checkpoint first.
- MIF v1.5.0 (`mnemos export --format mif --out DIR`) and MPF v0.1–v0.3
  (`/v1/export`, including resumable v0.3 export snapshots and sidecars) for
  portable snapshots; use database backups (`pg_dump`, SQLite checkpoints) or
  STYX encrypted backups for full operational backup/restore.

## 12. Complexity Indicators

Raw metrics measured from the checked-out tree unless noted.

| Metric | Value | Notes |
|--------|-------|-------|
| Total Python LOC | ~212,000 | `wc -l` over `mnemos/`, `tests/`, `scripts/`, `cli/`, `integrations/`, `benchmarks/`; excludes virtualenvs |
| Production LOC | ~107,600 | `mnemos/` package only; `scripts/` adds ~11,400 |
| Test LOC | ~92,600 | `tests/` only |
| Python files | 206 | Modules under `mnemos/`, excluding tests |
| Test files | 297 | `tests/**/test_*.py`; unit + integration + live-gated E2E |
| Test count | ~3,780 collected cases | `pytest --collect-only`; includes parametrized cases. Modules gated on an uninstalled extra fail collection rather than being counted |
| REST endpoints | 155 route declarations | Across 28 core routers in `mnemos/api/routes/`; add-on distributions mount more (§5.1) |
| MCP tools | 48 canonical (+3 opt-in Hive) | Memory CRUD, PINAKES, KG, stats, DAG/versions, lineage, intake, model recommendation, PANTHEON, GRAEAE, deletions, KRONOS; optional PANTHEON/GRAEAE/KRONOS tools are filtered from `tools/list` when their extras are unavailable |
| DB tables | 95 total (32 core in §4.1) | See §4.1 |
| Migrations | 92 ordered Postgres migrations | Canonical manifest `mnemos/db_migrations/postgres_manifest.txt` (loaded by `mnemos/installer/db.py`); dialect mirrors for SQLite, Oracle, Db2, MySQL, MariaDB under `mnemos/db_migrations/` |
| Named concepts | ~40 | See Appendix H |
| Persistence backends | 6 | Postgres, SQLite, Oracle, Db2, MySQL, MariaDB |
| External service protocols | 4 | Database wire, HTTP (providers + peers + webhooks + GPU), OAuth/OIDC, MCP stdio |
| Required Python deps | 28 | See §8.2 |
| Optional dep groups | 34 | See §8.3 |
| Env vars (MNEMOS_ prefix) | ~105 | Of ~160 total settings aliases in `mnemos/core/config.py`; see §9.1 |
| FK edges | 22+ | Explicit ON DELETE on every edge |
| Invariants | 16 | See §4.4 (`I1`–`I16`) |
| State machines | 5 | Circuit breaker, queue, DAG, OAuth state, audit hash-chain |

Canonical MCP tools in `mnemos/mcp/tools/__init__.py` (`_TOOL_ORDER`, 48):
`search_memories`, `update_memory`, `supersede_memory`, `unsupersede_memory`,
`get_memory`, `create_memory`, `delete_memory`, `list_memories`,
`read_article`, `list_articles`, `search_articles`, `get_concept`,
`trace_lineage`, `list_sources`, `answer_question`, `read_records`,
`compile_records`, `export_agent_pack`, `import_agent_pack`,
`get_source_trust`, `attribute_source`, `get_stats`, `kg_create_triple`,
`kg_search`, `kg_timeline`, `update_triple`, `delete_triple`,
`bulk_create_memories`, `log_memory`, `branch_memory`, `diff_memory_commits`,
`checkout_memory`, `list_memory_versions`, `get_memory_version`,
`verify_memory_lineage`, `recommend_model`, `pantheon_list_models`,
`pantheon_route_explain`, `graeae_consult`, `graeae_get_consultation`,
`list_deletions`, `intake_list_sources`, `intake_get_source`,
`intake_pull_source`, `intake_register_source`, `intake_unregister_source`,
`kronos_anomalies`, `kronos_forecast` (plus 3 opt-in Hive tools:
`hive_job_list`, `hive_job_get`, `hive_job_create`).

### 12.1 Effort-estimation dimensions (for a scoping tool)

Dimensions a scoping tool should weigh separately:

- **Stateful surface**: the schema (32 tables, 22+ FKs, 76 ordered Postgres
  migrations plus five dialect mirrors) + vector-index integration + advisory
  locks + hash-chained audit = the single largest complexity driver. Six
  backends multiply it: every repository method has a dialect-specific form.
- **Integration breadth**: 4 external service protocols × N provider
  adapters (currently 8+) × 3 MCP-addressable clients = wide
  integration surface.
- **Correctness-critical paths**: compression contest, DAG merge,
  audit hash-chain — each has a persistent audit and cannot silently
  diverge.
- **Reliability primitives**: per-endpoint circuit breakers, rate
  limiters, concurrency semaphores, streaming body limiter, SSRF
  allowlist, HMAC signing — individually small, collectively many.
- **Tenancy enforcement**: owner/namespace write gates plus
  live-memory and per-snapshot read predicates. Uniform, but present at
  every memory and history surface.
- **Observability plumbing**: request-ID ContextVar threaded through
  middleware + logs + metrics + traces (4 instruments, one
  ContextVar source).

### 12.2 Re-implementation effort sketch

A scoping tool estimating cost from scratch should bucket:

| Subsystem bucket | Relative effort | Rationale |
|------------------|-----------------|-----------|
| Core memory CRUD + FTS + embedding | 1.0× (baseline) | Straightforward; vectordb + Postgres |
| GRAEAE consensus + hash-chain audit | 2.0× baseline | Multi-provider adapters + reliability stack + cryptographic audit |
| DAG versioning + branch/merge | 2.0× baseline | Content-addressed + octopus merges + merge conflict resolution |
| Compression platform + contest | 2.5× baseline | Plugin ABC + scoring profiles + persistent audit + GPU guard + stranded-running sweep + engine implementations |
| OAuth/OIDC + Bearer + tenancy | 1.5× baseline | authlib handles bulk of OAuth; uniform two-axis tenancy adds ~5% to every data-plane handler |
| Federation (pull + loop-prevention) | 1.5× baseline | Well-scoped but requires per-peer trust model |
| Webhooks (SSRF + HMAC + retries) | 1.0× baseline | Narrow-surface, well-understood pattern |
| Observability (4-instrument unified) | 1.0× baseline | Mostly wiring; complexity in middleware ordering (LIFO trap) |
| OpenAI-compat gateway + registry | 1.5× baseline | Registry-backed routing + compression injection is non-obvious |
| MCP stdio server | 0.5× baseline | Thin wrapper over REST; contract-wire regression test is the complexity |
| Install / config / ops | 1.0× baseline | Not trivial (profiles, migrations, service unit, Docker) |

Roughly **11-14 full-bucket subsystems** at baseline equivalence, against
~107,600 LOC of production Python and ~92,600 LOC of tests. The buckets above
price a single-backend implementation; each additional persistence backend adds
a full dialect port of every repository method plus its own migration mirror.

## 13. Version history (summary)

See `CHANGELOG.md` for the authoritative list. Selected milestones:

- **v3.0.0** — unified API surface, DAG versioning, federation scaffolding.
- **v3.1.0** — compression platform (LETHE + ANAMNESIS + ALETHEIA),
  plugin `CompressionEngine` ABC, contest with persisted audit.
- **v3.1.1** — ops hardening: stranded-running sweep, GPUGuard
  single-probe handshake, precondition fingerprint.
- **v3.1.2** — Tier 3 tenancy (KG, namespace, registry-backed models).
- **v3.2.0** — per-user namespace end-to-end, observability stack
  (request-ID / Prometheus / OpenTelemetry / structlog), compression
  in hot retrieval paths, registry-backed gateway, MPF v0.1 export /
  import, Custom Query mode on consultations, engine-consistent
  consultation persistence, middleware LIFO fix, probe-identity
  handshake on GPUGuard.
- **v3.2 tail** — ALETHEIA retired from default contests; APOLLO S-IC + S-II landed.
- **v3.2.1** — registry-driven GRAEAE muse manifest with ELO-override
  + newer-version override + live-probe + n-1 fallback; non-blocking
  startup reload; gateway provider/model namespacing; gateway prefix-
  strip is provider-aware; new endpoints `/v1/consultations/muses`,
  `/v1/consultations/modes`, `POST /admin/graeae/reload-providers`.
- **v3.2.2** — three regression fixes from Codex deep-review:
  `mnemos_version_snapshot()` UPDATE branch now records NEW state
  (was duplicating OLD into every version row); federation
  `next_cursor` emitted with explicit `Z` so non-UTC pullers stay
  aligned across pages; Custom Query selection (`models` /
  `providers` / `tier`) translates registry provider names
  (`anthropic`) to GRAEAE engine keys (`claude`) so the dispatch
  filter doesn't silently drop muses.
- **v3.2.3** — packaging cleanup: single-source `_version.py`
  consumed by `api_server.py`, `health.py`, `portability.py`;
  `.dockerignore` to drop stale `*.egg-info`; Dockerfile installs
  the package after `COPY . .` so `importlib.metadata.version()`
  agrees with `pyproject.toml`. `/v1/documents/import` now uses
  the canonical `mem_<hex12>` id, sets `verbatim_content` /
  `quality_rating` / `permission_mode`, invalidates search cache,
  and dispatches `memory.created` webhooks per chunk — matching
  the single-create endpoint's contract.
- **v3.3.0** — MORPHEUS slice 2 real cluster + synthesise phases,
  recall tracking, cluster introspection, namespace scoping, MCP
  HTTP/SSE bridge, and the APOLLO/ARTEMIS compression-stack settlement.
- **v3.4.0** — CHARON v0.2 MPF sidecar round-trip for KG triples,
  documents, facts, events, compression manifests, and memory-version
  DAGs; staging compose for oracle-host; sidecar ownership and conflict
  checks.
- **v3.4.1** — federation schema-compat preflight and dev↔prod MPF
  restore drill.
- **v3.5.0 slice 1** — session history DESC fix and
  `mnemos-os/mnemos` URL sweep (`a62a099`).
- **v3.5.0 slice 2** — shared live-memory read visibility,
  per-snapshot version visibility, same-memory DAG guards, race-safe
  branch creation, feature-branch revert as pure DAG insert, merge
  target-tenancy semantics, `MN001` → HTTP 409, and Docker
  `postgres-upgrade` for existing volumes (`d42c475`).
- **v3.5.0 final hardening** — webhook retry leases/outbox discipline,
  consultation audit scoping, MCP stdio/HTTP registry parity, faithful
  OpenAI-compatible gateway handling, PostgreSQL streaming-replication
  doctrine, namespace-uniform state/journal/entities/sessions/consultations,
  bulk webhook parity, compression cleanup, and audit closure passes.
- **v3.5.1** — documentation-triage patch and version metadata correction;
  no product behavior changes from v3.5.0.
- **v4.0.0** — structural package refactor, `PersistenceBackend`
  abstraction, Postgres + SQLite backends, `server` / `edge` / `dev`
  deployment profiles, Redis-coordinated multi-worker support, single-binary
  distribution, unified `mnemos` CLI, seven import-linter contracts, Pydantic
  Settings singleton, and seven validated GRAEAE modes.
- **v5.0.0** — GDPR deletion-request lifecycle, MORPHEUS CONSOLIDATE/EXTRACT,
  PERSEPHONE archival, PANTHEON v0.1/v0.2, KRONOS v0.1, compression-derivation
  DAG wiring, NATS routing-audit substrate, MCP cross-tenant security gates,
  document-import idempotency, connector smoke tests, and release-doc sync.
- **v6.0.0–v6.4.x** — Split-distribution architecture (`mnemos-core` +
  add-ons), MIF v1.5.0 native portability, six persistence backends (SQLite,
  PostgreSQL, Oracle, Db2, MySQL, MariaDB), Ed25519/Merkle audit chain,
  per-memory ACLs, secret-vault exclusion, and `mnemos_hot` Rust accelerator.
- **v7.0.0–v7.3.x** — Consolidation, audit coverage gate, generated backend
  parity matrix, CHARON streaming export, and PINAKES wiki substrate.
- **v8.0.0–v8.1.1** — Six-backend repository parity across DAG/versions/KG/
  reverts/MCP audit, memory `origin` and signed recall receipts, signed agent
  identities, PINAKES compiled records and scheduled upkeep, MPF v0.3 resumable
  export snapshots, agent-pack export/import, `mnemos remote` CLI, and
  first-run `MNEMOS_API_KEY` root key bootstrap.

---

# Appendices

## A. Subsystem inventory (enumerated)

1. memories        2. versions       3. dag
4. kg              5. entities        6. state
7. journal         8. consultations   9. providers
10. openai_compat  11. sessions       12. health
13. admin          14. oauth          15. federation
16. webhooks       17. ingest         18. portability
19. document_import 20. distillation worker 21. registry_sync
22. MCP stdio/HTTP server 23. persistence backends 24. unified CLI

## B. REST endpoint inventory (155 core route declarations, router-grouped)

See §5.1 for the per-router breakdown; the full list is in the router modules at
`mnemos/api/routes/*.py`. Enabled add-on distributions mount additional routers.

## C. Table inventory (32 core tables)

api_keys, compression_quality_log, consultation_memory_refs,
entities, federation_peers, federation_sync_log, graeae_audit_log,
graeae_consultations, groups, journal, kg_triples, memories,
memory_branches, memory_compressed_variants,
memory_compression_candidates, memory_compression_queue,
memory_versions, model_registry, model_registry_sync_log,
morpheus_runs,
oauth_identities, oauth_providers, oauth_sessions,
session_memory_injections, session_messages, sessions, state,
user_groups, users, webhook_deliveries, webhook_subscriptions,
memory_stats.

## D. Migration inventory

All migration chains are ordered as applied. `mnemos/db_migrations/postgres_manifest.txt`
holds the canonical 92-entry Postgres order (with entries 1–76 summarized in
§4.2); the dialect mirrors live in `mnemos/db_migrations/migrations_sqlite/`,
`migrations_oracle/`, `migrations_db2/`, `migrations_mysql/`, and
`migrations_mariadb/`.

## E. Test inventory (297 test files)

`tests/**/test_*.py`, unit + integration + live-GPU-gated E2E. A
representative slice of the top-level suite:

admin_compression_enqueue, admin_federation_role,
admin_user_namespace, apollo_adversarial, apollo_code,
apollo_commit, apollo_decision, apollo_engine, apollo_event,
apollo_fallback, apollo_person, apollo_portfolio, artemis_engine,
audit_high_fixes, branch_visibility, charon_roundtrip,
compression_base, compression_hot_paths,
compression_manifests_endpoint, contest, contest_judge, contest_store,
custom_query, dag_cross_memory, dag_tenancy, dag_visibility_gap,
document_import, e2e, federation,
gateway_provider_routing, gpu_guard, installer_api_keys_schema,
integration, judge, judge_cross_encoder, kg_tenancy, knossos_phase1,
live_e2e, mcp_stdio_wire, migration_lists_sync, models_registry,
morpheus_clusters_endpoint, morpheus_slice2, namespace_enforcement,
narrate_endpoint, oauth, observability, portability, recall_tracking,
search_owner_filter, trigger_concurrency_lock, unit,
update_memory_trigger_conflict, user_namespace, v3_integration,
versions_tenancy, webhooks, webhooks_entities_namespace, worker_contest.

## F. Python dependency list

See §8.2 (required) and §8.3 (optional).

## G. Environment variable surface

See §9.1.

## H. Named concepts (glossary)

**MNEMOS** — the memory operating system as a whole; named after
Mnemosyne, Titan goddess of memory.
**GRAEAE** — the multi-LLM consensus reasoning layer; Greek myth, the
three sisters sharing one eye.
**THE MOIRAI** — the compression platform (ARTEMIS / APOLLO); named
after the three Fates.
**ARTEMIS** — CPU extractive compression engine.
**APOLLO** — schema-aware dense encoding engine; god of oracles.
**MPF** — MNEMOS Portability Format (v0.1).
**gpu-host** — deployment hostname for the test instance (RTX 4500 ADA).
**pg-host** — deployment hostname for the production instance.
**DAG** — content-addressed directed acyclic graph of memory versions.
**Custom Query mode** — operator-specified provider/model/tier
selection on `/v1/consultations`.
**Provider Registry File** — MNEMOS-native config for per-vendor API
keys (`~/.config/mnemos/api_keys.json`).
**GPUGuard** — per-endpoint circuit breaker governing GPU-consuming
compression engines.
**Stranded-running sweep** — v3.1.1 queue-recovery mechanism that
reclaims rows stuck in `running` past a threshold.
**Tier 3 tenancy** — per-user `namespace` column + enforcement (v3.1.2).
**Custom Query** — operator-specified lineup on `/v1/consultations`.
**Namespace** — tenancy axis orthogonal to `owner_id` (added v3.2).
**Federation source** — loop-guard metadata on pulled memories.

---

*End of specification. Revisions land in the same commit that changes
the behavior described; PRs modifying behavior without updating the
spec are blocked by convention.*
