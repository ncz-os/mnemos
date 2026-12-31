# NCZ MNEMOS feature index

A single table of user-facing features, where each one comes from, and where
it is documented. Rows are derived from the code tree on this branch:
`mnemos/` subpackages, `mnemos/tools/*`, `mnemos/api/routes/*`, `deploy/*`,
and `scripts/*`. A row marked **undocumented** has working code but no page
that explains it to an operator; it has a one-line summary here and nothing
more, so the table stays the only claim.

**Status** means:

- **stable** — implemented, covered by tests, and documented.
- **undocumented** — implemented and reachable, but no operator-facing page.
- **partial** — implemented; the linked page covers only part of it.
- **optional** — implemented, but only active when a package extra or an
  environment switch is present.

Each feature cites the files that define it. Paths are relative to the
repository root. When code and prose disagree, the code is the source of
truth.

Link policy: pages already on this branch are linked directly.

## Documentation index

Pages referenced from the table, so a reader can go straight to them:

| Page | Covers |
|---|---|
| [README.md](../README.md) | Quick start, storage and feature overview |
| [docs/INSTALL.md](INSTALL.md) | Module/extra matrix, backends, DSNs |
| [docs/SPECIFICATION.md](SPECIFICATION.md) | Data model, invariants, REST and MCP surface |
| [API_DOCUMENTATION.md](../API_DOCUMENTATION.md) | Core REST endpoints with examples |
| [docs/MEMORY_ARCHITECTURE.md](MEMORY_ARCHITECTURE.md) | Memory model and lifecycle |
| [docs/MEMORY_EXPORT_FORMAT.md](MEMORY_EXPORT_FORMAT.md) | MIF and legacy MPF formats |
| [docs/COMPRESSION.md](COMPRESSION.md) | MOIRAI compression |
| [docs/GRAEAE_FEATURES.md](GRAEAE_FEATURES.md) | GRAEAE reasoning bus |
| [docs/PANTHEON.md](PANTHEON.md) | PANTHEON LLM facade |
| [docs/PINAKES.md](PINAKES.md) | Compilation, review, agent packs and scheduled upkeep |
| [docs/RECALL_RECEIPTS.md](RECALL_RECEIPTS.md) | Signed search results |
| [docs/federation-sleeping-peers.md](federation-sleeping-peers.md) | Retry behavior for sleeping peers |
| [docs/KRONOS.md](KRONOS.md) | KRONOS recall observability |
| [docs/AUDIT_CHAIN.md](AUDIT_CHAIN.md) | Signed audit chain |
| [docs/BACKEND_PARITY.md](BACKEND_PARITY.md) | Per-backend capability matrix |
| [docs/SQLITE_PROFILE.md](SQLITE_PROFILE.md) | SQLite / edge profile |
| [docs/SCALING.md](SCALING.md) | Scaling |
| [docs/OPERATIONS.md](OPERATIONS.md) | Operations runbook |
| [docs/STYX.md](STYX.md) | Encrypted per-host backup |
| [docs/RESTORE-DRILL.md](RESTORE-DRILL.md) | Restore and validation drill |
| [docs/MORPHEUS_JOBS.md](MORPHEUS_JOBS.md) | Queued MORPHEUS execution |
| [docs/FEDERATION_JOURNAL.md](FEDERATION_JOURNAL.md) | Durable federation change journal |
| [docs/NATS_SUBSTRATE.md](NATS_SUBSTRATE.md) | NATS event substrate design |
| [docs/NATS_OPERATIONS.md](NATS_OPERATIONS.md) | NATS operations |
| [docs/ROUTE_POLICY.md](ROUTE_POLICY.md) | Banned provider/model pairs |
| [docs/MNEMOSCTL_DESIGN.md](MNEMOSCTL_DESIGN.md) | `mnemosctl` Rust CLI scaffold |
| [docs/connectors/README.md](connectors/README.md) | MCP client connectors |
| [mnemos/tools/README.md](../mnemos/tools/README.md) | CHARON import/export tools |
| [mnemos/tools/charon_peers/README.md](../mnemos/tools/charon_peers/README.md) | Peer-system adapters |

## Core runtime

| Feature | Purpose | Status | Source | Documented in |
|---|---|---|---|---|
| Memory CRUD and search | Create, read, update, delete, and semantically search memories | stable | `mnemos/api/routes/memories.py` | API_DOCUMENTATION.md, docs/SPECIFICATION.md |
| Knowledge graph | Subject/predicate/object triples attached to memories | stable | `mnemos/api/routes/kg.py` | API_DOCUMENTATION.md |
| Versioned memory (DAG) | Git-like version log, branches, and merges per memory | stable | `mnemos/api/routes/dag.py`, `mnemos/api/routes/versions.py` | API_DOCUMENTATION.md |
| Compression (MOIRAI) | Operator-batched APOLLO/ARTEMIS compression with a manifest | stable | `mnemos/domain/compression`, `docs/COMPRESSION.md` | docs/COMPRESSION.md, API_DOCUMENTATION.md |
| MORPHEUS dream-state pipeline | REPLAY → CLUSTER → CONSOLIDATE → SYNTHESISE → EXTRACT, run queued | stable | `mnemos/domain/morpheus`, `mnemos/api/routes/morpheus.py` | docs/MORPHEUS_JOBS.md, API_DOCUMENTATION.md |
| PERSEPHONE archival | Moves eligible memories to cold storage and back | optional | `mnemos/domain/persephone`, `mnemos/workers/persephone_archival_worker.py` | docs/SPECIFICATION.md |
| KRONOS observability | Recall anomaly, drift, and forecast signals | optional | `mnemos/domain/kronos`, `mnemos/api/routes/kronos.py` | docs/KRONOS.md |
| Signed audit chain | Hash-chained record of mutations with public key and proofs | stable | `mnemos/audit/`, `mnemos/api/routes/audit.py` | docs/AUDIT_CHAIN.md |
| APOLLO narration | Dense-form narrative rendering of a memory | optional | `mnemos/api/routes/narrate.py` | docs/SPECIFICATION.md |
| Entity registry | Named entities per owner and namespace, with typed links | partial | `mnemos/api/routes/entities.py` | docs/SPECIFICATION.md (routes only) |
| Key/value state store | Per-owner, per-namespace string keys with any JSON value | partial | `mnemos/api/routes/state.py` | docs/SPECIFICATION.md (routes only) |
| Journal | Per-owner, per-namespace dated notes with metadata | partial | `mnemos/api/routes/journal.py` | docs/SPECIFICATION.md (routes only) |
| Sessions | Multi-turn conversation sessions and message history | stable | `mnemos/api/routes/sessions.py` | API_DOCUMENTATION.md |
| Session ingest | Stores a captured agent session as memories | undocumented | `mnemos/api/routes/ingest.py` | **undocumented** |
| Multi-user ACL | Per-principal grants on memories | partial | `mnemos/api/routes/acl.py`, `mnemos/core/security.py` | docs/SPECIFICATION.md (invariants only) |
| Category decay | Time-based quality decay per category, administered via API | partial | `mnemos/api/routes/admin_decay.py` | **undocumented** (routes listed in docs/SPECIFICATION.md) |
| Admin API | Users, API keys, compression administration | stable | `mnemos/api/routes/admin.py` | docs/OPERATIONS.md |
| MCP audit log | Records MCP tool calls for later review | partial | `mnemos/api/routes/mcp_audit.py` | docs/SPECIFICATION.md (route list) |
| MCP server (stdio and HTTP/SSE) | Exposes the tool registry to MCP clients | stable | `mnemos/mcp/stdio.py`, `mnemos/mcp/http.py`, `mnemos/mcp/tools/` | README.md, docs/connectors/ |
| OpenAI-compatible gateway | `/v1/chat/completions`, `/v1/models`, `/v1/providers/recommend` | stable | `mnemos/api/routes/openai_compat.py` | API_DOCUMENTATION.md |
| OAuth / OIDC login | Browser login against configured providers | stable | `mnemos/api/routes/oauth.py` | API_DOCUMENTATION.md |
| Rate limiting and body cap | Per-minute request limit and request size cap | stable | `mnemos/core/rate_limit.py` | docs/SPECIFICATION.md |
| Route policy | Refuses banned provider/model pairs locally | partial | `mnemos/core/route_policy.py` | docs/ROUTE_POLICY.md |
| Public tunnel bridge | Root-only, opt-in ephemeral tunnel start/status/stop | partial | `mnemos/api/routes/tunnels.py`, `mnemos/tunnels/` | docs/connectors/README.md, docs/connectors/chatgpt-pro-developer-mode.md |
| Federation | Peer registration, feed, digest, reconcile, repair | stable | `mnemos/api/routes/federation.py`, `mnemos/domain/federation/` | API_DOCUMENTATION.md, docs/FEDERATION_JOURNAL.md, docs/NATS_OPERATIONS.md |
| Webhooks | Signed outbound delivery of memory and consultation events, with retries | stable | `mnemos/api/routes/webhooks.py`, `mnemos/webhooks/` | README.md, API_DOCUMENTATION.md |
| NATS event substrate | Optional fast-path event bus with durable fallbacks | optional | `mnemos/nats/` | docs/NATS_SUBSTRATE.md, docs/NATS_OPERATIONS.md |
| Background workers | Distillation, deletion-request, archival, and webhook consumers | optional | `mnemos/workers/` | docs/MEMORY_ARCHITECTURE.md, docs/OPERATIONS.md |

## Persistence

| Feature | Purpose | Status | Source | Documented in |
|---|---|---|---|---|
| Repository ABCs and backends | One persistence contract, six backend implementations | stable | `mnemos/persistence/base.py`, `mnemos/persistence/` | docs/BACKEND_PARITY.md, docs/PERSISTENCE_ABC_STANDARDIZATION.md |
| Runtime backend selection | Backend chosen by DSN scheme, never a rebuild | stable | `MNEMOS_DATABASE_DSN` | README.md, docs/INSTALL.md |
| Schema self-provisioning | Each backend creates its schema idempotently on open | stable | `mnemos/persistence/` | docs/INSTALL.md |
| Migrations | SQL migration sets per backend | stable | `mnemos/db_migrations/` | docs/INSTALL.md |
| SQLite / edge profile | Small-footprint single-file deployment | stable | `mnemos/persistence/sqlite.py` | docs/SQLITE_PROFILE.md |

## Portability and tools

| Feature | Purpose | Status | Source | Documented in |
|---|---|---|---|---|
| MIF export/import | Native bundle format and CLI | stable | `mnemos/portability/charon.py`, `mnemos/portability/mif.py` | docs/MEMORY_EXPORT_FORMAT.md |
| MPF export/import | Legacy envelope format, still read and written | stable | `mnemos/tools/memory_export.py`, `mnemos/tools/memory_import.py` | docs/MEMORY_EXPORT_FORMAT.md, mnemos/tools/README.md |
| MPF validation | Validate an envelope against the packaged schema | stable | `mnemos/tools/mpf_validate.py`, `mnemos/cli/main.py` | docs/RESTORE-DRILL.md |
| MPF → MIF conversion | Offline one-time conversion of legacy archives | stable | `mnemos/tools/mpf_to_mif.py` | docs/MEMORY_EXPORT_FORMAT.md |
| REST export/import | `/v1/export` and `/v1/import` | stable | `mnemos/api/routes/portability.py` | docs/MEMORY_EXPORT_FORMAT.md, docs/RESTORE-DRILL.md |
| Streaming export | Keyset-paged NDJSON export with a completion marker | stable | `mnemos/api/routes/portability.py`, `mnemos/tools/export_stream.py` | docs/SPECIFICATION.md |
| Peer adapters | MPF ↔ Mem0, Letta, Graphiti, Cognee, MemPalace record shapes | stable | `mnemos/tools/adapters/`, `mnemos/tools/charon_peers/` | mnemos/tools/charon_peers/README.md |
| Document import | Chunk documents into memories through an importer | optional | `mnemos/api/routes/document_import.py` | DOCUMENT_IMPORT_GUIDE.md |
| STYX backup | Encrypted per-host export to off-host storage | stable | `mnemos/tools/styx/` | docs/STYX.md |

## CLI

| Feature | Purpose | Status | Source | Documented in |
|---|---|---|---|---|
| `mnemos serve` | Run the API; `serve mcp-stdio` and `serve mcp-http` run MCP transports | stable | `mnemos/cli/main.py` | README.md |
| `mnemos install` | Install wizard / profile application | stable | `mnemos/cli/main.py`, `mnemos/installer/` | docs/INSTALL.md |
| `mnemos doctor` | Report installed extras and backend health | stable | `mnemos/cli/main.py` | README.md |
| `mnemos health`, `mnemos version` | API health probe and version print | stable | `mnemos/cli/main.py` | README.md |
| `mnemos export`, `mnemos import`, `mnemos validate-mpf` | Portability round trip from the CLI | stable | `mnemos/cli/main.py` | docs/MEMORY_EXPORT_FORMAT.md |
| `mnemos import-doc`, `mnemos import-project` | Import one document, or a repository's docs, with a project tag | stable | `mnemos/cli/main.py` | DOCUMENT_IMPORT_GUIDE.md |
| `mnemos consult` | Create a consultation against a running instance | stable | `mnemos/cli/main.py` | docs/GRAEAE_FEATURES.md |
| `mnemos dump-openapi` | Write the live OpenAPI document to a file | undocumented | `mnemos/cli/main.py` | **undocumented** |
| `mnemos worker` | Run background workers (`distillation`, `deletion-requests`, `persephone`, `audit-sealer`) | stable | `mnemos/cli/main.py` | docs/MEMORY_ARCHITECTURE.md |
| `mnemos artemis` | Corpus maintenance (`hash-backfill`, `memory-dedup`, `dedup-sweep`) | undocumented | `mnemos/cli/main.py` | **undocumented** |
| `mnemos morpheus` | MORPHEUS maintenance (`sweep-orphans`) | stable | `mnemos/cli/main.py` | docs/MORPHEUS_JOBS.md (pipeline only) |
| `mnemos db` | Schema and maintenance commands (`ensure-schema`, `compact-federation-journal`) | stable | `mnemos/cli/main.py` | docs/FEDERATION_JOURNAL.md (journal), **undocumented** (ensure-schema) |
| `mnemos federation` | `parity`, `reconcile`, and `repair` | stable | `mnemos/cli/main.py` | API_DOCUMENTATION.md (routes), **undocumented** (CLI) |
| `mnemosctl` | Rust CLI scaffold | partial | `cli/mnemosctl/` | docs/MNEMOSCTL_DESIGN.md |

## Deployment and operations

| Feature | Purpose | Status | Source | Documented in |
|---|---|---|---|---|
| Container image | Single multi-arch enterprise image with all drivers | stable | `Dockerfile.enterprise`, `Dockerfile.everything`, `Dockerfile.core` | README.md, docs/INSTALL.md |
| Deployment profiles | `server`, `edge`, `dev` runtime settings | stable | `pyproject.toml`, `mnemos/cli/main.py` | docs/INSTALL.md |
| Generic backup scaffolding | Per-host rsync plus `pg_dump` push, central retention, off-site copy | stable | `mnemos/tools/backup/` | mnemos/tools/backup/README.md |
| Production deployment | Versioned enterprise image with runtime database selection | stable | `Dockerfile.enterprise` | [Production guide](DEPLOY_PRODUCTION.md) |
| GRAEAE OAuth shim | Small HTTP shim in front of CLI inference routes | stable | `deploy/graeae-oauth-shim/` | deploy/graeae-oauth-shim/README.md |
| PANTHEON gateway cutover | Worker-pool launch artifacts for the public gateway | optional | `deploy/pantheon/` | deploy/pantheon/README.md |
| Compose deployment | Compose file for a containerized API node | stable | `deploy/docker-compose.mnemos-api.yml` | [Production guide](DEPLOY_PRODUCTION.md) |
| HA automation | Patroni + etcd + HAProxy configuration artifacts | optional | `docs/HA_AUTOMATION.md` | docs/HA_AUTOMATION.md |
| Observability stack | Prometheus metrics and Grafana dashboards | optional | `mnemos/core/observability.py`, `docs/observability/` | docs/OBSERVABILITY.md |
| Systemd unit | Run the API under systemd | stable | `mnemos.service` | docs/OPERATIONS.md |

## Maintenance scripts

`scripts/` is a mix of CI gates, benchmarks, live-backend proof runs, and
one-off operational helpers. The CI gates are exercised by the pipeline and
are not operator features. The rows below are the scripts an operator may
invoke directly.

| Feature | Purpose | Status | Source | Documented in |
|---|---|---|---|---|
| Backend parity matrix generator | Regenerate `docs/BACKEND_PARITY.md` from backend capabilities | stable | `scripts/generate_backend_parity_matrix.py` | README.md, docs/BACKEND_PARITY.md |
| ABC-first guard | Check that raw pool access stays inside `mnemos/persistence/` | stable | `scripts/check_abc_first_guard.py` | AGENTS.md |
| Migration parity check | Compare migration sets across backends | stable | `scripts/check_migration_parity.py` | AGENTS.md (rule reference) |
| Cross-backend benchmark | Vector-search benchmark across PostgreSQL, Oracle, Db2, SQLite | stable | `scripts/archive/bench_v4.py` | README.md |
| Embedding backfills | Embed the memories without a vector | stable | `mnemos db backfill-embeddings`, `scripts/backfill_embeddings.py`, `scripts/backfill_embeddings_http.py` | **undocumented** |
| Vault backfill | Backfill vault-namespace rows for an existing store | stable | `scripts/archive/vault_backfill.py` | **undocumented** |
| Oracle ↔ PostgreSQL copy | Copy a corpus between Oracle and PostgreSQL | stable | `scripts/oracle_to_postgres_copy.py`, docs/MIGRATING-ORACLE-TO-POSTGRES.md | docs/MIGRATING-ORACLE-TO-POSTGRES.md |
| Live proof runs | End-to-end runs against each real backend | stable | `scripts/archive/oracle_proof_run.py`, `scripts/archive/postgres_proof_run.py`, `scripts/archive/db2_proof_run.py`, `scripts/archive/sqlite_proof_run.py` | docs/BACKEND_PARITY.md (results) |
| Release gates | SBOM check, wheel validation, image smoke test | stable | `scripts/sbom_gate.py`, `scripts/validate_release_wheels.py`, `scripts/smoke_release_image.sh` | docs/RELEASE_CHECKLIST.md |

## Features without a user-facing page

These are implemented and reachable, and have no page beyond this table:

- **Session ingest** — `POST /ingest/session` stores a captured agent
  session as memories under the caller's owner and namespace
  (`mnemos/api/routes/ingest.py`).
- **Category decay administration** — `mnemos admin_decay` routes under
  `/v1/admin/category_decay` reseed decay parameters
  (`mnemos/api/routes/admin_decay.py`).
- **`mnemos dump-openapi`** — writes the live OpenAPI document
  (`mnemos/cli/main.py`).
- **`mnemos artemis` group** — `hash-backfill`, `memory-dedup`, and
  `dedup-sweep` corpus maintenance (`mnemos/cli/main.py`).
- **`mnemos federation` group** — `parity`, `reconcile`, and `repair`
  (`mnemos/cli/main.py`).
- **`mnemos db ensure-schema`** — creates or updates the backend schema
  outside the installer (`mnemos/cli/main.py`).
- **Embedding backfill** — `mnemos db backfill-embeddings` and
  `scripts/backfill_embeddings*.py` embed the memories without a vector. The
  archived `scripts/archive/backfill_sqlite_embeddings.py` is not supported: it
  writes binary values that the server refuses to open. For a store it was run
  on, back up the database, run
  `UPDATE memories SET embedding = NULL WHERE typeof(embedding) = 'blob';`,
  start the server and run `mnemos db backfill-embeddings --apply`.
- **Vault backfill script** — `scripts/archive/vault_backfill.py` adds vault rows
  for a store that predates vault handling.

## Related pages

- [CHARON](CHARON.md) covers portability.
- [Docling](DOCLING.md) covers document conversion.
- [Remote access](REMOTE_ACCESS.md) covers remote MCP connections.
