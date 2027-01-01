# Feature ledger

Living ledger of MNEMOS features and changes. Generated — do not edit by hand.

Each change is one fragment under `docs/ledger/entries/`; the merge commit below is
derived from git (the first commit on `master`'s first-parent history that added the
fragment) and the version is the first `v*` tag containing it. Rebuild this page with
`python3 scripts/ledger.py render` at release freeze, alongside
`python3 scripts/ledger.py freeze <tag>`. The commit column is ref-relative, so the page
is regenerated when the ledger is pinned rather than drift-checked in CI.

## Status

| status | count |
| --- | --- |
| open | 43 |
| merged | 9 |
| ported | 0 |
| n-a | 0 |
| **total** | **52** |

## Unreleased

| id | title | kind | status | area | refs | commit |
| --- | --- | --- | --- | --- | --- | --- |
| `portability-format-parity` | Apply import and export checks alike across formats | fix | open | portability | rel5-c | — |

## v8.0.5

| id | title | kind | status | area | refs | commit |
| --- | --- | --- | --- | --- | --- | --- |
| `v8-m01-agent-memory-supersession` | Agent memory supersession (mark a memory replaced by a newer one) | feature | open | memories | memories, mcp | 3b1de05a9b55 |

## v8.0.0

| id | title | kind | status | area | refs | commit |
| --- | --- | --- | --- | --- | --- | --- |
| `api-body-size-disconnect-and-capability-hint` | Bound API request body size and publish capability hints | hardening | open | api | forward-port, v8 | 3b4843b0dcc8 |
| `api-key-touch-single-flight` | Coalesce API key last-used updates | fix | merged | api | v8-cross, backport-review | 3b4843b0dcc8 |
| `audit-key-resolution` | Resolve audit signing keys from service configuration | hardening | open | audit | forward-port, v8 | 3b4843b0dcc8 |
| `db2-pool-cancellation-and-backup-required-source` | Cancel Db2 pool work and require a backup source | fix | open | persistence | forward-port, db2 | 3b4843b0dcc8 |
| `digest-bool-rejection-and-bundle-identity-mapping` | Reject boolean digest values and map bundle import identities | fix | open | portability | forward-port, charon | 3b4843b0dcc8 |
| `federation-peer-response-bound` | Bound outbound federation peer responses | hardening | merged | federation | v8-cross, backport-review | 3b4843b0dcc8 |
| `included-router-route-flattening` | Flatten included router routes | refactor | merged | api | v8-cross, backport-review | 3b4843b0dcc8 |
| `postgres-deletion-log-timestamp-binding` | Bind deletion-log timestamps on PostgreSQL | fix | merged | persistence | v8-cross, backport-review | 3b4843b0dcc8 |
| `session-system-row-append` | Attach context to the system row of a session | fix | merged | core | v8-cross, backport-review | 3b4843b0dcc8 |
| `v8-d01-rust-persistence-proof-of-concept` | Rust persistence proof of concept | feature | open | deferred | V8-D01, deferred | 3b4843b0dcc8 |
| `v8-d02-sqlite-benchmark-phase-2` | SQLite benchmark phase 2 | docs | open | deferred | V8-D02, deferred | 3b4843b0dcc8 |
| `v8-e01-access-control-repository-and-facade-on` | Access control repository and facade on MySQL, MariaDB, and SQLite | port | open | engine-parity | V8-E01, engine-parity | 3b4843b0dcc8 |
| `v8-e02-session-and-consultation-facade-coverage-on` | Session and consultation facade coverage on the MySQL family | port | open | engine-parity | V8-E02, engine-parity | 3b4843b0dcc8 |
| `v8-e03-model-registry-support-on-db2` | Model registry support on Db2 | port | open | engine-parity | V8-E03, engine-parity | 3b4843b0dcc8 |
| `v8-e04-admission-lease-queue-repository-on-mysql` | Admission lease-queue repository on MySQL, MariaDB, Oracle, and Db2 | port | open | engine-parity | V8-E04, engine-parity | 3b4843b0dcc8 |
| `v8-e05-recall-series-repositories-on-postgresql-mysql` | Recall-series repositories on PostgreSQL, MySQL, MariaDB, Oracle, and Db2 | port | open | engine-parity | V8-E05, engine-parity | 3b4843b0dcc8 |
| `v8-e06-bounded-retention-worker-on-postgresql-mysql` | Bounded retention worker on PostgreSQL, MySQL, MariaDB, Oracle, and Db2 | port | open | engine-parity | V8-E06, engine-parity | 3b4843b0dcc8 |
| `v8-e07-webhook-delivery-lifecycle-on-sqlite-mysql` | Webhook delivery lifecycle on SQLite, MySQL, MariaDB, Oracle, and Db2 | port | open | engine-parity | V8-E07, engine-parity | 3b4843b0dcc8 |
| `v8-e08-version-repository-per-operation-coverage-on` | Version repository per-operation coverage on every engine | port | open | engine-parity | V8-E08, engine-parity | 3b4843b0dcc8 |
| `v8-e09-bounded-audit-key-lookup-in-native` | Bounded audit-key lookup in native form per engine | port | open | engine-parity | V8-E09, engine-parity | 3b4843b0dcc8 |
| `v8-e10-test-coverage-for-untested-surfaces-on` | Test coverage for untested surfaces on Oracle | docs | open | engine-parity | V8-E10, engine-parity | 3b4843b0dcc8 |
| `v8-e11-live-engine-verification-environments-and-a` | Live-engine verification environments and a full-suite run per engine | docs | open | engine-parity | V8-E11, engine-parity | 3b4843b0dcc8 |
| `v8-e12-migration-integrity-gate-for-the-oracle` | Migration integrity gate for the Oracle to PostgreSQL cutover | hardening | open | engine-parity | V8-E12, engine-parity | 3b4843b0dcc8 |
| `v8-e13-resumable-cross-request-export-snapshots-mpf` | Resumable cross-request export snapshots (MPF v0.3) | feature | open | engine-parity | V8-E13, engine-parity | 3b4843b0dcc8 |
| `v8-e14-deletion-fences-beyond-memory-kg-journal` | Deletion fences beyond memory (KG, journal, state, entities, sessions) | hardening | merged | engine-parity | V8-E14, engine-parity | 3b4843b0dcc8 |
| `v8-g01-postgresql-19-idempotent-write-with-on` | PostgreSQL 19: idempotent write with ON CONFLICT DO SELECT | port | open | postgresql-19 | V8-G01, postgresql-19 | 3b4843b0dcc8 |
| `v8-g02-postgresql-19-replica-reads-with-wait` | PostgreSQL 19: replica reads with WAIT FOR LSN and a 16-safe fallback | port | open | postgresql-19 | V8-G02, postgresql-19 | 3b4843b0dcc8 |
| `v8-g03-postgresql-19-full-text-search-locale` | PostgreSQL 19 full-text search, locale, and pgvector index rehearsal | port | open | postgresql-19 | V8-G03, postgresql-19 | 3b4843b0dcc8 |
| `v8-g04-postgresql-19-backend-version-detection-repack` | PostgreSQL 19 backend: version detection, repack, CI matrix 16 and 19 | port | merged | postgresql-19 | V8-G04, postgresql-19 | 3b4843b0dcc8 |
| `v8-p01-compiled-record-schema-and-repository-abc` | Compiled-record schema and repository: ABC, SQLite, PostgreSQL | feature | open | pinakes | V8-P01, pinakes | 3b4843b0dcc8 |
| `v8-p02-compiled-record-repository-on-mysql-mariadb` | Compiled-record repository on MySQL, MariaDB, Oracle, and Db2 | port | open | pinakes | V8-P02, pinakes | 3b4843b0dcc8 |
| `v8-p03-compiler-cited-claims-incremental-compile-concept` | Compiler: cited claims, incremental compile, concept dedup and merge | feature | open | pinakes | V8-P03, pinakes | 3b4843b0dcc8 |
| `v8-p04-tiered-token-budgeted-read-verb-rest` | Tiered, token-budgeted read verb (REST and MCP) | feature | open | pinakes | V8-P04, pinakes | 3b4843b0dcc8 |
| `v8-p05-evaluation-harness-raw-versus-compiled-retrieval` | Evaluation harness: raw versus compiled retrieval | docs | open | pinakes | V8-P05, pinakes | 3b4843b0dcc8 |
| `v8-p06-audit-and-anti-staleness-for-compiled` | Audit and anti-staleness for compiled records | feature | open | pinakes | V8-P06, pinakes | 3b4843b0dcc8 |
| `v8-p07-scheduled-budgeted-background-runs-off-by` | Scheduled, budgeted background runs (off by default, kill switch) | feature | open | pinakes | V8-P07, pinakes | 3b4843b0dcc8 |
| `v8-p08-typed-knowledge-graph-edges-cites-supersedes` | Typed knowledge-graph edges (cites, supersedes, part of) | feature | open | pinakes | V8-P08, pinakes | 3b4843b0dcc8 |
| `v8-p09-rejection-feedback-loop-into-the-next` | Rejection feedback loop into the next compile | feature | open | pinakes | V8-P09, pinakes | 3b4843b0dcc8 |
| `v8-p10-agent-pack-export-index-and-entry` | Agent-pack export (index and entry points for file-aware agents) | feature | open | pinakes | V8-P10, pinakes | 3b4843b0dcc8 |
| `v8-p11-source-intake-connectors-pull-external-docs` | Source-intake connectors (pull external docs into raw) | feature | merged | pinakes | V8-P11, pinakes | 3b4843b0dcc8 |
| `v8-r01-sleeping-peer-federation-runtime` | Sleeping-peer federation runtime | feature | merged | platform | V8-R01, platform | 3b4843b0dcc8 |
| `v8-r02-living-ledger-refresh-merge-and-reseed` | Living ledger refresh, merge, and reseed with the V8 list | docs | open | platform | V8-R02, platform | 3b4843b0dcc8 |
| `v8-r03-fix-baseline-test-failures-and-the` | Fix baseline test failures and the model-registry fixture gap | fix | open | platform | V8-R03, platform | 3b4843b0dcc8 |
| `v8-r04-re-audit-status-of-b-c` | Re-audit status of B, C, D, and E areas and refresh A and CROSS | docs | open | platform | V8-R04, platform | 3b4843b0dcc8 |
| `v8-r05-release-engineering-for-8-0-changelog` | Release engineering for 8.0: changelog, roadmap, pins, and rehearsal | docs | open | platform | V8-R05, platform | 3b4843b0dcc8 |
| `v8-x01-connection-backends-oracle-db2-mysql-and` | Connection backends: Oracle, Db2, MySQL, and MariaDB | feature | open | epimone | V8-X01, epimone | 3b4843b0dcc8 |
| `v8-x02-persistence-base-on-the-shared-connection` | Persistence base on the shared connection contract | refactor | open | epimone | V8-X02, epimone | 3b4843b0dcc8 |
| `v8-x03-adopt-the-shared-connection-layer-one` | Adopt the shared connection layer one backend at a time | refactor | open | epimone | V8-X03, epimone | 3b4843b0dcc8 |
| `v8-x04-hive-bus-virtual-environment-substrate-upgrade` | Hive bus virtual-environment substrate upgrade | hardening | open | security | V8-X04, security | 3b4843b0dcc8 |
| `retrieval-weight-configuration-parser-and-pure-bound-step-ru` | Retrieval weight configuration parser and pure bound/step rules | feature | open | provenance | V8-O07, provenance | 5b293953d105 |
