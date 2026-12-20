# Enterprise and hosting-provider architecture

Status: design. Positioning and the architecture it implies for operators who host MNEMOS for many
tenants (cloud providers, hosting providers, internal platform teams). No product code ships with this
document. Claims about other products are deliberately absent: every statement here is about MNEMOS and
is either backed by the repository or listed as a gap.

## 1. What a hosting operator needs

1. Run on the databases the operator already runs and backs up, without adding a new store.
2. Isolate many tenants provably, with quotas and per-tenant metering for billing.
3. Give tenants audit evidence, deletion guarantees and data-residency control.
4. Scale the API tier horizontally and operate it without specialist knowledge.

## 2. Differentiators

| # | Differentiator | State on master |
|---|---|---|
| 1 | One product contract on six engines: SQLite, PostgreSQL, MySQL, MariaDB, Oracle, Db2, with a per-engine contract suite and a generated parity matrix (`docs/BACKEND_PARITY.md`) | Shipped; the matrix is the source of truth for gaps |
| 2 | Verifiable tenancy: namespaces, row-level fences, vault namespace, hash-chained audit log | Shipped; export for an external auditor is a gap (section 4) |
| 3 | Compiled memory for agents: tiered reads, token-budgeted read verb, citations (PINAKES) | Partly shipped; the evaluation harness that proves fewer tokens at equal accuracy is a gap |
| 4 | Open standards: MIF Level 3 import and export, MCP and REST on one endpoint, agent-pack export | Shipped / in progress (V8-P10) |
| 5 | Federation between sites with loop prevention | Shipped |

## 3. Architecture

- **Stateless API tier.** Any number of identical workers behind a load balancer. The single-worker pin was
  removed in v4 with Redis-backed reliability state (`docs/SCALING.md`); the remaining in-process state
  must be audited and moved to the database or the cache.
- **Control plane and data plane.** The control plane (above) owns provisioning, quotas, keys and metering
  and exposes an API a provider's billing system calls. A cell is the data plane: it serves memory reads
  and writes and never needs billing credentials. A provider integrates with the control plane only.
- **Cells: one instance and one database per tenant (default).** The unit of scale and isolation is a
  cell: a MNEMOS instance with its own database, its own keys and its own audit chain. Tenants do not
  share a process or a database, so there is no cross-tenant query path to defend, no noisy neighbor
  inside a database, and residency, backup, restore and deletion are per-cell operations. Cells are small
  by design: the SQLite and edge profiles give a very low resource floor for light tenants, and PostgreSQL
  or any other engine serves heavier ones. Two denser tiers exist for operators who want them: a database
  per tenant on a shared instance, and a shared schema with row-level isolation. The same code serves all
  three; the tier is a provisioning choice.
- **Fleet control plane.** With cells, the hard problem is operating many of them, not scaling one. The
  control plane provisions and retires cells, places them on hosts, rolls out versions in waves with
  per-cell schema migration and rollback, tracks version skew, schedules backups, aggregates metering
  and health, and enforces quotas. It talks to each cell through an authenticated admin interface and
  never reads tenant memory.
- **Shared persistence engine.** The query catalog and engine core (see `RUST_PERSISTENCE_POC.md` and the
  epimone design) make portability cheap to keep: one definition per operation, rendered per engine, with a
  conformance suite as the gate. This is what keeps differentiator 1 maintainable.
- **Metering.** Counters at the read-verb and write-path level per tenant: tokens served, writes, stored
  bytes, embedding calls. Exposed through the control plane and Prometheus.
- **Pluggable embeddings and vector search.** An operator can point at its own GPU fleet or a vendor.

## 4. Gaps to close, in order

1. **Scale evidence (accepted as unverifiable for now).** A first-party benchmark at provider-scale tenant
   counts needs a dedicated high-power host, and an IBM POWER host is being prepared without a date. Until a
   measured run exists, scale claims rest on the capacity model in section 6, which is built from published
   results and states its confidence per component. The benchmark stays in the plan as validation
   (`RUST_PERSISTENCE_POC.md`, reports under `docs/benchmarks/`); it does not gate anything else.
2. **Live six-engine gate.** Persistence changes are merged only after the contract suite passes against
   live databases for every engine the change touches. Fake-backed green is not proof. Tracked as the
   E16 run on all six engines.
3. **Engine parity gaps.** The multiuser ACL escape hatch is not implemented on MySQL or MariaDB
   (`docs/MULTIUSER_ACL_DESIGN.md`). Close it, or document the limit in the matrix.
4. **Auditor export.** Signed export of the audit chain for a namespace, with a verification command that
   needs no MNEMOS install, plus a deletion receipt per erased memory.
5. **Residency tag.** A per-namespace residency label enforced by federation (a namespace never leaves its
   region), reported in the audit export.
6. **Fleet control plane** (section 3): cell provisioning and retirement, placement, wave rollouts with
   per-cell migration and rollback, version-skew tracking, backups, metering aggregation, quotas. This is
   now the main scale work, ahead of single-database capacity.
7. **Compiled-memory evaluation.** The harness for T26: compiled reads against raw retrieval on tokens and
   accuracy, published with method and data.
8. **In-process state audit.** List and remove state that prevents horizontal scaling inside a cell.
9. **Cell footprint.** Measure and publish the resource floor of a cell on the SQLite and PostgreSQL
   profiles (memory, disk, start time), and ship a reproducible image and deployment descriptor so a
   control plane can stamp cells out.
10. **Migration at fleet scale.** The migration runner must be safe to run unattended across many cells,
    report per-cell status, and support rollback; this is where the six-engine migration lists matter most.

## 5. Non-goals

No change to the public API or the data model for any of the above without its own design. No public
vulnerability detail: security findings stay in the private audit repository.

## 6. Capacity model from published evidence

Status: estimate, not measured on MNEMOS. Every row names its source and how far it transfers.

### 6.1 Workload type

MNEMOS is read-heavy with small writes: point and keyed lookups scoped to a namespace, full-text and
vector search scoped to a namespace, occasional batch writes (ingest, consolidation), an append-only audit
log, and background jobs. Rows are small documents with one embedding each. There are no large scans or
cross-tenant joins on the request path.

### 6.2 Components and what published evidence supports

| Component | What matters for us | Published evidence | Confidence |
|---|---|---|---|
| Vector search (PostgreSQL pgvector, HNSW) | Recall against queries per second against memory; index build time and RAM at corpus size | [EnterpriseDB comparison at 5M and 100M vectors](https://www.enterprisedb.com/sites/default/files/2026-06/pgvector_vs_VectorChord_benchmarks.pdf) (vendor-run; shows throughput depends strongly on memory allocation), [Percona, six engines at about 1M vectors](https://www.percona.com/blog/benchmarking-vector-search-in-six-database-engines/), [Alibaba Cloud HNSW parameter tests](https://www.alibabacloud.com/help/en/rds/apsaradb-rds-for-postgresql/pgvector-performance-test-based-on-hnsw-indexes) | Medium for shape (memory-bound, parameter-sensitive); low for absolute numbers because dimensions and hardware differ |
| Tenant isolation by row-level security with a tenant column | Overhead on keyed lookups; behavior at thousands of tenants | [SIGMOD 2023 paper on PostgreSQL RLS](https://www.cs.tau.ac.il/~mad/publications/sigmod2023-rls.pdf) (security-focused, small overhead reported), [AWS multi-tenant decision matrix](https://docs.aws.amazon.com/prescriptive-guidance/latest/saas-multitenant-managed-postgresql/matrix.html) (database-per-tenant grows the system catalog) | Low to medium: no rigorous benchmark at thousands of tenants was found; blog results conflict |
| Schema or database per tenant | Catalog growth and connection count per tenant | Same AWS guidance; practitioner reports of degradation at about a thousand schemas | Low: anecdotal |
| Oracle, Db2, MySQL, MariaDB | Keyed lookups and batch inserts | Vendor and TPC-style results do not transfer to this workload | Not estimated here |

### 6.3 What the model concludes

- The default configuration is one cell per tenant, so capacity is planned per cell and the number of
  tenants per database is small. The row-level-security and catalog-growth evidence above applies only to the
  denser tiers; for the default it is not on the critical path. Fleet size is bounded by the control plane
  and by host capacity, not by one database.
- Inside a cell, vector search is the first component to hit limits: it is bounded by memory for the index, so
  the sizing unit is memory per million memories, not CPU. Index parameters trade recall for
  throughput, so the recall target must be fixed before any throughput is quoted.
- No latency or tenant-count figure is quoted for MNEMOS until it is measured. The model gives the shape
  of the limits and where to look first; it does not give guarantees, and it must not be quoted as a
  benchmark result.

### 6.4 Validation, when hardware allows

The IBM POWER host and any other high-power host are opportunistic validation targets. A measured run
replaces the confidence column above with results and does not block other gaps.
