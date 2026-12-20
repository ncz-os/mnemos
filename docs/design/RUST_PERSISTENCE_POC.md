# Rust persistence PoC (V8-D01, CROSS-T30)

**Status:** design. Candidate, not committed. This document is the specification for a proof of concept only; no product code ships with it. Gating flag: `MNEMOS_RUST_PERSISTENCE_POC` (default `off`).

Punch-list reference: internal punch list row V8-D01 — "Rust persistence PoC (CROSS-T30)", engines sqlite, postgres, mysql, mariadb, oracle, db2, size L.

Every engine behavior quoted below was read off the Python implementation at the head this document was written against (`mnemos/persistence/sqlite.py`, `postgres.py`, `mysql.py`, `oracle.py`, `db2.py`, `base.py`). Where the doc names a method, file, or SQL form, that is the form the code actually uses.

## 1. Problem

The Python persistence layer is correct and engine-neutral through the ABC in `mnemos/persistence/base.py`, but it carries Python overhead on the hottest path: memory insert, read, and search. The `mnemos_hot` accelerator already proves a Rust FFI boundary works for compute kernels. The PoC asks whether a narrow Rust slice of persistence can be exposed behind the existing repository ABC, pass the same contract suite on SQLite and PostgreSQL, and show measurable latency and throughput gains without changing the Python API surface.

The PoC is intentionally narrow: the `insert_memory` / `get_memory` / `fts_search` / `semantic_search` slice for SQLite then PostgreSQL. It does not attempt a full backend rewrite, nor does it change SQL dialect handling for MySQL/MariaDB/Oracle/Db2 in this phase.

## 2. Goals and non-goals

### Goals

- Provide a Rust implementation of the `MemoryRepository` slice `insert_memory`, `fetch_memory_by_id` / `get_memory`, `fts_search`, and `semantic_search` behind the Python ABC, with a thin PyO3 binding. (`MemoryRepository` declares 32 abstract methods; none is named `create`, `read`, or `search` — those informal names map to the four methods named here, each of which takes a caller-supplied `tx: Transaction` and the filter arguments the ABC declares.)
- Keep the Python facade and the six-engine contract suite unchanged; the same `tests/persistence` tests must pass against the Rust-backed repository.
- Prove engine behavior on SQLite and PostgreSQL first, with a documented plan for the remaining four engines.
- Measure latency and throughput against the Python implementation on identical hardware and workload.
- Package as an optional wheel with pinned supply-chain dependencies and no unsafe Rust.
- Fail closed: validation errors are rejected, bounds are enforced, and no raw pool access leaks outside `mnemos/persistence/`.

### Non-goals

- No replacement of the Python persistence layer in 8.0. The PoC is candidate only.
- No new SQL dialects or schema changes. The Rust code must use the existing schema and dialect-correct SQL per engine.
- No migration of other repositories (KG, Version, Compression, Webhook) in this PoC.
- No exploit detail. Security is described in neutral terms: validate, bound, reject.
- No production deployment. The flag defaults off and the PoC is not advertised to operators.

## 3. Design

### 3.1 Scope

The PoC implements a single repository slice of `MemoryRepository`: `insert_memory` (create), `fetch_memory_by_id` / `get_memory` (read by id), and `fts_search` / `semantic_search` (search). The slice is chosen because it exercises inserts, selects by id, and full-text plus embedding search, which are representative of the hot path.

The Rust crate is `mnemos_persistence_rs`. It exposes a PyO3 module `mnemos_persistence_rs` with a class `RustMemoryRepository` that implements only the four in-scope operations. `mnemos/persistence/rust_adapter.py` defines a Python composition adapter that implements the complete `MemoryRepository` ABC: it retains the existing backend repository and delegates `insert_memory`, `fetch_memory_by_id`, `fts_search`, and `semantic_search` to the Rust binding; every other ABC method is forwarded unchanged to that existing repository, with its original arguments, return value, and exception behavior. The adapter translates Python dataclasses to Rust structs and back, without copying code from other projects. It must be updated whenever `MemoryRepository` gains an abstract method so that the adapter remains concrete and behaviorally complete.

### 3.2 ABC-first contract

The Rust implementation is behind the ABC. In each of `SqliteBackend` and `PostgresBackend`, the switch lives only at construction/assignment of the facade's `memories` repository: when `MNEMOS_RUST_PERSISTENCE_POC` is enabled, the facade wraps its already-created Python memory repository in the composition adapter; when disabled or unset, the `memories` property returns that original repository object itself, without a proxy. The flag is read when the backend facade is constructed, not per operation. No other repository or facade property is switched. The ABC method signatures are unchanged.

The boundary rule matters and is stricter than "use the pool". Every `MemoryRepository` method takes a caller-supplied `tx: Transaction` (`mnemos/persistence/base.py`) and resolves its own connection from that handle (`self._conn(tx)` in the SQLite repository). The transaction belongs to the caller: the co-transactional writes the create path depends on — the SQLite create version snapshot written inside `insert_memory` on the same `tx`, the Postgres `AFTER INSERT` version trigger, the audit-chain and federation writes — must commit or roll back with the caller's transaction, not independently.

Therefore the Rust slice may not hold its own connection or pool:

- Each adapter call passes the original caller `tx` through to the existing repository's transaction-to-connection resolver. The resolved Python driver connection is used for the Rust-selected operation and for Python-delegated operations; calls within a transaction share that same connection and transaction boundary. The Rust binding does not open, own, close, or retain a connection, and it does not create a second connection for the same SQLite file or PostgreSQL DSN. Rust performs the operation through the existing Python driver on that resolved connection (including the driver's async execution path where applicable); it must not keep a Python object reference across an await boundary. SQLite therefore uses the same file-backed connection and transaction object already held by `tx`, and PostgreSQL uses the same DSN-backed connection already held by `tx`.
- No raw `_lc._pool` access is introduced outside `mnemos/persistence/`. The adapter is part of `mnemos/persistence/`, and it passes the per-`tx` connection down; the pool is never handed to Rust.
- Section 7 does not pin an independent SQL driver stack (`sqlx` opens its own pools and would violate this contract). The crate is pure SQL-string-and-params plus bindings: the existing Python drivers execute the statements on the caller's connection. If a Rust-native driver is ever considered, that is a separate design with its own transaction-boundary review — out of scope for this PoC.

There is no mid-operation fallback. If the enabled Rust binding is missing, cannot be initialized, rejects an input, or raises during a selected operation, the adapter surfaces that failure to the caller using the documented exception mapping; it does not retry through Python. Construction-time binding availability is validated before exposing the wrapped repository, and failure to initialize the opted-in adapter fails backend initialization. This keeps errors and transaction effects attributable to one implementation for the duration of each operation.

With the flag off, the facade returns the original Python repository object, so dispatch, identity, and behavior are unchanged byte-for-byte at the repository boundary. The adapter is not constructed and no binding is imported on that path.

### 3.3 Engine behavior

The PoC is proven on SQLite and PostgreSQL first.

- **SQLite**: file-backed DSN, bundled driver, single-writer semantics. Create uses `INSERT INTO memories (...) ON CONFLICT(id) DO NOTHING RETURNING id`; when no id comes back the repository raises `DuplicateMemoryError` — a duplicate id is rejected, never silently overwritten (`INSERT OR REPLACE` would delete and reinsert the row, drop the prior version snapshot and `audit_key` linkage, and bypass the ABC's conflict contract). The create version snapshot is written inside `insert_memory` on the same `tx`. Read uses `SELECT ... WHERE id = ?` with the visibility filter. FTS uses the existing `memories_fts` FTS5 virtual table (porter tokenizer, kept in sync by `memories_fts_ai`/`memories_fts_ad`/`memories_fts_au` triggers) and the same query shape as Python: `_fts5_plain_query` phrase-quoting of raw input, `bm25(memories_fts) AS rank`, `ORDER BY rank ASC, m.updated DESC, m.id ASC`, and the `_like_search` rescue when the FTS path returns nothing. Semantic search must reproduce the vec0 path: the `memory_embedding_vec` vec0 virtual table only exists when the sqlite-vec module is loaded on the connection (`load_extension('vec0')` / the `sqlite_vec` wheel, with the `_vec_candidate_path_enabled` probe), and the authoritative JSON-column fallback scan must be kept, because a Rust connection that cannot register vec0 must degrade exactly the way the Python connection does. The contract suite proves identical results.
- **PostgreSQL**: asyncpg driver, DSN `postgres://...`. Create uses `INSERT ... ON CONFLICT (id) DO NOTHING` and returns the command tag — `INSERT 0 1` on a fresh insert, `INSERT 0 0` on a conflict; the conflict is a signal to the caller, not a silent repeat and not an exception. The version snapshot is written by the `trg_memory_version_insert` `AFTER INSERT` trigger on the same transaction. Read uses `SELECT ... WHERE id = $1` with the visibility filter. FTS uses the existing GIN index `idx_memories_content_fts ON memories USING gin(to_tsvector('english', content))` with `to_tsvector('english', ...) @@ plainto_tsquery('english', $1)`. Semantic search depends on pgvector: the `embedding vector(dim)` column, the HNSW index `idx_memories_embedding ON memories USING hnsw (embedding vector_cosine_ops)`, and the query-time tuning the Python path applies per search (`set_config('hnsw.ef_search', GREATEST(limit*4, 100), true)` plus `hnsw.iterative_scan = strict_order` when pgvector >= 0.8). The contract suite proves identical results.

For the remaining four engines, the design states the expected behavior:

- **MySQL/MariaDB**: aiomysql driver (`mariadb://` DSN for MariaDB). Create uses `INSERT ... ON DUPLICATE KEY UPDATE id = id` (a no-op update), returning `INSERT 0 1` when the row was written and `INSERT 0 0` on a duplicate. Read uses `SELECT ... WHERE id = %s`. FTS uses the built-in `FULLTEXT INDEX` with `MATCH(...) AGAINST(... IN BOOLEAN MODE)` and its operator-escaping rules. The contract suite will prove parity once the engine is wired.
- **Oracle**: oracledb thin driver. Create is a plain `INSERT` whose idempotency comes from the unique-violation catch (`_is_unique_violation` → `INSERT 0 0`), not `MERGE`; the CLOB binds are ordered per the ORA-24816/ORA-01461 constraints the Python path documents. Read uses `SELECT ... WHERE id = :id`. FTS is `DBMS_LOB.INSTR(m.content, :q) > 0` (a substring locator, wildcards stripped), not Oracle Text. The contract suite will prove parity once wired.
- **Db2**: ibm_db driver, amd64 only. Create uses `MERGE INTO memories t USING SYSIBM.SYSDUMMY1 ... WHEN NOT MATCHED THEN INSERT` with the unique-violation catch, returning `INSERT 0 1` / `INSERT 0 0`. Read uses `SELECT ... WHERE id = ?`. FTS is mode-gated by `MNEMOS_DB2_TEXT_SEARCH`: `like` (default, `UPPER(content) LIKE '%term%'`) or opt-in `contains` (`CONTAINS(content, ?) = 1`, which raises SQL20424N when no Text Search index exists). The contract suite will prove parity once wired.

All six engines must pass the same contract tests. The contract suite is the proof.

### 3.4 Binding and packaging

The Rust crate builds to a wheel via `maturin`, matching the existing `mnemos-rust-ext` crate (`mnemos-native-search`): `pyo3 = { version = "0.29", features = ["abi3-py311"] }`, `requires-python = ">=3.13"`, and a committed `Cargo.lock`. The wheel is optional and installed only when the flag is enabled. `pyproject.toml` pins the Rust toolchain version and the PyO3 version. Supply chain pinning: `Cargo.lock` is committed, and the build uses a pinned `rustc` version in CI. No `unsafe` Rust is used in the PoC; the design rejects unsafe code.

### 3.5 Security considerations

- Input validation: all strings are bounded by the ABC limits. The Rust code validates length, rejects non-UTF8, and bounds query parameters.
- No raw SQL concatenation. Queries are prepared statements with bound parameters.
- The binding does not expose the DB pool to Python and does not receive a connection it owns: the adapter passes the caller's per-`tx` connection down and never leaks it (§3.2).
- Wheel build is reproducible; the build environment is pinned and the artifact is signed in CI.

## 4. Contract suite proof

The existing `tests/persistence` suite runs against every engine whose DSN env var is set. The PoC must not change test expectations.

- The PoC adds one Rust-specific contract module, `tests/persistence/test_rust_memory_contract.py`, that exercises the four in-scope methods (`insert_memory`, `fetch_memory_by_id` / `get_memory`, `fts_search`, `semantic_search`) against the Rust-backed repository on SQLite and PostgreSQL. It asserts the SAME behavior the existing suite pins, and it must pass against the Python implementations too before it gates anything.
- The contract module has explicit flag-off and flag-on arms. Flag-off asserts that each facade returns the identical original Python repository object and that the existing Python contract suite passes unchanged. Flag-on asserts that the exposed object is a concrete `MemoryRepository`, each of the four selected methods reaches Rust, and every remaining ABC method reaches the original Python repository with the same arguments and outcomes. Both arms cover SQLite and PostgreSQL. The flag-on arm also verifies that Rust initialization or operation errors surface without Python retry, and that selected and delegated writes participate in the caller's transaction (commit persists them; rollback removes them, including dependent version/audit effects).
- The existing tests that pin this slice's behavior are the regression gate and must stay green: `tests/test_sqlite_insert_dup.py` (SQLite duplicate create raises `DuplicateMemoryError`), `tests/persistence/test_search_after_write_contract.py` and `tests/persistence/test_search_fts_after_floor_contract.py` (search-after-write), `tests/persistence/test_memory_origin_contract.py`, `tests/persistence/test_embedding_column_dim_contract.py`, and `tests/persistence/test_hot_search.py`.
- Fake-based unit tests run everywhere without a DB.
- The contract suite proves:
  - Duplicate ids are REJECTED, not accepted as idempotent repeats: SQLite raises `DuplicateMemoryError`; PostgreSQL returns `INSERT 0 0` (the five non-SQLite backends return the same string; `base.is_duplicate_memory_error` is the shared detector). This mirrors the existing engines exactly — a PoC that made duplicate creates succeed silently would diverge from every backend.
  - Read returns the same dataclass fields as Python.
  - Search returns the same ordering and score normalization, including the FTS rescue path and the vec0/pgvector degradation behavior.
  - Error cases raise the same typed exceptions.
  - The create version snapshot and audit-key linkage are present after every successful create, on the caller's transaction.

Engine parity is proven by running the contract suite per engine. The suite is the source of truth.

## 5. Benchmark plan

Workload:

- Corpus: 10k memories, 1k queries.
- Operations: 50% create, 30% read, 20% search.
- Concurrency: 1, 5, 10 parallel tasks.

Hardware and storage protocol:

- Use one fixed host with local NVMe storage, CPU pinned, and no swap. Both Python and Rust runs for each engine use the same filesystem, database file or DSN, schema, and workload data. SQLite remains file-backed on that local NVMe filesystem; PostgreSQL uses its local NVMe-backed data directory. Do not use tmpfs for this benchmark.
- Before each measured run, restore the same database snapshot and perform a documented warm-cache phase: execute the full workload once without recording metrics, then execute the measured workload with the same operation mix and concurrency. Keep the host, cache preparation, snapshot, and run order consistent between implementations; alternate implementation order across repetitions to reduce order bias. Record filesystem, device class, snapshot procedure, warm-up duration/operations, repetitions, and cache state description with results. Report per-repetition results and aggregate metrics.
- A separate optional RAM-backed run could quantify behavior with the database files served from memory, but it is outside this job and outside the acceptance gate. It must not replace or be mixed with the local NVMe results.

Metrics:

- P50/P95/P99 latency per operation.
- Throughput ops/sec.
- CPU utilization and memory RSS.

Acceptance thresholds:

- P95 latency <= 0.8x Python baseline on both engines.
- Throughput >= 1.2x Python baseline on both engines.
- Zero contract test failures.

If thresholds are not met, the PoC is killed.

## 6. Decision gate

Continue if:

- Contract suite passes on SQLite and PostgreSQL with zero failures.
- Benchmark meets latency and throughput thresholds.
- No unsafe Rust, no supply-chain warnings, and the wheel builds on amd64 and arm64.

Kill if:

- Contract suite diverges on any engine.
- Benchmark shows regression or no improvement.
- Security review finds unsafe code or unpinned dependencies.

The PoC does not proceed to MySQL/MariaDB/Oracle/Db2 unless the gate is passed on SQLite/PostgreSQL.

## 7. Packaging and security

- Wheel build via `maturin --release`, matching the existing `mnemos-rust-ext` crate's build config. The wheel is named `mnemos_persistence_rs`.
- `pyproject.toml` declares `mnemos-core` as a dependency and the Rust crate as optional.
- `Cargo.toml` pins `pyo3 = { version = "0.29", features = ["abi3-py311"] }` — the same binding version and ABI feature the existing `mnemos-native-search` crate uses, which is the only PyO3 version that builds for the interpreter this project supports (`requires-python = ">=3.13"`). No SQL driver crate is pinned: per §3.2 the crate executes statements on the caller's connection through the existing Python drivers, so there is no `sqlx`/`rusqlite` dependency to open competing pools.
- No `unsafe` blocks. The design rejects unsafe.
- Supply chain: `Cargo.lock` committed, CI uses a pinned Rust toolchain, and the wheel is built in a reproducible container.
- The PoC is gated by `MNEMOS_RUST_PERSISTENCE_POC`. Default off.

## 8. Open questions

- Whether the PyO3 binding adds measurable overhead on the first call due to module init.
- Whether the Rust search implementation can reuse the existing Python FTS query builder without duplicating logic.
- Whether the benchmark hardware allocation is available for the 100k/1M corpus phase.
- Whether the contract suite needs new cases for Rust-specific error mapping.
- How the Rust slice obtains the per-`tx` connection through PyO3 without holding a Python object reference across an await boundary (the adapter must keep the `tx` alive for the duration of the call).

## 9. Implementation jobs

1. **Design review and spec freeze**
   - Files: `docs/design/RUST_PERSISTENCE_POC.md`
   - Engines: all
   - Tests: none

2. **Rust crate skeleton and PyO3 binding**
   - Files: `mnemos_persistence_rs/Cargo.toml`, `mnemos_persistence_rs/src/lib.rs`
   - Engines: n/a
   - Tests: `tests/persistence/test_rust_binding_smoke.py`

3. **Adapter to ABC**
   - Files: `mnemos/persistence/rust_adapter.py`
   - Engines: sqlite, postgres
   - Tests: `tests/persistence/test_rust_memory_contract.py`

4. **SQLite implementation**
   - Files: `mnemos_persistence_rs/src/sqlite_memory.rs`
   - Engines: sqlite
   - Tests: contract suite on SQLite

5. **PostgreSQL implementation**
   - Files: `mnemos_persistence_rs/src/postgres_memory.rs`
   - Engines: postgres
   - Tests: contract suite on PostgreSQL

6. **Benchmark harness and local NVMe protocol**
   - Files: `scripts/bench_rust_persistence.py`
   - Engines: sqlite, postgres
   - Tests: same-file-system, same-data warm-cache comparison on local NVMe; results and protocol recorded in the internal benchmark archive. RAM-backed measurements are optional future work and out of scope.

7. **Packaging and CI**
   - Files: `pyproject.toml`, `.github/workflows/rust_poc.yml`
   - Engines: all
   - Tests: wheel build test

8. **Security review**
   - Files: `docs/design/RUST_PERSISTENCE_POC.md` §7
   - Engines: all
   - Tests: supply-chain audit

The PoC is candidate, not committed. No code ships in 8.0.
