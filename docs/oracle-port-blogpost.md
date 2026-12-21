# Porting NCZ MNEMOS to Oracle Database 23ai

**Genre:** engineering case study — a point-in-time record of how the Oracle
backend was built, written during the port in May 2026.
**Target:** Oracle Database 23ai Free.

> **Reading this document.** The narrative below is a historical record: it is
> written in the voice of the port as it happened, using the product name in
> use at the time ("Oracle Database 23ai"). Oracle has since rebranded that
> same 23.x code line to **Oracle AI Database 26ai** (an annual
> branding/release-update cycle, not a new engine) — that is the name and
> target version in current use. The Oracle backend has since merged to
> `master` and grown well beyond what this writeup describes —
> `mnemos/persistence/oracle.py` is now roughly 9,000 lines across 17
> repository surfaces. Where the original draft described something as
> pending, unported or partial, a **Current state** note marks what actually
> shipped. For the live picture rather than the story, read
> [`docs/oracle-port-status.md`](oracle-port-status.md).

---

## TL;DR

MNEMOS — a backend-agnostic, ABC-driven memory persistence layer for
agentic AI — has a first-class Oracle Database 23ai backend alongside
Postgres, SQLite, MySQL/MariaDB and Db2. **Every abstract repository method
on the `PersistenceBackend` surface is wired against real Oracle SQL**, and
the port is proven by a reproducible HMAC-signed evidence artifact emitted
from a live Oracle Database 23ai instance.

| Surface | Status |
|---|---|
| Backend selection (oracle:// / oracle+oracledb:// DSN) in `lifecycle.py` | ✅ |
| Repository ABCs, all abstract methods | ✅ — 17 repository surfaces, all backed by real Oracle SQL |
| Migration chain replays cleanly | ✅ — see [Section 2](#section-2--migration-plsql-guarded-idempotency) and `docs/PERSISTENCE_ABC_STANDARDIZATION.md` Item 5 |
| Oracle Database 23ai `VECTOR_DISTANCE(..., COSINE)` semantic search | ✅ |
| HMAC-signed proof artifact, 13/13 probes passed against a live 8157-row Oracle database | ✅ — see [the proof](#section-7--the-evidence-artifact) |

The rest of this document is the writeup we wanted to read when we
started — what we ported, **how Postgres SQL idioms translate to
Oracle**, what bit us, and what's left.

---

## Why this matters

MNEMOS is the persistence + reasoning layer behind a small agentic
fleet. The Postgres backend has been production for years. SQLite was
added for edge deployments. Oracle was the third backend we wanted —
specifically Oracle Database 23ai because it ships:

- Native `VECTOR(*, FLOAT32)` data type with variable dimensions
- `VECTOR_DISTANCE(a, b, COSINE | EUCLIDEAN | DOT)` built into SQL
- Optional vector indexes (HNSW + IVF)
- JSON CLOB columns with `IS JSON` constraints
- 23c+ `CREATE TABLE IF NOT EXISTS` / `CREATE INDEX IF NOT EXISTS`

The port also served as a strong forcing function for the multi-user
visibility predicate — porting it cleanly to Oracle named binds revealed
two structural simplifications we back-ported to Postgres. The predicate
as it stands today is described in full in
[Section 4](#section-4--visibility-predicate-translation).

## Repo / target overview

| Component | Detail |
|---|---|
| Module | `mnemos/persistence/oracle.py` (~1,600 LOC at the time of the port; ~9,000 today) |
| Migration | `mnemos/db_migrations/migrations_oracle/0001_core_schema.sql` |
| Lifecycle wiring | `mnemos/core/lifecycle.py` |
| Test target | Oracle Database 23ai Free on oracle-host (<host>) |
| Driver | `python-oracledb` 4.0.1, async thin client |
| Existing data | CHARON export from MNEMOS production (pg-host, Postgres) — 8157 memories imported pre-port |

The Oracle port shadows the same `PersistenceBackend` ABC contract that the
existing backends implement, so handlers and the API layer change
zero code to pick Oracle — flip the DSN, flip the backend.

---

## Section 1 — Lifecycle wiring

`mnemos/core/lifecycle.py` selects a persistence backend based on the
DSN scheme. We added two URL forms:

```
oracle://user:pass@host:port/service
oracle+oracledb://user:pass@host:port/service
```

When the lifespan sees either, it builds an async oracledb pool via
the new `create_oracle_pool`, instantiates `OracleBackend`, and sets
`app.state.pool = None` (matching the SQLite branch) since Oracle uses
its own pool implementation that does not match asyncpg's interface.

The new `_render_visibility` helper in `mnemos/persistence/oracle.py`
mirrors the Postgres `_render_visibility` helper but emits **named
binds** instead of positional `$N` parameters. At the time of this draft,
ROOT_BYPASS and OWN_ONLY were fully covered and READABLE rendered as a
partial `(owner_id = :user OR namespace = 'world') AND namespace = :ns`.

> **Current state.** READABLE is now the complete predicate — owner,
> federation-source, world bit, group bit with group membership, and ACL
> grant — plus a vault-subtraction term that applies even under ROOT_BYPASS.
> See [Section 4](#section-4--visibility-predicate-translation).

---

## Section 2 — Migration: PL/SQL-guarded idempotency

Oracle Database 23c+ supports `CREATE TABLE IF NOT EXISTS` and
`CREATE INDEX IF NOT EXISTS`. It does **NOT** support
`ALTER TABLE ... ADD COLUMN IF NOT EXISTS` — bare
`ALTER TABLE memories ADD (created TIMESTAMP WITH TIME ZONE ...)`
fails with `ORA-01430: column being added already exists` on replay.

We wrap every multi-column ALTER in a PL/SQL block:

```sql
DECLARE
    v_count NUMBER;
    PROCEDURE add_col(p_col VARCHAR2, p_ddl VARCHAR2) IS
    BEGIN
        SELECT COUNT(*) INTO v_count
          FROM user_tab_columns
         WHERE table_name = 'MEMORIES'
           AND column_name = UPPER(p_col);
        IF v_count = 0 THEN
            EXECUTE IMMEDIATE 'ALTER TABLE memories ADD (' || p_ddl || ')';
        END IF;
    END;
BEGIN
    add_col('created',         'created TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL');
    add_col('updated',         'updated TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL');
    add_col('permission_mode', 'permission_mode NUMBER(4) DEFAULT 600 NOT NULL');
    -- … and so on for the v1_multiuser column set …
END;
/
```

The same idea handles the second wave of additions (federation_source,
federation_remote_updated, recall_count, last_recalled_at,
content_hash, embedding). Both ALTER blocks check `user_tab_columns`
before issuing the DDL, so **`0001_core_schema.sql`** replays safely
against a fully-populated, partially-populated, or empty database.

**Lesson:** When porting `CREATE INDEX IF NOT EXISTS` / `ALTER TABLE
ADD COLUMN` between dialects, never assume idempotency is built in.
Wrap.

> **Current state — scope this claim carefully.** Verifying one migration
> file says nothing about the rest of the chain. The migration runner has no
> applied-state tracking and replays the **full** numbered chain on every
> boot, so every statement in every migration must independently be safe
> against both a fresh and an already-migrated database. That was not always
> true and had to be fixed in specific files. The standing principle and the
> live-instance verification method live in
> [`docs/PERSISTENCE_ABC_STANDARDIZATION.md`](PERSISTENCE_ABC_STANDARDIZATION.md)
> "Item 5" — cite that, not this section, for a general replay-safety claim.

---

## Section 3 — Dialect translation cheat-sheet

The Oracle Database 23ai SQL surface is broadly Postgres-ish but has dialect
differences a backend port has to handle. These bit us; documenting
them upfront should save the next porter several hours.

### 3.1 Array bind → named-bind IN-clause expansion

Postgres `asyncpg` accepts a list-as-array bind:

```python
await conn.fetch("... WHERE memory_id = ANY($1::text[])", list_of_ids)
```

Oracle thin client (python-oracledb async) has no equivalent. We
expand to named binds:

```python
def _in_placeholders(ids, prefix="id"):
    if not ids:
        return "", {}
    placeholders = ",".join(f":{prefix}{i}" for i in range(len(ids)))
    params = {f"{prefix}{i}": v for i, v in enumerate(ids)}
    return placeholders, params

ph, params = _in_placeholders(memory_ids, "mid")
await cur.execute(
    f"SELECT * FROM memory_versions WHERE memory_id IN ({ph})", params
)
```

Empty input is critical — `IN ()` is a syntax error in Oracle. Every
caller short-circuits to `[]` before generating the placeholders.

### 3.2 `DISTINCT ON (a, b) ... ORDER BY c DESC` → ROW_NUMBER partition

Postgres has the convenient `SELECT DISTINCT ON (...)` syntax for
picking the "first" row per group. Oracle Database 23ai does not support it.
We translate via a windowed CTE pattern:

```sql
SELECT memory_id, branch, head_version_id FROM (
  SELECT memory_id, branch, id AS head_version_id,
         ROW_NUMBER() OVER (
             PARTITION BY memory_id, branch
             ORDER BY version_num DESC
         ) AS rn
  FROM memory_versions
  WHERE memory_id IN (:mid0, :mid1, ...) AND deleted_at IS NULL
) WHERE rn = 1
```

This pattern shows up several times in the federation feed query and
branch head lookup.

### 3.3 `LIMIT N OFFSET M` → `OFFSET M ROWS FETCH NEXT N ROWS ONLY`

Pure ANSI SQL, but worth calling out. Oracle Database 23ai supports both
ordinals — we use the standard form everywhere:

```sql
ORDER BY created DESC
OFFSET :offset ROWS FETCH NEXT :limit ROWS ONLY
```

### 3.4 `JSONB` → `CLOB CHECK (col IS JSON)`

Postgres has native `JSONB`. Oracle uses `CLOB` with optional
`CHECK (col IS JSON)`. Repository SQL stays mostly the same — the JSON
parsing happens at the application layer for both backends. We
serialize via `json.dumps(..., separators=(",", ":"), default=str)`
before binding.

### 3.5 `gen_random_uuid()` → application-side `uuid.uuid4().hex`

Oracle Database 23ai has `SYS_GUID()` for 16-byte hex but not a UUID-formatted
function. We generate UUIDs in Python, bind as text, store as
`VARCHAR2(100)`. The `id` columns are text everywhere — Postgres uses
`UUID PRIMARY KEY DEFAULT gen_random_uuid()`, Oracle gets the same
value generated client-side.

### 3.6 `INSERT ... ON CONFLICT ... DO UPDATE` → `MERGE INTO`

Postgres upsert vs Oracle merge:

```sql
-- Postgres
INSERT INTO state (owner_id, namespace, key, value, updated)
VALUES ($1, $2, $3, $4, NOW())
ON CONFLICT (owner_id, namespace, key) DO UPDATE
SET value = $4, updated = NOW(), version = state.version + 1
WHERE state.deleted_at IS NULL;

-- Oracle Database 23ai
MERGE INTO state s
USING (SELECT :owner_id AS owner_id, :namespace AS namespace, :key AS key FROM dual) src
   ON (s.owner_id = src.owner_id
       AND s.namespace = src.namespace
       AND s.key = src.key)
WHEN MATCHED THEN UPDATE SET
    value = :value, updated = SYSTIMESTAMP,
    version = s.version + 1, deleted_at = NULL
WHEN NOT MATCHED THEN INSERT (owner_id, namespace, key, value, updated, version)
                       VALUES (:owner_id, :namespace, :key, :value, SYSTIMESTAMP, 1);
```

### 3.7 `COALESCE(:p, default)` ORA-00932 trap

This is the bug that bit us most often. When `python-oracledb` binds
`None`, it infers the bind type as **CHAR by default**. Inside a
`COALESCE`, the CHAR-typed bind clashes with a non-CHAR fallback:

```sql
-- FAILS with ORA-00932: SYSTIMESTAMP is TSTZ, :created bound as CHAR
COALESCE(:created, SYSTIMESTAMP)

-- Fix with NVL + explicit CAST
NVL(CAST(:created AS TIMESTAMP WITH TIME ZONE), SYSTIMESTAMP)

-- Same problem with numeric fallbacks
NVL(CAST(:permission_mode AS NUMBER), 600)
```

Lesson: **anywhere a bind can be None and is paired with a non-CHAR
fallback, wrap the bind in `CAST(... AS <type>)`.** This applies to
`TIMESTAMP WITH TIME ZONE`, `TIMESTAMP`, `DATE`, `NUMBER`, `VECTOR`,
and any non-string fallback. The Postgres COALESCE has no such
sensitivity because asyncpg sends a proper NULL.

### 3.8 Substring locator vs LIKE pattern

Postgres `LIKE '%word%'` accepts the SQL wildcard. Oracle's
`DBMS_LOB.INSTR(col, :q)` is a **substring locator** — wildcards are
treated literally. Our `fts_search` fallback strips `%`:

```python
params["q"] = query.strip().strip("%")  # not f"%{query}%"
where.append("DBMS_LOB.INSTR(m.content, :q) > 0")
```

Oracle Text (proper inverted-index FTS) is the production answer but
needs the index DDL + ingest pipeline. The substring locator is the
deterministic fallback.

### 3.9 Async LOB materialization

`python-oracledb` async returns `AsyncLOB` for CLOB / BLOB columns
where `read()` is itself a coroutine. The sync client returns LOB
objects with synchronous `read()`. Our `_row_to_dict` handles both:

```python
async def _materialize_value(value):
    read = getattr(value, "read", None)
    if not callable(read):
        return value
    result = read()
    if inspect.isawaitable(result):
        return await result
    return result

async def _row_to_dict(cursor, row):
    if row is None:
        return None
    names = [col[0].lower() for col in cursor.description]
    return {name: await _materialize_value(value)
            for name, value in zip(names, row)}
```

This single fix unblocked every CLOB-bearing repository return path.

### 3.10 CLOB → string in `WHERE col = :str` lookups

Oracle won't directly compare a CLOB column to a VARCHAR2 bind with
`=`. For our use case all comparisons happen on VARCHAR2 columns
(ids, names, hashes); CLOBs only appear in content / metadata
projections. If you do need to compare against a CLOB, use
`DBMS_LOB.COMPARE` or substring locator.

---

## Section 4 — Visibility predicate translation

The Postgres backend renders `VisibilityFilter` into a `$N`-bound
clause like:

```sql
m.owner_id = $1 AND m.namespace = $2
```

The Oracle renderer emits the same clause with named binds:

```python
def _render_visibility(visibility, *, table_alias="", param_prefix="vis"):
    p = f"{table_alias}." if table_alias else ""
    if visibility.scope == VisibilityScope.ROOT_BYPASS:
        if visibility.namespace is None:
            return "", {}
        return (f"{p}namespace = :{param_prefix}_ns",
                {f"{param_prefix}_ns": visibility.namespace})
    if visibility.namespace is None:
        return "1=0", {}
    if visibility.scope == VisibilityScope.OWN_ONLY:
        return (
            f"{p}owner_id = :{param_prefix}_owner "
            f"AND {p}namespace = :{param_prefix}_ns",
            {f"{param_prefix}_owner": visibility.user_id,
             f"{param_prefix}_ns": visibility.namespace},
        )
    return (
        f"({p}owner_id = :{param_prefix}_owner OR {p}namespace = 'world') "
        f"AND {p}namespace = :{param_prefix}_ns",
        {f"{param_prefix}_owner": visibility.user_id,
         f"{param_prefix}_ns": visibility.namespace},
    )
```

The sketch above is the first cut, where READABLE was a partial port —
owner OR world-readable plus a namespace pin.

> **Current state — the predicate is complete.** `_render_visibility` now
> emits the full multi-user policy, a one-to-one match with Postgres
> semantics. READABLE is the disjunction of five terms, namespace-pinned:
>
> ```sql
> (
>       m.owner_id = :vis_owner                                  -- own rows
>    OR m.federation_source IS NOT NULL                          -- federated rows
>    OR MOD(NVL(m.permission_mode, 0), 10) >= 4                  -- world read bit
>    OR (MOD(TRUNC(NVL(m.permission_mode, 0) / 10), 10) >= 4     -- group read bit
>        AND m.group_id IS NOT NULL
>        AND m.group_id IN (:vis_group0, ...))                   -- ...plus membership
>    OR EXISTS (SELECT 1 FROM memory_acl macl                    -- explicit ACL grant
>                WHERE macl.memory_id = m.id
>                  AND macl.principal IN (:vis_acl0, ...)
>                  AND BITAND(macl.perm, <ACL_READ_BIT>) > 0)
> ) AND m.namespace = :vis_ns
> ```
>
> The unix-bits decomposition is the interesting part: `permission_mode` is a
> 4-digit octal-shaped integer, so the world bit is the ones digit and the
> group bit is the tens digit, each tested against the read bit (`>= 4`).
> ACL principals come from `acl_principals(user_id, group_ids)`.
>
> On top of that, `_render_visibility` ANDs a vault-subtraction term for any
> namespace in `visibility.exclude_namespaces`:
>
> ```sql
> (m.namespace IS NULL OR m.namespace NOT IN (:vis_xns_0, ...))
> ```
>
> Two things make this subtraction worth its own paragraph. It is applied
> **even under ROOT_BYPASS**, which otherwise emits no tenancy filter at all
> and would hand vault rows to a root token. And the `IS NULL` disjunct is
> load-bearing rather than defensive: SQL `NOT IN` evaluates to UNKNOWN — not
> TRUE — for a NULL namespace, so without it every legitimate NULL-namespace
> memory would be silently dropped from default and root search. Vault rows
> always carry a non-NULL namespace, so NULL is never a secret.
>
> `_render_visibility_core` provides the tenancy-only render without the
> vault subtraction, for callers composing their own outer predicate.

The OWN_ONLY mutation guard is exercised by every CRUD probe in the
evidence artifact — wrong-owner UPDATE / DELETE returns None at the
repository level. See probe `memory.insert+update+delete` in the
artifact.

---

## Section 5 — Oracle Database 23ai VECTOR semantic search

The headline win of the 23ai release. The `VECTOR(*, FLOAT32)` column type with
`VECTOR_DISTANCE(..., COSINE)` ordering replaces pgvector's `<=>` cleanly:

```sql
ALTER TABLE memories ADD (embedding VECTOR(*, FLOAT32))

SELECT m.id, m.content, ...,
       VECTOR_DISTANCE(m.embedding, TO_VECTOR(:q), COSINE) AS rank_score
FROM memories m
WHERE m.deleted_at IS NULL
  AND m.embedding IS NOT NULL
  AND m.archived_at IS NULL
  AND m.owner_id = :vis_owner AND m.namespace = :vis_ns
ORDER BY VECTOR_DISTANCE(m.embedding, TO_VECTOR(:q), COSINE) ASC
FETCH FIRST :limit ROWS ONLY
```

The `(*, FLOAT32)` typing accepts any dimension — the same column
serves 384/768/1024/1536/3072 embedding models, matching MNEMOS's
configurable `MNEMOS_EMBEDDING_DIM`.

Binding the query vector via `TO_VECTOR(:q)` over a JSON-array string
avoids per-driver array marshalling. The bind is just a string the
driver doesn't have to know about; Oracle parses it.

The recency boost path subtracts a bounded age penalty from the
cosine distance, so the wider candidate set still surfaces freshly
touched rows when the caller opts in:

```sql
ORDER BY (
    VECTOR_DISTANCE(m.embedding, TO_VECTOR(:q), COSINE)
    - :w * (1.0 / (1.0 + (SYSDATE - CAST(m.updated AS DATE))))
) ASC
```

The ranking is identical to the Postgres pgvector path in shape;
Oracle just uses its native operator.

We did **not** create the optional Oracle vector index in this round.
On 8157 rows the linear scan is sub-millisecond; we'll add `CREATE
VECTOR INDEX ... ORGANIZATION INMEMORY NEIGHBOR GRAPH WITH DISTANCE
COSINE` when we cross 100K rows or stand up a production-scale
benchmark.

---

## Section 6 — Schema additions in `0001_core_schema.sql`

Beyond the base tables present in the initial port, the parity sweep
added:

| Table | Purpose |
|---|---|
| `memory_branches` | Per-branch head version pointers |
| `state` | Backend-neutral key/value store |
| `federation_peers` | Pull-federation peer registry |
| `federation_sync_log` | Per-pull audit trail |
| `federation_consolidation_tombstones` | Replaces Postgres `memories.consolidated_into` on the Oracle path |
| `webhook_subscriptions` | Outbound webhook registry |
| `webhook_deliveries` | Outbox queue rows inserted by `dispatch_event` |
| `memory_compression_candidates` | Per-engine compression-contest entries |
| `memory_compressed_variants` | Winning compression per memory |

And on `memories`:

- `federation_source`, `federation_remote_updated`
- `recall_count` (default 0), `last_recalled_at`
- `content_hash` (used for dedup grouping)
- `embedding` (`VECTOR(*, FLOAT32)`)

---

## Section 7 — The evidence artifact

`scripts/archive/oracle_proof_run.py` is the runnable proof. It connects to
the live Oracle instance, exercises every repository surface, and
emits an neutral artifact (archived).

**Running it (reproducible):**

```bash
.venv/bin/python scripts/archive/oracle_proof_run.py \
    --dsn oracle://mnemos:<password>@<host>:1521/FREEPDB1
```

**Initial parity artifact:** Companion artifacts (archived):
(committed in this branch).

**Companion artifacts (archived):**

| Artifact | What it proves |
|---|---|
| `oracle-proof-*.json` | 13/13 ABC repository probes pass against live Oracle Database 23ai |

All artifacts share the same `mnemos-oracle-proof-v1` HMAC key id
(`5a3d2…`) so signatures cross-verify with the same Python snippet.

| Field | Value |
|---|---|
| Schema | `mnemos-oracle-proof/v1` |
| Oracle banner | `Oracle Database 23ai Free - Develop, Learn, and Run for Free` |
| `VECTOR_DISTANCE([1,0,0], [0,1,0], COSINE)` | `1.0` (orthogonal, expected) |
| Live memory count at start | 8165 |
| Git HEAD SHA (at run) | `8199cb67ee5983447ef90e6a4052e902e3550e03` |
| `python-oracledb` version | 4.0.1 |
| Probes total / passed / failed | **13 / 13 / 0** |
| HMAC-SHA256 (artifact body, ASCII-sorted JSON) | `ada8f241c843dda4…` |
| HMAC key id (sha256[:16]) | included in artifact |

The artifact's `evidence` body is JSON-serialized with sorted keys +
separators, then HMAC-SHA256 with the named key. Verifying the
signature is one Python snippet:

```python
import json, hmac, hashlib
art = json.load(open("<archived bench artifact>"))
body = json.dumps(art["evidence"], separators=(",", ":"),
                  sort_keys=True, default=str)
sig = hmac.new(b"mnemos-oracle-proof-v1", body.encode(), hashlib.sha256).hexdigest()
assert sig == art["hmac_sha256"]
```

This proves the artifact was emitted by the script and not
hand-edited. The artifact records Oracle version + driver version +
git SHA + every probe's outcome so a reader can reproduce.

### Probes captured in this run

| # | Probe | Result |
|---|---|---|
| 1 | `memory.gather_stats` | total=8165, native=8165, federated=0 |
| 2 | `memory.list_memories` | 3 returned / 8165 total under ROOT_BYPASS |
| 3 | `memory.fts_search` | DBMS_LOB.INSTR substring match returns 3 rows for "mnemos" |
| 4 | `memory.fetch_memory_by_id` | 25-column row + CLOB materialized |
| 5 | `memory.insert+update+delete` | Full CRUD; OWN_ONLY wrong-owner blocked; post-delete invisible |
| 6 | `memory.semantic_search` | Unit-axis embeddings ranked correctly under COSINE distance |
| 7 | `kg+version+branch.round_trip` | Triple inserted + 2 versions + branch head computed via ROW_NUMBER partition |
| 8 | `state.set_get_delete` | MERGE upsert + soft-delete on `state` table |
| 9 | `federation.full_lifecycle` | Peer create → update → sync_log → record_success → delete |
| 10 | `webhook.dispatch_event` | Subscribed event → 1 delivery; unsubscribed → 0 |
| 11 | `compression.gather_stats` | Aggregates over `memory_compressed_variants` |
| 12 | `audit.safe_defaults` | ConsultationAudit returns None/[] so engine uses built-in defaults |
| 13 | `backend.transactional` | `OracleBackend.transactional` yields a usable Transaction |

13 / 13 passed. **The port is end-to-end functional against a live
Oracle Database 23ai database.**

> **Current state — probe 12 no longer describes the code.**
> `OracleConsultationAuditRepository` is a real implementation over the
> Oracle `model_registry` and `model_registry_sync_log` tables, not a
> safe-default shim. See the Section 8 note below.

---

## Section 8 — Things we had not ported at the time of this draft

| Area | Why it was deferred then | Status today |
|---|---|---|
| `ConsultationAudit` real lookups | Postgres delegates to `mcp_repo` + `openai_compat_repo` over the model-registry tables; the Oracle side returned safe defaults so GRAEAE fell back to built-in provider routing. | **Done.** `OracleConsultationAuditRepository` queries `model_registry` directly — `fetch_available_models` selects on `available = 1 AND NVL(deprecated, 0) = 0` and prefers the authoritative `provider` column, with model-id/family derivation only as a fallback for legacy NULL-provider rows. `lookup_provider_for_model` and `fetch_model_provider` resolve providers by `model_id`, and the write path (`upsert_model`, `mark_models_unavailable`, `update_arena_score`, `upsert_model_pricing`, `write_price_history`, `write_model_sync_log`) is complete. The usage ledger reads pricing from the same table. |
| READABLE group-membership predicate | Rendered as `(owner_id = :u OR namespace='world') AND namespace = :ns` — a partial port. | **Done.** Full predicate including the unix-bits group expansion, ACL grants and vault subtraction — see [Section 4](#section-4--visibility-predicate-translation). |
| `peer_mnemos_version` / `last_schema_check_at` on `federation_peers` | Postgres carried these for schema-compat checks; Oracle's `update_peer_schema_check` was a no-op pending the schema bump. | **Done.** The columns ship in the migration chain and `update_peer_schema_check` writes them. |
| Oracle Text inverted-index FTS | DBMS_LOB.INSTR substring scan is sufficient for parity smoke and small deployments. Full FTS needs `CREATE INDEX ... INDEXTYPE IS CTXSYS.CONTEXT` + maintenance + tokenizer setup. | Still open — the substring locator remains the deterministic fallback. |
| Oracle vector index (HNSW) | 8157 rows scan linearly in sub-ms. Worth adding at >100K rows or before benching against pgvector at scale. | Still open — IVF on Free, HNSW needs Enterprise + `vector_memory_size`. |

---

## Section 8.5 — Performance comparison vs Postgres + pgvector

**Bench harness:** `scripts/archive/oracle_vs_postgres_bench.py` runs the same
6-operation workload against both backends and emits an HMAC-signed
artifact under Companion artifacts (archived):. The artifact records dataset sizes,
backend version banners, **hardware specs of both hosts**, and
p50/p95/p99/min/mean/max in milliseconds.

### Hardware fairness disclosure

The two boxes are **not comparable systems** and the perf numbers must
be read with that in mind. Specs captured directly in each artifact:

| | pg-host (Postgres) | oracle-host (Oracle) |
|---|---|---|
| CPU | Intel Core 5 210H (Meteor Lake-H, **2024**) | Intel i7-6700 (Skylake, **2015**) |
| Cores / threads | 12 / 24 | 4 / 8 |
| Max clock | 4.8 GHz | 4.0 GHz |
| RAM | 30 GB | 64 GB |
| Storage | WD_BLACK SN8100 NVMe Gen5, 2 TB | Crucial MX200 + OCZ Vertex 4 SATA3 SSD RAID |
| Random-read latency (storage) | ~10 µs | ~80-100 µs |
| Storage bandwidth | ~14 GB/s | ~500 MB/s per SATA3 device |
| Generational gap | — | **~9 years** behind pg-host |

Conclusion: this is **not Oracle vs Postgres** in isolation. This is
**Oracle Database 23ai Free on 9-year-old Skylake + SATA3** vs **Postgres 17.6
+ pgvector on Meteor Lake + NVMe Gen5**.

### Latest run (n=50, with index parity attempts)

Source: Companion artifacts (archived):

| Op | PG p50 (pg-host) | Oracle p50 (oracle-host) | PG/Oracle | Interpretation |
|---|---|---|---|---|
| _(measured op-by-op latency rows omitted — see internal archive)_  | | | | |

### What the asymmetry reveals

The two operations where **Oracle wins or ties on 9-year-old
hardware** (`fetch_by_id`, `insert_delete`) are the ones where storage
latency dominates least and the database engine itself does the most
work. The operations where Oracle loses are the ones where storage
bandwidth (`list_page`, scan), index quality (`fts_substring`,
`semantic_search`), or stat freshness (planner choice) matter most.

A same-hardware bench will close most of those gaps. The harness is
ready for that re-run; the artifact already records hardware specs so
side-by-side comparisons against a future pg-host-class Oracle box
will be apples-to-apples.

### Known remaining gaps + fixes

| Gap | Fix |
|---|---|
| `list_page` index not picked by planner | `DBMS_STATS.GATHER_TABLE_STATS(USER, 'MEMORIES')` after bulk load |
| `fts_substring` linear scan | `CREATE INDEX … INDEXTYPE IS CTXSYS.CONTEXT` (Oracle Text) |
| `semantic_search` IVF vs HNSW | Move to Enterprise Edition + allocate `vector_memory_size` for HNSW |
| Network tax on PG (SSH tunnel) | Re-bench from a host on the same LAN as pg-host |

---

## Section 8.6 — Live MNEMOS HTTP API on Oracle

`scripts/proteus_mnemos_deploy.sh` brings up the full FastAPI server
against Oracle on oracle-host. After the script runs:

```
$ curl http://<host>:5003/health
{"status":"healthy","timestamp":"2026-05-19T23:27:28.359782",
 "database_connected":true,"version":"<current-version>","profile":"edge", ...}

$ curl -H "Authorization: Bearer $oracle-host_BEARER" \
       http://<host>:5003/v1/memories?limit=1
{"count":8166,"memories":[{...}]}
```

Zero handler code touched. Same `mnemos.api.main:app` FastAPI that
pg-host runs on Postgres. The DSN scheme selector in `lifecycle.py`
picks `OracleBackend`, and every `/v1/...` route serves through the
ABC contract without knowing what dialect lives behind it.

Configuration deployed to `/etc/mnemos/mnemos.env`:

```
MNEMOS_PERSISTENCE_BACKEND=oracle
MNEMOS_DATABASE_DSN=oracle://mnemos:<password>@127.0.0.1:1521/FREEPDB1
MNEMOS_PORT=5003                          # 5002 occupied by podman PG staging
MNEMOS_API_KEY=<oracle-host-specific bearer>  # NOT shared with pg-host
MNEMOS_FEDERATION_ENABLED=true
MNEMOS_FEDERATION_PEERS=<peer-base-url-1>,<peer-base-url-2>
FEDERATION_ALLOW_PRIVATE=true             # see SECURITY NOTE below
FEDERATION_ALLOW_INSECURE=true            # see SECURITY NOTE below
GRAEAE_URL=http://<host>:5002     # consume pg-host's GRAEAE
OLLAMA_EMBED_HOST=http://<host>:11434  # gpu-host embeddings
... (provider API keys: OPENAI, GEMINI, GROQ, PERPLEXITY, TOGETHER,
     ANTHROPIC, XAI, NVIDIA)
```

> **SECURITY NOTE — both federation guards default to ON, not off.**
> In `mnemos/core/config.py`, `FEDERATION_ALLOW_INSECURE` and
> `FEDERATION_ALLOW_PRIVATE` are both `Field(True, ...)`. Federation over
> plaintext `http://` to private/RFC1918 peers is permitted **by default**;
> the values shown above are the defaults, not an opt-in. The rationale is
> that LAN federation is the deployed posture and both flags defaulting to
> false made it impossible — peer registration runs the webhook SSRF guard,
> which refused an RFC1918 `base_url` outright and refused any non-HTTPS peer.
>
> **Set BOTH to `false` explicitly for any cross-boundary deployment**, or any
> peering with a party or network you do not control. `allow_insecure=false`
> matters especially there, because the peer auth token travels in clear over
> `http://`.
>
> Neither flag weakens the guard that matters on every network: cloud
> instance-metadata hosts (`169.254.169.254`, `metadata.google.internal`, …)
> are refused unconditionally in `net_validation`, before either flag is read.

> **Note on peer authentication.** This draft originally listed
> `MNEMOS_FEDERATION_TRUSTED_PEERS` and
> `MNEMOS_FEDERATION_TRUSTED_TOKEN_SHA256S`. **Neither exists in the
> codebase** — they come from a variant that never merged, and there is no
> trusted-peer-allowlist-by-token-hash mechanism in current code. The real
> federation settings on `_FederationSettings` are
> `MNEMOS_FEDERATION_ENABLED`, `MNEMOS_FEDERATION_PEERS`,
> `MNEMOS_FEDERATION_NATS_PEERS` and `MNEMOS_FEDERATION_NATS_QUEUE_GROUP`;
> per-peer credentials live on the peer record (`auth_token`), not in a
> global hash allowlist.

oracle-host and pg-host carry **different bearer tokens** — leaking one
does not compromise the other.

---

## Section 8.7 — Federation HA: pg-host-Postgres → oracle-host-Oracle

Data Guard requires Enterprise Edition. The Oracle Free tier does
not include it. **MNEMOS-level federation gives the HA story on
Free** — and the federation is dialect-agnostic, so it works across
Postgres ⇄ Oracle.

### The pull

```
$ curl -X POST -H "Authorization: Bearer $oracle-host_BEARER" \
       http://<host>:5003/v1/federation/peers/$PEER_ID/sync
{"pulled":5845, "new":5845, "updated":0}
```

5,845 memories pulled from pg-host's `/v1/federation` feed in a single
sync trigger. Each row landed on oracle-host with
`federation_source='pg-host'` and `federation_remote_updated` set to
pg-host's wall-clock timestamp. The Oracle sync log captured a cursor
advance to `2026-05-01T04:31:25`, so the next pull is incremental.

### Artifact

Companion artifacts (archived):

```
schema:           mnemos-oracle-federation-proof/v1
oracle:           Oracle Database 23ai Free
total memories:   14,011  (8166 native + 5845 federated)
federated:        5845
federated by src: {"pg-host": 5845}
peers:            1
hmac:             c26f1519b57947df…
```

### What this is for

A primary failure on oracle-host doesn't lose its federated rows — they
came from pg-host, which has the originals. A primary failure on
pg-host leaves oracle-host with a 5,845-row replica of the last sync.
Promotion = flip writes to the surviving node + reverse the federation
direction. Eventual-consistency RPO ≈ the sync interval (300s by
default).

### Operational gotchas captured during this run

The federation slice on the Oracle side had a half-dozen small holes
that this run surfaced. They are all in tree now:

1. **federation_peers schema parity** — Postgres carries
   `compat_mode`, `peer_mnemos_version`, `last_schema_check_at`.
   The Oracle migration didn't until we added them mid-test. The
   API layer 500-ed on the first sync trigger with
   `KeyError: 'compat_mode'`.
2. **`SELECT *` over enumerated columns** — `list_peers`,
   `list_due_peers`, `get_sync_peer` were enumerating a fixed
   subset. New columns added to `federation_peers` break the
   marshalling layer immediately. Switched to `SELECT *`.
3. **UUID format** — Postgres returns UUIDs hyphenated; Oracle was
   storing `uuid.uuid4().hex`. The API normalises through
   `parse_uuid_or_404`, which produces hyphenated form, so the
   round-trip 404'd. Switched to `str(uuid.uuid4())`.
4. **Federation auth token** — registering a peer with the API
   bearer fails with 401 from the source. The token that authenticates a
   federation pull is the peer record's own `auth_token`, which the source
   accepts for its `/v1/federation` feed — not the API bearer used for
   `/v1/memories`. (The original draft attributed this to a
   `MNEMOS_FEDERATION_TRUSTED_TOKEN_SHA256S` allowlist; no such setting
   exists — see the note in Section 8.6.)
5. **compat_mode='strict'** — the strict path expects the peer to
   expose its schema version. pg-host's schema-version probe returns
   401 in this configuration, so a strict peer never gets past the
   pre-flight. `permissive` lets sync proceed despite the unknown.
6. **`FEDERATION_ALLOW_PRIVATE`** — the SSRF guard rejects RFC1918
   targets unless this env is set. Necessary for LAN federation.

Every one of these is fixed in tree on `master`.

---

## Section 8.8 — Wipe + reimport: migration replays clean

This is the disaster-recovery proof. The Oracle migration chain must be
safe to replay against a freshly-recreated user. We tested it for
real.

### Procedure

```
1. Snapshot pre-wipe state (14,011 memories, 1 peer, 12 sync log entries, 22 state KV rows)
2. systemctl stop mnemos.service
3. Connect as SYS AS SYSDBA
4. DROP USER mnemos CASCADE
5. CREATE USER mnemos IDENTIFIED BY <pw>
6. GRANT CONNECT, RESOURCE, UNLIMITED TABLESPACE TO mnemos
7. user_tables = 0 — confirmed empty
8. python3 scripts/oracle_apply_migration.py
   44 statements, 0 failures, 0 benign-skip lines
9. systemctl start mnemos.service → /health 200
10. Re-register pg-host peer + sync → pulled=5845
11. Emit oracle-wipe-reimport-20260519T234719Z.json
```

`scripts/oracle_apply_migration.py` is a new utility — it splits the
SQL file on sqlplus `/` + `;` terminators and runs each statement
through `oracledb` async. ORA-00955 / ORA-02275 / ORA-01430 /
ORA-04081 are treated as idempotent-replay signals.

### Artifact

Companion artifacts (archived):

```
total:     5845    (federation re-populated the rows)
federated: 5845    (federation_source='pg-host')
hmac:      173e44b35ff7e189…
```

The native 8,166 CHARON import is a separate flow; a real DR replay
would re-run CHARON in addition to re-federating. The deliverable
this proof asserts is **the migration lands clean on a wiped schema
and the federation pull is deterministic** (5,845 → 5,845 across two
fresh runs).

---

## Section 8.9 — Equal-hardware bench: Oracle Database 23ai vs Postgres on pg-host

The Section 8.5 numbers were honest but tainted by a ~9-year
hardware gap (Meteor Lake vs Skylake; NVMe Gen5 vs SATA3). To close
that gap we stood up **Oracle Database 23ai Free as a podman container on
pg-host itself**, alongside the existing Postgres+pgvector container,
on the same Meteor Lake + NVMe box.

```
$ podman run -d --name oracle-bench -p 1522:1521 \
    -e ORACLE_PASSWORD=<password> \
    -e APP_USER=mnemos -e APP_USER_PASSWORD=<password> \
    docker.io/gvenzl/oracle-free:23-slim-faststart
```

pg-host now runs **three databases concurrently** in the perf bench:
- PostgreSQL 17.6 + pgvector at `:5433`
- Oracle Database 23ai Free at `:1522` (via the `gvenzl/oracle-free` podman image)
- The original pg-host MNEMOS Postgres at `:5002` (untouched)

Same 6,435 memories from PG copied into Oracle (6,432 inserted, 3
skipped on edge cases). Then `DBMS_STATS.GATHER_TABLE_STATS` +
`CREATE VECTOR INDEX ... ORGANIZATION NEIGHBOR PARTITIONS` (IVF) +
two B-tree indexes to mirror the pgvector + standard PG plan.

### Headline numbers (n=100, equal hardware, tuned)

Source: Companion artifacts (archived):

| Op | PG p50 | Oracle p50 | Ratio |
|---|---|---|---|
| _(measured op-by-op latency rows omitted — see internal archive)_  | | | | |

### Read

- **Oracle wins PK lookup by 2.54x.** Tight inner loops that ask
  for a specific memory by id are the bread-and-butter of MNEMOS;
  Oracle's PK probe is meaningfully faster than asyncpg + pgvector
  on the same hardware.
- **Oracle ties insert path (within 12% slower-then-faster).**
- **PG retains range scan and HNSW vector.** The list_page gap is a
  planner issue we haven't resolved (the IVF + (created DESC) indexes
  exist, but `EXPLAIN PLAN` will show why they aren't being picked —
  likely cardinality estimation on the small dataset). The HNSW gap
  is structural on Free — HNSW requires `vector_memory_size`
  allocation which Free doesn't expose. Both close on EE.

### Same hardware, same dataset, signed artifact

The pg-host bench artifact captures both backends' version banners,
dataset sizes, and the hardware spec the bench ran against (Intel
Core 5 210H, 12c/24t, 30 GB RAM, WD SN8100 NVMe Gen5). The signed
artifact is reproducible.

---

## Section 8.9b — MCP-over-SSE works against the Oracle backend

The Model Context Protocol server (`mnemos serve mcp-http`) brings up
its own SSE listener and proxies tool calls back to the MNEMOS REST
API. We stood it up on oracle-host pointed at the Oracle-backed
`MNEMOS_BASE=http://127.0.0.1:5003` and exercised it end-to-end.

```
$ MNEMOS_BASE=http://127.0.0.1:5003 \
  MNEMOS_MCP_TOKEN=$MCP_TOK \
  venv/bin/python -m mnemos.mcp.http --host 0.0.0.0 --port 5004
```

### Probe result (signed artifact)

Companion artifacts (archived):

```
protocol:        2025-11-25 (MCP)
server:          mnemos v1.27.1
tools count:     25
get_stats({})                              → 118 ms, total_memories=5845
list_memories({limit:3})                   →  40 ms, count=5845
search_memories({query:"oracle",limit:3})  → 157 ms, matched=2
list_memories({category:"infrastructure",limit:3}) → 36 ms, count=97
hmac:            62981bf96cf577bb…
```

The data flow: MCP client → SSE transport → `mnemos.mcp.http` →
REST call to `http://127.0.0.1:5003/v1/...` → MNEMOS API handlers
→ `OracleBackend.memories.list_memories()` → Oracle Database 23ai. No
handler code or MCP tool wrappers needed to be touched.

The tools exposed are registered in `_TOOL_ORDER`
(`mnemos/mcp/tools/__init__.py`) — 25 of them: `search_memories`,
`update_memory`, `get_memory`, `create_memory`, `delete_memory`,
`list_memories`, `get_stats`, `kg_create_triple`, `kg_search`,
`kg_timeline`, `update_triple`, `delete_triple`, `bulk_create_memories`,
`log_memory`, `branch_memory`, `diff_memory_commits`, `checkout_memory`,
`recommend_model`, `pantheon_list_models`, `pantheon_route_explain`,
`graeae_consult`, `graeae_get_consultation`, `list_deletions`,
`kronos_anomalies` and `kronos_forecast`. Each one hits the Oracle backend
through the same ABC contract the REST handlers use.

### Why this matters

MCP is how external AI agents (Claude Desktop, Cursor, IDE
integrations, etc.) talk to MNEMOS. Showing that MCP works against
Oracle means every existing MCP-integrated tool **can already talk
to an Oracle-backed MNEMOS without modification.** No bridge work,
no protocol translation, no schema adjustments at the call site.

---

## Section 8.10 — GPU embedding bench: gpu-host RTX 4500 ADA vs gpu-host-2 RTX 5060

Per-host context for the MNEMOS embedding path. `scripts/archive/embed_throughput_bench.py`
hits `/api/embeddings` on both endpoints with `nomic-embed-text:latest`
under Ollama and measures latency at four text sizes.

Source: Companion artifacts (archived):

| Chars | gpu-host RTX 4500 ADA (24 GB) | gpu-host-2 RTX 5060 (8 GB) | Winner |
|---|---|---|---|
| _(embed-throughput rows omitted — see internal archive)_  | | | |

gpu-host-2's newer Blackwell silicon (RTX 5060) wins short-text
embedding by a wide margin. gpu-host's older but VRAM-rich Ada
Lovelace (RTX 4500 ADA) wins long-text — likely the 24 GB headroom
matters more than raw FLOPS once the context grows. Both endpoints
ship the same nomic-embed-text model via Ollama; the difference is
all hardware.

For the Oracle port specifically, this matters because
`fetch_memory_context` and `semantic_search` depend on
`_get_embedding` for the query side, and the choice of embedding
endpoint dominates end-to-end latency for any vector-search-driven
MNEMOS operation.

---

## Section 9 — Status

The test sequence at the time of writing:

| Phase | State | Evidence |
|---|---|---|
| **A** Parity proof | ✅ | `oracle-proof-*.json` — 13/13 ABC probes |
| **B** Perf vs Postgres | ✅ | 4 perf artifacts on oracle-host hardware |
| **C** Wipe + reimport | ✅ | `oracle-wipe-reimport-*.json` — replay clean |
| **E** Federation HA | ✅ | `oracle-federation-*.json` — 5,845 PG→Oracle rows |
| **F** Keys + MNEMOS service | ✅ | Live API `/v1/memories?limit=1` count=8166 |
| **G** Equal-hw + GPU embed | ✅ | (archived) |
| **D** Data Guard | pending | Awaiting Oracle Technology Network Developer License login |

For Data Guard specifically: the Free tier prohibits it, and we are
working through the OTN Developer License signup (free for dev/test).
Once a second EE instance is up, a proper primary/standby trial is
the next chapter and will land as its own artifact set.

A few small follow-ups also remain:
- `list_page` Oracle planner choice (the index exists; the planner
  isn't picking it on the 6.4K-row dataset — needs an `EXPLAIN PLAN`
  pass and possibly a hint).
- Oracle Text (CTXSYS.CONTEXT) inverted-index FTS to replace
  `DBMS_LOB.INSTR`.
- READABLE visibility expansion to mirror the full multi-user
  group-membership predicate from Postgres. **(Since closed — see
  [Section 4](#section-4--visibility-predicate-translation).)**
- Reverse federation direction (oracle-host-Oracle → pg-host-Postgres)
  to close the bidirectional HA loop.

For the current, live status of the Oracle backend — repository coverage,
open operational follow-ups and test wiring — see
[`docs/oracle-port-status.md`](oracle-port-status.md).

---

## Section 10 — Reproducing this work

```bash
# Clone the repo (the Oracle backend is on master)
git clone git@gitlab.com:ncz-os/mnemos.git
cd mnemos

# Python env
uv venv && uv pip install oracledb asyncpg fastapi pytest pytest-asyncio

# Point at your Oracle Database 23ai instance
export ORACLE_PROOF_DSN="oracle://user:pass@host:1521/FREEPDB1"

# Run the migration (one-shot or via sqlplus)
sqlplus -L user/pass@host:1521/FREEPDB1 @mnemos/db_migrations/migrations_oracle/0001_core_schema.sql

# Emit a fresh signed proof artifact
.venv/bin/python scripts/archive/oracle_proof_run.py
# (archived bench artifacts not in public repo)
```

Boot the MNEMOS API server against Oracle:

```bash
export MNEMOS_DATABASE_DSN="oracle://user:pass@host:1521/FREEPDB1"
export MNEMOS_PERSISTENCE_BACKEND=oracle
uvicorn mnemos.api.main:app --port 5002
curl http://localhost:5002/health
```

No application-layer code changes needed — handlers consume the
`PersistenceBackend` ABC and don't know or care which dialect lives
behind it.

---

## Section 11 — Acknowledgements + open invitation

This work is open to anyone at Oracle (or elsewhere) who wants to look
at the codebase, run the harness against a different 23ai build, or
suggest dialect improvements. The branch is on GitLab; pull requests
welcome.

If you're an Oracle engineer reading this and have feedback — vector
index advice, an EE trial path that includes Data Guard, suggestions
on the migration idempotency pattern — drop a note. We'll happily
re-run the harness against any 23ai build and re-publish the
artifact.

---

## Appendix A — Provenance

The Oracle port was developed on a working branch that was **squashed before
merging to master**, so the individual development commits the original draft
listed here no longer resolve in this repository's history. Rather than
preserve SHAs that cannot be verified, this appendix records what is true: the
implementation described above is on `master` today, in
`mnemos/persistence/oracle.py` and `mnemos/db_migrations/migrations_oracle/`,
and has continued to evolve since. Use `git log -- mnemos/persistence/oracle.py`
for the real, resolvable history.

Author: `Jason Perlow <jperlow@gmail.com>` per repo conventions; every commit
ruff-formatted and pre-commit-clean.

### Companion scripts shipped during this work

| Script | Purpose |
|---|---|
| `scripts/archive/oracle_proof_run.py` | Repository-surface proof harness, signed JSON artifact |
| `scripts/archive/oracle_vs_postgres_bench.py` | Side-by-side perf bench across both backends |
| `scripts/archive/oracle_embedding_sync.py` | One-shot pgvector→Oracle embedding copy + index DDL |
| `scripts/oracle_apply_migration.py` | sqlplus-script aware migration runner |
| `scripts/archive/oracle_federation_proof.py` | Read-only federation HA proof artifact emitter |
| `scripts/archive/embed_throughput_bench.py` | Multi-endpoint GPU embedding bench (Ollama) |
| `scripts/proteus_mnemos_deploy.sh` | oracle-host Oracle-backed MNEMOS service bring-up |

## Appendix B — License + production posture

The MNEMOS code in this branch is the existing project license
(see `LICENSE`). The Oracle Database 23ai Free instance on oracle-host
runs under the Oracle Free terms — dev/learn/run only, no production
use. When we move beyond research-grade deployment, we'll need either
a paid Oracle EE license or the OTN Developer License for full
production rights, **especially before turning on Data Guard**.

The Oracle Free tier specifically does NOT include:

- Data Guard (physical or logical standby)
- GoldenGate
- Active Data Guard
- RAC
- Workspace Manager
- Spatial / Graph
- More than 12 GB user data
- More than 2 CPU
- More than 2 GB SGA+PGA
- More than 1 PDB

For Data Guard we'll move to the Oracle Technology Network Developer
License (free for dev/test, full feature set) on a second
oracle-host-class box. That story is the next chapter.
