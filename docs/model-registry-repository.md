# `ModelRegistryRepository` — the backend-neutral model registry contract

Status: **phase 1.5** (provider/pricing DB consolidation).
ABC: [`mnemos/persistence/base.py`](../mnemos/persistence/base.py) →
`ModelRegistryRepository`.
Contract suite: [`tests/persistence/test_model_registry_contract.py`](../tests/persistence/test_model_registry_contract.py).

The model registry is the authoritative catalog of providers and models:
the `(provider, model_id)` rows, the price rows, per-field observations with
provenance, the operator-owned curated routing layer, the provider-sync audit
log, and the registry health counters.

Phase 1.5 makes that surface **backend-neutral**. Before this change the write
path was Oracle-only (`ROWNUM`, `:named` binds) and the Postgres path was a
separate price upsert; neither was expressible against a second backend, and
SQLite could not run the pipeline at all. The contract now lives in an ABC,
SQLite implements it fully, and every other backend either implements it or
declares its non-conformance by name.

## Conforming backends

| Backend | Status | Notes |
|---|---|---|
| **SQLite** | **Conforming** | Full implementation; the CI reference. Always runs in the contract suite. |
| **Postgres** | **Conforming** | Full implementation (phase 2 landed the missing tables and operations). Runs in the suite when `MNEMOS_TEST_POSTGRES_DSN` is set. |
| **Oracle** | **Conforming** | Full implementation (`oracle_model_registry`); stub suite in `tests/persistence/test_model_registry_oracle.py`. |
| **MySQL** | **Conforming** | Full implementation (`mysql_model_registry`); stub suite in `tests/persistence/test_model_registry_mysql.py`. |
| **MariaDB** | **Conforming** | Inherits the MySQL implementation; same stub suite. |
| **DB2** | **Conforming** | Full implementation (`db2_model_registry`); stub suite in `tests/persistence/test_model_registry_db2.py`. The contract suite's `db2` arm runs when `MNEMOS_TEST_DB2_DSN` is set. |

A backend that does not conform does **not** get a silent stub. Its
repository class inherits `UnsupportedModelRegistryRepository`, every operation
raises `ModelRegistryNotSupported("<backend>", "<operation>")`, and the
contract suite skips it with the reason string above. Nothing returns an empty
list or a zero counter that could be mistaken for a real answer. Every shipped
backend now conforms, so the named-skip path is exercised only by the base
placeholder class in tests.

### Postgres: what is implemented, and what is not

Postgres phase 1.5 adds **no DDL and no migration**. Operations are implemented
only where the columns already exist:

Implemented — `upsert_model`, `list_models`, `get_model`, `set_alias`,
`resolve_alias`, `record_field_obs`, `merge_fields`, `sync_log_append`,
`health_read`, `export_snapshot`, `snapshot_digest`.

Listed in `PostgresModelRegistryRepository.MISSING_OPERATIONS` (raises
`ModelRegistryNotSupported`) — `upsert_price`, `upsert_benchmark`,
`curated_routing_get`, `curated_routing_replace`, `health_write`.

`export_snapshot` / `snapshot_digest` are served from the columns Postgres
already has, so they need none of the missing tables: models come from
`model_registry` (alias rows excluded, sorted by `(provider, model_id)`),
prices from the row's `price_in` / `price_out` / `price_cached`, and
benchmarks from `arena_score`. Two consequences worth knowing:

* per-**band** price history is not in the Postgres export — that lives in
  `model_prices`, which phase 2 adds; the row's current price is exported;
* `pricing_model` / `band` are reported as `"unknown"` / `"standard"` and
  `curated_version` as `0`, because those columns and the `curated_routing`
  table do not exist in the Postgres schema yet. The digest is therefore
  stable for a given Postgres registry, but it is **not** equal to the SQLite
  digest for nominally similar content until phase 2 gives Postgres those
  tables.

`snapshot_digest` is `model_registry_snapshot_digest(export_snapshot(tx))` —
the shared helper in `mnemos/persistence/base.py` — so the two can never
disagree. Both operations are covered by DSN-free tests, so the implementation
is exercised in CI even when the live Postgres arm is skipped.

The band-aware pricing upsert that predates the ABC (`upsert_model_pricing`,
`write_price_history`) is unchanged and keeps working; it is not the ABC's
`upsert_price`.

## Operations

Every operation takes the caller's `Transaction` (`tx`) so a registry write
commits or rolls back with the operation that triggered it.

| Operation | Purpose |
|---|---|
| `upsert_model(tx, model) -> bool` | Insert or update a model row. `True` when inserted. |
| `list_models(tx, filters) -> list[ModelRecord]` | Models matching `ModelFilter`, ordered by `(provider, model_id)`. Alias rows never surface. |
| `get_model(tx, provider, model_id) -> ModelRecord \| None` | One model row; `None` when absent. Never fabricates a row. |
| `set_alias(tx, provider, alias, target_model_id)` | Register an alias. Raises `ValueError` on self-pointer, alias-to-alias, or lookalike collision. |
| `resolve_alias(tx, provider, alias) -> ModelRecord \| None` | Resolve exactly one hop. A non-alias id resolves to itself. |
| `upsert_price(tx, band)` | Insert or replace one `(model, pricing_model, band)` price row. |
| `record_field_obs(tx, obs)` | Upsert one per-field value with its `source` and `fetched_at`. |
| `merge_fields(tx, provider, model_id, *, authoritative_source=None)` | Project observations onto the model row. Never creates a model. |
| `upsert_benchmark(tx, ...)` | Upsert one `(model, benchmark)` score with provenance. |
| `curated_routing_get(tx) -> CuratedRouting \| None` | Newest curated snapshot (read-only). |
| `curated_routing_replace(tx, *, rules, note=None) -> CuratedRouting` | Append a new version. The only write path to the curated layer. |
| `sync_log_append(tx, entry)` | Append one provider-sync audit row. |
| `export_snapshot(tx) -> dict` | Canonical export document: sorted models / prices / benchmarks plus the curated version. |
| `snapshot_digest(tx) -> str` | SHA-256 of `export_snapshot`'s canonical encoding. |
| `health_read(tx) -> ModelRegistryHealth` | Registry counters. |
| `health_write(tx, health)` | Record a health snapshot. |

## The NULL rule — unpriced is not zero

**A price that is unknown is `NULL`. A price of `0.0` means "demonstrably
free".** These are different facts and the contract never conflates them.

* `upsert_model` does **not** write price columns at all. Prices belong to
  `upsert_price`, which stores `None` as SQL `NULL`.
* `upsert_price` mirrors a `band == 'standard'` row onto the model row so the
  existing `GET /v1/models` and recommendation paths keep working. The guard is
  exactly `incoming is payg OR (all three mirrored prices are currently NULL)`:
  * a `payg` row always applies and is authoritative — it overwrites whatever
    was mirrored before, including an earlier non-`payg` price;
  * any other pricing model fills in **only** while the row carries no price
    yet. It never displaces a price already mirrored, so a later
    `subscription` row cannot clobber a `free_tier` / `local` `0.0`;
  * a row with no prices at all (`pricing_model='unknown'`) mirrors nothing —
    an unpriced model stays `NULL` rather than looking free.

  The "already priced" test reads the row **before** the update, so the three
  `IS NULL` checks must be `AND`ed together and `AND`ed with the non-`payg`
  branch. `OR`ing in `pricing_model <> 'payg'` would let every non-`payg` row
  through and is the defect this rule exists to prevent;
  `tests/persistence/test_model_registry_contract.py::test_non_payg_price_never_displaces_another_pricing_models_price`
  is the regression guard.
* `ModelFilter(priced=True)` selects rows where **any** price column is
  `NOT NULL` — `price_in`, `price_out` **or** `price_cached`; `priced=False` is
  the exact complement. A cache-only row (only `price_cached` known) is
  **priced**: it carries a real, observed number, and reading it as unpriced
  was a defect on both SQLite and Postgres. `health_read` uses the same
  three-column predicate, so the counters and the filter always agree.
* `health_read` reports `priced_count` and `unpriced_count` with
  `priced + unpriced == model_count`, and counts a `0.0` model as **priced**.
* **Alias rows are never counted as models.** An alias (`alias_of IS NOT NULL`)
  is a pointer to a model, so `model_count`, `priced_count`,
  `unpriced_count`, `list_models` and `snapshot_digest` all exclude it. Adding
  an alias must not change the export hash — otherwise a pure rename would
  look like a data change to every downstream consumer.
* `export_snapshot` and `snapshot_digest` distinguish `NULL` from `0.0`, so a
  price change from unknown to free (or back) changes the export and the digest.

Legacy note: the pre-existing SQLite columns `input_cost_per_mtok` /
`output_cost_per_mtok` are `NOT NULL DEFAULT 0` and are **not** part of the
contract. The repository omits them from its `INSERT` so the table default
applies, and never reads them for ABC results. The authoritative columns are
`price_in` / `price_out` / `price_cached`, which are nullable on purpose.

## Price bands and pricing models

Price rows are keyed by `(provider, model_id, pricing_model, band)`.

* `pricing_model` ∈ `payg` | `subscription` | `free_tier` | `local` | `unknown`
* `band` ∈ `standard` | `peak` | `off_peak`

Both round-trip verbatim and are validated on write (`ValueError` on an
unknown value). A row lives only on its own key: `peak` never overwrites
`standard`, and `subscription` never overwrites `payg`.

## Provenance

`source` and `fetched_at` belong to the **field**, not to the row. Refreshing
`context_window` from one upstream never stamps a sibling price observation as
fresh. `merge_fields` applies only observations whose `source` matches
`authoritative_source` (or all of them when it is `None`); fields with no
observation are left untouched.

## Aliases

`set_alias` is the only write path. It refuses:

* an alias pointing at itself;
* an alias whose target is itself an alias (one hop only);
* a lookalike — an id that differs from an existing model id or alias only in
  case or separators (`gpt-4o` vs `GPT_4O`).

An alias is unique per provider. `list_models` never returns alias rows.

## Curated routing

The curated layer is operator-owned and versioned. `curated_routing_replace`
appends at `version = previous + 1` and never rewrites a prior snapshot. The
catalog refresh path has **read-only** access: it calls `curated_routing_get`
and has no path to `curated_routing_replace`. The contract suite asserts that
running a price refresh leaves the curated version and rules untouched.

## Deterministic export

`export_snapshot` returns the registry's logical contents as one backend-neutral
document:

```python
{
    "models": [...],           # sorted by (provider, model_id)
    "prices": [...],           # sorted by (provider, model_id, pricing_model, band)
    "benchmarks": [...],       # sorted by (provider, model_id, benchmark)
    "curated_version": 0,
}
```

`sorted()` of the row keys is part of the contract, not an accident of the
query: the same logical registry yields the same document on every backend, in
any insertion order, so an export can be compared across backends and across
runs. Prices and scores are rendered in canonical numeric string form
(`0.0` → `"0"`, `1.5` → `"1.5"`); `None` stays `None`, so unpriced (`null`)
and free (`"0"`) never converge. Alias rows are excluded — registering an
alias never changes an export.

`snapshot_digest` is **defined as** the SHA-256 of that document's canonical
encoding (`json.dumps(snapshot, sort_keys=True, separators=(",", ":"))`), via
the shared `model_registry_snapshot_digest` helper in `persistence/base.py`.
Implementations derive the digest from `export_snapshot` rather than building
a second payload, so an export and its digest cannot disagree, and the
contract suite asserts the relationship (`test_export_snapshot_is_the_digest_input`).

The operation set is checked, not assumed: `MODEL_REGISTRY_OPERATIONS` must
equal `ModelRegistryRepository.__abstractmethods__`, and every backend class
must expose each name (`test_operation_set_matches_the_abc`). The constant once
advertised a `snapshot_digest`-only surface while the export operation the map
requires (`export_snapshot`) did not exist; the parity test is what keeps the
constant and the ABC from drifting apart again.

## Running the contract suite

The suite needs `pytest-asyncio` — `tests/conftest.py` imports `pytest_asyncio`
at module scope, so without it collection aborts with
`ModuleNotFoundError: No module named 'pytest_asyncio'`. It is declared in the
`dev` extra and in `requirements.txt`; install a dev environment, not a bare
runtime one:

```bash
pip install -e '.[dev]'        # brings pytest + pytest-asyncio
```

`asyncio_mode = "strict"` is set in `pyproject.toml`: async tests carry an
explicit `@pytest.mark.asyncio`, so a test that forgets one fails instead of
silently not awaiting.

```bash
python3 -m pytest -q tests/persistence/test_model_registry_contract.py

# with a live Postgres
MNEMOS_TEST_POSTGRES_DSN='postgres://user:pass@host:5432/db' \
  python3 -m pytest -q tests/persistence/test_model_registry_contract.py
```

SQLite always runs. Postgres runs when the DSN variable is set and otherwise
skips with a reason naming it. The unsupported backends skip with
`unsupported backend: <name> — phase 2`; a case that asserts the exact reason
string fails if those backends ever start silently passing.

## What remains for phase 2

Nothing. Phase 2 is complete on every shipped backend:

1. **Oracle** — landed: `model_prices`, `model_registry_field_obs`,
   `model_benchmarks` and versioned `curated_routing` DDL, and the Oracle
   `ROWNUM`/`:named` write path translated onto the ABC.
2. **Postgres** — landed: the four missing tables and the five operations
   listed in `MISSING_OPERATIONS`.
3. **MySQL / MariaDB / DB2** — landed: MySQL and MariaDB share one
   implementation; DB2 has its own native-SQL implementation
   (`db2_model_registry`) against the `migrations_db2/0073` + `0074` shape.
4. The `*ModelRegistryRepository` classes in
   `mnemos/persistence/model_registry_unsupported.py` are gone; the module
   keeps only the base placeholder class the contract suite documents the
   named-skip path with.

Non-goals for phase 1.5, by design: no Oracle DDL, no Oracle behaviour change,
no live migrations, no live database connections in CI.
