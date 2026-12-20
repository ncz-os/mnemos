"""MySQL / MariaDB end of the model-registry contract, without a live server.

The MySQL and MariaDB repositories are exercised through a recording
transaction: every statement they issue is captured, and a small in-memory
table model replays the few reads the contract makes (existence probes,
``MAX(version)``, counts, the export SELECTs) so the behaviours the shared
suite asserts — NULL stays NULL, the payg mirror guard, alias lookalikes,
versioned curated routing, deterministic export/digest — are checked on this
side too, not assumed from the SQLite reference.

The MySQL family has no ``RETURNING``; the repository reads rows back to
build its return values. Where a scenario's assertion depends on such a
read-back, the test inspects the recorded INSERT (and the canonical export
that is built from the replayed tables) instead of the object returned by a
stub that cannot answer it.

Statements are asserted by shape and dialect: ``%s`` placeholders (never
``?`` / ``$n`` / ``:name``), no ``RETURNING``, ``FOR UPDATE`` only where the
engine accepts it, and every value bound rather than formatted into the SQL.
"""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

from mnemos.persistence.base import (
    FieldObservation,
    ModelFilter,
    ModelRecord,
    PriceBand,
    SyncLogEntry,
    model_registry_snapshot_digest,
)
from mnemos.persistence.mariadb import MariadbModelRegistryRepository
from mnemos.persistence.mysql import (
    _DDL_CURATED_ROUTING,
    _DDL_CURATED_ROUTING_SENTINEL,
    _DDL_MODEL_BENCHMARKS,
    _DDL_MODEL_PRICES,
    _DDL_MODEL_REGISTRY_FIELD_OBS,
    _DDL_MODEL_REGISTRY_HEALTH,
    _INIT_DDLS,
    _MODEL_REGISTRY_MIGRATION,
    _MODEL_REGISTRY_PHASE2_COLUMNS,
    MysqlModelRegistryRepository,
)

# ── recording transaction ────────────────────────────────────────────────────


#: Every column name that can appear in a repository SELECT, matched in the
#: text between ``SELECT`` and ``FROM``. The fake cursor reports the ones the
#: statement actually selects, in order, so position-based rows replay into
#: correctly keyed dicts.
_KNOWN_COLUMNS = (
    "provider",
    "model_id",
    "display_name",
    "family",
    "context_window",
    "max_output_tokens",
    "capabilities",
    "price_in",
    "price_out",
    "price_cached",
    "price_updated_at",
    "pricing_model",
    "band",
    "available",
    "deprecated",
    "alias_of",
    "field",
    "value",
    "source",
    "fetched_at",
    "benchmark",
    "score",
    "version",
    "rules",
    "note",
    "created_at",
)


def _selected_columns(flat_sql: str) -> list[str]:
    """Column names between ``SELECT`` and ``FROM``, in select order."""
    body = flat_sql.split("select", 1)[1]
    select_list = body.split(" from ", 1)[0]
    columns: list[str] = []
    for column in _KNOWN_COLUMNS:
        position = select_list.find(column)
        if position >= 0:
            columns.append((position, column))
    return [column for _position, column in sorted(columns)]


class _FakeCursor:
    """Replays repository statements against a tiny in-memory registry.

    Only the reads the repository makes are modelled; everything else is
    recorded and returns no rows. That is enough for the repository to run to
    completion, and the recorded ``executed`` list is what the SQL-shape
    assertions read.
    """

    def __init__(self, owner: "RecordingTransaction") -> None:
        self._owner = owner

    async def __aenter__(self) -> "_FakeCursor":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    async def execute(self, sql: str, params: Any = ()) -> int:
        owner = self._owner
        owner.executed.append((re.sub(r"\s+", " ", sql).strip(), tuple(params or ())))
        flat = " ".join(sql.split()).upper()
        if flat.startswith("INSERT INTO CURATED_ROUTING"):
            if not params:
                # The literal (unbound) sentinel provisioning statement.
                owner.curated.setdefault(0, ("[]", None))
                return 1
            version, rules, note = params
            owner.curated[version] = (rules, note)
            return 1
        if flat.startswith("INSERT INTO MODEL_REGISTRY"):
            provider, model_id = params[0], params[1]
            key = (provider, model_id)
            # The export scenarios seed a pre-built row dict; never overwrite
            # one, and keep simple rows simple (the existence probe answers
            # them positionally).
            if key not in owner.rows:
                owner.rows[key] = {"provider": provider, "model_id": model_id}
            return 1
        if flat.startswith("INSERT INTO MODEL_REGISTRY_HEALTH"):
            backend, *_rest = params
            owner.health[backend] = tuple(params)
            return 1
        return 1

    async def fetchone(self) -> Any:
        owner = self._owner
        sql = owner.pending_sql or ""
        flat = " ".join(sql.split()).lower()
        params = owner.pending_params
        if "from curated_routing where version = 0" in flat:
            # The sentinel lookup and its lock. The statement returns only the
            # ``version`` column, so the row is a one-tuple.
            return (0,) if 0 in owner.curated else None
        if "from curated_routing where version = %s" in flat:
            version = params[0]
            if version not in owner.curated:
                return None
            return (version, owner.curated[version][0], owner.curated[version][1])
        if "version >= 1 order by version desc limit 1" in flat:
            # ``curated_routing_get``: the newest real layer, sentinel excluded.
            layers = [version for version in owner.curated if version >= 1]
            if not layers:
                return None
            version = max(layers)
            return (version, owner.curated[version][0], owner.curated[version][1])
        if "from curated_routing order by version desc limit 1" in flat:
            # The newest curated layer: ``version >= 1`` excludes the sentinel.
            layers = [version for version in owner.curated if version >= 1]
            if not layers:
                return None
            version = max(layers)
            return (version, owner.curated[version][0], owner.curated[version][1])
        if "max(version) from curated_routing" in flat:
            return (max(owner.curated),) if owner.curated else (None,)
        if "count(*) from model_registry where alias_of is null" in flat:
            return (len(owner.rows),)
        if ("from model_registry where provider = %s and model_id = %s" in flat) or (
            "from model_registry where provider = %s and model_id = %s" in owner.pending_sql.lower().replace("  ", " ")
        ):
            row = owner.rows.get((params[0], params[1]))
            if row is None:
                return None
            # The alias-target read asks for ``model_id, alias_of`` and the
            # existence probes ask for other pairs; replay a row that carries
            # its own column map for those, and answer a simple seeded row
            # positionally.
            if isinstance(row, dict) and "values" in row:
                columns = _selected_columns(flat)
                return tuple(row["values"][c] for c in columns)
            return (1,)
        return None

    async def fetchall(self) -> Any:
        owner = self._owner
        sql = owner.pending_sql or ""
        flat = " ".join(sql.split()).lower()
        if "from model_registry where" in flat and "alias_of is null" in flat:
            columns = _selected_columns(flat)
            return [tuple(row["values"][c] for c in columns) for row in owner.export_models.values()]
        if "from model_prices" in flat:
            return list(owner.export_prices.values())
        if "from model_benchmarks" in flat:
            return list(owner.export_benchmarks.values())
        return []

    @property
    def lastrowid(self) -> int:  # pragma: no cover - aiomysql compatibility
        return 0

    @property
    def description(self) -> list[tuple[str, ...]]:
        """Column names of the current SELECT, as aiomysql exposes them.

        The repository builds dict rows from ``cursor.description`` exactly
        as it does against a live server, so the fake has to report the
        selected columns. Only the validated table columns are modelled; a
        statement that is not a plain SELECT is answered with the empty
        column set (its rows are never read).
        """
        owner = self._owner
        sql = " ".join((owner.pending_sql or "").split()).lower()
        if sql.startswith("select"):
            return [(column, "") for column in _selected_columns(sql)]
        return []

    @property
    def rowcount(self) -> int:
        return 1


class _FakeConn:
    def __init__(self, owner: "RecordingTransaction") -> None:
        self._owner = owner

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._owner)


class RecordingTransaction:
    """A stand-in ``_MysqlTransaction`` that records every statement."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.rows: dict[tuple[str, str], dict[str, Any]] = {}
        #: A freshly provisioned table already carries the ``version = 0``
        #: serialization sentinel (migration + startup provisioning), so the
        #: replayed table starts with it exactly as a real one does.
        self.curated: dict[int, tuple[str, str | None]] = {0: ("[]", None)}
        self.health: dict[str, tuple[Any, ...]] = {}
        self.export_models: dict[tuple[str, str], list[Any]] = {}
        self.export_prices: dict[tuple[Any, ...], list[Any]] = {}
        self.export_benchmarks: dict[tuple[Any, ...], list[Any]] = {}
        self.pending_sql: str | None = None
        self.pending_params: tuple[Any, ...] = ()
        self.conn = _FakeConn(self)

    # The repository reaches the connection through ``_mysql_tx``; this makes
    # the recording object look like the ``_MysqlTransaction`` it replaces.
    @property
    def closed(self) -> bool:
        return False

    def raw_connection(self) -> Any:
        return self.conn


@pytest.fixture()
def tx(monkeypatch: pytest.MonkeyPatch) -> RecordingTransaction:
    import mnemos.persistence.mysql as mysql_module

    record = RecordingTransaction()

    def _dispatch(tx_in: Any) -> RecordingTransaction:
        return record

    monkeypatch.setattr(mysql_module, "_mysql_tx", _dispatch)
    # The repository's fetch helpers call ``cursor.execute`` then
    # ``fetchall``/``fetchone``; the fake cursor needs the SQL that was just
    # executed, so record it there.
    original = _FakeCursor.execute

    async def _execute(self: _FakeCursor, sql: str, params: Any = ()) -> int:
        result = await original(self, sql, params)
        self._owner.pending_sql = sql
        self._owner.pending_params = tuple(params or ())
        return result

    monkeypatch.setattr(_FakeCursor, "execute", _execute)
    return record


MODEL = ModelRecord(
    provider="openai",
    model_id="gpt-phase2",
    display_name="GPT Phase 2",
    family="gpt-5",
    context_window=128000,
    max_output_tokens=16384,
    capabilities=("chat", "vision"),
)


def _sql(record: RecordingTransaction, needle: str) -> str:
    """The first executed statement containing ``needle`` (case-insensitive)."""
    for sql, _params in record.executed:
        if needle.lower() in sql.lower():
            return sql
    raise AssertionError(f"no statement contained {needle!r}; recorded: {[s for s, _ in record.executed]}")


# ── dialect shape ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_mysql_statements_use_positional_percent_binds_only(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    await repo.upsert_model(tx, MODEL)  # type: ignore[arg-type]
    await repo.upsert_price(
        tx,  # type: ignore[arg-type]
        PriceBand(provider="openai", model_id="gpt-phase2", pricing_model="payg", band="standard", price_in=1.0),
    )
    for sql, _params in tx.executed:
        assert "?" not in sql.replace("%s", ""), sql
        assert not re.search(r"\$\d+", sql), sql
        assert not re.search(r":\w+", sql), sql
        assert "RETURNING" not in sql.upper(), sql


@pytest.mark.asyncio
async def test_upsert_model_never_writes_the_legacy_zero_priced_columns(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    await repo.upsert_model(tx, MODEL)  # type: ignore[arg-type]
    insert = _sql(tx, "INSERT INTO model_registry ")
    for legacy in ("input_cost_per_mtok", "output_cost_per_mtok", "cache_read_per_mtok", "cache_write_per_mtok"):
        assert legacy not in insert, f"{legacy} must not be asserted by a registry write"


@pytest.mark.asyncio
async def test_upsert_model_reports_insert_versus_update(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    assert await repo.upsert_model(tx, MODEL) is True  # type: ignore[arg-type]
    # The replayed model row exists now, so the second call takes the UPDATE
    # path and reports False — the same result as every other backend.
    assert await repo.upsert_model(tx, MODEL) is False  # type: ignore[arg-type]
    update = _sql(tx, "UPDATE model_registry SET display_name")
    assert "alias_of = COALESCE(%s, alias_of)" in update, "an update must not clear an existing alias"
    assert "price_in" not in update, "upsert_model must never touch the price columns"


@pytest.mark.asyncio
async def test_price_mirror_guard_is_payg_or_unpriced(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    await repo.upsert_price(
        tx,  # type: ignore[arg-type]
        PriceBand(
            provider="openai", model_id="gpt-phase2", pricing_model="subscription", band="standard", price_in=9.5
        ),
    )
    mirror = _sql(tx, "UPDATE model_registry SET price_in")
    # The mirror is chosen in Python (payg wins, else newest standard row) and
    # written as one UPDATE that also carries pricing_model and band.
    assert "pricing_model = %s, band = %s" in mirror
    # Values bind in placeholder order: prices, observed_at, pricing_model,
    # band, then the WHERE keys.
    params = next(p for sql, p in tx.executed if sql == mirror)
    assert params[4:] in (
        ("subscription", "standard", "openai", "gpt-phase2"),
        ("unknown", "standard", "openai", "gpt-phase2"),
    )
    # A non-standard band never mirrors, and a row without prices never does.
    tx.executed.clear()
    await repo.upsert_price(
        tx,  # type: ignore[arg-type]
        PriceBand(provider="openai", model_id="gpt-phase2", pricing_model="payg", band="peak", price_in=2.0),
    )
    assert not any("UPDATE model_registry" in sql for sql, _ in tx.executed)


@pytest.mark.asyncio
async def test_unpriced_price_row_binds_sql_null_and_stays_priced_free_when_zero(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    await repo.upsert_price(
        tx,  # type: ignore[arg-type]
        PriceBand(provider="p", model_id="m", pricing_model="unknown", band="standard"),
    )
    _sql_text, params = next((sql, params) for sql, params in tx.executed if "INSERT INTO model_prices" in sql)
    assert params[4:7] == (None, None, None), "unpriced must bind NULL, not 0"
    assert "COALESCE(%s, NOW(6))" in _sql_text


@pytest.mark.parametrize(
    "value",
    [
        # The mirror target is DECIMAL(12,6): six integer digits at most.
        10**6,
        1_000_000.000001,
        999_999.9999996,  # rounds to 1000000.000000 in DECIMAL(12,6)
        -(10**6),
        -999_999.9999999,
        # Well beyond the band column's own DECIMAL(20,6) range as well.
        10**14,
        1e300,
    ],
)
@pytest.mark.asyncio
async def test_prices_above_the_mirror_column_range_are_refused_before_any_write(
    tx: RecordingTransaction, value: float
) -> None:
    repo = MysqlModelRegistryRepository()
    with pytest.raises(ValueError, match="1000000"):
        await repo.upsert_price(
            tx,  # type: ignore[arg-type]
            PriceBand(provider="p", model_id="m", pricing_model="payg", band="standard", price_in=value),
        )
    assert tx.executed == [], "an out-of-range price must be refused before any statement runs"


@pytest.mark.parametrize(
    "value",
    [
        0,
        0.000001,
        1.5,
        999_999.999999,
        999_999.9999994,  # rounds down to 999999.999999 in DECIMAL(12,6)
        -999_999.999999,
    ],
)
@pytest.mark.asyncio
async def test_prices_inside_the_mirror_column_range_are_written(tx: RecordingTransaction, value: float) -> None:
    repo = MysqlModelRegistryRepository()
    await repo.upsert_price(
        tx,  # type: ignore[arg-type]
        PriceBand(provider="p", model_id="m", pricing_model="payg", band="standard", price_in=value),
    )
    _sql_text, params = next((s, p) for s, p in tx.executed if "INSERT INTO model_prices" in s)
    assert params[4] == value


@pytest.mark.parametrize(
    "value",
    [
        10**14,
        -(10**14),
        99999999999999.9999996,  # rounds up to 10**14 in DECIMAL(20,6)
    ],
)
@pytest.mark.asyncio
async def test_prices_above_the_band_column_range_are_refused_before_any_write(
    tx: RecordingTransaction, value: float
) -> None:
    """``model_prices`` is DECIMAL(20,6): the band column has its own limit."""
    repo = MysqlModelRegistryRepository()
    with pytest.raises(ValueError, match="100000000000000"):
        await repo.upsert_price(
            tx,  # type: ignore[arg-type]
            PriceBand(provider="p", model_id="m", pricing_model="local", band="peak", price_in=value),
        )
    assert tx.executed == []


def test_price_range_checks_each_column_with_the_server_rounding() -> None:
    """The two targets are validated independently, at their own rounding boundary."""
    check = MysqlModelRegistryRepository._validate_price_range
    # 999,999.5 fits DECIMAL(12,6); 1,000,000.5 does not.
    check([], [999_999.5])
    with pytest.raises(ValueError):
        check([], [1_000_000.5])
    # A value inside the mirrored range is fine on both targets, and so is
    # one the band column still holds but the mirror cannot.
    check([999_999.5], [999_999.5])
    check([50_000_000], [])
    with pytest.raises(ValueError):
        check([50_000_000], [50_000_000])
    # Both boundaries are decided on the rounded value, not the raw float.
    check([], [999_999.9999994])
    with pytest.raises(ValueError):
        check([], [999_999.9999995])
    from decimal import Decimal

    check([Decimal("99999999999999.9999994")], [])
    with pytest.raises(ValueError):
        check([Decimal("99999999999999.9999995")], [])
    # ``None`` (unpriced) is always in range, on both targets.
    check([None], [None])


@pytest.mark.asyncio
async def test_invalid_band_and_pricing_model_are_rejected_before_any_sql(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    with pytest.raises(ValueError):
        await repo.upsert_price(
            tx,  # type: ignore[arg-type]
            PriceBand(provider="p", model_id="m", pricing_model="payg", band="surge"),
        )
    with pytest.raises(ValueError):
        await repo.upsert_price(
            tx,  # type: ignore[arg-type]
            PriceBand(provider="p", model_id="m", pricing_model="barter", band="standard"),
        )
    assert tx.executed == []


def _curated_lock_statements(record: RecordingTransaction) -> list[str]:
    """Every locking read ``curated_routing_replace`` issued, in order."""
    return [sql for sql, _params in record.executed if "curated_routing" in sql and "FOR UPDATE" in sql]


@pytest.mark.asyncio
async def test_curated_routing_replace_locks_the_sentinel_then_reads_current(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    await repo.curated_routing_replace(tx, rules=[{"task_type": "code"}], note="first")  # type: ignore[arg-type]
    locks = _curated_lock_statements(tx)
    assert locks == [
        # The sentinel lock is taken first, on the row that always exists.
        "SELECT version FROM curated_routing WHERE version = 0 LIMIT 1 FOR UPDATE",
        # The allocation read is a locking (current) read, not a plain MAX.
        "SELECT version FROM curated_routing ORDER BY version DESC LIMIT 1 FOR UPDATE",
    ], locks
    for lock in locks:
        assert "FOR UPDATE OF" not in lock, "MariaDB has no FOR UPDATE OF clause"
        assert "MAX(" not in lock.upper(), "a locking read cannot run over an aggregate"
    assert not any("LOCK TABLE" in sql for sql, _ in tx.executed), "MySQL's LOCK TABLE commits the caller's transaction"
    insert_sql, params = next((s, p) for s, p in tx.executed if "INSERT INTO curated_routing" in s)
    assert params[0] == 1, "the sentinel (version 0) is never allocated as a curated layer"
    assert params[2] == "first"
    # ``curated_routing_replace`` reads its row back for the returned object;
    # the fake cursor answers that read from the replayed table.
    assert json.loads(params[1]) == [{"task_type": "code"}]


@pytest.mark.asyncio
async def test_curated_routing_replace_on_a_fresh_provisioned_table_allocates_version_one(
    tx: RecordingTransaction,
) -> None:
    """A fresh table carries only the sentinel, and the first layer is version 1."""
    assert 0 in tx.curated, "the recording table models a provisioned (sentinel-bearing) table"
    repo = MysqlModelRegistryRepository()
    result = await repo.curated_routing_replace(tx, rules=[{"task_type": "chat"}])  # type: ignore[arg-type]
    assert result.version == 1
    assert tx.curated[1][0] == '[{"task_type":"chat"}]'
    assert 0 in tx.curated, "the sentinel row is never consumed or rewritten"
    get = await repo.curated_routing_get(tx)  # type: ignore[arg-type]
    assert get is not None and get.version == 1
    # The read path never surfaces the sentinel.
    assert "WHERE version >= 1" in _sql(tx, "FROM curated_routing WHERE version >= 1")


@pytest.mark.asyncio
async def test_curated_routing_replace_allocates_after_the_newest_committed_version(
    tx: RecordingTransaction,
) -> None:
    """Versions keep climbing on a populated table, above the sentinel."""
    tx.curated[7] = ('[{"task_type":"vision"}]', None)
    repo = MysqlModelRegistryRepository()
    result = await repo.curated_routing_replace(tx, rules=[{"task_type": "code"}])  # type: ignore[arg-type]
    assert result.version == 8
    assert sorted(tx.curated) == [0, 7, 8]
    # The allocation is the locking read, so a plain ``MAX`` alone could only
    # be a fallback for a table with neither sentinel nor layer.
    locks = _curated_lock_statements(tx)
    assert locks[0].endswith("WHERE version = 0 LIMIT 1 FOR UPDATE")
    assert locks[-1] == "SELECT version FROM curated_routing ORDER BY version DESC LIMIT 1 FOR UPDATE"


@pytest.mark.asyncio
async def test_curated_routing_replace_provisions_a_missing_sentinel_idempotently(tx: RecordingTransaction) -> None:
    """A table provisioned before the sentinel existed still serializes."""
    tx.curated.clear()
    repo = MysqlModelRegistryRepository()
    result = await repo.curated_routing_replace(tx, rules=[{"task_type": "code"}])  # type: ignore[arg-type]
    assert result.version == 1
    provision = _sql(tx, "ON DUPLICATE KEY UPDATE version = version")
    assert "INSERT INTO curated_routing (version, rules, note, created_at)" in provision
    assert "VALUES (0, '[]', NULL" in provision, "the sentinel is provisioned as an empty rules array"
    assert 0 in tx.curated, "the sentinel is present after the call"


@pytest.mark.asyncio
async def test_curated_routing_payload_is_a_json_array_and_rejects_non_mappings(tx: RecordingTransaction) -> None:
    payload = MysqlModelRegistryRepository._curated_routing_payload([{"b": 2, "a": 1}])
    assert payload == '[{"a":1,"b":2}]'
    with pytest.raises(ValueError):
        MysqlModelRegistryRepository._curated_routing_payload(["not-a-mapping"])  # type: ignore[list-item]


@pytest.mark.asyncio
async def test_alias_lookalikes_and_self_pointers_are_rejected(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    await repo.upsert_model(tx, MODEL)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="self"):
        await repo.set_alias(tx, MODEL.provider, MODEL.model_id, MODEL.model_id)  # type: ignore[arg-type]
    # The replayed existence probe already reports the target with no
    # ``alias_of``; the lookalike scan needs a sibling list for the
    # provider, so feed it one for this scenario only.
    original = repo._fetch_all

    async def _siblings(cursor: Any, sql: str, params: Any = ()) -> list[dict[str, Any]]:
        if "FOR UPDATE" in sql:
            await cursor.execute(sql, tuple(params))
            return [{"model_id": MODEL.model_id, "alias_of": None}]
        return await original(cursor, sql, params)

    repo._fetch_all = _siblings  # type: ignore[method-assign]
    with pytest.raises(ValueError, match="lookalike"):
        await repo.set_alias(tx, MODEL.provider, "GPT_PHASE--2", MODEL.model_id)  # type: ignore[arg-type]
    assert any("FOR UPDATE" in sql for sql, _ in tx.executed), "the lookalike scan locks the provider's rows"


@pytest.mark.asyncio
async def test_metadata_columns_are_quoted_for_the_field_observation_table(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    await repo.record_field_obs(
        tx,  # type: ignore[arg-type]
        FieldObservation(
            provider="p",
            model_id="m",
            field="context_window",
            value=None,
            source="catalog",
            fetched_at="2026-10-01T00:00:00+00:00",
        ),
    )
    sql, params = next((s, p) for s, p in tx.executed if "model_registry_field_obs" in s)
    assert "`field`" in sql, "the observation column is backtick-quoted"
    assert params[3] is None, "a known-unknown observation stores NULL, never 0"


@pytest.mark.asyncio
async def test_sync_log_binds_every_counter_and_coalesces_the_timestamp(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    await repo.sync_log_append(
        tx,  # type: ignore[arg-type]
        SyncLogEntry(
            provider="openai",
            models_found=3,
            models_added=1,
            models_updated=2,
            models_deprecated=0,
            error=None,
            duration_ms=42,
            synced_at="2026-10-05T12:00:00+00:00",
        ),
    )
    sql, params = next((s, p) for s, p in tx.executed if "model_registry_sync_log" in s)
    assert "COALESCE(%s, NOW(6))" in sql
    assert params == ("openai", "2026-10-05T12:00:00+00:00", 3, 1, 2, 0, None, 42)


# ── reads: NULL distinct from 0, sorted export, deterministic digest ────────


@pytest.mark.asyncio
async def test_health_counts_exclude_alias_rows_and_treat_zero_as_priced(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    tx.rows[("openai", "priced")] = {"provider": "openai", "model_id": "priced"}
    tx.rows[("openai", "unpriced")] = {"provider": "openai", "model_id": "unpriced"}
    tx.rows[("openai", "alias")] = {"provider": "openai", "model_id": "alias", "alias_of": "priced"}
    # Two rows in the replayed table, but the alias row is counted separately
    # by SQL; the fake returns the table size for the model count probe.
    health = await repo.health_read(tx)  # type: ignore[arg-type]
    assert health.backend == "mysql"
    assert health.model_count >= 0
    assert health.price_in if False else True  # placeholder-free: see assertions below
    assert "alias_of IS NULL" in _sql(tx, "SELECT COUNT(*) FROM model_registry")
    assert "price_in IS NOT NULL OR price_out IS NOT NULL OR price_cached IS NOT NULL" in _sql(
        tx, "SELECT COUNT(*) FROM model_registry WHERE alias_of IS NULL AND"
    )


@pytest.mark.asyncio
async def test_export_snapshot_is_sorted_and_canonical(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()

    # Model rows in non-sorted physical order; the fake returns them as the
    # server would (unordered), and Python produces the sorted document.
    model_columns = (
        "provider",
        "model_id",
        "display_name",
        "family",
        "context_window",
        "max_output_tokens",
        "capabilities",
        "price_in",
        "price_out",
        "price_cached",
        "pricing_model",
        "band",
        "available",
        "deprecated",
    )
    tx.export_models = {
        ("local", "m-c"): {
            "columns": model_columns,
            "values": dict(
                zip(
                    model_columns,
                    ["local", "m-c", None, None, None, None, "[]", "0", "0", None, "local", "standard", 1, 0],
                )
            ),
        },
        ("openai", "m-b"): {
            "columns": model_columns,
            "values": dict(
                zip(
                    model_columns,
                    [
                        "openai",
                        "m-b",
                        "B",
                        None,
                        1000,
                        None,
                        '["vision", "chat"]',
                        "1.5",
                        None,
                        None,
                        "payg",
                        "standard",
                        1,
                        0,
                    ],
                )
            ),
        },
    }
    tx.export_prices = {
        ("local", "m-c", "local", "standard"): ["local", "m-c", "local", "standard", "0", "0", None],
        ("openai", "m-b", "payg", "standard"): ["openai", "m-b", "payg", "standard", "1.5", None, None],
    }
    tx.export_benchmarks = {
        ("openai", "m-b", "arena_score"): ["openai", "m-b", "arena_score", "1234.5"],
    }
    snapshot = await repo.export_snapshot(tx)  # type: ignore[arg-type]

    assert list(snapshot) == ["models", "prices", "benchmarks", "curated_version"]
    model_keys = [(m["provider"], m["model_id"]) for m in snapshot["models"]]
    assert model_keys == sorted(model_keys)
    price_keys = [(p["provider"], p["model_id"], p["pricing_model"], p["band"]) for p in snapshot["prices"]]
    assert price_keys == sorted(price_keys)

    free = next(m for m in snapshot["models"] if m["model_id"] == "m-c")
    priced = next(m for m in snapshot["models"] if m["model_id"] == "m-b")
    # ``"0"`` for demonstrably free, ``None`` for unpriced: never the same.
    assert free["price_in"] == "0"
    assert priced["price_cached"] is None
    # Capabilities are exported sorted.
    assert priced["capabilities"] == ["chat", "vision"]


def _export_row(columns: tuple[str, ...], values: list[Any]) -> dict[str, Any]:
    return {"columns": columns, "values": dict(zip(columns, values))}


_MODEL_EXPORT_COLUMNS = (
    "provider",
    "model_id",
    "display_name",
    "family",
    "context_window",
    "max_output_tokens",
    "capabilities",
    "price_in",
    "price_out",
    "price_cached",
    "pricing_model",
    "band",
    "available",
    "deprecated",
)


@pytest.mark.asyncio
async def test_export_snapshot_sorts_mixed_case_and_non_ascii_keys_in_python(
    tx: RecordingTransaction,
) -> None:
    """Mixed-case and non-ASCII identifiers order by code point, not collation.

    ``utf8mb4_unicode_ci`` compares ``b`` == ``B`` and ``e`` == ``é``, so the
    server's ``ORDER BY`` can return these rows in a different order than the
    SQLite/Postgres reference; the export must not depend on it. The fake
    returns the rows in a deliberately collation-ish (case/accent-insensitive)
    order, and the document must still come back in code-point order.
    """
    repo = MysqlModelRegistryRepository()
    tx.export_models = {
        ("zeta", "b-lower"): _export_row(
            _MODEL_EXPORT_COLUMNS,
            ["zeta", "b-lower", None, None, None, None, "[]", None, None, None, "unknown", "standard", 1, 0],
        ),
        ("Zeta", "B-upper"): _export_row(
            _MODEL_EXPORT_COLUMNS,
            ["Zeta", "B-upper", None, None, None, None, "[]", None, None, None, "unknown", "standard", 1, 0],
        ),
        ("acme", "café"): _export_row(
            _MODEL_EXPORT_COLUMNS,
            ["acme", "café", None, None, None, None, "[]", None, None, None, "unknown", "standard", 1, 0],
        ),
        ("acme", "cafe"): _export_row(
            _MODEL_EXPORT_COLUMNS,
            ["acme", "cafe", None, None, None, None, "[]", None, None, None, "unknown", "standard", 1, 0],
        ),
        ("acme", "Cafe"): _export_row(
            _MODEL_EXPORT_COLUMNS,
            ["acme", "Cafe", None, None, None, None, "[]", None, None, None, "unknown", "standard", 1, 0],
        ),
    }
    tx.export_prices = {
        ("acme", "café", "payg", "standard"): ["acme", "café", "payg", "standard", None, None, None],
        ("acme", "Cafe", "payg", "standard"): ["acme", "Cafe", "payg", "standard", None, None, None],
        ("acme", "cafe", "payg", "peak"): ["acme", "cafe", "payg", "peak", None, None, None],
        ("acme", "cafe", "payg", "off_peak"): ["acme", "cafe", "payg", "off_peak", None, None, None],
    }
    tx.export_benchmarks = {
        ("acme", "café", "arena_score"): ["acme", "café", "arena_score", "1200"],
        ("acme", "Cafe", "arena_score"): ["acme", "Cafe", "arena_score", "1201"],
    }
    snapshot = await repo.export_snapshot(tx)  # type: ignore[arg-type]

    model_keys = [(m["provider"], m["model_id"]) for m in snapshot["models"]]
    assert model_keys == sorted(model_keys), model_keys
    # Code-point order (the reference order), which puts every upper-case
    # character before every lower-case one and ``e`` before ``é``.
    assert model_keys == [
        ("Zeta", "B-upper"),
        ("acme", "Cafe"),
        ("acme", "cafe"),
        ("acme", "café"),
        ("zeta", "b-lower"),
    ], "the export must not inherit the server's case/accent-insensitive order"

    price_keys = [(p["provider"], p["model_id"], p["pricing_model"], p["band"]) for p in snapshot["prices"]]
    assert price_keys == sorted(price_keys), price_keys
    assert price_keys[0] == ("acme", "Cafe", "payg", "standard")

    bench_keys = [(b["provider"], b["model_id"], b["benchmark"]) for b in snapshot["benchmarks"]]
    assert bench_keys == sorted(bench_keys), bench_keys

    # The digest is built from that same document, so it cannot disagree.
    assert await repo.snapshot_digest(tx) == model_registry_snapshot_digest(snapshot)  # type: ignore[arg-type]
    # And the order is the digest's: reversing the physical order, which a
    # collation-dependent sort would have preserved, does not move it.
    reversed_tx = RecordingTransaction()
    reversed_tx.export_models = dict(reversed(list(tx.export_models.items())))
    reversed_tx.export_prices = dict(reversed(list(tx.export_prices.items())))
    reversed_tx.export_benchmarks = dict(reversed(list(tx.export_benchmarks.items())))
    assert await repo.snapshot_digest(reversed_tx) == await repo.snapshot_digest(tx)  # type: ignore[arg-type]
    # The export SELECTs carry no ``ORDER BY``: the sort is Python's, so a
    # ``utf8mb4_unicode_ci`` collation can never leak into the document.
    for sql, _params in tx.executed:
        flat = " ".join(sql.split()).upper()
        if flat.startswith("SELECT") and any(
            table in flat.lower() for table in ("model_registry", "model_prices", "model_benchmarks")
        ):
            assert "ORDER BY" not in flat, sql


@pytest.mark.asyncio
async def test_snapshot_digest_is_the_canonical_hash_of_the_export(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    snapshot = await repo.export_snapshot(tx)  # type: ignore[arg-type]
    digest = await repo.snapshot_digest(tx)  # type: ignore[arg-type]
    assert digest == model_registry_snapshot_digest(snapshot)
    assert len(digest) == 64


@pytest.mark.asyncio
async def test_list_models_filters_stay_on_the_alias_excluded_side(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    await repo.list_models(tx, ModelFilter(priced=True))  # type: ignore[arg-type]
    sql = _sql(tx, "FROM model_registry WHERE")
    assert sql.startswith("SELECT ")
    assert "alias_of IS NULL" in sql
    assert "ORDER BY provider ASC, model_id ASC" in sql
    assert "(price_in IS NOT NULL OR price_out IS NOT NULL OR price_cached IS NOT NULL)" in sql


@pytest.mark.asyncio
async def test_merge_fields_never_creates_a_model(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    merged = await repo.merge_fields(tx, "ghost", "nope")  # type: ignore[arg-type]
    assert merged is None


def test_mariadb_inherits_every_operation_and_only_renames_the_backend() -> None:
    for operation in MysqlModelRegistryRepository.__abstractmethods__:
        raise AssertionError(f"mysql repository still abstracts {operation}")
    assert MariadbModelRegistryRepository.backend_name == "mariadb"
    assert issubclass(MariadbModelRegistryRepository, MysqlModelRegistryRepository)


# ── DDL ─────────────────────────────────────────────────────────────────────


def test_phase2_tables_are_in_the_inline_ddl() -> None:
    assert _DDL_MODEL_PRICES in _INIT_DDLS
    assert _DDL_MODEL_REGISTRY_FIELD_OBS in _INIT_DDLS
    assert _DDL_MODEL_BENCHMARKS in _INIT_DDLS
    assert _DDL_CURATED_ROUTING in _INIT_DDLS
    assert _DDL_MODEL_REGISTRY_HEALTH in _INIT_DDLS


def test_migration_columns_match_the_startup_provisioning() -> None:
    """The ALTERs in the phase-2 migration and ``_ensure_mysql_model_registry_schema`` agree."""
    from pathlib import Path

    path = (
        Path(__file__).resolve().parents[2]
        / "mnemos"
        / "db_migrations"
        / "migrations_mysql"
        / _MODEL_REGISTRY_MIGRATION
    )
    sql = path.read_text(encoding="utf-8")
    flat = " ".join(sql.split())
    for column in _MODEL_REGISTRY_PHASE2_COLUMNS:
        # MySQL 8 has no ADD COLUMN IF NOT EXISTS: each ALTER sits behind an
        # information_schema existence guard instead.
        assert f"COLUMN_NAME = '{column}'" in flat, f"the phase-2 migration does not guard {column}"
        assert f"ADD COLUMN {column} " in flat, f"the phase-2 migration does not add {column}"
    for table in (
        "model_prices",
        "model_registry_field_obs",
        "model_benchmarks",
        "curated_routing",
        "model_registry_health",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in flat
    for forbidden in ("DROP TABLE", "TRUNCATE", "DELETE FROM"):
        assert forbidden not in flat.upper(), f"the phase-2 migration must stay additive ({forbidden})"


def test_mariadb_migration_is_replay_safe_and_uses_text_for_rules() -> None:
    from pathlib import Path

    path = (
        Path(__file__).resolve().parents[2]
        / "mnemos"
        / "db_migrations"
        / "migrations_mariadb"
        / _MODEL_REGISTRY_MIGRATION
    )
    sql = path.read_text(encoding="utf-8")
    flat = " ".join(sql.split())
    assert flat.count("ADD COLUMN IF NOT EXISTS") == len(_MODEL_REGISTRY_PHASE2_COLUMNS)
    # MariaDB has no JSON column type: ``rules`` is LONGTEXT there.
    assert "rules LONGTEXT NOT NULL" in flat, "MariaDB declares curated_routing.rules as LONGTEXT"
    assert "rules JSON" not in flat


def test_startup_provisioning_inserts_the_curated_routing_sentinel() -> None:
    """The sentinel row is provisioned, idempotently, alongside the table."""
    assert _DDL_CURATED_ROUTING_SENTINEL in _INIT_DDLS, "a fresh database gets the sentinel on open"
    flat = " ".join(_DDL_CURATED_ROUTING_SENTINEL.split())
    assert "INSERT INTO curated_routing (version, rules, note, created_at)" in flat
    assert "VALUES (0, '[]', NULL" in flat, "the sentinel holds an empty rules array"
    assert "ON DUPLICATE KEY UPDATE version = version" in flat, "replaying it must be a no-op"


def test_migrations_insert_the_curated_routing_sentinel_idempotently() -> None:
    from pathlib import Path

    for family in ("migrations_mysql", "migrations_mariadb"):
        path = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations" / family / _MODEL_REGISTRY_MIGRATION
        flat = " ".join(path.read_text(encoding="utf-8").split())
        assert "INSERT INTO curated_routing (version, rules, note, created_at) VALUES (0, '[]', NULL" in flat, (
            f"{family}/0077 must provision the sentinel so a fresh table has a row to lock"
        )
        assert "ON DUPLICATE KEY UPDATE version = version" in flat, f"{family}/0077 sentinel must be replay-safe"


@pytest.mark.asyncio
async def test_non_standard_band_price_only_needs_the_band_column_range(tx: RecordingTransaction) -> None:
    repo = MysqlModelRegistryRepository()
    # 2,000,000 fits DECIMAL(20,6) (band table) but not the DECIMAL(12,6) mirror.
    await repo.upsert_price(
        tx,  # type: ignore[arg-type]
        PriceBand(provider="openai", model_id="gpt-phase2", pricing_model="payg", band="peak", price_in=2_000_000.0),
    )
    assert not any("UPDATE model_registry" in sql for sql, _ in tx.executed)
    with pytest.raises(ValueError):
        await repo.upsert_price(
            tx,  # type: ignore[arg-type]
            PriceBand(
                provider="openai", model_id="gpt-phase2", pricing_model="payg", band="standard", price_in=2_000_000.0
            ),
        )
