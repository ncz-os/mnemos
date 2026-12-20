"""Db2 model-registry repository: SQL shape and bind-count consistency.

No live Db2 runs in CI: ``ibm_db`` is amd64-only and the test container does
not ship it. A scripted cursor records every statement and, more
importantly, checks that every ``?`` positional bind in the SQL has exactly
one parameter supplied — Db2 rejects both a missing bind and an unused one,
and a recording stub that ignored the mismatch would let either through. The
live check is the contract suite's ``db2`` arm, which runs when
``MNEMOS_TEST_DB2_DSN`` names a disposable Db2 service.

The stub also enforces the dialect rules the module claims:

* no Oracle-only tokens (``SYSTIMESTAMP``, ``NVL``, ``FROM DUAL``,
  ``:name`` named binds, ``ROWNUM``) reach the cursor — the module emits
  native Db2 SQL so it runs on both the compat and the native cursor;
* the newest curated row is selected with ``FETCH FIRST 1 ROW ONLY``,
  not ``LIMIT``;
* ``model_registry_field_obs`` names its ``field`` column unquoted, matching the DDL
  (stored uppercase).
"""

from __future__ import annotations

import inspect
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import (
    MODEL_REGISTRY_OPERATIONS,
    CuratedRouting,
    FieldObservation,
    ModelFilter,
    ModelRecord,
    ModelRegistryHealth,
    PriceBand,
    SyncLogEntry,
    model_registry_snapshot_digest,
)
from mnemos.persistence.db2_model_registry import (
    DB2_MODEL_FIELD_TYPES,
    Db2ModelRegistryRepository,
    _Db2RegistryWritePath,
    _db2_timestamp,
)

_MIGRATION_0073 = (
    Path(__file__).resolve().parents[2]
    / "mnemos"
    / "db_migrations"
    / "migrations_db2"
    / "0073_model_registry_repository_phase2.sql"
)
_MIGRATION_0074 = (
    Path(__file__).resolve().parents[2]
    / "mnemos"
    / "db_migrations"
    / "migrations_db2"
    / "0074_model_registry_phase2_schema_repair.sql"
)

#: Oracle-only tokens the module must never emit (the native cursor rejects
#: them outright; the compat cursor would rewrite them, hiding a dialect
#: mistake until the native path broke).
_FORBIDDEN_TOKENS = ("SYSTIMESTAMP", "NVL(", "FROM DUAL", "ROWNUM", "VARCHAR2")


def _sql_params(sql: str, params: Any) -> None:
    """Every ``?`` in the SQL must have exactly one parameter supplied."""
    wanted = len(re.findall(r"\?", sql))
    supplied = len(params) if isinstance(params, tuple) else 0
    assert wanted == supplied, f"bind mismatch: sql has {wanted} ? but {supplied} params supplied: {sql}"


class ScriptedCursor:
    """Records statements, enforces bind-count agreement, replays queued rows.

    ``rows`` is a list of ``(description, row)`` pairs: ``description`` is the
    cursor's ``description`` for that statement (a tuple of single-name
    tuples, so ``_row_to_dict`` can map the row), and ``row`` is the raw
    tuple. ``fetchone`` / ``fetchall`` replay them in order.
    """

    description = (("C",),)

    def __init__(self, rows: list[tuple[Any, tuple[Any, ...]]] | None = None) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.rows: list[tuple[tuple[tuple[str, ...], ...], tuple[Any, ...]]] = list(rows or [])
        self.rowcount = 0

    async def execute(self, sql: str, params: Any = None) -> None:
        for token in _FORBIDDEN_TOKENS:
            assert token not in sql.upper(), f"Oracle-only token {token!r} reached the Db2 cursor: {sql}"
        _sql_params(sql, params)
        self.executed.append((re.sub(r"\s+", " ", sql).strip(), params))

    async def fetchone(self) -> Any:
        if not self.rows:
            return None
        self.description, row = self.rows.pop(0)
        return row

    async def fetchall(self) -> list[Any]:
        return []

    async def close(self) -> None:
        return None


def _tx(cursor: ScriptedCursor) -> Any:
    class Conn:
        def cursor(self) -> ScriptedCursor:
            return cursor

    return SimpleNamespace(conn=Conn())


def _model() -> ModelRecord:
    return ModelRecord(provider="openai", model_id="gpt-x", display_name="GPT X", family="gpt")


def _sqls(cursor: ScriptedCursor) -> list[str]:
    return [sql for sql, _ in cursor.executed]


# ── structural conformance ───────────────────────────────────────────────────


def test_db2_repository_is_fully_conformant_and_never_abstract() -> None:
    repo = Db2ModelRegistryRepository()
    assert repo.backend_name == "db2"
    assert not Db2ModelRegistryRepository.__abstractmethods__
    for operation in MODEL_REGISTRY_OPERATIONS:
        assert callable(getattr(repo, operation)), operation


def test_field_types_mirror_the_oracle_projection_set() -> None:
    from mnemos.persistence.oracle_model_registry import ORACLE_MODEL_FIELD_TYPES

    assert DB2_MODEL_FIELD_TYPES == ORACLE_MODEL_FIELD_TYPES


# ── timestamp binding ────────────────────────────────────────────────────────


def test_db2_timestamp_normalises_aware_values_to_utc() -> None:
    """Db2 ``TIMESTAMP`` stores no offset, so an aware value is converted.

    Passing a ``+05:00`` value through unchanged would persist its local
    wall clock, which a later read interprets as UTC — the instant would
    shift by the offset. ``.astimezone(timezone.utc)`` keeps the instant and
    stores the UTC wall clock.
    """
    plus_five = datetime(2026, 12, 9, 5, 0, 0, tzinfo=timezone(timedelta(hours=5)))
    converted = _db2_timestamp(plus_five)
    assert converted is not None
    assert converted.utcoffset() == timedelta(0)
    assert converted == datetime(2026, 12, 9, 0, 0, 0, tzinfo=timezone.utc)

    parsed = _db2_timestamp("2026-12-09T05:00:00+05:00")
    assert parsed is not None
    assert parsed.utcoffset() == timedelta(0)
    assert parsed == datetime(2026, 12, 9, 0, 0, 0, tzinfo=timezone.utc)


def test_db2_timestamp_assumes_utc_for_naive_values_and_rejects_garbage() -> None:
    naive = _db2_timestamp(datetime(2026, 12, 9, 0, 0, 0))
    assert naive is not None
    assert naive.tzinfo is timezone.utc  # the domain every engine stores

    parsed = _db2_timestamp("2026-12-09T00:00:00Z")
    assert parsed is not None
    assert parsed.utcoffset() == timedelta(0)

    assert _db2_timestamp(None) is None
    with pytest.raises(ValueError, match="unparseable"):
        _db2_timestamp("not-a-timestamp")


def test_no_statement_binds_an_untyped_marker_in_a_select_list() -> None:
    """Db2 rejects an untyped ``?`` in a select list at prepare time (SQL0418N).

    Every ``MERGE`` source must bind its keys through ``CAST(? AS ...)``.
    This guard reads the module source so a new statement cannot sneak an
    untyped ``SELECT ?`` or ``?, ? AS`` form past the per-operation tests.
    (Assignment-target markers — ``UPDATE SET`` / ``INSERT VALUES`` — take
    their type from the target column and are deliberately not covered.)
    """
    from mnemos.persistence import db2_model_registry as module

    source = inspect.getsource(module)
    assert re.search(r"SELECT\s+\?", source) is None, "untyped parameter marker in a select list (SQL0418N)"
    assert re.search(r",\s*\?\s+AS\b", source) is None, "untyped parameter marker in a select list (SQL0418N)"


# ── catalog rows ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_upsert_model_inserts_when_the_row_is_absent() -> None:
    cursor = ScriptedCursor()  # fetch_row_for_update returns nothing -> insert
    assert await Db2ModelRegistryRepository().upsert_model(_tx(cursor), _model()) is True
    sqls = _sqls(cursor)
    assert sqls[0].startswith("SELECT provider, model_id") and sqls[0].endswith("FOR UPDATE")
    assert sqls[1].startswith("INSERT INTO model_registry")
    assert "CURRENT TIMESTAMP" in sqls[1]


@pytest.mark.asyncio
async def test_upsert_model_updates_when_the_row_exists() -> None:
    cursor = ScriptedCursor(rows=[((("PROVIDER",), ("MODEL_ID",)), ("openai", "gpt-x"))])
    assert await Db2ModelRegistryRepository().upsert_model(_tx(cursor), _model()) is False
    sqls = _sqls(cursor)
    assert sqls[1].startswith("UPDATE model_registry")
    assert "COALESCE(?, context_window)" in sqls[1]
    assert "COALESCE(?, alias_of)" in sqls[1]


@pytest.mark.asyncio
async def test_get_model_uses_positional_binds_and_the_shared_projection() -> None:
    cursor = ScriptedCursor()
    assert await Db2ModelRegistryRepository().get_model(_tx(cursor), "openai", "gpt-x") is None
    sql = _sqls(cursor)[0]
    assert "WHERE provider = ? AND model_id = ?" in sql
    assert "COALESCE(pricing_model, 'unknown')" in sql
    assert "COALESCE(band, 'standard')" in sql


@pytest.mark.asyncio
async def test_list_models_filters_exclude_alias_rows_and_sort() -> None:
    cursor = ScriptedCursor()
    await Db2ModelRegistryRepository().list_models(
        _tx(cursor), ModelFilter(provider="openai", family="gpt", available=True, deprecated=False, priced=True)
    )
    sql = _sqls(cursor)[0]
    assert "alias_of IS NULL" in sql
    assert "ORDER BY provider ASC, model_id ASC" in sql
    assert "price_in IS NOT NULL" in sql  # priced filter


@pytest.mark.asyncio
async def test_list_models_maps_rows_and_filters_capabilities_in_python() -> None:
    class RowCursor(ScriptedCursor):
        description = (
            ("PROVIDER",),
            ("MODEL_ID",),
            ("DISPLAY_NAME",),
            ("FAMILY",),
            ("CONTEXT_WINDOW",),
            ("MAX_OUTPUT_TOKENS",),
            ("CAPABILITIES",),
            ("PRICE_IN",),
            ("PRICE_OUT",),
            ("PRICE_CACHED",),
            ("PRICE_UPDATED_AT",),
            ("PRICING_MODEL",),
            ("BAND",),
            ("AVAILABLE",),
            ("DEPRECATED",),
            ("ALIAS_OF",),
        )

        async def execute(self, sql: str, params: Any = None) -> None:
            await super().execute(sql, params)
            self.rows = [
                (
                    "openai",
                    "gpt-x",
                    "GPT X",
                    "gpt",
                    128000,
                    16384,
                    json.dumps(["chat", "vision"]),
                    None,
                    None,
                    None,
                    None,
                    "unknown",
                    "standard",
                    1,
                    0,
                    None,
                ),
            ]

        async def fetchall(self) -> list[Any]:
            return self.rows

    cursor = RowCursor()
    models = await Db2ModelRegistryRepository().list_models(_tx(cursor), ModelFilter(capability="chat"))
    assert len(models) == 1
    assert models[0].provider == "openai"
    assert models[0].capabilities == ("chat", "vision")
    assert models[0].pricing_model == "unknown"
    assert models[0].band == "standard"


# ── aliases ──────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_set_alias_rejects_a_self_pointer_before_any_sql() -> None:
    cursor = ScriptedCursor()
    with pytest.raises(ValueError, match="may not point at itself"):
        await Db2ModelRegistryRepository().set_alias(_tx(cursor), "openai", "gpt-x", "gpt-x")
    assert cursor.executed == []


@pytest.mark.asyncio
async def test_set_alias_inserts_an_alias_row_with_current_timestamp() -> None:
    cursor = ScriptedCursor(
        rows=[
            ((("MODEL_ID",), ("ALIAS_OF",)), ("gpt-target", None)),
            ((("MODEL_ID",), ("ALIAS_OF",)), ("gpt-target", None)),
        ]
    )
    await Db2ModelRegistryRepository().set_alias(_tx(cursor), "openai", "gpt-alias", "gpt-target")
    sqls = _sqls(cursor)
    # target check, provider lock, then the alias INSERT
    assert sqls[-1].startswith("INSERT INTO model_registry")
    assert "CURRENT TIMESTAMP" in sqls[-1]
    assert "'unknown', 'standard', 1, 0" in sqls[-1]


@pytest.mark.asyncio
async def test_resolve_alias_resolves_one_hop() -> None:
    cursor = ScriptedCursor(
        rows=[
            ((("ALIAS_OF",),), ("gpt-target",)),
            (
                (
                    ("PROVIDER",),
                    ("MODEL_ID",),
                    ("DISPLAY_NAME",),
                    ("FAMILY",),
                    ("CONTEXT_WINDOW",),
                    ("MAX_OUTPUT_TOKENS",),
                    ("CAPABILITIES",),
                    ("PRICE_IN",),
                    ("PRICE_OUT",),
                    ("PRICE_CACHED",),
                    ("PRICE_UPDATED_AT",),
                    ("PRICING_MODEL",),
                    ("BAND",),
                    ("AVAILABLE",),
                    ("DEPRECATED",),
                    ("ALIAS_OF",),
                ),
                (
                    "openai",
                    "gpt-target",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "unknown",
                    "standard",
                    1,
                    0,
                    None,
                ),
            ),
        ]
    )
    record = await Db2ModelRegistryRepository().resolve_alias(_tx(cursor), "openai", "gpt-alias")
    assert record is not None
    assert record.model_id == "gpt-target"


# ── prices, observations, benchmarks ─────────────────────────────────────────


#: The ``fetch_row_for_update`` mirror row the price tests replay: an unpriced
#: model row (all three prices ``NULL``) so the ``payg`` standard band mirrors.
_MIRROR_ROW_DESCRIPTION = (
    ("PROVIDER",),
    ("MODEL_ID",),
    ("DISPLAY_NAME",),
    ("FAMILY",),
    ("CONTEXT_WINDOW",),
    ("MAX_OUTPUT_TOKENS",),
    ("CAPABILITIES",),
    ("PRICE_IN",),
    ("PRICE_OUT",),
    ("PRICE_CACHED",),
    ("PRICING_MODEL",),
    ("BAND",),
    ("AVAILABLE",),
    ("DEPRECATED",),
    ("ALIAS_OF",),
    ("ARENA_SCORE",),
)
_MIRROR_ROW = (
    "openai",
    "gpt-x",
    None,
    None,
    None,
    None,
    None,
    None,
    None,
    None,
    "unknown",
    "standard",
    1,
    0,
    None,
    None,
)

#: The full ``model_registry`` projection ``merge_fields`` re-reads after the
#: projection update, and the row it replays.
_MERGED_ROW_DESCRIPTION = (
    ("PROVIDER",),
    ("MODEL_ID",),
    ("DISPLAY_NAME",),
    ("FAMILY",),
    ("CONTEXT_WINDOW",),
    ("MAX_OUTPUT_TOKENS",),
    ("CAPABILITIES",),
    ("PRICE_IN",),
    ("PRICE_OUT",),
    ("PRICE_CACHED",),
    ("PRICE_UPDATED_AT",),
    ("PRICING_MODEL",),
    ("BAND",),
    ("AVAILABLE",),
    ("DEPRECATED",),
    ("ALIAS_OF",),
)
_MERGED_ROW = (
    "openai",
    "gpt-x",
    "GPT X",
    "gpt",
    128000,
    None,
    json.dumps(["chat"]),
    None,
    None,
    None,
    None,
    "unknown",
    "standard",
    1,
    0,
    None,
)


def _price_band(
    *,
    observed_at: str | None = None,
    band: str = "standard",
    pricing_model: str = "payg",
    price_in: float | None = 2.0,
    price_out: float | None = 8.0,
    price_cached: float | None = 1.0,
) -> PriceBand:
    return PriceBand(
        provider="openai",
        model_id="gpt-x",
        pricing_model=pricing_model,
        band=band,
        price_in=price_in,
        price_out=price_out,
        price_cached=price_cached,
        observed_at=observed_at,
    )


class FailingMergePriceCursor(ScriptedCursor):
    """Fails the price ``MERGE`` with the given Db2 error text.

    Models the residual MERGE failure modes: SQLSTATE 23505 (a concurrent
    writer committed the same primary key between the match check and the
    insert) is retried by the repository; any other error must propagate.
    Every other statement records normally so the handling is observable.
    """

    def __init__(self, error: str, rows: list[tuple[Any, tuple[Any, ...]]] | None = None) -> None:
        super().__init__(rows=rows)
        self._error = error
        self.merge_attempts = 0

    async def execute(self, sql: str, params: Any = None) -> None:
        if sql.startswith("MERGE INTO model_prices"):
            self.merge_attempts += 1
            raise RuntimeError(self._error)
        await super().execute(sql, params)


@pytest.mark.asyncio
async def test_upsert_price_merges_on_the_primary_key_with_typed_source_binds() -> None:
    cursor = ScriptedCursor(rows=[(_MIRROR_ROW_DESCRIPTION, _MIRROR_ROW)])
    await Db2ModelRegistryRepository().upsert_price(_tx(cursor), _price_band())
    sqls = _sqls(cursor)
    merge_sql = sqls[0]
    assert merge_sql.startswith("MERGE INTO model_prices")
    assert "FROM SYSIBM.SYSDUMMY1" in merge_sql
    # Every source bind is typed: Db2 rejects an untyped parameter marker in
    # a select list at prepare time (SQL0418N).
    assert "CAST(? AS VARCHAR(50)) AS provider" in merge_sql
    assert "CAST(? AS VARCHAR(400)) AS model_id" in merge_sql
    assert "CAST(? AS VARCHAR(50)) AS pricing_model" in merge_sql
    assert "CAST(? AS VARCHAR(50)) AS band" in merge_sql
    assert "SELECT ?" not in merge_sql
    # One atomic statement replaces the UPDATE-then-INSERT fallback: no
    # separate INSERT is ever issued, so a concurrent writer cannot collide
    # with a rowcount-gated insert.
    assert "WHEN MATCHED THEN UPDATE SET" in merge_sql
    assert "WHEN NOT MATCHED THEN" in merge_sql
    assert not any(sql.startswith("INSERT INTO model_prices") for sql in sqls)
    # the mirror guard locks the model row, then updates it (payg is authoritative)
    assert sqls[1].startswith("SELECT provider, model_id") and sqls[1].endswith("FOR UPDATE")
    assert sqls[2].startswith("UPDATE model_registry SET price_in")


@pytest.mark.asyncio
async def test_upsert_price_retries_the_update_when_the_merge_hits_a_unique_key() -> None:
    """SQLSTATE 23505 on the MERGE falls back to the UPDATE branch, once.

    A concurrent writer committed the same primary key between the match
    check and the insert. The row exists now, so the retry applies this
    band's values and the mirror guard still runs afterwards.
    """
    cursor = FailingMergePriceCursor(
        "DB2 Driver Error: SQLSTATE 23505, SQLCODE -803 (unique key violation)",
        rows=[(_MIRROR_ROW_DESCRIPTION, _MIRROR_ROW)],
    )
    await Db2ModelRegistryRepository().upsert_price(_tx(cursor), _price_band(observed_at="2026-12-09T00:00:00+00:00"))
    assert cursor.merge_attempts == 1
    sqls = _sqls(cursor)
    # The retry is the plain UPDATE branch of the old fallback, with the same
    # bind order: prices, timestamp, then the four keys.
    assert sqls[0].startswith("UPDATE model_prices SET price_in")
    assert "COALESCE(?, CURRENT TIMESTAMP)" in sqls[0]
    _, update_params = cursor.executed[0]
    assert update_params == (
        2.0,
        8.0,
        1.0,
        datetime(2026, 12, 9, 0, 0, tzinfo=timezone.utc),
        "openai",
        "gpt-x",
        "payg",
        "standard",
    )
    # The mirror guard still locks the model row and applies the payg mirror.
    assert sqls[1].startswith("SELECT provider, model_id") and sqls[1].endswith("FOR UPDATE")
    assert sqls[2].startswith("UPDATE model_registry SET price_in")


@pytest.mark.asyncio
async def test_upsert_price_never_consults_rowcount_so_unknown_rowcount_cannot_skip_the_write() -> None:
    """A driver reporting ``rowcount = -1`` (unknown) must not change the flow.

    The old fallback read ``cursor.rowcount`` and treated ``-1`` as "the
    UPDATE matched", silently dropping the price row. The MERGE issues the
    write unconditionally; the rowcount value is never read.
    """
    cursor = ScriptedCursor(rows=[(_MIRROR_ROW_DESCRIPTION, _MIRROR_ROW)])
    cursor.rowcount = -1
    await Db2ModelRegistryRepository().upsert_price(_tx(cursor), _price_band())
    sqls = _sqls(cursor)
    assert sqls[0].startswith("MERGE INTO model_prices")
    assert not any(sql.startswith(("INSERT INTO model_prices", "UPDATE model_prices")) for sql in sqls)
    # exactly the MERGE plus the mirror guard's two statements
    assert len(sqls) == 3


@pytest.mark.asyncio
async def test_upsert_price_rejects_a_non_23505_merge_error() -> None:
    """Only the unique-key collision is retried; any other MERGE failure raises."""
    cursor = FailingMergePriceCursor("DB2 Driver Error: SQLSTATE 42703 (undefined column)")
    with pytest.raises(RuntimeError, match="42703"):
        await Db2ModelRegistryRepository().upsert_price(_tx(cursor), _price_band())
    assert cursor.merge_attempts == 1
    assert cursor.executed == []  # nothing was retried, nothing else ran


@pytest.mark.asyncio
async def test_upsert_price_never_mirrors_a_non_standard_band() -> None:
    cursor = ScriptedCursor(
        rows=[
            (
                (
                    ("PROVIDER",),
                    ("MODEL_ID",),
                    ("DISPLAY_NAME",),
                    ("FAMILY",),
                    ("CONTEXT_WINDOW",),
                    ("MAX_OUTPUT_TOKENS",),
                    ("CAPABILITIES",),
                    ("PRICE_IN",),
                    ("PRICE_OUT",),
                    ("PRICE_CACHED",),
                    ("PRICING_MODEL",),
                    ("BAND",),
                    ("AVAILABLE",),
                    ("DEPRECATED",),
                    ("ALIAS_OF",),
                    ("ARENA_SCORE",),
                ),
                (
                    "openai",
                    "gpt-x",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "unknown",
                    "standard",
                    1,
                    0,
                    None,
                    None,
                ),
            )
        ]
    )
    await Db2ModelRegistryRepository().upsert_price(
        _tx(cursor),
        PriceBand(provider="openai", model_id="gpt-x", pricing_model="payg", band="peak", price_in=2.0),
    )
    assert not any(sql.startswith("UPDATE model_registry") for sql in _sqls(cursor))


@pytest.mark.asyncio
async def test_upsert_price_rejects_an_invalid_band_before_any_sql() -> None:
    cursor = ScriptedCursor()
    with pytest.raises(ValueError, match="invalid band"):
        await Db2ModelRegistryRepository().upsert_price(
            _tx(cursor), PriceBand(provider="p", model_id="m", pricing_model="payg", band="surge")
        )
    assert cursor.executed == []


@pytest.mark.asyncio
async def test_record_field_obs_merges_with_quoted_field_and_syssdummy1() -> None:
    cursor = ScriptedCursor()
    await Db2ModelRegistryRepository().record_field_obs(
        _tx(cursor),
        FieldObservation(
            provider="openai",
            model_id="gpt-x",
            field="context_window",
            value="128000",
            source="upstream",
            fetched_at="2026-12-09T00:00:00+00:00",
        ),
    )
    sql = _sqls(cursor)[0]
    assert sql.startswith("MERGE INTO model_registry_field_obs")
    assert "FROM SYSIBM.SYSDUMMY1" in sql
    assert " field" in sql  # named unquoted, matching the DDL
    # ``field`` is named unquoted everywhere, matching the unquoted DDL (the
    # column is stored uppercase; a quoted lowercase name would not resolve).
    assert "CAST(? AS VARCHAR(400)) AS field" in sql
    assert "tgt.field = src.field" in sql
    assert '"field"' not in sql
    # Every source bind is typed (SQL0418N rejects an untyped marker in a
    # select list at prepare time).
    assert "CAST(? AS VARCHAR(50)) AS provider" in sql
    assert "CAST(? AS VARCHAR(400)) AS model_id" in sql
    assert "SELECT ?" not in sql


@pytest.mark.asyncio
async def test_upsert_benchmark_merges_with_provenance() -> None:
    cursor = ScriptedCursor()
    await Db2ModelRegistryRepository().upsert_benchmark(
        _tx(cursor),
        provider="openai",
        model_id="gpt-x",
        benchmark="mmlu",
        score=0.87,
        source="upstream",
        fetched_at="2026-12-09T00:00:00+00:00",
    )
    sql = _sqls(cursor)[0]
    assert sql.startswith("MERGE INTO model_benchmarks")
    assert "FROM SYSIBM.SYSDUMMY1" in sql
    # The source binds are typed (SQL0418N); the score marker takes its type
    # from the ``score`` assignment target and stays untyped.
    assert "CAST(? AS VARCHAR(50)) AS provider" in sql
    assert "CAST(? AS VARCHAR(400)) AS model_id" in sql
    assert "CAST(? AS VARCHAR(400)) AS benchmark" in sql
    assert "SELECT ?" not in sql


@pytest.mark.asyncio
async def test_projection_skips_unprojectable_and_keeps_none() -> None:
    repo = Db2ModelRegistryRepository()
    assert repo._project_observation("context_window", "128000") == (True, 128000)
    assert repo._project_observation("display_name", None) == (True, None)
    assert repo._project_observation("context_window", "not-a-number") == (False, None)
    assert repo._project_observation("unknown_field", "x") == (False, None)


class MergeCursor(ScriptedCursor):
    """Replays the ``merge_fields`` flow: existence row, observations, merged row.

    ``observations`` are the ``(field, value)`` pairs the field-obs SELECT
    returns — the stub replays what the caller's binds select; it does not
    evaluate the SQL's own ``source`` filter (the filter and its bind are
    asserted separately). ``exists=False`` queues no rows, so the existence
    check finds nothing and the flow stops after it.
    """

    def __init__(self, observations: list[tuple[str, Any]], *, exists: bool = True) -> None:
        rows: list[tuple[tuple[tuple[str, ...], ...], tuple[Any, ...]]] = []
        if exists:
            rows.append(((("PROVIDER",),), ("openai",)))
            rows.append((_MERGED_ROW_DESCRIPTION, _MERGED_ROW))
        super().__init__(rows=rows)
        self._observations = list(observations)

    async def execute(self, sql: str, params: Any = None) -> None:
        await super().execute(sql, params)
        if sql.upper().startswith("SELECT FIELD, VALUE FROM MODEL_REGISTRY_FIELD_OBS"):
            # ``_fetch_all_dicts`` maps the replayed rows through the cursor
            # description, so the observation SELECT carries its own names.
            self.description = (("FIELD",), ("VALUE",))

    async def fetchall(self) -> list[Any]:
        return [(field, value) for field, value in self._observations]


@pytest.mark.asyncio
async def test_merge_fields_returns_none_when_the_model_row_is_absent() -> None:
    cursor = MergeCursor([], exists=False)
    assert await Db2ModelRegistryRepository().merge_fields(_tx(cursor), "ghost", "nope") is None
    sqls = _sqls(cursor)
    # An observation never creates a model: the existence check is the only
    # statement — no observation read, no projection update, no final read.
    assert len(sqls) == 1
    assert sqls[0].startswith("SELECT provider FROM model_registry")


@pytest.mark.asyncio
async def test_merge_fields_projects_observations_in_sorted_column_order() -> None:
    cursor = MergeCursor([("display_name", "GPT X Renamed"), ("context_window", "128000")])
    merged = await Db2ModelRegistryRepository().merge_fields(_tx(cursor), "openai", "gpt-x")
    sqls = _sqls(cursor)
    obs_sql = sqls[1]
    assert obs_sql.startswith("SELECT field, value FROM model_registry_field_obs")
    assert "source = ?" not in obs_sql  # no filter when authoritative_source is None
    # The projection UPDATE assigns the columns in sorted order and binds the
    # values in that same order, then keys on (provider, model_id).
    update_sql, update_params = cursor.executed[2]
    assert update_sql == (
        "UPDATE model_registry SET context_window = ?, display_name = ? " "WHERE provider = ? AND model_id = ?"
    )
    assert update_params == (128000, "GPT X Renamed", "openai", "gpt-x")
    assert merged is not None
    assert merged.context_window == 128000


@pytest.mark.asyncio
async def test_merge_fields_restricts_projection_to_the_authoritative_source() -> None:
    """Refreshing one upstream must not restamp a field owned by another."""
    cursor = MergeCursor([("context_window", "64000")])
    merged = await Db2ModelRegistryRepository().merge_fields(
        _tx(cursor), "openai", "gpt-x", authoritative_source="upstream-a"
    )
    obs_sql, obs_params = cursor.executed[1]
    assert "AND source = ?" in obs_sql
    assert obs_params == ("openai", "gpt-x", "upstream-a")
    # Only the authoritative observation is projected (the stub replays the
    # single row the filtered SELECT returns).
    update_sql, update_params = cursor.executed[2]
    assert update_sql == "UPDATE model_registry SET context_window = ? WHERE provider = ? AND model_id = ?"
    assert update_params == (64000, "openai", "gpt-x")
    assert merged is not None


@pytest.mark.asyncio
async def test_merge_fields_applies_a_known_unknown_as_null_not_zero() -> None:
    cursor = MergeCursor([("max_output_tokens", None)])
    await Db2ModelRegistryRepository().merge_fields(_tx(cursor), "openai", "gpt-x")
    update_sql, update_params = cursor.executed[2]
    assert "max_output_tokens = ?" in update_sql
    assert update_params == (None, "openai", "gpt-x")


@pytest.mark.asyncio
async def test_merge_fields_skips_malformed_and_unknown_fields_without_updating() -> None:
    cursor = MergeCursor([("context_window", "not-a-number"), ("unknown_field", "x")])
    merged = await Db2ModelRegistryRepository().merge_fields(_tx(cursor), "openai", "gpt-x")
    sqls = _sqls(cursor)
    # Nothing projectable: no UPDATE is generated at all; the final read still
    # runs and returns the untouched row.
    assert not any(sql.startswith("UPDATE model_registry") for sql in sqls)
    assert len(sqls) == 3  # existence check, observation read, final read
    assert merged is not None
    assert merged.context_window == 128000


# ── curated routing ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_curated_routing_get_uses_fetch_first_not_limit() -> None:
    cursor = ScriptedCursor()
    assert await Db2ModelRegistryRepository().curated_routing_get(_tx(cursor)) is None
    sql = _sqls(cursor)[0]
    assert "FETCH FIRST 1 ROW ONLY" in sql
    assert "LIMIT" not in sql.upper()
    assert "version < ?" in sql  # the sentinel row is filtered out


@pytest.mark.asyncio
async def test_curated_routing_replace_locks_the_sentinel_then_allocates() -> None:
    cursor = ScriptedCursor(
        rows=[
            ((("VERSION",),), (2_147_483_647,)),  # sentinel lock row
            ((("MAX",),), (4,)),  # MAX(version)
            ((("VERSION",), ("RULES",), ("NOTE",), ("CREATED_AT",)), (5, "[]", None, "2026-12-09T00:00:00")),
        ]
    )
    result = await Db2ModelRegistryRepository().curated_routing_replace(
        _tx(cursor), rules=[{"task_type": "code"}], note="n"
    )
    sqls = _sqls(cursor)
    assert sqls[0].startswith("SELECT version FROM curated_routing WHERE version = ?") and "FOR UPDATE" in sqls[0]
    assert "MAX(version)" in sqls[1]
    assert sqls[2].startswith("INSERT INTO curated_routing (version, rules, note")
    assert "CURRENT TIMESTAMP" in sqls[2]
    assert isinstance(result, CuratedRouting)
    assert result.version == 5
    # The re-read row carries the payload this writer inserted; the stub
    # replays the sentinel row's stored text, so assert the parsed shape.
    assert isinstance(result.rules, tuple)


@pytest.mark.asyncio
async def test_curated_routing_payload_is_a_json_object_and_rejects_non_mappings() -> None:
    repo = Db2ModelRegistryRepository()
    payload = repo._curated_routing_payload([{"task_type": "chat", "weight": 0.25}])
    # Db2's JSON2BSON CHECK only accepts a JSON object, so the rule list is
    # stored under a "rules" key and unwrapped on read.
    assert json.loads(payload) == {"rules": [{"task_type": "chat", "weight": 0.25}]}
    assert repo._rules_from_payload(payload) == ({"task_type": "chat", "weight": 0.25},)
    assert repo._rules_from_payload("[]") == ()  # legacy bare array still reads
    assert repo._curated_routing_payload([]) == '{"rules":[]}'
    with pytest.raises(ValueError):
        repo._curated_routing_payload(["not-a-rule"])


# ── sync log, health, export ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_sync_log_append_binds_a_binary_id_and_coalesces_the_timestamp() -> None:
    cursor = ScriptedCursor()
    await Db2ModelRegistryRepository().sync_log_append(
        _tx(cursor),
        SyncLogEntry(
            provider="openai",
            models_found=1,
            models_added=1,
            models_updated=0,
            models_deprecated=0,
            error=None,
            duration_ms=5,
            synced_at="2026-12-09T00:00:00+00:00",
        ),
    )
    sql, params = cursor.executed[0]
    assert sql.startswith("INSERT INTO model_registry_sync_log")
    assert "COALESCE(?, CURRENT TIMESTAMP)" in sql
    assert isinstance(params[0], bytes) and len(params[0]) == 16


@pytest.mark.asyncio
async def test_health_read_counts_models_and_treats_zero_as_priced() -> None:
    class CountCursor(ScriptedCursor):
        """Replays scripted ``(description, row)`` pairs like the base cursor."""

        async def execute(self, sql: str, params: Any = None) -> None:
            await super().execute(sql, params)
            upper = sql.upper()
            if upper.startswith("SELECT COUNT(*)"):
                self.rows.append(((("TOTAL",), ("PRICED",)), (3, 1)))
            elif "MAX(VERSION)" in upper:
                self.rows.append(((("VERSION",),), (2,)))
            else:
                self.rows.append(((("SYNCED_AT",),), (None,)))

    cursor = CountCursor()
    health = await Db2ModelRegistryRepository().health_read(_tx(cursor))
    assert isinstance(health, ModelRegistryHealth)
    assert health.backend == "db2"
    assert health.model_count == 3
    assert health.priced_count == 1
    assert health.unpriced_count == 2
    assert health.curated_version == 2


@pytest.mark.asyncio
async def test_health_read_excludes_the_sentinel_version_row() -> None:
    cursor = ScriptedCursor()
    await Db2ModelRegistryRepository().health_read(_tx(cursor))
    sqls = _sqls(cursor)
    assert "version < ?" in sqls[1]  # MAX(version) filters the high-water lock row


@pytest.mark.asyncio
async def test_health_write_merges_on_backend() -> None:
    cursor = ScriptedCursor()
    await Db2ModelRegistryRepository().health_write(
        _tx(cursor),
        ModelRegistryHealth(
            backend="db2",
            model_count=1,
            priced_count=1,
            unpriced_count=0,
            curated_version=1,
            last_sync_at="2026-12-09T00:00:00+00:00",
        ),
    )
    sql = _sqls(cursor)[0]
    assert sql.startswith("MERGE INTO model_registry_health")
    assert "ON (tgt.backend = src.backend)" in sql
    assert "FROM SYSIBM.SYSDUMMY1" in sql
    # The source bind is typed (SQL0418N rejects an untyped marker in a
    # select list at prepare time); the counter markers take their type from
    # their assignment targets and stay untyped.
    assert "CAST(? AS VARCHAR(50)) AS backend" in sql
    assert "SELECT ?" not in sql


@pytest.mark.asyncio
async def test_export_snapshot_is_sorted_canonical_and_digests_to_itself() -> None:
    class ExportCursor(ScriptedCursor):
        def __init__(self) -> None:
            super().__init__()
            self._pending: list[tuple[tuple[tuple[str, ...], ...], tuple[Any, ...]]] = []

        async def execute(self, sql: str, params: Any = None) -> None:
            await super().execute(sql, params)
            upper = sql.upper()
            if upper.startswith("SELECT PROVIDER, MODEL_ID, DISPLAY_NAME"):
                self.description = (
                    ("PROVIDER",),
                    ("MODEL_ID",),
                    ("DISPLAY_NAME",),
                    ("FAMILY",),
                    ("CONTEXT_WINDOW",),
                    ("MAX_OUTPUT_TOKENS",),
                    ("CAPABILITIES",),
                    ("PRICE_IN",),
                    ("PRICE_OUT",),
                    ("PRICE_CACHED",),
                    ("PRICING_MODEL",),
                    ("BAND",),
                    ("AVAILABLE",),
                    ("DEPRECATED",),
                    ("ARENA_SCORE",),
                )
                self._pending = [
                    (
                        "openai",
                        "gpt-x",
                        "GPT X",
                        "gpt",
                        128000,
                        16384,
                        json.dumps(["chat"]),
                        2.0,
                        8.0,
                        None,
                        "payg",
                        "standard",
                        1,
                        0,
                        None,
                    ),
                ]
            elif upper.startswith("SELECT PROVIDER, MODEL_ID, PRICING_MODEL"):
                self.description = (
                    ("PROVIDER",),
                    ("MODEL_ID",),
                    ("PRICING_MODEL",),
                    ("BAND",),
                    ("PRICE_IN",),
                    ("PRICE_OUT",),
                    ("PRICE_CACHED",),
                )
                self._pending = [("openai", "gpt-x", "payg", "standard", 2.0, 8.0, None)]
            elif upper.startswith("SELECT PROVIDER, MODEL_ID, BENCHMARK"):
                self.description = (("PROVIDER",), ("MODEL_ID",), ("BENCHMARK",), ("SCORE",))
                self._pending = [("openai", "gpt-x", "mmlu", 0.87)]
            elif "MAX(VERSION)" in upper:
                self.description = (("VERSION",),)
                self.rows.append(((("VERSION",),), (1,)))
            else:
                self.description = (("VERSION",),)
                self._pending = []

        async def fetchall(self) -> list[Any]:
            rows = self._pending
            self._pending = []
            return rows

        async def fetchone(self) -> Any:
            if not self.rows:
                return None
            self.description, row = self.rows.pop(0)
            return row

    cursor = ExportCursor()
    repo = Db2ModelRegistryRepository()
    snapshot = await repo.export_snapshot(_tx(cursor))
    assert snapshot["curated_version"] == 1
    assert snapshot["models"][0]["price_in"] == "2"
    assert snapshot["models"][0]["price_cached"] is None
    digest = await repo.snapshot_digest(_tx(cursor))
    assert digest == model_registry_snapshot_digest(snapshot)


# ── migrations on disk ───────────────────────────────────────────────────────


def test_db2_phase2_migrations_exist_and_are_additive() -> None:
    for path in (_MIGRATION_0073, _MIGRATION_0074):
        assert path.is_file(), f"missing Db2 phase-2 migration: {path}"
        sql = path.read_text(encoding="utf-8")
        assert "--#SET TERMINATOR @" in sql, f"{path.name} must use the @ terminator"
        lowered = sql.lower()
        for forbidden in ("drop table", "truncate table"):
            assert forbidden not in lowered, f"{path.name} must stay additive ({forbidden})"


def test_db2_phase2_migrations_create_every_contract_table() -> None:
    required = (
        "model_prices",
        "model_registry_field_obs",
        "model_benchmarks",
        "curated_routing",
        "model_registry_health",
    )
    combined = (_MIGRATION_0073.read_text(encoding="utf-8") + _MIGRATION_0074.read_text(encoding="utf-8")).lower()
    for table in required:
        assert f"create table {table}" in combined or f"create table if not exists {table}" in combined, table


def test_write_path_class_is_importable() -> None:
    assert _Db2RegistryWritePath.update_model_row
    assert _Db2RegistryWritePath.insert_model_row
    assert (
        _Db2RegistryWritePath.mirrors_standard_band(
            None, PriceBand(provider="p", model_id="m", pricing_model="payg", band="standard", price_in=1.0)
        )
        is False
    )
