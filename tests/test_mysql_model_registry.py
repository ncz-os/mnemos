"""Hermetic tests for mnemos/persistence/mysql_model_registry.py.

Never connect to a live database or network. Every repository call runs
against a small in-memory fake reached through a monkeypatched ``_mysql_tx``,
and the only filesystem writes are JSON snapshots under ``tmp_path``.
"""

from __future__ import annotations

import json
import re
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import (
    CuratedRouting,
    FieldObservation,
    ModelFilter,
    ModelRecord,
    PriceBand,
    SyncLogEntry,
    canonical_registry_number,
    model_registry_snapshot_digest,
)
from mnemos.persistence.mysql_model_registry import (
    MariadbModelRegistryRepository,
    MysqlModelRegistryRepository,
    _mysql_boolean,
    _mysql_capabilities,
)
from mnemos.persistence import mysql as mysql_module

MODEL = ModelRecord(
    provider="openai",
    model_id="gpt-phase2",
    display_name="GPT Phase 2",
    family="gpt-5",
    context_window=128000,
    max_output_tokens=16384,
    capabilities=("chat", "vision"),
)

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


def _selected_columns(sql: str) -> list[str]:
    flat = " ".join(sql.split()).lower()
    body = flat.split("select", 1)[1].split(" from ", 1)[0]
    found: list[tuple[int, str]] = []
    for column in _KNOWN_COLUMNS:
        position = body.find(column)
        if position >= 0:
            found.append((position, column))
    return [column for _, column in sorted(found)]


class _FakeCursor:
    def __init__(self, fake: "_FakeDB") -> None:
        self._fake = fake

    async def __aenter__(self) -> "_FakeCursor":
        return self

    async def __aexit__(self, *exc: Any) -> bool:
        return False

    async def execute(self, sql: str, params: Any = ()) -> int:
        flat = re.sub(r"\s+", " ", sql).strip()
        self._fake.executed.append((flat, tuple(params or ())))
        self._fake.pending = (sql, tuple(params or ()))
        self._fake.apply_write(sql, tuple(params or ()))
        return 1

    async def fetchone(self) -> Any:
        return self._fake.answer_one()

    async def fetchall(self) -> Any:
        return self._fake.answer_all()

    @property
    def description(self) -> list[tuple[str, ...]]:
        sql = self._fake.pending[0] if self._fake.pending else ""
        flat = " ".join(sql.split()).lower()
        if flat.startswith("select"):
            return [(column, "") for column in _selected_columns(sql)]
        return []


class _FakeConn:
    def __init__(self, fake: "_FakeDB") -> None:
        self._fake = fake

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._fake)


class _FakeDB:
    """In-memory replay of the model-registry tables."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.pending: tuple[str, tuple[Any, ...]] = ("", ())
        self.models: dict[tuple[str, str], dict[str, Any]] = {}
        self.prices: list[dict[str, Any]] = []
        self.obs: list[dict[str, Any]] = []
        self.benchmarks: list[dict[str, Any]] = []
        self.curated: dict[int, dict[str, Any]] = {0: {"version": 0, "rules": "[]", "note": None}}
        self.sync_log: list[dict[str, Any]] = []
        self.health: dict[str, tuple[Any, ...]] = {}
        self.conn = _FakeConn(self)

    # ── writes ──

    def apply_write(self, sql: str, params: tuple[Any, ...]) -> None:
        flat = " ".join(sql.split()).upper()
        if flat.startswith("INSERT INTO MODEL_REGISTRY_SYNC_LOG"):
            self.sync_log.append({"provider": params[0], "synced_at": params[1]})
        elif flat.startswith("INSERT INTO MODEL_REGISTRY_HEALTH"):
            self.health[params[0]] = tuple(params)
        elif flat.startswith("INSERT INTO MODEL_REGISTRY_FIELD_OBS"):
            self.obs.append(
                {
                    "provider": params[0],
                    "model_id": params[1],
                    "field": params[2],
                    "value": params[3],
                    "source": params[4],
                    "fetched_at": params[5],
                }
            )
        elif flat.startswith("INSERT INTO MODEL_BENCHMARKS"):
            self.benchmarks.append(
                {
                    "provider": params[0],
                    "model_id": params[1],
                    "benchmark": params[2],
                    "score": params[3],
                    "source": params[4],
                    "fetched_at": params[5],
                }
            )
        elif flat.startswith("INSERT INTO MODEL_PRICES"):
            self.prices.append(
                {
                    "provider": params[0],
                    "model_id": params[1],
                    "pricing_model": params[2],
                    "band": params[3],
                    "price_in": params[4],
                    "price_out": params[5],
                    "price_cached": params[6],
                    "observed_at": params[7],
                }
            )
        elif flat.startswith("INSERT INTO CURATED_ROUTING"):
            if not params:
                self.curated.setdefault(0, {"version": 0, "rules": "[]", "note": None})
            else:
                version = params[0]
                self.curated[version] = {"version": version, "rules": params[1], "note": params[2]}
        elif flat.startswith("INSERT INTO MODEL_REGISTRY ") and "ALIAS_OF = VALUES(ALIAS_OF)" in flat:
            provider, alias, _display, _caps, target = params
            self.models[(provider, alias)] = {
                "provider": provider,
                "model_id": alias,
                "display_name": alias,
                "family": None,
                "context_window": None,
                "max_output_tokens": None,
                "capabilities": "[]",
                "price_in": None,
                "price_out": None,
                "price_cached": None,
                "price_updated_at": None,
                "pricing_model": "unknown",
                "band": "standard",
                "available": 1,
                "deprecated": 0,
                "alias_of": target,
            }
        elif flat.startswith("INSERT INTO MODEL_REGISTRY"):
            provider, model_id = params[0], params[1]
            if (provider, model_id) not in self.models:
                self.models[(provider, model_id)] = {
                    "provider": provider,
                    "model_id": model_id,
                    "display_name": params[2],
                    "family": params[3],
                    "context_window": params[5],
                    "max_output_tokens": params[6],
                    "capabilities": params[4],
                    "price_in": None,
                    "price_out": None,
                    "price_cached": None,
                    "price_updated_at": None,
                    "pricing_model": params[7],
                    "band": params[8],
                    "available": params[9],
                    "deprecated": params[10],
                    "alias_of": params[11],
                }
        elif flat.startswith("UPDATE MODEL_REGISTRY SET DISPLAY_NAME"):
            row = self.models.get((params[-2], params[-1]))
            if row is not None:
                row.update(
                    {
                        "display_name": params[0],
                        "family": params[1],
                        "capabilities": params[2],
                        "available": params[5],
                        "deprecated": params[6],
                    }
                )
                if params[3] is not None:
                    row["context_window"] = params[3]
                if params[4] is not None:
                    row["max_output_tokens"] = params[4]
                if params[7] is not None:
                    row["alias_of"] = params[7]
        elif flat.startswith("UPDATE MODEL_REGISTRY SET PRICE_IN"):
            row = self.models.get((params[-2], params[-1]))
            if row is not None:
                row.update(
                    {
                        "price_in": params[0],
                        "price_out": params[1],
                        "price_cached": params[2],
                        "price_updated_at": params[3],
                        "pricing_model": params[4],
                        "band": params[5],
                    }
                )
        elif flat.startswith("UPDATE MODEL_REGISTRY SET ") and "WHERE PROVIDER" in flat:
            row = self.models.get((params[-2], params[-1]))
            if row is not None:
                columns = [c.strip() for c in sql.split("SET", 1)[1].split("WHERE")[0].split(",")]
                for assignment, value in zip(columns, params):
                    row[assignment.split("=")[0].strip().lower()] = value

    # ── reads ──

    def _tuples(self, rows: list[dict[str, Any]], sql: str) -> list[tuple[Any, ...]]:
        columns = _selected_columns(sql)
        return [tuple(row.get(column) for column in columns) for row in rows]

    def answer_one(self) -> Any:
        sql, params = self.pending
        flat = " ".join(sql.split()).lower()
        if "from curated_routing where version = 0" in flat:
            return (0,) if 0 in self.curated else None
        if "from curated_routing where version = %s" in flat:
            row = self.curated.get(params[0])
            if row is None:
                return None
            return (row["version"], row["rules"], row["note"], "2026-01-01T00:00:00")
        if "version >= 1 order by version desc limit 1" in flat:
            layers = [v for v in self.curated if v >= 1]
            if not layers:
                return None
            row = self.curated[max(layers)]
            return (row["version"], row["rules"], row["note"], "2026-01-01T00:00:00")
        if "from curated_routing order by version desc limit 1" in flat:
            if not self.curated:
                return None
            row = self.curated[max(self.curated)]
            return (row["version"],)
        if "max(version) from curated_routing" in flat:
            return (max(self.curated),) if self.curated else (None,)
        if "count(*) from model_registry where alias_of is null" in flat:
            rows = [r for r in self.models.values() if r.get("alias_of") is None]
            if "price_in is not null" in flat:
                # Mirror the repository's priced predicate: a model is priced
                # when ANY of the three price columns carries a value. The fake
                # reads the AND/OR connective from the issued SQL so a defect
                # that flips it changes the count.
                if " and price_out is not null" in flat:
                    rows = [
                        r
                        for r in rows
                        if r.get("price_in") is not None
                        and r.get("price_out") is not None
                        and r.get("price_cached") is not None
                    ]
                else:
                    rows = [
                        r
                        for r in rows
                        if r.get("price_in") is not None
                        or r.get("price_out") is not None
                        or r.get("price_cached") is not None
                    ]
            return (len(rows),)
        if "max(synced_at) from model_registry_sync_log" in flat:
            stamps = [r["synced_at"] for r in self.sync_log if r["synced_at"] is not None]
            return (max(stamps),) if stamps else (None,)
        if "from model_registry where provider = %s and model_id = %s" in flat:
            row = self.models.get((params[0], params[1]))
            if row is None:
                return None
            columns = _selected_columns(sql)
            return tuple(row.get(column) for column in columns)
        return None

    def answer_all(self) -> Any:
        sql, params = self.pending
        flat = " ".join(sql.split()).lower()
        if "from model_registry where" in flat and "alias_of is null" in flat and "from model_prices" not in flat:
            rows = [r for r in self.models.values() if r.get("alias_of") is None]
            queue = list(params)
            provider_value = queue.pop(0) if "provider = %s" in flat else None
            family_value = queue.pop(0) if "family = %s" in flat else None
            available_value = queue.pop(0) if "available = %s" in flat else None
            deprecated_value = queue.pop(0) if "deprecated = %s" in flat else None
            if "provider = %s" in flat:
                rows = [r for r in rows if r.get("provider") == provider_value]
            if "family = %s" in flat:
                rows = [r for r in rows if r.get("family") == family_value]
            if "available = %s" in flat:
                rows = [r for r in rows if r.get("available") == available_value]
            if "deprecated = %s" in flat:
                rows = [r for r in rows if r.get("deprecated") == deprecated_value]
            if "price_in is not null" in flat and "not (price_in is not null" not in flat:
                # Same connective rule as the health count above: the fake
                # replays the issued predicate instead of assuming OR.
                if " or price_out is not null" in flat:
                    rows = [
                        r
                        for r in rows
                        if r.get("price_in") is not None
                        or r.get("price_out") is not None
                        or r.get("price_cached") is not None
                    ]
                else:
                    rows = [
                        r
                        for r in rows
                        if r.get("price_in") is not None
                        and r.get("price_out") is not None
                        and r.get("price_cached") is not None
                    ]
            if "not (price_in is not null" in flat:
                if " or price_out is not null" in flat:
                    rows = [
                        r
                        for r in rows
                        if r.get("price_in") is None and r.get("price_out") is None and r.get("price_cached") is None
                    ]
                else:
                    rows = [
                        r
                        for r in rows
                        if r.get("price_in") is None or r.get("price_out") is None or r.get("price_cached") is None
                    ]
            return self._tuples(rows, sql)
        if "from model_registry where provider = %s for update" in flat:
            rows = [r for r in self.models.values() if r.get("provider") == params[0]]
            return self._tuples(rows, sql)
        if "from model_prices" in flat:
            if len(params) >= 2:
                rows = [p for p in self.prices if (p["provider"], p["model_id"]) == (params[0], params[1])]
            else:
                rows = list(self.prices)
            return self._tuples(rows, sql)
        if "from model_benchmarks" in flat:
            return self._tuples(list(self.benchmarks), sql)
        if "from model_registry_field_obs" in flat:
            rows = [o for o in self.obs if (o["provider"], o["model_id"]) == (params[0], params[1])]
            if "and source = %s" in flat:
                rows = [o for o in rows if o["source"] == params[2]]
            return self._tuples(rows, sql)
        return []


@pytest.fixture()
def db(monkeypatch: pytest.MonkeyPatch) -> _FakeDB:
    fake = _FakeDB()
    monkeypatch.setattr(mysql_module, "_mysql_tx", lambda _tx: SimpleNamespace(conn=fake.conn))
    return fake


def _repo() -> MysqlModelRegistryRepository:
    return MysqlModelRegistryRepository()


def _sql(db: _FakeDB, needle: str) -> tuple[str, tuple[Any, ...]]:
    for sql, params in db.executed:
        if needle.lower() in sql.lower():
            return sql, params
    raise AssertionError(f"no statement contained {needle!r}")


# ── validation ─────────────────────────────────────────────────────────────


def test_band_and_pricing_model_validation() -> None:
    assert MysqlModelRegistryRepository._validate_band("standard") == "standard"
    assert MysqlModelRegistryRepository._validate_pricing_model("payg") == "payg"
    with pytest.raises(ValueError, match="band"):
        MysqlModelRegistryRepository._validate_band("surge")
    with pytest.raises(ValueError, match="pricing_model"):
        MysqlModelRegistryRepository._validate_pricing_model("usage")


def test_price_range_refuses_each_column_before_any_write() -> None:
    with pytest.raises(ValueError, match="100000000000000"):
        MysqlModelRegistryRepository._validate_price_range([10**14], [])
    with pytest.raises(ValueError, match="1000000"):
        MysqlModelRegistryRepository._validate_price_range([], [10**6])
    # Seven decimals round: just inside the mirror column passes, the
    # boundary rounds up into an overflow and is refused.
    MysqlModelRegistryRepository._validate_price_range([], [999999.9999994])
    with pytest.raises(ValueError, match="1000000"):
        MysqlModelRegistryRepository._validate_price_range([], [999999.9999996])
    with pytest.raises(ValueError, match="100000000000000"):
        MysqlModelRegistryRepository._validate_price_range(["not-a-number"], [])


def test_helpers_normalise_booleans_capabilities_and_alias_keys() -> None:
    repo = _repo()
    assert _mysql_boolean(None) == 0
    assert _mysql_boolean(True) == 1
    assert _mysql_boolean("True") == 1
    assert _mysql_boolean("no") == 0
    assert _mysql_capabilities(None) == ()
    assert _mysql_capabilities(b'["a"]') == ("a",)
    assert _mysql_capabilities("broken{") == ()
    assert _mysql_capabilities(["x", 1]) == ("x", "1")
    assert repo._normalise_alias_candidate("GPT-4o Mini") == "gpt4omini"


def test_coerce_field_value_keeps_none_and_reports_bad_numerics() -> None:
    repo = _repo()
    assert repo._coerce_field_value("context_window", None) is None
    assert repo._coerce_field_value("context_window", "128000") == 128000
    assert repo._coerce_field_value("arena_score", "9.5") == 9.5
    assert repo._coerce_field_value("display_name", "GPT") == "GPT"
    with pytest.raises(Exception, match="arena_score"):
        repo._coerce_field_value("arena_score", "nine")


# ── models ─────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_upsert_model_insert_reports_true_and_skips_legacy_columns(db: _FakeDB) -> None:
    created = await _repo().upsert_model(SimpleNamespace(), MODEL)
    assert created is True
    sql, params = _sql(db, "insert into model_registry")
    assert "price_in" not in sql and "price_out" not in sql and "price_cached" not in sql
    assert "%s" in sql and "?" not in sql and "returning" not in sql.lower()
    row = db.models[("openai", "gpt-phase2")]
    assert row["display_name"] == "GPT Phase 2"
    assert json.loads(row["capabilities"]) == ["chat", "vision"]
    assert row["price_in"] is None


@pytest.mark.asyncio
async def test_upsert_model_update_reports_false_and_preserves_alias_and_prices(db: _FakeDB) -> None:
    await _repo().upsert_model(SimpleNamespace(), MODEL)
    db.models[("openai", "gpt-phase2")]["alias_of"] = "gpt-target"
    db.models[("openai", "gpt-phase2")]["price_in"] = 2.5
    created = await _repo().upsert_model(SimpleNamespace(), replace(MODEL, display_name="New name"))
    assert created is False
    sql, _ = _sql(db, "update model_registry set display_name")
    assert "price_in" not in sql
    row = db.models[("openai", "gpt-phase2")]
    assert row["display_name"] == "New name"
    assert row["alias_of"] == "gpt-target"
    assert row["price_in"] == 2.5


@pytest.mark.asyncio
async def test_upsert_model_rejects_bad_pricing_model_even_after_probe(db: _FakeDB) -> None:
    with pytest.raises(ValueError, match="pricing_model"):
        await _repo().upsert_model(SimpleNamespace(), replace(MODEL, pricing_model="usage"))
    # The existence probe runs before validation, so one SELECT is recorded
    # but no INSERT ever follows it.
    assert len(db.executed) == 1
    assert not any("insert into model_registry" in sql.lower() for sql, _ in db.executed)


@pytest.mark.asyncio
async def test_list_models_excludes_aliases_and_filters_capability_in_python(db: _FakeDB) -> None:
    repo = _repo()
    await repo.upsert_model(SimpleNamespace(), MODEL)
    await repo.upsert_model(SimpleNamespace(), replace(MODEL, model_id="gpt-text", capabilities=("chat",)))
    await repo.set_alias(SimpleNamespace(), "openai", "gpt-alias", "gpt-phase2")
    models = await repo.list_models(SimpleNamespace())
    assert {m.model_id for m in models} == {"gpt-phase2", "gpt-text"}
    chat = await repo.list_models(SimpleNamespace(), ModelFilter(capability="vision"))
    assert [m.model_id for m in chat] == ["gpt-phase2"]
    list_sql, _ = _sql(db, "alias_of is null")
    assert "alias_of is null" in list_sql.lower()


@pytest.mark.asyncio
async def test_list_models_binds_provider_and_priced_filters(db: _FakeDB) -> None:
    repo = _repo()
    await repo.upsert_model(SimpleNamespace(), MODEL)
    await repo.upsert_model(SimpleNamespace(), replace(MODEL, provider="other", model_id="m2"))
    await repo.upsert_price(
        SimpleNamespace(),
        PriceBand(
            provider="openai",
            model_id="gpt-phase2",
            pricing_model="payg",
            band="standard",
            price_in=1.0,
        ),
    )
    models = await repo.list_models(SimpleNamespace(), ModelFilter(provider="openai", available=True))
    assert [m.model_id for m in models] == ["gpt-phase2"]
    list_sql, list_params = _sql(db, "alias_of is null")
    assert "provider = %s" in list_sql.lower()
    assert "available = %s" in list_sql.lower()
    assert list_params[0] == "openai"
    priced = await repo.list_models(SimpleNamespace(), ModelFilter(priced=True))
    assert [m.model_id for m in priced] == ["gpt-phase2"]
    unpriced = await repo.list_models(SimpleNamespace(), ModelFilter(priced=False))
    assert [m.model_id for m in unpriced] == ["m2"]
    priced_sql, _ = _sql(db, "price_in is not null")
    assert "price_out is not null" in priced_sql.lower()


@pytest.mark.asyncio
async def test_get_model_round_trip_and_missing(db: _FakeDB) -> None:
    repo = _repo()
    assert await repo.get_model(SimpleNamespace(), "openai", "nope") is None
    await repo.upsert_model(SimpleNamespace(), MODEL)
    found = await repo.get_model(SimpleNamespace(), "openai", "gpt-phase2")
    assert found is not None
    assert found.display_name == "GPT Phase 2"
    assert found.context_window == 128000
    assert found.capabilities == ("chat", "vision")
    assert found.price_in is None


# ── aliases ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_alias_self_pointer_and_missing_target_are_rejected(db: _FakeDB) -> None:
    repo = _repo()
    with pytest.raises(ValueError, match="itself"):
        await repo.set_alias(SimpleNamespace(), "openai", "same", "same")
    with pytest.raises(ValueError, match="does not exist"):
        await repo.set_alias(SimpleNamespace(), "openai", "ghost", "missing")
    assert not any("insert into model_registry" in sql.lower() for sql, _ in db.executed)


@pytest.mark.asyncio
async def test_alias_lookalike_and_chain_are_rejected(db: _FakeDB) -> None:
    repo = _repo()
    await repo.upsert_model(SimpleNamespace(), replace(MODEL, model_id="GPT-4o"))
    with pytest.raises(ValueError, match="lookalike"):
        await repo.set_alias(SimpleNamespace(), "openai", "gpt_4o", "GPT-4o")
    with pytest.raises(ValueError, match="itself"):
        await repo.set_alias(SimpleNamespace(), "openai", "GPT-4o", "GPT-4o")
    await repo.set_alias(SimpleNamespace(), "openai", "four", "GPT-4o")
    with pytest.raises(ValueError, match="one hop"):
        await repo.set_alias(SimpleNamespace(), "openai", "four-again", "four")


@pytest.mark.asyncio
async def test_alias_resolve_round_trip(db: _FakeDB) -> None:
    repo = _repo()
    assert await repo.resolve_alias(SimpleNamespace(), "openai", "unknown") is None
    await repo.upsert_model(SimpleNamespace(), MODEL)
    direct = await repo.resolve_alias(SimpleNamespace(), "openai", "gpt-phase2")
    assert direct is not None and direct.model_id == "gpt-phase2"
    await repo.set_alias(SimpleNamespace(), "openai", "latest", "gpt-phase2")
    resolved = await repo.resolve_alias(SimpleNamespace(), "openai", "latest")
    assert resolved is not None and resolved.model_id == "gpt-phase2"


# ── prices ─────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_upsert_price_mirrors_payg_over_newer_subscription(db: _FakeDB) -> None:
    repo = _repo()
    await repo.upsert_model(SimpleNamespace(), MODEL)
    await repo.upsert_price(
        SimpleNamespace(),
        PriceBand(
            provider="openai",
            model_id="gpt-phase2",
            pricing_model="subscription",
            band="standard",
            price_in=10.0,
            observed_at="2026-01-02T00:00:00",
        ),
    )
    await repo.upsert_price(
        SimpleNamespace(),
        PriceBand(
            provider="openai",
            model_id="gpt-phase2",
            pricing_model="payg",
            band="standard",
            price_in=2.5,
            observed_at="2026-01-01T00:00:00",
        ),
    )
    row = db.models[("openai", "gpt-phase2")]
    assert row["price_in"] == 2.5
    assert row["pricing_model"] == "payg"


@pytest.mark.asyncio
async def test_upsert_price_peak_band_never_touches_the_mirror(db: _FakeDB) -> None:
    repo = _repo()
    await repo.upsert_model(SimpleNamespace(), MODEL)
    await repo.upsert_price(
        SimpleNamespace(),
        PriceBand(provider="openai", model_id="gpt-phase2", pricing_model="payg", band="peak", price_in=9.0),
    )
    row = db.models[("openai", "gpt-phase2")]
    assert row["price_in"] is None
    assert not any("update model_registry set price_in" in sql.lower() for sql, _ in db.executed)


@pytest.mark.asyncio
async def test_upsert_price_overflow_and_bad_band_fail_before_any_write(db: _FakeDB) -> None:
    repo = _repo()
    with pytest.raises(ValueError, match="100000000000000"):
        await repo.upsert_price(
            SimpleNamespace(),
            PriceBand(provider="openai", model_id="gpt-phase2", pricing_model="payg", band="standard", price_in=10**14),
        )
    with pytest.raises(ValueError, match="band"):
        await repo.upsert_price(
            SimpleNamespace(),
            PriceBand(provider="openai", model_id="gpt-phase2", pricing_model="payg", band="surge", price_in=1.0),
        )
    assert db.executed == []
    assert db.prices == []


# ── observations and benchmarks ────────────────────────────────────────────


@pytest.mark.asyncio
async def test_merge_fields_projects_known_columns_and_skips_bad_values(db: _FakeDB) -> None:
    repo = _repo()
    assert await repo.merge_fields(SimpleNamespace(), "openai", "ghost") is None
    await repo.upsert_model(SimpleNamespace(), replace(MODEL, context_window=None))
    tx = SimpleNamespace()
    await repo.record_field_obs(
        tx,
        FieldObservation(
            provider="openai",
            model_id="gpt-phase2",
            field="context_window",
            value="64000",
            source="unit",
            fetched_at="2026-01-01T00:00:00",
        ),
    )
    await repo.record_field_obs(
        tx,
        FieldObservation(
            provider="openai",
            model_id="gpt-phase2",
            field="arena_score",
            value="nine",
            source="unit",
            fetched_at="2026-01-01T00:00:00",
        ),
    )
    await repo.record_field_obs(
        tx,
        FieldObservation(
            provider="openai",
            model_id="gpt-phase2",
            field="notes",
            value="hi",
            source="unit",
            fetched_at="2026-01-01T00:00:00",
        ),
    )
    merged = await repo.merge_fields(tx, "openai", "gpt-phase2")
    assert merged is not None
    assert merged.context_window == 64000
    sql, _ = _sql(db, "from model_registry_field_obs")
    assert "`field`" in sql


@pytest.mark.asyncio
async def test_upsert_benchmark_binds_every_argument(db: _FakeDB) -> None:
    await _repo().upsert_benchmark(
        SimpleNamespace(),
        provider="openai",
        model_id="gpt-phase2",
        benchmark="mmlu",
        score=0.9,
        source="unit",
        fetched_at="2026-01-01T00:00:00",
    )
    sql, params = _sql(db, "insert into model_benchmarks")
    assert params == ("openai", "gpt-phase2", "mmlu", 0.9, "unit", "2026-01-01T00:00:00")
    assert "on duplicate key update" in sql.lower()


# ── curated routing ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_curated_routing_replace_locks_sentinel_and_versions(db: _FakeDB) -> None:
    repo = _repo()
    assert await repo.curated_routing_get(SimpleNamespace()) is None
    first = await repo.curated_routing_replace(SimpleNamespace(), rules=[{"route": "a"}], note="one")
    assert first.version == 1
    assert first.rules == ({"route": "a"},)
    second = await repo.curated_routing_replace(SimpleNamespace(), rules=[{"route": "b"}])
    assert second.version == 2
    current = await repo.curated_routing_get(SimpleNamespace())
    assert current is not None and current.version == 2
    sentinel_sql, _ = _sql(db, "version = 0 limit 1 for update")
    assert "for update" in sentinel_sql.lower()
    with pytest.raises(ValueError, match="mappings"):
        await repo.curated_routing_replace(SimpleNamespace(), rules=["nope"])  # type: ignore[list-item]


def test_curated_payload_is_a_sorted_json_array() -> None:
    text = MysqlModelRegistryRepository._curated_routing_payload([{"b": 1, "a": 2}])
    assert json.loads(text) == [{"a": 2, "b": 1}]
    assert text.startswith("[")
    with pytest.raises(ValueError, match="mappings"):
        MysqlModelRegistryRepository._curated_routing_payload(["nope"])  # type: ignore[list-item]


def test_parse_curated_row_tolerates_bytes_and_broken_json() -> None:
    row = MysqlModelRegistryRepository._parse_curated_row(
        {"version": 3, "rules": b'[{"a": 1}]', "note": None, "created_at": "2026-01-01"}
    )
    assert isinstance(row, CuratedRouting)
    assert row.rules == ({"a": 1},)
    broken = MysqlModelRegistryRepository._parse_curated_row(
        {"version": 4, "rules": "nope{", "note": "n", "created_at": "2026-01-01"}
    )
    assert broken.rules == ()


# ── sync log, export, health ───────────────────────────────────────────────


@pytest.mark.asyncio
async def test_sync_log_coalesces_a_missing_timestamp(db: _FakeDB) -> None:
    await _repo().sync_log_append(
        SimpleNamespace(),
        SyncLogEntry(
            provider="openai",
            models_found=3,
            models_added=1,
            models_updated=2,
            models_deprecated=0,
            error=None,
            duration_ms=12,
            synced_at="2026-01-01T00:00:00",
        ),
    )
    sql, params = _sql(db, "insert into model_registry_sync_log")
    assert "coalesce(%s, now(6))" in sql.lower()
    assert params[:2] == ("openai", "2026-01-01T00:00:00")


@pytest.mark.asyncio
async def test_export_snapshot_is_sorted_canonical_and_stable(tmp_path, db: _FakeDB) -> None:
    repo = _repo()
    await repo.upsert_model(SimpleNamespace(), replace(MODEL, provider="b-prov", model_id="m2"))
    await repo.upsert_model(SimpleNamespace(), replace(MODEL, provider="a-prov", model_id="m1"))
    await repo.upsert_price(
        SimpleNamespace(),
        PriceBand(provider="a-prov", model_id="m1", pricing_model="payg", band="standard", price_in=2.5),
    )
    await repo.set_alias(SimpleNamespace(), "a-prov", "alias", "m1")
    snapshot = await repo.export_snapshot(SimpleNamespace())
    assert [m["model_id"] for m in snapshot["models"]] == ["m1", "m2"]
    assert all(m["alias_of"] is None for m in snapshot["models"])
    assert snapshot["prices"][0]["price_in"] == canonical_registry_number(2.5)
    assert snapshot["curated_version"] == 0
    digest = await repo.snapshot_digest(SimpleNamespace())
    assert digest == model_registry_snapshot_digest(snapshot)
    out = tmp_path / "snapshot.json"
    out.write_text(json.dumps(snapshot, sort_keys=True), encoding="utf-8")
    assert json.loads(out.read_text(encoding="utf-8")) == snapshot


@pytest.mark.asyncio
async def test_health_counts_models_not_aliases_and_zero_counts_as_priced(db: _FakeDB) -> None:
    repo = _repo()
    await repo.upsert_model(SimpleNamespace(), MODEL)
    await repo.upsert_price(
        SimpleNamespace(),
        PriceBand(
            provider="openai",
            model_id="gpt-phase2",
            pricing_model="local",
            band="standard",
            price_in=0.0,
            price_out=0.0,
            price_cached=0.0,
        ),
    )
    await repo.set_alias(SimpleNamespace(), "openai", "alias", "gpt-phase2")
    health = await repo.health_read(SimpleNamespace())
    assert health.backend == "mysql"
    assert (health.model_count, health.priced_count, health.unpriced_count) == (1, 1, 0)
    await repo.health_write(SimpleNamespace(), health)
    sql, params = _sql(db, "insert into model_registry_health")
    assert "on duplicate key update" in sql.lower()
    assert params[1:4] == (1, 1, 0)


def test_mariadb_repository_only_renames_the_backend() -> None:
    assert MariadbModelRegistryRepository.backend_name == "mariadb"
    assert issubclass(MariadbModelRegistryRepository, MysqlModelRegistryRepository)
    assert MariadbModelRegistryRepository().backend_name == "mariadb"
