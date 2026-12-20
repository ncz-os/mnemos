"""Contract suite for ``SourceIntakeRepository`` (V8-P11 job J1).

Parameterized over a factory table so every engine that implements the ABC
joins the SAME suite: add the engine factory to ``REPOSITORY_FACTORIES`` and
every contract test runs against it. Today the only arm is ``in_memory``
(``mnemos.persistence.intake``). Tests that need the in-memory implementation's
seams (injected clock, the race window hook) are in the last section and say
so; everything above that line uses only the ABC.

No network, no files, no database.
"""

from __future__ import annotations

import asyncio
import dataclasses
import math
import threading
import time
from datetime import datetime, timezone
from typing import Any

import pytest
import pytest_asyncio

from mnemos.persistence import base
from mnemos.persistence.base import (
    SOURCE_INTAKE_CAPABILITY,
    SOURCE_INTAKE_CONFIG_MAX_BYTES,
    SOURCE_INTAKE_FAILURE_COUNT_MAX,
    SOURCE_INTAKE_LIST_MAX_LIMIT,
    SOURCE_INTAKE_PRUNE_MAX_LIMIT,
    BackendCapabilityMissing,
    HashHit,
    RecordHashResult,
    SourceIntakeDuplicate,
    SourceIntakeError,
    SourceIntakeFull,
    SourceIntakeInvalid,
    SourceIntakeNotFound,
    SourceIntakePersistence,
    SourceIntakeRepository,
    SourceRecord,
    require_source_intake,
)

T0 = "2026-01-01T00:00:00.000000Z"
T1 = "2026-01-02T00:00:00.000000Z"
T2 = "2026-01-03T00:00:00.000000Z"
T3 = "2026-01-04T00:00:00.000000Z"
T_FAR_FUTURE = "2099-12-31T23:59:59.999999Z"

SOURCE_1 = "source-001"
SOURCE_2 = "source-002"
NAMESPACE = "docs"
OWNER = "alice"
CONNECTOR = "local_directory"
HASH_A = "a" * 64
HASH_B = "b" * 64
HASH_C = "c" * 64
MEM_1 = b"memory-001"
MEM_2 = b"memory-002"

RACERS = 200


def _in_memory_factory(**kwargs: Any) -> SourceIntakeRepository:
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    return InMemorySourceIntakeRepository(**kwargs)


# (arm name, make_repo(**limits)). Engine arms append here.
REPOSITORY_FACTORIES: list[tuple[str, Any]] = [("in_memory", _in_memory_factory)]


def _factory(name: str) -> Any:
    return dict(REPOSITORY_FACTORIES)[name]


@pytest_asyncio.fixture
async def make_repo(request: pytest.FixtureRequest) -> Any:
    return _factory(request.param)


@pytest_asyncio.fixture
async def repo(make_repo: Any) -> SourceIntakeRepository:
    return make_repo()


_arms = pytest.mark.parametrize("make_repo", [pytest.param(n, id=n) for n, _ in REPOSITORY_FACTORIES], indirect=True)


async def _register(repo: SourceIntakeRepository, **over: Any) -> SourceRecord:
    args: dict[str, Any] = {
        "source_id": SOURCE_1,
        "connector": CONNECTOR,
        "config": {"path": "docs", "glob": "*.md"},
        "namespace": NAMESPACE,
        "owner_id": OWNER,
        "created_at": T0,
        "enabled": True,
        "schedule_minutes": 60,
    }
    args.update(over)
    return await repo.register_source(None, **args)


async def _hash(
    repo: SourceIntakeRepository, *, h: str = HASH_A, mem: bytes = MEM_1, src: str = SOURCE_1, at: str = T0
):
    return await repo.record_hash(None, content_hash=h, memory_id=mem, source_id=src, seen_at=at)


def _race(threads: int, call: Any) -> list[Any]:
    """Run ``call()`` (a coroutine factory) from ``threads`` OS threads at once."""
    barrier = threading.Barrier(threads)
    results: list[Any] = [None] * threads

    def work(i: int) -> None:
        barrier.wait()
        try:
            results[i] = asyncio.run(call(i))
        except SourceIntakeError as exc:
            results[i] = exc

    pool = [threading.Thread(target=work, args=(i,)) for i in range(threads)]
    for t in pool:
        t.start()
    for t in pool:
        t.join()
    return results


# -- sources ------------------------------------------------------------------


@_arms
@pytest.mark.asyncio
async def test_register_get_roundtrip(repo: SourceIntakeRepository) -> None:
    rec = await _register(repo)
    assert rec.source_id == SOURCE_1
    assert rec.last_status == "registered"
    assert rec.failure_count == 0
    assert rec.last_pull_at is None and rec.last_content_hash is None and rec.last_error is None
    assert rec.created_at == T0 and rec.schedule_minutes == 60 and rec.enabled is True
    assert await repo.get_source(None, SOURCE_1) == rec
    assert await repo.get_source(None, "nope") is None


@_arms
@pytest.mark.asyncio
async def test_duplicate_register_is_typed(repo: SourceIntakeRepository) -> None:
    await _register(repo)
    with pytest.raises(SourceIntakeDuplicate):
        await _register(repo, namespace="other")
    assert (await repo.get_source(None, SOURCE_1)).namespace == NAMESPACE


@_arms
@pytest.mark.asyncio
async def test_list_order_filters_and_keyset(repo: SourceIntakeRepository) -> None:
    await _register(repo, source_id="s-b", created_at=T1, namespace="n1")
    await _register(repo, source_id="s-a", created_at=T1, namespace="n2", enabled=False)
    await _register(repo, source_id="s-c", created_at=T0, namespace="n1")
    ids = [r.source_id for r in await repo.list_sources(None)]
    assert ids == ["s-c", "s-a", "s-b"]
    assert [r.source_id for r in await repo.list_sources(None, namespace="n1")] == ["s-c", "s-b"]
    assert [r.source_id for r in await repo.list_sources(None, enabled=False)] == ["s-a"]
    assert [r.source_id for r in await repo.list_sources(None, enabled=True)] == ["s-c", "s-b"]
    assert [r.source_id for r in await repo.list_sources(None, limit=1)] == ["s-c"]
    page = await repo.list_sources(None, after=(T0, "s-c"), limit=10)
    assert [r.source_id for r in page] == ["s-a", "s-b"]
    # a registration landing before the cursor does not shift the next page
    await _register(repo, source_id="s-0", created_at=T0)
    page = await repo.list_sources(None, after=(T1, "s-a"), limit=10)
    assert [r.source_id for r in page] == ["s-b"]


@_arms
@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [0, -1, -100, SOURCE_INTAKE_LIST_MAX_LIMIT + 1, True, "5", None, 2.0])
async def test_list_limit_bounds(repo: SourceIntakeRepository, bad: Any) -> None:
    with pytest.raises(SourceIntakeInvalid):
        await repo.list_sources(None, limit=bad)


@_arms
@pytest.mark.asyncio
async def test_list_limit_ceiling_itself_is_accepted(repo: SourceIntakeRepository) -> None:
    assert await repo.list_sources(None, limit=SOURCE_INTAKE_LIST_MAX_LIMIT) == []
    assert await repo.list_sources(None, limit=1) == []


@_arms
@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [[T0, "x"], (T0,), (T0, "x", "y"), ("2026-01-01", "x"), (T0, 5), "ab"])
async def test_list_cursor_malformed(repo: SourceIntakeRepository, bad: Any) -> None:
    with pytest.raises(SourceIntakeInvalid):
        await repo.list_sources(None, after=bad)


@_arms
@pytest.mark.asyncio
async def test_set_source_enabled(repo: SourceIntakeRepository) -> None:
    await _register(repo)
    off = await repo.set_source_enabled(None, source_id=SOURCE_1, enabled=False)
    assert off.enabled is False and off.config == {"path": "docs", "glob": "*.md"}
    assert (await repo.get_source(None, SOURCE_1)).enabled is False
    on = await repo.set_source_enabled(None, source_id=SOURCE_1, enabled=True)
    assert on.enabled is True
    with pytest.raises(SourceIntakeNotFound):
        await repo.set_source_enabled(None, source_id="nope", enabled=True)
    with pytest.raises(SourceIntakeInvalid):
        await repo.set_source_enabled(None, source_id=SOURCE_1, enabled=1)  # type: ignore[arg-type]


@_arms
@pytest.mark.asyncio
async def test_delete_source_keeps_hash_rows_and_frees_capacity(make_repo: Any) -> None:
    repo = make_repo(max_sources=1)
    await _register(repo)
    await _hash(repo)
    with pytest.raises(SourceIntakeFull):
        await _register(repo, source_id=SOURCE_2)
    assert await repo.delete_source(None, SOURCE_1) is True
    assert await repo.delete_source(None, SOURCE_1) is False
    assert await repo.get_source(None, SOURCE_1) is None
    assert (await repo.hash_seen(None, content_hash=HASH_A)).source_id == SOURCE_1
    await _register(repo, source_id=SOURCE_2)


@_arms
@pytest.mark.asyncio
async def test_update_source_state(repo: SourceIntakeRepository) -> None:
    await _register(repo)
    rec = await repo.update_source_state(
        None,
        source_id=SOURCE_1,
        last_pull_at=T1,
        last_content_hash=HASH_A,
        last_status="ok",
        failure_count=0,
        last_error=None,
    )
    assert (rec.last_pull_at, rec.last_content_hash, rec.last_status) == (T1, HASH_A, "ok")
    assert await repo.get_source(None, SOURCE_1) == rec
    with pytest.raises(SourceIntakeNotFound):
        await repo.update_source_state(
            None,
            source_id="nope",
            last_pull_at=T1,
            last_content_hash=None,
            last_status="ok",
            failure_count=0,
            last_error=None,
        )
    with pytest.raises(SourceIntakeInvalid):
        await repo.update_source_state(
            None,
            source_id=SOURCE_1,
            last_pull_at=T1,
            last_content_hash=None,
            last_status="ok",
            failure_count=-1,
            last_error=None,
        )


@_arms
@pytest.mark.asyncio
async def test_record_source_failure_increments_and_keeps_hash(repo: SourceIntakeRepository) -> None:
    await _register(repo)
    await repo.update_source_state(
        None,
        source_id=SOURCE_1,
        last_pull_at=T1,
        last_content_hash=HASH_A,
        last_status="ok",
        failure_count=0,
        last_error=None,
    )
    one = await repo.record_source_failure(
        None, source_id=SOURCE_1, last_pull_at=T2, last_status="failed", last_error="timeout"
    )
    two = await repo.record_source_failure(
        None, source_id=SOURCE_1, last_pull_at=T3, last_status="failed", last_error="timeout"
    )
    assert (one.failure_count, two.failure_count) == (1, 2)
    assert two.last_content_hash == HASH_A and two.last_pull_at == T3 and two.last_error == "timeout"
    with pytest.raises(SourceIntakeNotFound):
        await repo.record_source_failure(None, source_id="nope", last_pull_at=T2, last_status="failed", last_error=None)
    reset = await repo.update_source_state(
        None,
        source_id=SOURCE_1,
        last_pull_at=T3,
        last_content_hash=HASH_A,
        last_status="ok",
        failure_count=0,
        last_error=None,
    )
    assert reset.failure_count == 0


@_arms
@pytest.mark.asyncio
async def test_record_source_failure_saturates(repo: SourceIntakeRepository) -> None:
    await _register(repo)
    await repo.update_source_state(
        None,
        source_id=SOURCE_1,
        last_pull_at=T1,
        last_content_hash=None,
        last_status="failed",
        failure_count=SOURCE_INTAKE_FAILURE_COUNT_MAX,
        last_error=None,
    )
    rec = await repo.record_source_failure(
        None, source_id=SOURCE_1, last_pull_at=T2, last_status="failed", last_error=None
    )
    assert rec.failure_count == SOURCE_INTAKE_FAILURE_COUNT_MAX


@_arms
@pytest.mark.asyncio
async def test_failure_increments_are_not_lost_under_threads(repo: SourceIntakeRepository) -> None:
    await _register(repo)

    async def fail(i: int) -> Any:
        return await repo.record_source_failure(
            None, source_id=SOURCE_1, last_pull_at=T1, last_status="failed", last_error=None
        )

    _race(RACERS, fail)
    assert (await repo.get_source(None, SOURCE_1)).failure_count == RACERS


# -- config -------------------------------------------------------------------


@_arms
@pytest.mark.asyncio
async def test_config_input_mutation_after_register_does_not_change_store(repo: SourceIntakeRepository) -> None:
    cfg: dict[str, Any] = {"paths": ["a", "b"], "nested": {"k": [1, {"z": 1}]}}
    await _register(repo, config=cfg)
    cfg["paths"].append("c")
    cfg["nested"]["k"][1]["z"] = 99
    cfg["new"] = 1
    stored = (await repo.get_source(None, SOURCE_1)).config
    assert stored == {"paths": ["a", "b"], "nested": {"k": [1, {"z": 1}]}}


@_arms
@pytest.mark.asyncio
async def test_config_returned_nested_mutation_does_not_change_store(repo: SourceIntakeRepository) -> None:
    created = await _register(repo, config={"paths": ["a"], "nested": {"k": [1]}})
    created.config["paths"].append("x")
    created.config["nested"]["k"].append(2)
    got = await repo.get_source(None, SOURCE_1)
    got.config["paths"].append("y")
    got.config["nested"]["k"].append(3)
    listed = (await repo.list_sources(None))[0]
    listed.config["nested"]["k"].append(4)
    updated = await repo.set_source_enabled(None, source_id=SOURCE_1, enabled=False)
    updated.config["paths"].append("z")
    final = await repo.get_source(None, SOURCE_1)
    assert final.config == {"paths": ["a"], "nested": {"k": [1]}}


@_arms
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad",
    [
        {"t": (1, 2)},
        {"s": {1, 2}},
        {"b": b"x"},
        {"n": float("nan")},
        {"i": float("inf")},
        {"i": float("-inf")},
        {1: "x"},
        {"a": {2: "x"}},
        {"a": [{"o": object()}]},
        {"d": datetime(2026, 1, 1, tzinfo=timezone.utc)},
        {"x": "a" * (SOURCE_INTAKE_CONFIG_MAX_BYTES + 1)},
    ],
)
async def test_config_rejects_non_json_values(repo: SourceIntakeRepository, bad: Any) -> None:
    with pytest.raises(SourceIntakeInvalid):
        await _register(repo, config=bad)
    assert await repo.get_source(None, SOURCE_1) is None


@_arms
@pytest.mark.asyncio
async def test_config_rejects_non_dict_and_subclasses_and_deep_nesting(repo: SourceIntakeRepository) -> None:
    class D(dict):  # type: ignore[type-arg]
        pass

    class S(str):
        pass

    for bad in (None, [], "x", D(), {"a": S("v")}, {S("k"): 1}):
        with pytest.raises(SourceIntakeInvalid):
            await _register(repo, config=bad)
    deep: Any = "leaf"
    for _ in range(base.SOURCE_INTAKE_CONFIG_MAX_DEPTH + 1):
        deep = [deep]
    with pytest.raises(SourceIntakeInvalid):
        await _register(repo, config={"d": deep})


@_arms
@pytest.mark.asyncio
async def test_config_size_bound_is_exact(repo: SourceIntakeRepository) -> None:
    # compact JSON of {"k": "<n a>"} is n + 8 bytes
    fits = {"k": "a" * (SOURCE_INTAKE_CONFIG_MAX_BYTES - 8)}
    assert len(__import__("json").dumps(fits, separators=(",", ":"))) == SOURCE_INTAKE_CONFIG_MAX_BYTES
    await _register(repo, config=fits)
    with pytest.raises(SourceIntakeInvalid):
        await _register(repo, source_id=SOURCE_2, config={"k": "a" * (SOURCE_INTAKE_CONFIG_MAX_BYTES - 7)})


@_arms
@pytest.mark.asyncio
async def test_config_accepts_json_scalars_and_empty(repo: SourceIntakeRepository) -> None:
    cfg = {"a": None, "b": True, "c": 3, "d": 1.5, "e": "x", "f": [], "g": {}}
    rec = await _register(repo, config=cfg)
    assert rec.config == cfg
    assert (await _register(repo, source_id=SOURCE_2, config={})).config == {}
    assert not math.isnan(1.5)


# -- field validation ----------------------------------------------------------


@_arms
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field,value",
    [
        ("source_id", ""),
        ("source_id", "   "),
        ("source_id", "a\x00b"),
        ("source_id", "x" * (base.SOURCE_INTAKE_SOURCE_ID_MAX_BYTES + 1)),
        ("source_id", "\ud800"),
        ("source_id", 5),
        ("connector", ""),
        ("namespace", ""),
        ("owner_id", ""),
        ("created_at", "2026-01-01"),
        ("created_at", "2026-01-01T00:00:00Z"),
        ("created_at", "2026-02-30T00:00:00.000000Z"),
        ("created_at", "2026-01-01T00:00:00.000000+00:00"),
        ("enabled", 1),
        ("enabled", None),
        ("schedule_minutes", 0),
        ("schedule_minutes", -5),
        ("schedule_minutes", True),
        ("schedule_minutes", base.SOURCE_INTAKE_SCHEDULE_MINUTES_MAX + 1),
    ],
)
async def test_register_rejects_malformed_fields(repo: SourceIntakeRepository, field: str, value: Any) -> None:
    with pytest.raises(SourceIntakeInvalid):
        await _register(repo, **{field: value})


@_arms
@pytest.mark.asyncio
async def test_register_accepts_manual_only_schedule(repo: SourceIntakeRepository) -> None:
    assert (await _register(repo, schedule_minutes=None)).schedule_minutes is None


@_arms
@pytest.mark.asyncio
async def test_str_subclass_ids_refused(repo: SourceIntakeRepository) -> None:
    class S(str):
        pass

    with pytest.raises(SourceIntakeInvalid):
        await _register(repo, source_id=S("x"))
    with pytest.raises(SourceIntakeInvalid):
        await repo.get_source(None, S("x"))  # type: ignore[arg-type]


def test_errors_are_not_value_errors() -> None:
    for cls in (SourceIntakeInvalid, SourceIntakeDuplicate, SourceIntakeNotFound, SourceIntakeFull):
        assert issubclass(cls, SourceIntakeError)
        assert not issubclass(cls, ValueError)
    assert not issubclass(SourceIntakeFull, SourceIntakeInvalid)


def test_records_are_frozen_and_validated() -> None:
    hit = HashHit(content_hash=HASH_A, memory_id=MEM_1, source_id=SOURCE_1, recorded_at=T1, last_seen_at=T1)
    with pytest.raises(dataclasses.FrozenInstanceError):
        hit.source_id = "x"  # type: ignore[misc]
    with pytest.raises(SourceIntakeInvalid):
        HashHit(content_hash=HASH_A, memory_id=MEM_1, source_id=SOURCE_1, recorded_at=T1, last_seen_at=T0)
    with pytest.raises(SourceIntakeInvalid):
        HashHit(content_hash="A" * 64, memory_id=MEM_1, source_id=SOURCE_1, recorded_at=T1, last_seen_at=T1)
    with pytest.raises(SourceIntakeInvalid):
        HashHit(content_hash=HASH_A, memory_id=b"", source_id=SOURCE_1, recorded_at=T1, last_seen_at=T1)
    with pytest.raises(SourceIntakeInvalid):
        RecordHashResult(hit=hit, inserted=1)  # type: ignore[arg-type]
    with pytest.raises(SourceIntakeInvalid):
        RecordHashResult(hit="x", inserted=True)  # type: ignore[arg-type]


# -- hash index ----------------------------------------------------------------


@_arms
@pytest.mark.asyncio
async def test_record_hash_first_use_then_hit(repo: SourceIntakeRepository) -> None:
    assert await repo.hash_seen(None, content_hash=HASH_A) is None
    first = await _hash(repo, at=T1)
    assert first.inserted is True
    assert first.hit == HashHit(HASH_A, MEM_1, SOURCE_1, T1, T1)
    again = await _hash(repo, at=T2)
    assert again.inserted is False
    assert again.hit.last_seen_at == T2 and again.hit.recorded_at == T1
    assert await repo.hash_seen(None, content_hash=HASH_A) == again.hit


@_arms
@pytest.mark.asyncio
async def test_first_source_is_origin_and_repeat_never_overwrites(repo: SourceIntakeRepository) -> None:
    await _hash(repo, src=SOURCE_1, mem=MEM_1, at=T1)
    repeat = await _hash(repo, src=SOURCE_2, mem=MEM_2, at=T2)
    assert repeat.inserted is False
    assert repeat.hit.source_id == SOURCE_1 and repeat.hit.memory_id == MEM_1
    stored = await repo.hash_seen(None, content_hash=HASH_A)
    assert stored.source_id == SOURCE_1 and stored.memory_id == MEM_1
    assert stored.recorded_at == T1 and stored.last_seen_at == T2


@_arms
@pytest.mark.asyncio
async def test_last_seen_never_moves_backwards(repo: SourceIntakeRepository) -> None:
    await _hash(repo, at=T2)
    older = await _hash(repo, at=T1)
    assert older.hit.last_seen_at == T2 and older.hit.recorded_at == T2
    same = await _hash(repo, at=T2)
    assert same.hit.last_seen_at == T2
    newer = await _hash(repo, at=T3)
    assert newer.hit.last_seen_at == T3
    assert (await repo.hash_seen(None, content_hash=HASH_A)).last_seen_at == T3


@_arms
@pytest.mark.asyncio
async def test_hash_seen_is_a_pure_read(repo: SourceIntakeRepository) -> None:
    await _hash(repo, at=T1)
    await repo.hash_seen(None, content_hash=HASH_A)
    assert (await repo.hash_seen(None, content_hash=HASH_A)).last_seen_at == T1


@_arms
@pytest.mark.asyncio
async def test_hash_for_unregistered_source_is_accepted(repo: SourceIntakeRepository) -> None:
    # source_id in the hash index is an origin reference, not a foreign key
    res = await _hash(repo, src="never-registered")
    assert res.inserted is True and res.hit.source_id == "never-registered"
    assert await repo.get_source(None, "never-registered") is None


@_arms
@pytest.mark.asyncio
async def test_hash_seen_has_no_source_argument(repo: SourceIntakeRepository) -> None:
    with pytest.raises(TypeError):
        await repo.hash_seen(None, content_hash=HASH_A, source_id=SOURCE_1)  # type: ignore[call-arg]


@_arms
@pytest.mark.asyncio
async def test_record_hash_validates(repo: SourceIntakeRepository) -> None:
    for kw in (
        {"h": "short"},
        {"h": "A" * 64},
        {"mem": b""},
        {"mem": "memory"},
        {"mem": b"x" * (base.SOURCE_INTAKE_MEMORY_ID_MAX_BYTES + 1)},
        {"src": ""},
        {"at": "yesterday"},
    ):
        with pytest.raises(SourceIntakeInvalid):
            await _hash(repo, **kw)  # type: ignore[arg-type]
    assert await repo.hash_seen(None, content_hash=HASH_A) is None
    with pytest.raises(SourceIntakeInvalid):
        await repo.hash_seen(None, content_hash="nope")


@_arms
@pytest.mark.asyncio
async def test_returned_hash_records_are_copies(repo: SourceIntakeRepository) -> None:
    res = await _hash(repo)
    object.__setattr__(res.hit, "source_id", "tampered")
    assert (await repo.hash_seen(None, content_hash=HASH_A)).source_id == SOURCE_1
    got = await repo.hash_seen(None, content_hash=HASH_A)
    object.__setattr__(got, "memory_id", b"tampered")
    assert (await repo.hash_seen(None, content_hash=HASH_A)).memory_id == MEM_1


@_arms
@pytest.mark.asyncio
async def test_returned_source_records_are_copies(repo: SourceIntakeRepository) -> None:
    rec = await _register(repo)
    object.__setattr__(rec, "owner_id", "tampered")
    got = await repo.get_source(None, SOURCE_1)
    object.__setattr__(got, "namespace", "tampered")
    again = await repo.get_source(None, SOURCE_1)
    assert (again.owner_id, again.namespace) == (OWNER, NAMESPACE)


@_arms
@pytest.mark.asyncio
async def test_release_hash(repo: SourceIntakeRepository) -> None:
    await _hash(repo)
    assert await repo.release_hash(None, content_hash=HASH_A, memory_id=MEM_2) is False
    assert await repo.hash_seen(None, content_hash=HASH_A) is not None
    assert await repo.release_hash(None, content_hash=HASH_A, memory_id=MEM_1) is True
    assert await repo.hash_seen(None, content_hash=HASH_A) is None
    assert await repo.release_hash(None, content_hash=HASH_A) is False
    # re-ingest after release inserts again
    assert (await _hash(repo, mem=MEM_2)).inserted is True
    assert await repo.release_hash(None, content_hash=HASH_A) is True
    with pytest.raises(SourceIntakeInvalid):
        await repo.release_hash(None, content_hash="bad")
    with pytest.raises(SourceIntakeInvalid):
        await repo.release_hash(None, content_hash=HASH_A, memory_id=b"")


@_arms
@pytest.mark.asyncio
async def test_max_hashes_full_and_repeat_still_works(make_repo: Any) -> None:
    repo = make_repo(max_hashes=2)
    await _hash(repo, h=HASH_A)
    await _hash(repo, h=HASH_B)
    with pytest.raises(SourceIntakeFull):
        await _hash(repo, h=HASH_C)
    assert await repo.hash_seen(None, content_hash=HASH_C) is None
    assert (await _hash(repo, h=HASH_A, at=T1)).inserted is False
    await repo.release_hash(None, content_hash=HASH_B)
    assert (await _hash(repo, h=HASH_C)).inserted is True


@_arms
@pytest.mark.asyncio
async def test_max_sources_full(make_repo: Any) -> None:
    repo = make_repo(max_sources=2)
    await _register(repo, source_id="a")
    await _register(repo, source_id="b")
    with pytest.raises(SourceIntakeFull):
        await _register(repo, source_id="c")
    with pytest.raises(SourceIntakeDuplicate):
        await _register(repo, source_id="a")
    assert [r.source_id for r in await repo.list_sources(None)] == ["a", "b"]


@_arms
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kw",
    [
        {"max_sources": 0},
        {"max_sources": -1},
        {"max_hashes": 0},
        {"max_hashes": True},
        {"max_hashes": 10**9},
        {"max_sources": 10**9},
    ],
)
async def test_store_bounds_validated(make_repo: Any, kw: dict[str, Any]) -> None:
    with pytest.raises(SourceIntakeInvalid):
        make_repo(**kw)


# -- prune ----------------------------------------------------------------------


@_arms
@pytest.mark.asyncio
async def test_prune_sweeps_on_last_seen_not_recorded(repo: SourceIntakeRepository) -> None:
    await _hash(repo, h=HASH_A, at=T0)  # first seen long ago ...
    await _hash(repo, h=HASH_A, at=T3)  # ... but seen again recently
    await _hash(repo, h=HASH_B, at=T0)  # never seen again
    assert await repo.prune_intake_history(None, older_than=T2, limit=10) == 1
    assert await repo.hash_seen(None, content_hash=HASH_A) is not None
    assert await repo.hash_seen(None, content_hash=HASH_B) is None


@_arms
@pytest.mark.asyncio
async def test_prune_bound_is_strict(repo: SourceIntakeRepository) -> None:
    await _hash(repo, h=HASH_A, at=T1)
    assert await repo.prune_intake_history(None, older_than=T1, limit=10) == 0
    assert await repo.hash_seen(None, content_hash=HASH_A) is not None
    assert await repo.prune_intake_history(None, older_than=T2, limit=10) == 1


@_arms
@pytest.mark.asyncio
async def test_prune_limit_and_oldest_first(repo: SourceIntakeRepository) -> None:
    await _hash(repo, h=HASH_C, at=T0)
    await _hash(repo, h=HASH_A, at=T1)
    await _hash(repo, h=HASH_B, at=T1)
    assert await repo.prune_intake_history(None, older_than=T3, limit=2) == 2
    assert await repo.hash_seen(None, content_hash=HASH_C) is None
    assert await repo.hash_seen(None, content_hash=HASH_A) is None
    assert await repo.hash_seen(None, content_hash=HASH_B) is not None
    assert await repo.prune_intake_history(None, older_than=T3, limit=2) == 1
    assert await repo.prune_intake_history(None, older_than=T3, limit=2) == 0


@_arms
@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [0, -1, -10_000, SOURCE_INTAKE_PRUNE_MAX_LIMIT + 1, True, "1", None])
async def test_prune_limit_bounds(repo: SourceIntakeRepository, bad: Any) -> None:
    with pytest.raises(SourceIntakeInvalid):
        await repo.prune_intake_history(None, older_than=T1, limit=bad)


@_arms
@pytest.mark.asyncio
async def test_prune_limit_ceiling_itself_accepted(repo: SourceIntakeRepository) -> None:
    assert await repo.prune_intake_history(None, older_than=T1, limit=SOURCE_INTAKE_PRUNE_MAX_LIMIT) == 0


@_arms
@pytest.mark.asyncio
async def test_prune_future_bound_refused_and_deletes_nothing(repo: SourceIntakeRepository) -> None:
    await _hash(repo, at=T0)
    with pytest.raises(SourceIntakeInvalid):
        await repo.prune_intake_history(None, older_than=T_FAR_FUTURE, limit=10)
    assert await repo.hash_seen(None, content_hash=HASH_A) is not None
    with pytest.raises(SourceIntakeInvalid):
        await repo.prune_intake_history(None, older_than="2026-01-01", limit=10)


# -- capability plumbing ----------------------------------------------------------


def test_capability_constant_and_exports() -> None:
    import mnemos.persistence as pkg

    assert SOURCE_INTAKE_CAPABILITY == "source_intake"
    for name in (
        "SourceIntakeRepository",
        "SourceIntakePersistence",
        "SourceRecord",
        "HashHit",
        "RecordHashResult",
        "SourceIntakeError",
        "SourceIntakeInvalid",
        "SourceIntakeDuplicate",
        "SourceIntakeNotFound",
        "SourceIntakeFull",
        "SOURCE_INTAKE_CAPABILITY",
        "SOURCE_INTAKE_LIST_MAX_LIMIT",
        "SOURCE_INTAKE_PRUNE_MAX_LIMIT",
        "SOURCE_INTAKE_CONFIG_MAX_BYTES",
        "SOURCE_INTAKE_MAX_SOURCES",
        "SOURCE_INTAKE_MAX_HASHES",
        "require_source_intake",
        "source_intake_validate_config",
    ):
        assert name in pkg.__all__ and getattr(pkg, name) is getattr(base, name)


def test_abc_abstract_surface_and_docstrings() -> None:
    assert SourceIntakeRepository.__abstractmethods__ == frozenset(
        {
            "register_source",
            "get_source",
            "list_sources",
            "set_source_enabled",
            "delete_source",
            "update_source_state",
            "record_source_failure",
            "hash_seen",
            "record_hash",
            "release_hash",
            "prune_intake_history",
        }
    )
    with pytest.raises(TypeError):
        SourceIntakeRepository()  # type: ignore[abstract]
    for name in SourceIntakeRepository.__abstractmethods__:
        assert (getattr(SourceIntakeRepository, name).__doc__ or "").strip()


def test_require_source_intake() -> None:
    class Unsupported:
        capabilities: set[str] = set()

    with pytest.raises(BackendCapabilityMissing):
        require_source_intake(Unsupported())

    class Supported:
        capabilities = {SOURCE_INTAKE_CAPABILITY}
        source_intake = object()

    obj = Supported()
    assert require_source_intake(obj) is obj.source_intake
    assert hasattr(SourceIntakePersistence, "source_intake")


# -- concurrency (portable: real threads, each running the coroutine) ---------------


@_arms
@pytest.mark.asyncio
async def test_register_race_exactly_one_winner(repo: SourceIntakeRepository) -> None:
    async def go(i: int) -> Any:
        return await _register(repo, owner_id=f"owner-{i}")

    results = await asyncio.to_thread(_race, RACERS, go)
    winners = [r for r in results if isinstance(r, SourceRecord)]
    losers = [r for r in results if isinstance(r, SourceIntakeDuplicate)]
    assert len(winners) == 1 and len(losers) == RACERS - 1
    assert (await repo.get_source(None, SOURCE_1)).owner_id == winners[0].owner_id


@_arms
@pytest.mark.asyncio
async def test_record_hash_race_exactly_one_inserted(repo: SourceIntakeRepository) -> None:
    async def go(i: int) -> Any:
        return await _hash(repo, mem=f"mem-{i:03d}".encode(), src=f"src-{i}", at=T1)

    results = await asyncio.to_thread(_race, RACERS, go)
    inserted = [r for r in results if r.inserted]
    assert len(inserted) == 1
    origin = inserted[0].hit
    assert all(r.hit.source_id == origin.source_id and r.hit.memory_id == origin.memory_id for r in results)
    assert (await repo.hash_seen(None, content_hash=HASH_A)).source_id == origin.source_id


# -- in-memory implementation seams (clock injection, race window) -------------------


def _fixed_clock(text: str) -> Any:
    moment = datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
    return lambda: moment


def test_inmemory_prune_uses_injected_clock() -> None:
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    repo = InMemorySourceIntakeRepository(clock=_fixed_clock(T2))
    asyncio.run(_hash(repo, at=T0))
    # bound equal to the clock reading is allowed, one microsecond later is not
    assert asyncio.run(repo.prune_intake_history(None, older_than=T2, limit=5)) == 1
    with pytest.raises(SourceIntakeInvalid):
        asyncio.run(repo.prune_intake_history(None, older_than="2026-01-03T00:00:00.000001Z", limit=5))


def test_inmemory_clock_must_be_aware() -> None:
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    repo = InMemorySourceIntakeRepository(clock=lambda: datetime(2026, 1, 1))
    with pytest.raises(SourceIntakeInvalid):
        asyncio.run(repo.prune_intake_history(None, older_than=T0, limit=5))


def test_inmemory_only_prune_reads_the_clock() -> None:
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    def boom() -> datetime:
        raise AssertionError("clock read outside prune")

    repo = InMemorySourceIntakeRepository(clock=boom)

    async def flow() -> None:
        await _register(repo)
        await repo.get_source(None, SOURCE_1)
        await repo.list_sources(None)
        await repo.set_source_enabled(None, source_id=SOURCE_1, enabled=False)
        await repo.record_source_failure(
            None, source_id=SOURCE_1, last_pull_at=T1, last_status="failed", last_error=None
        )
        await _hash(repo)
        await _hash(repo, at=T1)
        await repo.hash_seen(None, content_hash=HASH_A)
        await repo.release_hash(None, content_hash=HASH_A)
        await repo.delete_source(None, SOURCE_1)

    asyncio.run(flow())


def _slow() -> None:
    time.sleep(0.002)


def test_inmemory_lock_closes_register_window() -> None:
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    repo = InMemorySourceIntakeRepository(_between_check_and_write=_slow)

    async def go(i: int) -> Any:
        return await _register(repo, owner_id=f"owner-{i}")

    results = _race(RACERS, go)
    assert sum(isinstance(r, SourceRecord) for r in results) == 1
    assert sum(isinstance(r, SourceIntakeDuplicate) for r in results) == RACERS - 1


def test_inmemory_lock_closes_record_hash_window() -> None:
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    repo = InMemorySourceIntakeRepository(_between_check_and_write=_slow)

    async def go(i: int) -> Any:
        return await _hash(repo, mem=f"mem-{i:03d}".encode(), src=f"src-{i}", at=T1)

    results = _race(RACERS, go)
    inserted = [r for r in results if r.inserted]
    assert len(inserted) == 1
    assert {r.hit.source_id for r in results} == {inserted[0].hit.source_id}
    assert asyncio.run(repo.hash_seen(None, content_hash=HASH_A)).source_id == inserted[0].hit.source_id


def test_inmemory_store_full_is_atomic_under_race() -> None:
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    repo = InMemorySourceIntakeRepository(max_sources=5, max_hashes=5, _between_check_and_write=_slow)

    async def reg(i: int) -> Any:
        return await _register(repo, source_id=f"s-{i:03d}")

    async def rec(i: int) -> Any:
        return await _hash(repo, h=f"{i:064x}")

    assert sum(isinstance(r, SourceRecord) for r in _race(60, reg)) == 5
    assert sum(isinstance(r, RecordHashResult) for r in _race(60, rec)) == 5
    assert len(asyncio.run(repo.list_sources(None, limit=SOURCE_INTAKE_LIST_MAX_LIMIT))) == 5


# -- required last_pull_at, config text, config mapping type -----------------------


@_arms
@pytest.mark.asyncio
async def test_failed_pull_cannot_erase_last_pull_at(repo: SourceIntakeRepository) -> None:
    await _register(repo)
    await repo.update_source_state(
        None,
        source_id=SOURCE_1,
        last_pull_at=T1,
        last_content_hash=None,
        last_status="ok",
        failure_count=0,
        last_error=None,
    )
    with pytest.raises(SourceIntakeInvalid):
        await repo.update_source_state(
            None,
            source_id=SOURCE_1,
            last_pull_at=None,  # type: ignore[arg-type]
            last_content_hash=None,
            last_status="failed",
            failure_count=1,
            last_error=None,
        )
    with pytest.raises(SourceIntakeInvalid):
        await repo.record_source_failure(
            None,
            source_id=SOURCE_1,
            last_pull_at=None,
            last_status="failed",
            last_error=None,  # type: ignore[arg-type]
        )
    got = await repo.get_source(None, SOURCE_1)
    assert got.last_pull_at == T1 and got.failure_count == 0 and got.last_status == "ok"


@_arms
@pytest.mark.asyncio
async def test_config_text_rejects_nul_and_lone_surrogates(repo: SourceIntakeRepository) -> None:
    for bad in (
        {"k": "a\x00b"},
        {"a\x00b": 1},
        {"k": "\ud800"},
        {"\ud800": 1},
        {"n": {"deep": ["ok", "x\x00"]}},
        {"n": [{"\udfff": 1}]},
    ):
        with pytest.raises(SourceIntakeInvalid):
            await _register(repo, config=bad)
    assert await repo.get_source(None, SOURCE_1) is None
    assert (await _register(repo, config={"k": "caf\u00e9 \U0001f600"})).config == {"k": "caf\u00e9 \U0001f600"}


@_arms
@pytest.mark.asyncio
async def test_config_must_be_exactly_a_dict(repo: SourceIntakeRepository) -> None:
    import collections
    import types

    for bad in (types.MappingProxyType({"a": 1}), collections.OrderedDict(a=1), collections.UserDict(a=1)):
        with pytest.raises(SourceIntakeInvalid):
            await _register(repo, config=bad)
    assert (await _register(repo, config={"a": 1})).config == {"a": 1}


# -- lock coverage for every mutating method (in-memory seam) ------------------------


def _slow_repo(**kw: Any) -> Any:
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    return InMemorySourceIntakeRepository(_between_check_and_write=_slow, **kw)


def _race_calls(calls: list[Any]) -> list[Any]:
    """Run each zero-argument coroutine factory in its own thread, released together."""
    return _race(len(calls), lambda i: calls[i]())


def test_inmemory_lock_record_source_failure() -> None:
    repo = _slow_repo()
    asyncio.run(_register(repo))

    async def fail() -> Any:
        return await repo.record_source_failure(
            None, source_id=SOURCE_1, last_pull_at=T1, last_status="failed", last_error=None
        )

    _race_calls([fail] * 40)
    assert asyncio.run(repo.get_source(None, SOURCE_1)).failure_count == 40


def test_inmemory_lock_set_source_enabled() -> None:
    repo = _slow_repo()
    asyncio.run(_register(repo))

    async def fail() -> Any:
        return await repo.record_source_failure(
            None, source_id=SOURCE_1, last_pull_at=T1, last_status="failed", last_error=None
        )

    async def disable() -> Any:
        return await repo.set_source_enabled(None, source_id=SOURCE_1, enabled=False)

    _race_calls([disable] + [fail] * 40)
    got = asyncio.run(repo.get_source(None, SOURCE_1))
    assert got.enabled is False and got.failure_count == 40


def test_inmemory_lock_update_source_state() -> None:
    repo = _slow_repo()
    asyncio.run(_register(repo))

    async def update() -> Any:
        return await repo.update_source_state(
            None,
            source_id=SOURCE_1,
            last_pull_at=T1,
            last_content_hash=None,
            last_status="ok",
            failure_count=0,
            last_error=None,
        )

    async def disable() -> Any:
        return await repo.set_source_enabled(None, source_id=SOURCE_1, enabled=False)

    _race_calls([update, disable])
    got = asyncio.run(repo.get_source(None, SOURCE_1))
    assert got.enabled is False and got.last_status == "ok"


def test_inmemory_lock_delete_source() -> None:
    repo = _slow_repo()
    asyncio.run(_register(repo))

    async def delete() -> Any:
        return await repo.delete_source(None, SOURCE_1)

    results = _race_calls([delete] * 50)
    assert results.count(True) == 1 and results.count(False) == 49


def test_inmemory_lock_release_hash() -> None:
    repo = _slow_repo()
    asyncio.run(_hash(repo))

    async def release() -> Any:
        return await repo.release_hash(None, content_hash=HASH_A)

    results = _race_calls([release] * 50)
    assert results.count(True) == 1 and results.count(False) == 49


def test_inmemory_lock_prune() -> None:
    repo = _slow_repo()
    for n in range(5):
        asyncio.run(_hash(repo, h=f"{n:064x}", at=T0))

    async def prune() -> Any:
        return await repo.prune_intake_history(None, older_than=T1, limit=100)

    results = _race_calls([prune] * 30)
    assert sorted(results, reverse=True)[0] == 5 and sum(results) == 5
