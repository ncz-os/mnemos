"""Safety contract for live-test namespace cleanup."""

import os
import sqlite3
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests.persistence._test_purge import (
    purge_owned_deletion_requests,
    purge_owned_memories,
    purge_pinakes_namespace,
    RUN_TOKEN_LENGTH,
    purge_sleeping_peer_rows,
)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("prefix", "namespace", "tables"),
    [
        ("kronos-contract-", "kronos-contract-test", ("memories",)),
        ("other-kronos-contract-", "other-kronos-contract-test", ("memories",)),
        ("feedback-contract-", "feedback-contract-test", ("pinakes_review_rejections", "pinakes_review")),
        (
            "compiled-records-contract-",
            "compiled-records-contract-main",
            ("pinakes_record_sources", "pinakes_record_claims", "pinakes_records"),
        ),
        (
            "tiered-read-contract-",
            "tiered-read-contract-test",
            ("pinakes_record_sources", "pinakes_record_claims", "pinakes_records"),
        ),
    ],
)
async def test_purge_is_exact_scoped_and_repeatable(prefix, namespace, tables):
    execute = AsyncMock()
    backend = object()
    for _ in range(2):
        await purge_pinakes_namespace(execute, backend, suite_prefix=prefix, namespace=namespace)
    assert execute.await_count == len(tables) * 2
    for call, table in zip(execute.await_args_list, tables * 2):
        assert call.args == (backend, f"DELETE FROM {table} WHERE namespace = ?", (namespace,))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("prefix", "namespace"),
    [
        ("", "feedback-contract-test"),
        ("other-", "other-test"),
        ("feedback-contract-", "production"),
        ("feedback-contract-", "feedback-contract-"),
        ("feedback-contract-", "feedback-contract-%"),
        ("feedback-contract-", "feedback-contract-x' OR 1=1"),
    ],
)
async def test_purge_rejects_unowned_or_pattern_namespaces(prefix, namespace):
    execute = AsyncMock()
    with pytest.raises(ValueError):
        await purge_pinakes_namespace(execute, object(), suite_prefix=prefix, namespace=namespace)
    execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("prefix", "tables"),
    [
        ("kronos-contract-", ("memories",)),
        ("other-kronos-contract-", ("memories",)),
        ("feedback-contract-", ("pinakes_review_rejections", "pinakes_review")),
        ("tiered-read-contract-", ("pinakes_record_sources", "pinakes_record_claims", "pinakes_records")),
        ("compiled-records-contract-", ("pinakes_record_sources", "pinakes_record_claims", "pinakes_records")),
    ],
)
async def test_purge_preserves_other_namespaces_in_sqlite(prefix, tables):
    conn = sqlite3.connect(":memory:")
    target = prefix + "owned"
    other = prefix + "other"
    try:
        for table in tables:
            conn.execute(f"CREATE TABLE {table} (namespace TEXT NOT NULL)")
            conn.executemany(f"INSERT INTO {table} (namespace) VALUES (?)", [(target,), (other,), ("production",)])

        async def execute(backend, sql, params):
            backend.execute(sql, params)

        for _ in range(2):
            await purge_pinakes_namespace(execute, conn, suite_prefix=prefix, namespace=target)
        for table in tables:
            assert set(conn.execute(f"SELECT namespace FROM {table}").fetchall()) == {(other,), ("production",)}
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_peer_purge_deletes_only_urls_with_the_run_token():
    token = "a" * 8
    rows = [
        {"id": "owned", "base_url": f"https://sleeping-peer-contract-{token}-1.invalid"},
        {"id": "other-test", "base_url": f"https://sleeping-peer-contract-{'b' * 8}-1.invalid"},
        {"id": "other", "base_url": "https://production.invalid"},
        {"id": "suffix", "base_url": f"https://sleeping-peer-contract-{token}-1.invalid.example"},
    ]
    federation = SimpleNamespace(list_peers=AsyncMock(return_value=rows), delete_peer=AsyncMock())
    tx = object()

    @asynccontextmanager
    async def transaction():
        yield tx

    handle = SimpleNamespace(backend=SimpleNamespace(federation=federation), transaction=transaction)
    await purge_sleeping_peer_rows(handle, run_token=token)
    federation.delete_peer.assert_awaited_once_with(tx, "owned")
    for invalid in ("", "a" * 32, "A" * 8, "a" * 7):
        with pytest.raises(ValueError):
            await purge_sleeping_peer_rows(handle, run_token=invalid)
    federation.delete_peer.assert_awaited_once()


def test_sleeping_peer_names_fit_the_name_format_check():
    """Every generated peer name must satisfy ``federation_peer_name_format``.

    The check is ``^[a-z0-9][a-z0-9-]{0,62}[a-z0-9]$`` (64 characters at most);
    a 32-hex token pushed the longer labels past it on the PostgreSQL arm.
    """
    import re
    from pathlib import Path

    from tests.persistence import test_federation_sleeping_peers_contract as contract

    assert re.fullmatch(rf"[0-9a-f]{{{RUN_TOKEN_LENGTH}}}", contract._RUN_TOKEN)
    source = Path(contract.__file__).read_text(encoding="utf-8")
    labels = set(re.findall(r'name="([a-z0-9-]+)"', source))
    assert labels, "no explicit peer labels found; the longest-label check would be vacuous"
    longest = max(labels, key=len)
    name_format = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}[a-z0-9]$")
    for label in (*labels, str(10**6)):
        name = contract._peer_kwargs(name=label)["name"]
        assert len(name) <= 64, f"{name!r} is {len(name)} characters"
        assert name_format.fullmatch(name), name
    assert len(contract._peer_kwargs(name=longest)["name"]) <= 64


@pytest.mark.asyncio
async def test_purge_propagates_database_errors():
    execute = AsyncMock(side_effect=RuntimeError("delete failed"))
    with pytest.raises(RuntimeError, match="delete failed"):
        await purge_pinakes_namespace(
            execute, object(), suite_prefix="feedback-contract-", namespace="feedback-contract-owned"
        )
    assert execute.await_count == 1


@pytest.mark.asyncio
async def test_feedback_fixture_cleans_test_namespaces_after_interruption(monkeypatch):
    from tests.persistence import test_pinakes_reject_feedback_contract as contract

    backend = SimpleNamespace(pinakes_review=object(), transactional=object())
    open_backend = AsyncMock(return_value=backend)
    close_backend = AsyncMock()
    reset = AsyncMock()
    monkeypatch.setattr(contract, "_open_backend", open_backend)
    monkeypatch.setattr(contract, "_close_backend", close_backend)
    monkeypatch.setattr(contract, "_reset", reset)
    monkeypatch.setattr(contract.PinakesLifecycle, "from_backend", lambda _: object())
    monkeypatch.setattr(contract, "_OWNED_NAMESPACES", set())
    handle = contract._live_handle("sqlite")
    await anext(handle)
    fixture_namespace = reset.await_args.args[1]
    test_namespace = contract._namespace("interrupted")
    with pytest.raises(RuntimeError, match="test interrupted"):
        await handle.athrow(RuntimeError("test interrupted"))
    assert {call.args[1] for call in reset.await_args_list} == {fixture_namespace, test_namespace}
    assert not contract._OWNED_NAMESPACES
    close_backend.assert_awaited_once_with(backend)


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"))
async def test_purge_isolates_compiled_record_namespaces_on_each_engine(engine, tmp_path):
    from tests.persistence.test_compiled_records_contract import (
        DSN_ENVS,
        _close_backend,
        _open_backend,
        _record_kwargs,
        _sql,
    )

    if engine != "sqlite" and not os.environ.get(DSN_ENVS[engine][0]):
        pytest.skip(f"set {DSN_ENVS[engine][0]} to run {engine}")
    prefix = "compiled-records-contract-"
    token = uuid.uuid4().hex
    target, sibling = f"{prefix}{token}-target", f"{prefix}{token}-sibling"
    backend = await _open_backend(engine, tmp_path)
    try:
        async with backend.transactional() as tx:
            for namespace in (target, sibling):
                await backend.pinakes_records.replace_record(
                    tx, **_record_kwargs(namespace=namespace, slug="test-record", claims=[], sources=[])
                )
        await purge_pinakes_namespace(_sql, backend, suite_prefix=prefix, namespace=target)
        await purge_pinakes_namespace(_sql, backend, suite_prefix=prefix, namespace=target)
        async with backend.transactional() as tx:
            assert await backend.pinakes_records.get_record(tx, namespace=target, slug="test-record") is None
            assert await backend.pinakes_records.get_record(tx, namespace=sibling, slug="test-record") is not None
    finally:
        try:
            for namespace in (target, sibling):
                await purge_pinakes_namespace(_sql, backend, suite_prefix=prefix, namespace=namespace)
        finally:
            await _close_backend(backend)


_MEMORY_ID = "origin-0123456789ab-roundtrip"


@pytest.mark.asyncio
async def test_memory_purge_is_exact_repeatable_and_clears_versions_last():
    execute = AsyncMock()
    backend = object()
    for _ in range(2):
        await purge_owned_memories(execute, backend, ids=[_MEMORY_ID])
    assert execute.await_count == 6
    expected = [
        ("memory_branches", "memory_id"),
        ("memories", "id"),
        ("memory_versions", "memory_id"),
    ] * 2
    for call, (table, column) in zip(execute.await_args_list, expected):
        assert call.args == (backend, f"DELETE FROM {table} WHERE {column} = ?", (_MEMORY_ID,))


@pytest.mark.asyncio
async def test_memory_purge_leaves_the_audit_chain_alone_by_default():
    execute = AsyncMock()
    await purge_owned_memories(execute, object(), ids=[_MEMORY_ID])
    assert not any("memory_audit_chain" in call.args[1] for call in execute.await_args_list)


@pytest.mark.asyncio
async def test_memory_purge_includes_the_audit_chain_first_when_asked():
    execute = AsyncMock()
    await purge_owned_memories(execute, object(), ids=[_MEMORY_ID], include_audit_chain=True)
    first = execute.await_args_list[0]
    assert first.args[1] == "DELETE FROM memory_audit_chain WHERE memory_id = ?"
    assert isinstance(first.args[2][0], bytes)
    assert execute.await_count == 4


@pytest.mark.asyncio
async def test_memory_purge_does_nothing_without_ids():
    execute = AsyncMock()
    await purge_owned_memories(execute, object(), ids=[])
    execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "memory_id",
    [
        "",
        "mem-1",
        "origin-roundtrip",
        "origin-0123456789ab-",
        "origin-0123456789ab-%",
        "origin-0123456789ab-x' OR 1=1",
        "production-0123456789ab-x",
    ],
)
async def test_memory_purge_rejects_ids_it_does_not_own(memory_id):
    execute = AsyncMock()
    with pytest.raises(ValueError):
        await purge_owned_memories(execute, object(), ids=[memory_id])
    execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("memory_id", [None, 7, b"origin-0123456789ab-x"])
async def test_memory_purge_rejects_ids_that_are_not_text(memory_id):
    execute = AsyncMock()
    with pytest.raises(ValueError):
        await purge_owned_memories(execute, object(), ids=[memory_id])
    execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_deletion_request_purge_is_exact_and_repeatable():
    execute = AsyncMock()
    backend = object()
    for _ in range(2):
        await purge_owned_deletion_requests(execute, backend, owner="fence-0123abcd", namespace="fence-ns")
    assert execute.await_count == 2
    for call in execute.await_args_list:
        assert call.args[0] is backend
        assert call.args[1].startswith("DELETE FROM deletion_requests WHERE target_user_id = ?")
        assert call.args[2] == ("fence-0123abcd", "fence-ns", "fence-ns")


@pytest.mark.asyncio
@pytest.mark.parametrize("owner", ["", "fence-", "fence-0123", "production", "fence-0123abcd%"])
async def test_deletion_request_purge_rejects_unowned_owners(owner):
    execute = AsyncMock()
    with pytest.raises(ValueError):
        await purge_owned_deletion_requests(execute, object(), owner=owner, namespace="ns")
    execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_memory_purge_accepts_only_the_exact_golden_memory_id():
    execute = AsyncMock()
    await purge_owned_memories(execute, object(), ids=["mem_1790000000000_f1x7ur"])
    execute.assert_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "memory_id",
    [
        "mem_1790000000000_f1x7us",
        "mem_1790000000000_f1x7ur ",
        "mem_1790000000000_f1x7ur\n",
        "mem_1790000000000_f1x7u%",
    ],
)
async def test_memory_purge_rejects_near_misses_of_the_golden_id(memory_id):
    execute = AsyncMock()
    with pytest.raises(ValueError):
        await purge_owned_memories(execute, object(), ids=[memory_id])
    execute.assert_not_awaited()
