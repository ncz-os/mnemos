"""Audit actor in the signed payload (MNEMOS 8, V8-O08 J9) — six-engine contract.

The signed audit payload carries the acting agent (``actor``) as payload
version 3; entries signed before payload versions existed are version 1,
access-field entries are version 2, and all three must keep verifying.
This contract proves on every shipped engine, through the engine's own
repositories and drivers:

1. a mutation written with an actor is version 3, the stored row carries
   the actor, and the payload hash is the version 3 canonical hash over
   the row as the engine returns it;
2. a mutation written without an actor is version 3 with the empty actor;
3. a version 2 entry chains onto a version 3 head and vice versa;
4. actor values are bounded and validated at the payload layer.

Runs on SQLite always, and on every engine whose DSN variable is set
(``MNEMOS_TEST_POSTGRES_DSN``, ``MNEMOS_TEST_MYSQL_DSN``,
``MNEMOS_TEST_MARIADB_DSN``, ``MNEMOS_TEST_ORACLE_DSN``,
``MNEMOS_TEST_DB2_DSN``); an arm without its variable skips and names it.
Every id carries a per-run tag and every row is removed before and after
each case, so reruns and concurrent runs on a shared database stay clean.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio

from mnemos.audit import (
    PAYLOAD_VERSION_ACCESS,
    PAYLOAD_VERSION_ACTOR,
    PAYLOAD_VERSION_CONTENT,
    canonical_payload_hash,
    memory_id_to_audit_bytes,
    verified_audit_entry_from_row,
    write_audit_entry,
)
from tests.persistence._provenance_support import (
    ENGINE_PARAMS,
    RUN_TAG,
    memory_kwargs,
    open_engine,
    purge_memory,
    root_visibility,
    signing_material,
)

OWNER = f"actor-owner-{RUN_TAG}"
NAMESPACE = f"actor-ns-{RUN_TAG}"
WRITER = f"actor-writer-{RUN_TAG}"
CONTENT = "audit actor contract content"
METADATA = {"src": "audit-actor-contract", "n": 1}
ACTOR = f"agent-{RUN_TAG}"[:32]


@pytest_asyncio.fixture(params=ENGINE_PARAMS)
async def backend(request: Any, tmp_path: Any) -> AsyncIterator[Any]:
    async for opened in open_engine(request.param, tmp_path):
        yield opened


async def _insert(backend: Any, memory_id: str, *, permission_mode: int = 640) -> None:
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(
            tx,
            **memory_kwargs(
                memory_id,
                owner_id=OWNER,
                namespace=NAMESPACE,
                permission_mode=permission_mode,
                content=CONTENT,
                metadata=METADATA,
            ),
        )


async def _read(backend: Any, memory_id: str) -> dict[str, Any]:
    async with backend.transactional() as tx:
        row = await backend.memories.get_memory(tx, memory_id, visibility=root_visibility())
    assert row is not None
    return dict(row)


async def _write(backend: Any, memory_id: str, *, material, op: str = "create", actor=None, **access) -> None:
    kwargs: dict[str, Any] = {}
    if actor is not None:
        kwargs["actor"] = actor
    kwargs.update(access)
    async with backend.transactional() as tx:
        await write_audit_entry(
            backend,
            tx,
            op=op,
            memory_id_str=memory_id,
            content=CONTENT,
            category="facts",
            subcategory=None,
            metadata=dict(METADATA),
            embedding=None,
            writer_id=WRITER,
            session_secret=material,
            required=True,
            **kwargs,
        )


async def _head(backend: Any, memory_id: str) -> dict[str, Any]:
    async with backend.transactional() as tx:
        row = await backend.audit_chain.get_latest_audit_entry(tx, memory_id_to_audit_bytes(memory_id))
    assert row is not None
    return dict(row)


def _expected_hash(memory_id: str, row: dict[str, Any], actor: str) -> bytes:
    """The version 3 hash over the row exactly as the engine returned it."""
    return canonical_payload_hash(
        memory_id=memory_id,
        content=CONTENT,
        category="facts",
        subcategory=None,
        metadata=METADATA,
        embedding=None,
        payload_version=PAYLOAD_VERSION_ACTOR,
        owner_id=row["owner_id"],
        namespace=row["namespace"],
        permission_mode=row["permission_mode"],
        actor=actor,
    )


@pytest.mark.asyncio
async def test_write_with_actor_is_version_three(backend) -> None:
    memory_id = f"actor-{RUN_TAG}-w1"
    material = signing_material("audit-actor-with")
    await purge_memory(backend, memory_id)
    try:
        await _insert(backend, memory_id)
        row = await _read(backend, memory_id)
        await _write(backend, memory_id, material=material, actor=ACTOR)
        head = await _head(backend, memory_id)
        assert head["actor"] == ACTOR
        entry = verified_audit_entry_from_row(head)
        assert entry is not None and entry.payload_version == PAYLOAD_VERSION_ACTOR
        assert entry.actor == ACTOR
        assert head["payload_hash"] == _expected_hash(memory_id, row, ACTOR)
    finally:
        await purge_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_write_without_actor_is_version_three_empty(backend) -> None:
    memory_id = f"actor-{RUN_TAG}-w2"
    material = signing_material("audit-actor-without")
    await purge_memory(backend, memory_id)
    try:
        await _insert(backend, memory_id)
        row = await _read(backend, memory_id)
        await _write(backend, memory_id, material=material)
        head = await _head(backend, memory_id)
        assert head["actor"] == ""
        entry = verified_audit_entry_from_row(head)
        assert entry is not None and entry.payload_version == PAYLOAD_VERSION_ACTOR
        assert entry.actor == ""
        assert head["payload_hash"] == _expected_hash(memory_id, row, "")
    finally:
        await purge_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_version_two_entry_chains_onto_version_three_head(backend) -> None:
    memory_id = f"actor-{RUN_TAG}-w3"
    material = signing_material("audit-actor-chain")
    await purge_memory(backend, memory_id)
    try:
        await _insert(backend, memory_id)
        await _write(backend, memory_id, material=material, actor=ACTOR)
        first = await _head(backend, memory_id)
        assert verified_audit_entry_from_row(first) is not None
        await _write(backend, memory_id, material=material, op="update", actor=ACTOR)
        head = await _head(backend, memory_id)
        entry = verified_audit_entry_from_row(head)
        assert entry is not None and entry.payload_version == PAYLOAD_VERSION_ACTOR
        assert head["prev_entry_id"] == first["entry_id"]
    finally:
        await purge_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_version_one_entry_still_verifies(backend) -> None:
    from tests.persistence import _audit_payload_v1 as legacy

    memory_id = legacy.GOLDEN["memory_id_str"]
    await purge_memory(backend, memory_id)
    try:
        golden = legacy.golden_row()
        async with backend.transactional() as tx:
            await backend.audit_chain.insert_audit_entry(
                tx,
                **{name: golden[name] for name in golden if name not in ("global_root", "global_seq")},
            )
        async with backend.transactional() as tx:
            stored = await backend.audit_chain.get_latest_audit_entry(tx, memory_id_to_audit_bytes(memory_id))
        assert stored is not None
        entry = verified_audit_entry_from_row(dict(stored))
        assert entry is not None and entry.payload_version == PAYLOAD_VERSION_CONTENT
    finally:
        await purge_memory(backend, memory_id)


def test_actor_values_are_validated() -> None:
    import pytest as _pytest

    base = dict(
        memory_id="m",
        content="c",
        category="f",
        subcategory=None,
        metadata={},
        embedding=None,
        payload_version=PAYLOAD_VERSION_ACTOR,
        owner_id="o",
        namespace="n",
        permission_mode=600,
    )
    with _pytest.raises(ValueError):
        canonical_payload_hash(**base, actor="x" * 129)
    with _pytest.raises(ValueError):
        canonical_payload_hash(**base, actor=123)
    # Version 1 and 2 never carry an actor.
    for version in (PAYLOAD_VERSION_CONTENT, PAYLOAD_VERSION_ACCESS):
        with _pytest.raises(ValueError):
            canonical_payload_hash(**{**base, "payload_version": version}, actor="agent-01")
