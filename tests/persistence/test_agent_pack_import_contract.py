"""Shared contract suite for the agent-pack import round trip (V8-P10 J3).

Parametrised over every engine MNEMOS ships, each arm gated on its own DSN
variable — the same pattern as
``tests/persistence/test_pinakes_tiered_read_contract.py``:

* ``sqlite`` — always runs (tmp-file database, the CI reference implementation);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set, otherwise
  skips with a reason that names the variable;
* ``mysql`` / ``mariadb`` — run only when ``MNEMOS_TEST_MYSQL_DSN`` /
  ``MNEMOS_TEST_MARIADB_DSN`` is set, otherwise skip with a reason that
  names the variable;
* ``oracle`` — runs only when ``MNEMOS_TEST_ORACLE_DSN`` is set;
* ``db2`` — runs only when ``MNEMOS_TEST_DB2_DSN`` is set.

The cases are the round-trip contract (``docs/design/AGENT_PACK_EXPORT.md``
section 3.9): export, import into a target namespace, re-export, and the
entry bytes are identical; the manifest tables match on ``slug`` and
``content_hash``; importing twice reports ``conflict_skipped`` for records
whose content moved into a new revision; a tampered entry hash is refused
with nothing written. Fake-based unit cases for the same behavior run
everywhere in ``tests/test_agent_pack_export.py``.

Provisioned live databases carry 1024-dimensional embeddings; this suite
never overrides ``MNEMOS_EMBEDDING_DIM`` against a live DSN. Every row the
suite creates is deleted in a ``finally`` block, and the suite resets its
own namespaces before and after every test.
"""

from __future__ import annotations

import hashlib
import os
import uuid as _uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio

from mnemos.core.auth_context import UserContext
from tests.persistence._embedding_dim import live_settings
from mnemos.domain.pinakes import agent_pack as ap
from mnemos.domain.pinakes.agent_pack import (
    assemble_pack,
    import_envelope,
)
from mnemos.persistence.base import (
    COMPILED_RECORD_DEFAULT_STATE,
    PINAKES_RECORDS_CAPABILITY,
    BackendCapabilityMissing,
)

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"
MYSQL_DSN_ENV = "MNEMOS_TEST_MYSQL_DSN"
MARIADB_DSN_ENV = "MNEMOS_TEST_MARIADB_DSN"
ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE_DSN"
DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"

#: Every engine MNEMOS ships. ``sqlite`` always runs; the rest run when their
#: DSN variable is set.
BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")

DSN_ENVS = {
    "postgres": (POSTGRES_DSN_ENV,),
    "mysql": (MYSQL_DSN_ENV,),
    "mariadb": (MARIADB_DSN_ENV,),
    "oracle": (ORACLE_DSN_ENV,),
    "db2": (DB2_DSN_ENV,),
}


def _live_engines() -> list[str]:
    """Engines with a DSN configured, plus sqlite (always runnable).

    The same helper the sibling live-engine suites use: an engine whose DSN
    variable is set is live, and an engine whose variable is unset is not
    silently skipped.
    """
    engines = ["sqlite"]
    engines += [name for name, env in DSN_ENVS.items() if os.environ.get(env[0])]
    return engines


#: The three tables the compiled-record layer writes, in dependency order
#: (children first so a reset never leaves a parent row behind).
_RECORD_TABLES = ("pinakes_record_claims", "pinakes_record_sources", "pinakes_records")

#: The literal whitelist a reset table name must match.
_RESET_TABLE_WHITELIST = frozenset({"pinakes_record_claims", "pinakes_record_sources", "pinakes_records"})

#: Deterministic namespace prefix, so reruns start clean without a fresh database.
_NS_PREFIX = "pack-roundtrip-contract"


def _slug(name: str) -> str:
    return str(_uuid.uuid5(_uuid.NAMESPACE_URL, f"pack-roundtrip-contract/{name}"))


def _namespace(name: str) -> str:
    return f"{_NS_PREFIX}-{name}"


# ── fixture plumbing ─────────────────────────────────────────────────────────


@dataclass
class PackHandle:
    """A backend instance plus the accessors this suite drives."""

    backend: Any
    repo: Any
    namespace: str


def _settings() -> Any:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=1024))


async def _open_backend(name: str, tmp_path: Any = None) -> Any:
    """Open one engine's own backend through its own pool factory."""
    settings = _settings()
    if name == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend

        assert tmp_path is not None, "the sqlite arm needs a tmp_path"
        backend = SqliteBackend(tmp_path / "pack-roundtrip-contract.db", settings)
        await backend.open()
        return backend
    if name == "postgres":
        import asyncpg

        from mnemos.persistence.postgres import PostgresBackend

        pool = await asyncpg.create_pool(os.environ[DSN_ENVS["postgres"][0]], min_size=1, max_size=2)
        backend = PostgresBackend(pool, await live_settings("postgres", pool, default=1024))
        await backend.open()
        backend._records_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "mysql":
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

        pool = await create_mysql_pool(os.environ[DSN_ENVS["mysql"][0]], min_size=1, max_size=2)
        backend = MysqlBackend(pool, await live_settings("mysql", pool, default=1024))
        await backend.open()
        backend._records_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "mariadb":
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool

        pool = await create_mariadb_pool(os.environ[DSN_ENVS["mariadb"][0]], min_size=1, max_size=2)
        backend = MariadbBackend(pool, await live_settings("mariadb", pool, default=1024))
        await backend.open()
        backend._records_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "oracle":
        from mnemos.persistence.oracle import OracleBackend, create_oracle_pool

        pool = await create_oracle_pool(os.environ[DSN_ENVS["oracle"][0]])
        backend = OracleBackend(pool, await live_settings("oracle", pool, default=1024))
        await backend.open()
        backend._records_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "db2":
        from mnemos.persistence.db2 import Db2Backend, create_db2_pool

        pool = await create_db2_pool(os.environ[DSN_ENVS["db2"][0]], min_size=1, max_size=2)
        backend = Db2Backend(pool, await live_settings("db2", pool, default=1024, db2_dialect="compat"))
        await backend.open()
        backend._records_pool = pool  # type: ignore[attr-defined]
        return backend
    raise AssertionError(f"unknown backend {name!r}")


async def _close_backend(backend: Any) -> None:
    try:
        await backend.close()
    finally:
        pool = getattr(backend, "_records_pool", None)
        if pool is not None:
            close = getattr(pool, "close", None)
            if close is not None:
                try:
                    result = close()
                    if __import__("asyncio").iscoroutine(result):
                        await result
                except Exception:  # noqa: BLE001 - teardown only
                    pass


async def _sql(backend: Any, sql: str, params: tuple = (), *, fetch: bool = False) -> list[tuple]:
    """Run one ``?``-style statement on the engine's own pool and commit."""

    engine = type(backend).__name__.removesuffix("Backend").removesuffix("Native").lower()
    if engine == "sqlite":
        async with backend.transactional() as tx:
            # The cursor is created before the try, so a failed execute
            # leaves no half-open cursor for the finally to touch.
            cursor = None
            try:
                cursor = await tx.conn.execute(sql, params)
                fetched = await cursor.fetchall() if fetch else []
            finally:
                if cursor is not None:
                    await cursor.close()
            return [tuple(r.values()) if hasattr(r, "values") else tuple(r) for r in fetched]
    pool = backend._records_pool  # type: ignore[attr-defined]
    if engine == "postgres":
        from itertools import count

        counter = count(1)
        query = "".join(f"${next(counter)}" if ch == "?" else ch for ch in sql)
        async with pool.acquire() as conn:
            if fetch:
                return [tuple(r) for r in await conn.fetch(query, *params)]
            await conn.execute(query, *params)
            return []
    if engine in ("mysql", "mariadb"):
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql.replace("?", "%s"), params)
                rows = [tuple(r) for r in await cur.fetchall()] if fetch else []
            await conn.commit()
            return rows
    from mnemos.persistence.oracle_helpers import _call

    if engine == "oracle":
        from itertools import count

        counter = count(1)
        query = "".join(f":{next(counter)}" if ch == "?" else ch for ch in sql)
    elif engine == "db2":
        # Db2 uses positional ``?`` binds natively; keep the statement as is.
        query = sql
    else:
        query = sql
    async with pool.acquire() as conn:
        cur = conn.cursor()
        try:
            await _call(cur.execute, query, params)
            rows = [tuple(r) for r in await _call(cur.fetchall)] if fetch else []
        finally:
            await _call(cur.close)
        await _call(conn.commit)


async def _reset_namespace(backend: Any, namespace: str) -> None:
    """Delete this test's own rows; the namespace value is always bound."""
    for table in _RECORD_TABLES:
        if table not in _RESET_TABLE_WHITELIST:
            raise ValueError(f"reset table {table!r} is outside the whitelist")
        await _sql(backend, f"DELETE FROM {table} WHERE namespace = ?", (namespace,))


async def _live_handle(name: str, tmp_path: Any = None) -> AsyncIterator[PackHandle]:
    """Open a live engine and reset this arm's namespaces on the way out."""
    namespace = _namespace(name)
    backend = await _open_backend(name, tmp_path)
    try:
        yield PackHandle(backend=backend, repo=backend.pinakes_records, namespace=namespace)
    finally:
        try:
            await _reset_namespace(backend, namespace)
            await _reset_namespace(backend, f"{namespace}-target")
        finally:
            await _close_backend(backend)


@pytest_asyncio.fixture
async def packs(request: Any, tmp_path: Any) -> AsyncIterator[PackHandle]:
    """Yield a live round-trip handle for the requested backend, or skip."""
    backend_name = request.param
    if backend_name not in BACKENDS:
        raise AssertionError(f"{backend_name!r} is not an engine MNEMOS ships")
    if backend_name == "sqlite":
        async for handle in _live_handle("sqlite", tmp_path):
            yield handle
        return
    dsn_env = DSN_ENVS[backend_name][0]
    if not os.environ.get(dsn_env):
        pytest.skip(f"{backend_name} backend not configured — set {dsn_env} to a live database to run this arm")
    async for handle in _live_handle(backend_name):
        yield handle


def _conforming():
    """Parametrize ``packs`` over every engine MNEMOS ships."""
    return pytest.mark.parametrize(
        "packs",
        [pytest.param(name, id=name) for name in BACKENDS],
        indirect=True,
    )


def _user(namespace: str) -> UserContext:
    return UserContext(user_id="u1", group_ids=[], role="user", namespace=namespace, authenticated=True)


# ── seed + export helpers ────────────────────────────────────────────────────


async def _seed(handle: PackHandle, slug: str, **overrides: Any) -> None:
    """Write one record (header + claims + provenance) through the ABC."""
    namespace = handle.namespace
    subject = overrides.pop("subject", f"Subject {slug}")
    gist = overrides.pop("gist", f"One-line gist for {slug}.")
    body = overrides.pop("body", f"Full body text for {slug}. " * 10)
    chash = overrides.pop("content_hash", hashlib.sha256(slug.encode()).hexdigest())
    namespace = overrides.pop("namespace", namespace)
    permission = overrides.pop("permission", None)
    source_hash = overrides.pop("source_hash", "source-hash-0")
    async with handle.backend.transactional() as tx:
        await handle.repo.replace_record(
            tx,
            namespace=namespace,
            slug=slug,
            subject=subject,
            gist=gist,
            body=body,
            entities=["contract"],
            valid_from=None,
            valid_until=None,
            confidence=0.75,
            content_hash=chash,
            permission=permission,
            compiler_version="compiler-1",
            state=COMPILED_RECORD_DEFAULT_STATE,
            claims=[
                {
                    "claim_text": f"Claim text for {slug}.",
                    "source_memory_ids": ["mem-0"],
                }
            ],
            sources=[
                {
                    "source_memory_id": "mem-0",
                    "source_version": 3,
                    "content_hash": source_hash,
                    "permission": None,
                    "vault_state": "open",
                }
            ],
            **overrides,
        )


async def _export(handle: PackHandle, namespace: str, tier: int = 2):
    """Read the corpus rows and assemble a pack (J2 reads; J3 asserts bytes)."""
    repo = handle.repo
    async with handle.backend.transactional() as tx:
        rows = await repo.list_records(tx, namespace=namespace, state=None, states=None, limit=1000)
        inputs = []
        for row in rows:
            claims = await repo.list_claims(tx, namespace=namespace, slug=str(row["slug"]))
            sources = await repo.list_record_sources(tx, namespace=namespace, slug=str(row["slug"]))
            inputs.append(ap.PackRecordInput(row=row, claims=claims, sources=sources))
    user = _user(namespace)
    return assemble_pack(inputs, namespace=namespace, user=user, tier=tier)


# ── round trip on every engine ───────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_double_export_is_byte_identical(packs: PackHandle) -> None:
    first_slug = _slug("double-export")
    await _reset_namespace(packs.backend, packs.namespace)
    try:
        await _seed(packs, first_slug)
        first = await _export(packs, packs.namespace)
        second = await _export(packs, packs.namespace)
        assert first.files() == second.files()
    finally:
        await _reset_namespace(packs.backend, packs.namespace)


def _envelope_of(pack: Any) -> tuple[dict[str, Any], dict[str, str]]:
    import json as _json

    return _json.loads(pack.manifest_json), {f.path: f.content for f in pack.entries}


async def _rows(handle: PackHandle, namespace: str) -> list[Any]:
    async with handle.backend.transactional() as tx:
        return list(await handle.repo.list_records(tx, namespace=namespace, state=None, states=None, limit=1000))


@pytest.mark.asyncio
@_conforming()
async def test_round_trip_from_pack_bytes_reproduces_entry_bytes(packs: PackHandle) -> None:
    target = f"{packs.namespace}-target"
    await _reset_namespace(packs.backend, packs.namespace)
    await _reset_namespace(packs.backend, target)
    try:
        await _seed(packs, _slug("round-trip-a"))
        await _seed(
            packs, _slug("round-trip-b"), body="Body with # heading and - bullet and [link](u).\n\nSecond paragraph."
        )
        pack = await _export(packs, packs.namespace)
        assert pack.entries, "the fixture corpus must export entries"
        manifest, contents = _envelope_of(pack)
        result = await import_envelope(
            packs.backend, namespace=target, user=_user(target), manifest=manifest, entries=contents, batch_size=1
        )
        assert result.imported == 2
        assert result.conflict_skipped == 0 and result.refused == 0
        re_export = await _export(packs, target)
        assert {f.path: f.content for f in re_export.entries} == contents
        assert {e.slug: e.content_hash for e in re_export.manifest.entries} == {
            e.slug: e.content_hash for e in pack.manifest.entries
        }
        assert all(e.revision == 1 for e in re_export.manifest.entries)
    finally:
        await _reset_namespace(packs.backend, packs.namespace)
        await _reset_namespace(packs.backend, target)


@pytest.mark.asyncio
@_conforming()
async def test_framed_export_imports_and_round_trips(packs: PackHandle) -> None:
    from mnemos.core.injection_defense import frame_untrusted

    target = f"{packs.namespace}-target"
    await _reset_namespace(packs.backend, packs.namespace)
    await _reset_namespace(packs.backend, target)
    try:
        await _seed(packs, _slug("framed"))
        pack = await _export(packs, packs.namespace)
        manifest, contents = _envelope_of(pack)
        framed = {path: frame_untrusted(text) for path, text in contents.items()}
        sealed = dict(manifest)
        sealed["entries"] = [
            {**row, "sha256": ap.compute_entry_sha256(framed[row["path"]])} for row in manifest["entries"]
        ]
        sealed["pack_digest"] = ap.compute_pack_digest(sealed)
        result = await import_envelope(
            packs.backend, namespace=target, user=_user(target), manifest=sealed, entries=framed
        )
        assert result.imported == 1
        re_export = await _export(packs, target)
        assert {f.path: f.content for f in re_export.entries} == contents
    finally:
        await _reset_namespace(packs.backend, packs.namespace)
        await _reset_namespace(packs.backend, target)


@pytest.mark.asyncio
@_conforming()
async def test_reimport_of_the_same_pack_writes_nothing(packs: PackHandle) -> None:
    target = f"{packs.namespace}-target"
    await _reset_namespace(packs.backend, packs.namespace)
    await _reset_namespace(packs.backend, target)
    try:
        await _seed(packs, _slug("again"))
        manifest, contents = _envelope_of(await _export(packs, packs.namespace))
        user = _user(target)
        first = await import_envelope(packs.backend, namespace=target, user=user, manifest=manifest, entries=contents)
        assert first.imported == 1
        second = await import_envelope(packs.backend, namespace=target, user=user, manifest=manifest, entries=contents)
        assert second.imported == 0 and second.conflict_skipped == 1
        assert second.outcomes[0][1].reason == ap.IMPORT_REASON_UNCHANGED
        assert [row["revision"] for row in await _rows(packs, target)] == [1]
    finally:
        await _reset_namespace(packs.backend, packs.namespace)
        await _reset_namespace(packs.backend, target)


@pytest.mark.asyncio
@_conforming()
async def test_import_never_overwrites_a_newer_stored_build(packs: PackHandle) -> None:
    target = f"{packs.namespace}-target"
    await _reset_namespace(packs.backend, packs.namespace)
    await _reset_namespace(packs.backend, target)
    slug = _slug("newer-local")
    other_hash = hashlib.sha256(b"a local rebuild").hexdigest()
    try:
        await _seed(packs, slug)
        # The target holds two builds of the slug with different content.
        await _seed(packs, slug, namespace=target, body="first local build", content_hash=other_hash)
        await _seed(
            packs, slug, namespace=target, body="second local build", content_hash=other_hash, expected_revision=1
        )
        manifest, contents = _envelope_of(await _export(packs, packs.namespace))
        result = await import_envelope(
            packs.backend, namespace=target, user=_user(target), manifest=manifest, entries=contents
        )
        assert result.imported == 0 and result.conflict_skipped == 1
        assert result.outcomes[0][1].reason == ap.IMPORT_REASON_STORED_NOT_OLDER
        (row,) = await _rows(packs, target)
        assert row["revision"] == 2 and row["body"] == "second local build"
        assert row["content_hash"] == other_hash
    finally:
        await _reset_namespace(packs.backend, packs.namespace)
        await _reset_namespace(packs.backend, target)


@pytest.mark.asyncio
@_conforming()
async def test_import_rebuilds_an_older_stored_build(packs: PackHandle) -> None:
    target = f"{packs.namespace}-target"
    await _reset_namespace(packs.backend, packs.namespace)
    await _reset_namespace(packs.backend, target)
    slug = _slug("older-local")
    try:
        await _seed(packs, slug)
        await _seed(packs, slug, body="source build two", expected_revision=1)
        await _seed(packs, slug, body="source build three", expected_revision=2)
        await _seed(
            packs, slug, namespace=target, body="stale local build", content_hash=hashlib.sha256(b"old").hexdigest()
        )
        pack = await _export(packs, packs.namespace)
        manifest, contents = _envelope_of(pack)
        assert [e.revision for e in pack.manifest.entries] == [3]
        result = await import_envelope(
            packs.backend, namespace=target, user=_user(target), manifest=manifest, entries=contents
        )
        assert result.imported == 1 and result.conflict_skipped == 0
        (row,) = await _rows(packs, target)
        assert row["revision"] == 2 and row["body"] == "source build three"
    finally:
        await _reset_namespace(packs.backend, packs.namespace)
        await _reset_namespace(packs.backend, target)


@pytest.mark.asyncio
@_conforming()
async def test_import_keeps_a_stored_permission_by_not_rebuilding(packs: PackHandle) -> None:
    target = f"{packs.namespace}-target"
    await _reset_namespace(packs.backend, packs.namespace)
    await _reset_namespace(packs.backend, target)
    slug = _slug("restricted")
    private = {"scope": "private", "principals": ["u9"]}
    try:
        await _seed(packs, slug)
        await _seed(packs, slug, body="source build two", expected_revision=1)
        await _seed(packs, slug, body="source build three", expected_revision=2)
        await _seed(packs, slug, namespace=target, body="private build", permission=private, content_hash="b" * 64)
        manifest, contents = _envelope_of(await _export(packs, packs.namespace))
        result = await import_envelope(
            packs.backend, namespace=target, user=_user(target), manifest=manifest, entries=contents
        )
        assert result.imported == 0 and result.conflict_skipped == 1
        assert result.outcomes[0][1].reason == ap.IMPORT_REASON_STORED_RESTRICTED
        (row,) = await _rows(packs, target)
        assert row["revision"] == 1 and row["body"] == "private build"
        assert dict(row["permission"]) == private
    finally:
        await _reset_namespace(packs.backend, packs.namespace)
        await _reset_namespace(packs.backend, target)


@pytest.mark.asyncio
@_conforming()
async def test_equal_revision_with_other_content_is_not_overwritten(packs: PackHandle) -> None:
    target = f"{packs.namespace}-target"
    await _reset_namespace(packs.backend, packs.namespace)
    await _reset_namespace(packs.backend, target)
    slug = _slug("equal-revision")
    try:
        await _seed(packs, slug)
        await _seed(packs, slug, namespace=target, body="local build", content_hash="c" * 64)
        manifest, contents = _envelope_of(await _export(packs, packs.namespace))
        result = await import_envelope(
            packs.backend, namespace=target, user=_user(target), manifest=manifest, entries=contents
        )
        assert result.outcomes[0][1].reason == ap.IMPORT_REASON_STORED_NOT_OLDER
        (row,) = await _rows(packs, target)
        assert row["revision"] == 1 and row["body"] == "local build"
    finally:
        await _reset_namespace(packs.backend, packs.namespace)
        await _reset_namespace(packs.backend, target)


@pytest.mark.asyncio
@_conforming()
async def test_masked_source_hash_is_stored_empty_and_sources_are_open(packs: PackHandle) -> None:
    target = f"{packs.namespace}-target"
    await _reset_namespace(packs.backend, packs.namespace)
    await _reset_namespace(packs.backend, target)
    slug = _slug("masked-hash")
    try:
        await _seed(packs, slug, source_hash=hashlib.sha256(b"source").hexdigest())
        manifest, contents = _envelope_of(await _export(packs, packs.namespace))
        assert "[REDACTED]" in next(iter(contents.values()))
        result = await import_envelope(
            packs.backend, namespace=target, user=_user(target), manifest=manifest, entries=contents
        )
        assert result.imported == 1
        async with packs.backend.transactional() as tx:
            sources = list(await packs.repo.list_record_sources(tx, namespace=target, slug=slug))
        assert len(sources) == 1
        assert sources[0]["content_hash"] is None
        assert sources[0]["vault_state"] == "open"
        assert sources[0]["source_memory_id"] == "mem-0" and sources[0]["source_version"] == 3
    finally:
        await _reset_namespace(packs.backend, packs.namespace)
        await _reset_namespace(packs.backend, target)


@pytest.mark.asyncio
@_conforming()
async def test_concurrent_rebuild_is_a_conflict_through_the_real_fence(packs: PackHandle) -> None:
    """A rebuild landing between the import's read and its write trips the engine's own fence."""
    target = f"{packs.namespace}-target"
    await _reset_namespace(packs.backend, packs.namespace)
    await _reset_namespace(packs.backend, target)
    slug = _slug("racing")
    try:
        await _seed(packs, slug)
        await _seed(packs, slug, body="source build two", expected_revision=1)
        await _seed(
            packs, slug, namespace=target, body="first local build", content_hash=hashlib.sha256(b"old").hexdigest()
        )
        manifest, contents = _envelope_of(await _export(packs, packs.namespace))
        from mnemos.persistence.base import require_pinakes_records

        live_repo = require_pinakes_records(packs.backend)
        real_replace = live_repo.replace_record
        calls: list[int | None] = []

        async def _racing_replace(tx: Any, **kwargs: Any) -> Any:
            calls.append(kwargs.get("expected_revision"))
            if len(calls) == 1:
                # Another writer rebuilds the record first, through the real write path.
                await real_replace(
                    tx,
                    **{**kwargs, "body": "concurrent build", "content_hash": hashlib.sha256(b"racer").hexdigest()},
                )
            return await real_replace(tx, **kwargs)

        live_repo.replace_record = _racing_replace  # type: ignore[method-assign]
        try:
            result = await import_envelope(
                packs.backend, namespace=target, user=_user(target), manifest=manifest, entries=contents
            )
        finally:
            live_repo.replace_record = real_replace  # type: ignore[method-assign]
        assert calls == [1], "the import must have attempted a fenced write on revision 1"
        assert result.imported == 0 and result.conflict_skipped == 1
        assert result.outcomes[0][1].reason == ap.IMPORT_REASON_STALE
        (row,) = await _rows(packs, target)
        assert row["revision"] == 2 and row["body"] == "concurrent build"
    finally:
        await _reset_namespace(packs.backend, packs.namespace)
        await _reset_namespace(packs.backend, target)


@pytest.mark.asyncio
@_conforming()
async def test_tampered_entry_hash_writes_nothing(packs: PackHandle) -> None:
    target = f"{packs.namespace}-target"
    await _reset_namespace(packs.backend, packs.namespace)
    await _reset_namespace(packs.backend, target)
    try:
        await _seed(packs, _slug("tampered"))
        pack = await _export(packs, packs.namespace)
        manifest, contents = _envelope_of(pack)
        contents[pack.entries[0].path] = contents[pack.entries[0].path] + "x"
        result = await import_envelope(
            packs.backend, namespace=target, user=_user(target), manifest=manifest, entries=contents
        )
        assert result.imported == 0 and result.refused == 1
        assert await _rows(packs, target) == []
    finally:
        await _reset_namespace(packs.backend, packs.namespace)
        await _reset_namespace(packs.backend, target)


@pytest.mark.asyncio
@_conforming()
async def test_import_goes_through_the_capability_gate(packs: PackHandle) -> None:
    """The import path answers the capability error without the capability."""

    class _NoCapabilityBackend:
        @property
        def capabilities(self) -> set[str]:
            return set()

        def transactional(self) -> Any:  # pragma: no cover - never reached
            raise AssertionError("the capability gate must fire before a transaction opens")

    assert PINAKES_RECORDS_CAPABILITY in packs.backend.capabilities
    await _seed(packs, _slug("gate"))
    try:
        manifest, contents = _envelope_of(await _export(packs, packs.namespace))
        with pytest.raises(BackendCapabilityMissing):
            await import_envelope(
                _NoCapabilityBackend(),
                namespace=packs.namespace,
                user=_user(packs.namespace),
                manifest=manifest,
                entries=contents,
            )
    finally:
        await _reset_namespace(packs.backend, packs.namespace)


def test_missing_live_dsn_engines_skip_with_reason() -> None:
    """The skip set is honest and every variable name is a real one."""
    for name, envs in DSN_ENVS.items():
        env = envs[0]
        assert env.startswith("MNEMOS_TEST_") and env.endswith("_DSN"), (
            f"{name} reads {env!r}, which is not a MNEMOS_TEST_*_DSN variable"
        )
    live = set(_live_engines())
    assert "sqlite" in live
    for name, env in DSN_ENVS.items():
        configured = bool(os.environ.get(env[0]))
        assert (name in live) is configured, (
            f"{name} is in the live set ({sorted(live)}) but its DSN "
            f"variable {env} {'is' if configured else 'is not'} set"
        )
