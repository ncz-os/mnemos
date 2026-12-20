"""Shared contract suite for the PINAKES rejection feedback loop (feature 5.4).

Parametrised over every engine MNEMOS ships, each arm gated on its own DSN
variable:

* ``sqlite`` — always runs (tmp-file database, the CI reference implementation);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set, otherwise
  skips with a reason that names the variable;
* ``mysql`` / ``mariadb`` — run only when ``MNEMOS_TEST_MYSQL_DSN`` /
  ``MNEMOS_TEST_MARIADB_DSN`` is set, otherwise skip with a reason that names
  the variable;
* ``oracle`` — runs only when ``MNEMOS_TEST_ORACLE`` is set;
* ``db2`` — runs only when ``MNEMOS_TEST_DB2_DSN`` is set.

The same adapter body serves all six engines (``mnemos.persistence.pinakes_review``),
so these cases are the contract rather than the implementation:

1. a rejection is stored against the revision it judged and reads back with the
   reason, the detail and the reviewer that recorded it;
2. an over-long reason and an over-long detail are stored clipped to the widths
   the shipped migrations declare, so the write cannot fail on any engine;
3. the feedback read is bounded — the default window applies when the caller
   names none, a named window is honoured, and a window above the ceiling is
   refused before any statement runs;
4. the rows come back newest first, so the bounded window is the most recent
   feedback;
5. ``clear_rejection`` removes exactly the feedback recorded against one
   revision and leaves the rest;
6. the compile context built from the stored rows is framed as untrusted data,
   bounded, and identical in shape on every engine — the rules read rows, not
   the SQL that produced them;
7. ``type(cls).__abstractmethods__`` is empty for the repository every engine
   exposes, so no engine ships a half-implemented feedback contract.
"""

from __future__ import annotations

import asyncio
import os
import uuid as _uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import pytest
import pytest_asyncio

from tests.persistence._test_purge import purge_pinakes_namespace

from mnemos.core.injection_defense import FRAME_OPEN, is_framed
from mnemos.domain.pinakes.compile_context import (
    MAX_CONTEXT_ENTRIES,
    bound_entries,
    render_block,
)
from mnemos.domain.pinakes.lifecycle import PinakesLifecycle
from mnemos.persistence.base import CompiledRecordRepository, PinakesReviewRepository
from mnemos.persistence.pinakes_review import (
    MAX_DETAIL_LENGTH,
    MAX_FEEDBACK_PER_PAGE,
    MAX_FEEDBACK_READ_LIMIT,
    MAX_REASON_LENGTH,
)

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"
MYSQL_DSN_ENV = "MNEMOS_TEST_MYSQL_DSN"
MARIADB_DSN_ENV = "MNEMOS_TEST_MARIADB_DSN"
ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE"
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

# ── names owned by this test process ─────────────────────────────────────────

_RUN_TOKEN = _uuid.uuid4().hex
_OWNED_NAMESPACES: set[str] = set()


def _slug(name: str) -> str:
    """Deterministic slug text so reruns and sibling tests start clean."""
    return str(_uuid.uuid5(_uuid.NAMESPACE_URL, f"pinakes-reject-feedback/{name}"))


def _namespace(name: str) -> str:
    namespace = f"feedback-contract-{_RUN_TOKEN}-{name}"
    _OWNED_NAMESPACES.add(namespace)
    return namespace


# ── fixture plumbing ─────────────────────────────────────────────────────────


@dataclass
class FeedbackHandle:
    """A backend instance plus the two accessors this suite drives."""

    backend: Any
    repo: PinakesReviewRepository
    lifecycle: PinakesLifecycle
    transaction: Any


def _settings() -> Any:
    from tests.persistence._embedding_dim import provisioned_settings

    # SQLite arms and engines with no readable width use the local default;
    # live engines mirror the provisioned width (read below, before the
    # backend is constructed).
    return provisioned_settings(db2_dialect="compat")


async def _provisioned_width(name: str, pool: Any) -> Any:
    """The provisioned embedding width for ``name``, read with the product reader."""
    if name == "postgres":
        from mnemos.persistence.schema import read_postgres_embedding_column_dim

        async with pool.acquire() as conn:
            return await read_postgres_embedding_column_dim(conn)
    if name in ("mysql", "mariadb"):
        from mnemos.persistence.schema import read_mysql_embedding_column_dim

        cls = _mysql_family_class(name)
        async with pool.acquire() as conn:
            table, column = cls._embedding_column_target
            return await read_mysql_embedding_column_dim(conn, table, column)
    if name == "oracle":
        from mnemos.persistence.schema import read_oracle_embedding_column_dim

        async with pool.acquire() as conn:
            return await read_oracle_embedding_column_dim(conn)
    if name == "db2":
        from mnemos.persistence.schema import read_db2_embedding_column_dim

        async with pool.acquire() as conn:
            return await read_db2_embedding_column_dim(conn)
    return None


def _mysql_family_class(name: str) -> Any:
    if name == "mysql":
        from mnemos.persistence.mysql import MysqlBackend

        return MysqlBackend
    from mnemos.persistence.mariadb import MariadbBackend

    return MariadbBackend


async def _open_backend(name: str, tmp_path: Any = None) -> Any:
    """Open one engine's own backend through its own pool factory."""
    if name == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend

        assert tmp_path is not None, "the sqlite arm needs a tmp_path"
        backend = SqliteBackend(tmp_path / "pinakes-reject-feedback.db", _settings())
        await backend.open()
        return backend
    if name == "postgres":
        import asyncpg

        from mnemos.persistence.postgres import PostgresBackend
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await asyncpg.create_pool(os.environ[DSN_ENVS["postgres"][0]], min_size=1, max_size=2)
        width = await _provisioned_width(name, pool)
        backend = PostgresBackend(pool, provisioned_settings(width, db2_dialect="compat"))
        await backend.open()
        backend._feedback_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "mysql":
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_mysql_pool(os.environ[DSN_ENVS["mysql"][0]], min_size=1, max_size=2)
        width = await _provisioned_width(name, pool)
        backend = MysqlBackend(pool, provisioned_settings(width, db2_dialect="compat"))
        await backend.open()
        backend._feedback_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "mariadb":
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_mariadb_pool(os.environ[DSN_ENVS["mariadb"][0]], min_size=1, max_size=2)
        width = await _provisioned_width(name, pool)
        backend = MariadbBackend(pool, provisioned_settings(width, db2_dialect="compat"))
        await backend.open()
        backend._feedback_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "oracle":
        from mnemos.persistence.oracle import OracleBackend, create_oracle_pool
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_oracle_pool(os.environ[DSN_ENVS["oracle"][0]])
        width = await _provisioned_width(name, pool)
        backend = OracleBackend(pool, provisioned_settings(width, db2_dialect="compat"))
        await backend.open()
        backend._feedback_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "db2":
        from mnemos.persistence.db2 import Db2Backend, create_db2_pool
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_db2_pool(os.environ[DSN_ENVS["db2"][0]], min_size=1, max_size=2)
        width = await _provisioned_width(name, pool)
        backend = Db2Backend(pool, provisioned_settings(width, db2_dialect="compat"))
        await backend.open()
        backend._feedback_pool = pool  # type: ignore[attr-defined]
        return backend
    raise AssertionError(f"unknown backend {name!r}")


async def _close_backend(backend: Any) -> None:
    try:
        await backend.close()
    finally:
        pool = getattr(backend, "_feedback_pool", None)
        if pool is not None:
            close = getattr(pool, "close", None)
            if close is not None:
                # backend.close() already closed the pool on some engines; a second close is a no-op.
                try:
                    result = close()
                    if asyncio.iscoroutine(result):
                        await result
                except Exception:  # noqa: BLE001 - teardown only
                    pass


async def _sql(backend: Any, sql: str, params: tuple = (), *, fetch: bool = False) -> list[tuple]:
    """Run one ``?``-style statement on the engine's own pool and commit."""
    engine = type(backend).__name__.removesuffix("Backend").removesuffix("Native").lower()
    if engine == "sqlite":
        async with backend.transactional() as tx:
            cursor = await tx.conn.execute(sql, params)
            try:
                return (
                    [tuple(r.values()) if hasattr(r, "values") else tuple(r) for r in await cursor.fetchall()]
                    if fetch
                    else []
                )
            finally:
                await cursor.close()
    pool = backend._feedback_pool  # type: ignore[attr-defined]
    if engine == "postgres":
        counter = iter(range(1, 100))
        query = "".join(f"${next(counter)}" if ch == "?" else ch for ch in sql)
        async with pool.acquire() as conn:
            if fetch:
                return [tuple(r) for r in await conn.fetch(query, *params)]
            await conn.execute(query, *params)
            return []
    if engine in ("mysql", "mariadb"):
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql.replace("?", "%s"), params or None)
                rows = [tuple(r) for r in await cur.fetchall()] if fetch else []
            await conn.commit()
            return rows
    from mnemos.persistence.oracle_helpers import _call

    if engine == "oracle":
        counter = iter(range(1, 100))
        query = "".join(f":{next(counter)}" if ch == "?" else ch for ch in sql)
    else:
        query = sql
    async with pool.acquire() as conn:
        cur = conn.cursor()
        try:
            await _call(cur.execute, query, list(params))
            rows = [tuple(r) for r in await _call(cur.fetchall)] if fetch else []
        finally:
            await _call(cur.close)
        await _call(conn.commit)
        return rows


async def _reset(backend: Any, namespace: str) -> None:
    """Delete this suite's own rows before and after a test so reruns pass.

    The live databases are shared between lanes, so a fixture that only
    inserted would leave rows behind and the next run's bounded-window
    assertions would be wrong.
    """
    await purge_pinakes_namespace(_sql, backend, suite_prefix="feedback-contract-", namespace=namespace)


async def _live_handle(name: str, tmp_path: Any = None) -> AsyncIterator[FeedbackHandle]:
    namespace = _namespace(name)
    backend = await _open_backend(name, tmp_path)
    try:
        await _reset(backend, namespace)
        yield FeedbackHandle(
            backend=backend,
            repo=backend.pinakes_review,
            lifecycle=PinakesLifecycle.from_backend(backend),
            transaction=backend.transactional,
        )
    finally:
        try:
            for owned_namespace in tuple(_OWNED_NAMESPACES):
                await _reset(backend, owned_namespace)
                _OWNED_NAMESPACES.discard(owned_namespace)
        finally:
            await _close_backend(backend)


@pytest_asyncio.fixture
async def feedback(request: Any, tmp_path: Any) -> AsyncIterator[FeedbackHandle]:
    """Yield a live feedback handle for the requested backend, or skip."""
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
    """Parametrize ``feedback`` over every engine MNEMOS ships."""
    return pytest.mark.parametrize(
        "feedback",
        [pytest.param(name, id=name) for name in BACKENDS],
        indirect=True,
    )


# ── helpers ──────────────────────────────────────────────────────────────────


async def _file_a_letter(handle: FeedbackHandle, namespace: str, slug: str, content_hash: str) -> None:
    """Create the review row the feedback is recorded against."""
    async with handle.transaction() as tx:
        await handle.repo.record_content_write(
            tx,
            namespace=namespace,
            slug=slug,
            content_hash=content_hash,
            expected_content_hash=None,
            create_only=True,
        )


async def _record(
    handle: FeedbackHandle,
    namespace: str,
    slug: str,
    *,
    revision: int,
    reason: str,
    detail: str = "",
    rejected_by: str | None = "rev",
) -> dict[str, Any] | None:
    async with handle.transaction() as tx:
        return await handle.repo.append_rejection(
            tx,
            namespace=namespace,
            slug=slug,
            revision=revision,
            reason=reason,
            detail=detail,
            rejected_by=rejected_by,
        )


async def _read(handle: FeedbackHandle, namespace: str, slug: str, **kwargs: Any) -> list[dict[str, Any]]:
    async with handle.transaction() as tx:
        return await handle.repo.list_rejections(tx, namespace=namespace, slug=slug, **kwargs)


# ── structural conformance ───────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_backend_is_fully_conformant(feedback: FeedbackHandle) -> None:
    assert isinstance(feedback.repo, PinakesReviewRepository)
    assert not type(feedback.repo).__abstractmethods__, (
        f"{type(feedback.repo).__name__} still has abstract methods: "
        f"{sorted(type(feedback.repo).__abstractmethods__)}"
    )
    # The compiled-record layer shares the namespace; both must be complete.
    assert isinstance(feedback.backend.pinakes_records, CompiledRecordRepository)
    for operation in ("append_rejection", "list_rejections", "clear_rejection"):
        assert callable(getattr(feedback.repo, operation)), operation


# ── 1. the reason is stored and reads back ───────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_a_rejection_is_stored_against_the_revision_it_judged(feedback: FeedbackHandle) -> None:
    namespace = _namespace("stored")
    slug = _slug("stored")
    await _file_a_letter(feedback, namespace, slug, "h" * 64)

    row = await _record(feedback, namespace, slug, revision=4, reason="needs a citation", detail="line 3 has no source")

    assert row is not None
    assert row["namespace"] == namespace
    assert row["slug"] == slug
    assert row["revision"] == 4
    assert row["reason"] == "needs a citation"
    assert row["detail"] == "line 3 has no source"
    assert row["rejected_by"] == "rev"
    assert row["id"] is not None

    rows = await _read(feedback, namespace, slug, revision=4)
    assert len(rows) == 1
    assert rows[0]["reason"] == "needs a citation"
    assert rows[0]["revision"] == 4
    await _reset(feedback.backend, namespace)


# ── 2. the write is bounded ──────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_an_over_long_reason_and_detail_are_stored_clipped(feedback: FeedbackHandle) -> None:
    namespace = _namespace("clipped")
    slug = _slug("clipped")
    await _file_a_letter(feedback, namespace, slug, "h" * 64)

    row = await _record(
        feedback,
        namespace,
        slug,
        revision=1,
        reason="R" * 500,
        detail="D" * 9000,
    )

    assert row is not None
    assert len(row["reason"]) == MAX_REASON_LENGTH
    assert len(row["detail"]) == MAX_DETAIL_LENGTH
    assert row["reason"] == "R" * MAX_REASON_LENGTH
    await _reset(feedback.backend, namespace)


# ── 3. the read is bounded ───────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_the_default_read_window_is_bounded(feedback: FeedbackHandle) -> None:
    namespace = _namespace("window")
    slug = _slug("window")
    await _file_a_letter(feedback, namespace, slug, "h" * 64)
    for index in range(MAX_FEEDBACK_PER_PAGE + 4):
        await _record(feedback, namespace, slug, revision=index + 1, reason=f"note {index}")

    rows = await _read(feedback, namespace, slug)

    assert len(rows) == MAX_FEEDBACK_PER_PAGE
    await _reset(feedback.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_a_named_window_is_honoured(feedback: FeedbackHandle) -> None:
    namespace = _namespace("named")
    slug = _slug("named")
    await _file_a_letter(feedback, namespace, slug, "h" * 64)
    for index in range(4):
        await _record(feedback, namespace, slug, revision=index + 1, reason=f"note {index}")

    rows = await _read(feedback, namespace, slug, limit=2)

    assert len(rows) == 2
    await _reset(feedback.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_a_window_above_the_ceiling_is_refused(feedback: FeedbackHandle) -> None:
    namespace = _namespace("ceiling")
    slug = _slug("ceiling")

    with pytest.raises(ValueError):
        await _read(feedback, namespace, slug, limit=10_000)
    await _reset(feedback.backend, namespace)


# ── 4. newest first ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_feedback_reads_back_newest_first(feedback: FeedbackHandle) -> None:
    namespace = _namespace("order")
    slug = _slug("order")
    await _file_a_letter(feedback, namespace, slug, "h" * 64)
    for index in range(3):
        await _record(feedback, namespace, slug, revision=index + 1, reason=f"note {index}")

    rows = await _read(feedback, namespace, slug)

    revisions = [row["revision"] for row in rows]
    assert revisions == sorted(revisions, reverse=True)
    await _reset(feedback.backend, namespace)


# ── 5. clearing one revision leaves the rest ─────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_clearing_one_revision_leaves_the_others(feedback: FeedbackHandle) -> None:
    namespace = _namespace("cleared")
    slug = _slug("cleared")
    await _file_a_letter(feedback, namespace, slug, "h" * 64)
    await _record(feedback, namespace, slug, revision=1, reason="first note")
    await _record(feedback, namespace, slug, revision=2, reason="second note")

    async with feedback.transaction() as tx:
        removed = await feedback.repo.clear_rejection(tx, namespace=namespace, slug=slug, revision=1)

    assert removed == 1
    rows = await _read(feedback, namespace, slug)
    assert [row["revision"] for row in rows] == [2]
    await _reset(feedback.backend, namespace)


# ── 6. the compile context is framed and engine-neutral ──────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_the_compile_context_is_framed_and_bounded(feedback: FeedbackHandle) -> None:
    namespace = _namespace("context")
    slug = _slug("context")
    await _file_a_letter(feedback, namespace, slug, "h" * 64)
    for index in range(MAX_CONTEXT_ENTRIES + 3):
        await _record(feedback, namespace, slug, revision=index + 1, reason=f"note {index}")

    context = await feedback.lifecycle.compile_context(namespace=namespace, slug=slug)

    assert len(context.entries) == MAX_CONTEXT_ENTRIES
    assert context.truncated is True
    assert FRAME_OPEN in context.feedback
    assert is_framed(context.feedback.split("\n", 1)[1])
    # The newest feedback is the part that survives the bound.
    assert context.entries[0].revision == MAX_CONTEXT_ENTRIES + 3
    await _reset(feedback.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_the_compile_context_matches_the_pure_rendering(feedback: FeedbackHandle) -> None:
    """The stored rows render exactly what the pure rules render."""
    namespace = _namespace("parity")
    slug = _slug("parity")
    await _file_a_letter(feedback, namespace, slug, "h" * 64)
    await _record(feedback, namespace, slug, revision=7, reason="needs a citation", detail="line 3")

    rows = await _read(feedback, namespace, slug)
    context = await feedback.lifecycle.compile_context(namespace=namespace, slug=slug)

    entries, _ = bound_entries(rows)
    assert context.feedback == render_block(entries)
    await _reset(feedback.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_a_page_with_no_feedback_has_an_empty_context(feedback: FeedbackHandle) -> None:
    namespace = _namespace("empty")
    slug = _slug("empty")
    await _file_a_letter(feedback, namespace, slug, "h" * 64)

    context = await feedback.lifecycle.compile_context(namespace=namespace, slug=slug)

    assert context.feedback == ""
    assert context.entries == ()
    assert context.truncated is False
    await _reset(feedback.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_the_read_window_ceiling_is_the_contract_one(feedback: FeedbackHandle) -> None:
    """The ceiling the repository refuses is the one the lifecycle may ask for."""
    from mnemos.domain.pinakes.lifecycle import MAX_FEEDBACK_WINDOW

    assert MAX_FEEDBACK_WINDOW <= MAX_FEEDBACK_READ_LIMIT
    assert MAX_FEEDBACK_PER_PAGE <= MAX_FEEDBACK_READ_LIMIT


# ── 8. the dialect rendering runs everywhere ─────────────────────────────────
#
# The live arms above prove the behaviour on a real server; these pin the SQL
# shape each engine receives without one, so a dialect regression is caught on
# a host with no database. The statements are rendered through the same
# ``_Ops`` the adapter uses, so what is asserted is what a driver would be
# handed.


class _DialectConnection:
    """Records the statements and binds handed to it, per dialect."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, list[Any]]] = []

    def cursor(self) -> _DialectCursor:
        return _DialectCursor(self)

    async def execute(self, sql: str, *params: Any) -> _DialectCursor:
        bound = params[0] if len(params) == 1 and isinstance(params[0], (tuple, list)) else params
        self.executed.append((" ".join(str(sql).split()), list(bound)))
        return _DialectCursor(self)

    async def fetchrow(self, sql: str, *params: Any) -> None:
        self.executed.append((" ".join(str(sql).split()), list(params)))
        return None

    async def fetch(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        self.executed.append((" ".join(str(sql).split()), list(params)))
        return []


class _DialectCursor:
    def __init__(self, conn: _DialectConnection) -> None:
        self._conn = conn
        self.rowcount = 1
        self.description = None

    async def execute(self, sql: str, params: Any = None) -> None:
        self._conn.executed.append((" ".join(str(sql).split()), list(params or ())))

    async def fetchall(self) -> list[Any]:
        return []

    async def fetchone(self) -> None:
        return None

    async def close(self) -> None:
        return None


def _dialect_tx(dialect: str) -> Any:
    conn = type(f"{dialect.capitalize()}Connection", (_DialectConnection,), {})()
    tx = type(f"{dialect.capitalize()}Transaction", (), {})()
    tx.conn = conn
    return tx


def _rendered_read(dialect: str, limit: int | None = None) -> tuple[str, list[Any]]:
    """Render the feedback read the way ``list_rejections`` would send it."""
    from mnemos.persistence.pinakes_review import PinakesReviewAdapter

    tx = _dialect_tx(dialect)
    asyncio.run(PinakesReviewAdapter().list_rejections(tx, namespace="corpus", slug="s", limit=limit))
    return tx.conn.executed[-1]


@pytest.mark.parametrize(
    ("dialect", "marker"),
    [
        ("sqlite", "?"),
        ("postgres", "$"),
        ("mysql", "%s"),
        ("oracle", ":"),
        ("db2", "?"),
    ],
)
def test_the_bounded_read_is_rendered_per_dialect(dialect: str, marker: str) -> None:
    sql, params = _rendered_read(dialect)

    assert sql.startswith("SELECT id, namespace, slug, revision, reason, detail, rejected_by, created_at")
    assert "FROM pinakes_review_rejections" in sql
    assert "WHERE namespace = " in sql and "slug = " in sql
    assert "ORDER BY created_at DESC, id DESC" in sql
    if dialect in {"oracle", "db2"}:
        assert "FETCH FIRST" in sql and "ROWS ONLY" in sql
    else:
        assert "LIMIT" in sql
    assert params[-1] == MAX_FEEDBACK_PER_PAGE
    # Every value is bound, never spliced into the statement.
    assert all(isinstance(value, (int, str)) for value in params)
    assert marker in sql


def _last_bind(params: list[Any]) -> Any:
    return params[-1] if params else None


def test_the_named_window_is_bound_not_spliced() -> None:
    for dialect in ("sqlite", "postgres", "mysql", "oracle", "db2"):
        sql, params = _rendered_read(dialect, limit=3)
        assert _last_bind(params) == 3
        # The window reaches the statement as a bound value, never as a
        # literal spliced into the SQL.
        assert "LIMIT 3" not in sql
        assert "FETCH FIRST 3" not in sql


def test_the_insert_binds_the_clipped_values_per_dialect() -> None:
    """The reason and the detail reach every engine as clipped parameters."""
    from mnemos.persistence.pinakes_review import PinakesReviewAdapter

    for dialect in ("sqlite", "postgres", "mysql", "oracle", "db2"):
        tx = _dialect_tx(dialect)
        asyncio.run(
            PinakesReviewAdapter().append_rejection(
                tx,
                namespace="corpus",
                slug="s",
                revision=2,
                reason="R" * 500,
                detail="D" * 9000,
                rejected_by="rev",
            )
        )
        insert = next(call for call in tx.conn.executed if call[0].startswith("INSERT INTO pinakes_review_rejections"))
        assert len(insert[1][3]) == MAX_REASON_LENGTH
        assert len(insert[1][4]) == MAX_DETAIL_LENGTH
        assert insert[1][2] == 2
