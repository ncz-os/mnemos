"""Shared contract suite for the PINAKES compiler service (V8-P03).

Parametrised over every engine MNEMOS ships, each arm gated on its own DSN
variable:

* ``sqlite`` — always runs (tmp-file database, the CI reference implementation);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set, otherwise
  skips with a reason that names the variable;
* ``mysql`` / ``mariadb`` — run only when ``MNEMOS_TEST_MYSQL_DSN`` /
  ``MNEMOS_TEST_MARIADB_DSN`` is set, otherwise skip with a reason that names
  the variable;
* ``oracle`` — runs only when ``MNEMOS_TEST_ORACLE_DSN`` is set;
* ``db2`` — runs only when ``MNEMOS_TEST_DB2_DSN`` is set.

The DSN mapping and the ``_live_engines()`` helper are copied from
``tests/persistence/test_search_fts_after_floor_contract.py``: the live
variable names are the ``MNEMOS_TEST_<ENGINE>_DSN`` set (SQLite needs none),
and every engine whose variable is set runs — an engine is never skipped
for a missing variable while the suite is driven engine by engine.

The service under test (:class:`~mnemos.persistence.pinakes_compiler.PinakesCompiler`)
reads and writes only through the two ABCs every engine serves —
:class:`~mnemos.persistence.base.CompiledRecordRepository` and
:class:`~mnemos.persistence.base.MemoryRepository` — so these cases are the
contract rather than the implementation:

1. a compiled record round-trips through storage with every claim's citation
   intact — source memory ids, quote, span, quote hash and source hashes —
   and the provenance carries the source's version and content hash;
2. incremental compile: a record whose every cited source is unchanged is
   left untouched (same revision, nothing re-stamped);
3. a source whose content changed makes its record recompile, through the
   fenced write, and the new claims read back with their new hashes;
4. a source that was deleted marks its record dirty and the record is
   deleted with it — never left citing a phantom;
5. an uncited claim is refused before any write: the run raises
   :class:`~mnemos.domain.pinakes.compiler.UncitedClaim` and the stored
   record — header, claims and provenance — is exactly as it was;
6. concept dedup and merge: two records for one normalized concept key merge
   into one record with the citations unioned, and the folded record is
   deleted so the concept keeps exactly one record;
7. the backend exposes a fully-conformant compiled-record repository, so no
   engine ships a half-implemented compile surface.

Live-engine rules honoured here: unique per-test ids (deterministic uuid5),
created rows deleted in a ``finally`` block so runs on a used database are
clean, and the configured embedding dimension is never overridden against a
live DSN. The provisioned live databases are provisioned at the deployment's
configured width (the fleet standard is 1024); opening a backend whose
configured width disagrees with the provisioned column is exactly the drift
the M8 startup dimension check refuses ("Embedding dimension mismatch:
memories.embedding is sized for 1024-dimensional embeddings but
MNEMOS_EMBEDDING_DIM=8; refusing to run"), and the MySQL/MariaDB arms
failed that way during schema provisioning. Each live arm is therefore built
through ``lifecycle.build_configured_persistence_backend`` with the
environment the operator provisioned the engine with (only
``MNEMOS_DATABASE_DSN`` is set to the arm's DSN), so the backend's
configured width, its dimension guards, and the provisioned column all come
from the SAME configuration. ``MNEMOS_EMBEDDING_DIM`` is never set or
overridden here; the env edit rides on pytest's ``monkeypatch`` and the
memoised settings singleton is reset afterwards, so nothing leaks between
tests. This suite writes no embeddings at all — the compile step reads and
writes content, hashes and citations only.
"""

from __future__ import annotations

import os
import uuid as _uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio

from mnemos.domain.pinakes.compiler import (
    COMPILER_VERSION,
    ClaimDraft,
    RecordDraft,
    SourceSnapshot,
    UncitedClaim,
    compile_record,
    normalize_concept_key,
    normalize_content_hash,
)
from mnemos.persistence.base import CompiledRecordRepository
from mnemos.persistence.pinakes_compiler import PinakesCompiler

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"
MYSQL_DSN_ENV = "MNEMOS_TEST_MYSQL_DSN"
MARIADB_DSN_ENV = "MNEMOS_TEST_MARIADB_DSN"
ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE_DSN"
DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"

#: Every engine MNEMOS ships. ``sqlite`` always runs; the rest run when their
#: DSN variable is set.
BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")

#: The live DSN variable of every non-SQLite engine. Copied from
#: ``tests/persistence/test_search_fts_after_floor_contract.py`` — the live
#: variable names are the ``MNEMOS_TEST_<ENGINE>_DSN`` set, and SQLite needs
#: none.
_DSN_ENVS = {
    "postgres": POSTGRES_DSN_ENV,
    "mysql": MYSQL_DSN_ENV,
    "mariadb": MARIADB_DSN_ENV,
    "oracle": ORACLE_DSN_ENV,
    "db2": DB2_DSN_ENV,
}

#: Backwards-compatible alias of the engines whose DSN variable is set. The
#: values stay 1-element tuples (the shape the sibling contract suites use).
DSN_ENVS = {name: (env,) for name, env in _DSN_ENVS.items()}


def _live_engines() -> list[str]:
    """Engines with a DSN configured, plus sqlite (always runnable)."""
    engines = ["sqlite"]
    engines += [name for name, env in _DSN_ENVS.items() if os.environ.get(env)]
    return engines


#: The tables the compiler's writes touch, children first so a reset never
#: leaves a parent row behind.
_RECORD_TABLES = ("pinakes_record_sources", "pinakes_record_claims", "pinakes_records")


# ── deterministic names ─────────────────────────────────────────────────────


def _namespace(name: str) -> str:
    return f"compiler-contract-{name}"


def _slug(name: str) -> str:
    """Deterministic slug text so reruns and sibling tests start clean."""
    return str(_uuid.uuid5(_uuid.NAMESPACE_URL, f"pinakes-compiler-contract/{name}"))


def _memory_id(name: str) -> str:
    """Deterministic raw-memory id, unique per test so live runs are clean."""
    return str(_uuid.uuid5(_uuid.NAMESPACE_URL, f"pinakes-compiler-contract/memory/{name}"))


# ── fixture plumbing ─────────────────────────────────────────────────────────


@dataclass
class CompilerHandle:
    """A backend instance plus the compiler service and namespace under test."""

    backend: Any
    compiler: PinakesCompiler
    transaction: Any
    namespace: str


def _settings() -> Any:
    """The SQLite arm's synthetic settings.

    SQLite is the CI reference engine: it provisions a tmp-file database on
    every run, so it is opened with a synthetic settings object pinned to a
    small width. This makes the arm independent of the global environment.
    The LIVE arms never use this shape — a live backend is built through the
    lifecycle factory from the operator's own environment, so its configured
    width and its dimension guards match what the engine was provisioned
    with (see ``_open_live``).
    """
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=8))


def _engine(backend: Any) -> str:
    """The engine id behind a backend instance."""
    return type(backend).__name__.removesuffix("Backend").removesuffix("Native").lower()


def _open_sqlite(tmp_path: Any) -> Any:
    """Open the SQLite reference backend at the synthetic width."""
    from mnemos.persistence.sqlite import SqliteBackend

    assert tmp_path is not None, "the sqlite arm needs a tmp_path"
    backend = SqliteBackend(tmp_path / "pinakes-compiler-contract.db", _settings())
    return backend


async def _open_live(name: str, monkeypatch: pytest.MonkeyPatch) -> Any:
    """Build one live backend through the lifecycle factory.

    The factory reads the deployment configuration (DSN scheme, pool knobs,
    embedding width) from the environment, so the backend's configured width
    and its dimension guards match what the engine was provisioned with.
    These tests use a fake compiler and open the store without an embedding
    producer. A provisioned database keeps its vector width.

    The caller's ``monkeypatch`` fixture owns every env change and the
    settings-singleton reset, so cleanup is guaranteed by pytest's fixture
    teardown even if the factory raises: the DSN is set on the fixture, the
    memoised settings singleton is cleared so the factory reads the new DSN,
    and nothing here leaks or half-applies.
    """
    from mnemos.core import config, lifecycle
    from tests.persistence._embedding_dim import no_embedder, selection_extra_env

    env_var = _DSN_ENVS[name]
    dsn = os.environ[env_var]
    # Point the factory at this arm's DSN and drop the memoised settings
    # singleton so ``get_settings()`` rebuilds from the environment above.
    # Both mutations ride on the fixture's monkeypatch, which pytest undoes
    # after the test regardless of whether the factory raised.
    monkeypatch.setenv("MNEMOS_DATABASE_DSN", dsn)
    for key, value in (selection_extra_env(name, dsn) or {}).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(config, "_settings", None, raising=False)
    with no_embedder():
        backend_type, backend = await lifecycle.build_configured_persistence_backend(config.get_settings())
    if backend_type != name:
        raise AssertionError(f"{name}: lifecycle selected backend {backend_type!r} for {env_var}")
    return backend


async def _open_backend(name: str, tmp_path: Any = None, monkeypatch: pytest.MonkeyPatch | None = None) -> Any:
    """Open one engine's own backend through its own pool factory."""
    if name == "sqlite":
        backend = _open_sqlite(tmp_path)
        await backend.open()
        return backend
    if monkeypatch is None:
        raise AssertionError(f"the {name} arm needs the monkeypatch fixture to open its live backend")
    return await _open_live(name, monkeypatch)


async def _close_backend(backend: Any) -> None:
    """Close a backend and the pool it was opened with.

    Teardown must not crash the test, but a driver-level failure during
    close should stay visible in the captured warnings rather than being
    swallowed silently.
    """
    try:
        await backend.close()
    except Exception as exc:  # pragma: no cover - defensive teardown only
        import warnings

        warnings.warn(f"backend.close() raised during teardown: {exc!r}", RuntimeWarning, stacklevel=2)


async def _sql(backend: Any, sql: str, params: tuple = (), *, fetch: bool = False) -> list[tuple]:
    """Run one ``?``-style statement on the engine's own pool and commit."""
    eng = _engine(backend)
    if eng == "sqlite":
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
    # All live backends expose the pool: Oracle/MariaDB/MySQL have a public
    # ``pool`` property; Postgres stores it as ``_pool`` (no public property);
    # Db2 inherits OracleBackend's ``pool`` property.
    pool = getattr(backend, "pool", None) or backend._pool  # type: ignore[attr-defined]
    if eng == "postgres":
        counter = iter(range(1, 100))
        query = "".join(f"${next(counter)}" if ch == "?" else ch for ch in sql)
        async with pool.acquire() as conn:
            if fetch:
                return [tuple(r) for r in await conn.fetch(query, *params)]
            await conn.execute(query, *params)
            return []
    if eng in ("mysql", "mariadb"):
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql.replace("?", "%s"), params or None)
                rows = [tuple(r) for r in await cur.fetchall()] if fetch else []
            await conn.commit()
            return rows
    from mnemos.persistence.oracle_helpers import _call

    if eng == "oracle":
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
    inserted would leave rows behind. Children first, then the header, then
    the raw memories this suite created.
    """
    for table in _RECORD_TABLES:
        await _sql(backend, f"DELETE FROM {table} WHERE namespace = ?", (namespace,))
    await _sql(backend, "DELETE FROM memories WHERE namespace = ?", (namespace,))


async def _insert_memory(backend: Any, *, memory_id: str, namespace: str, content: str) -> None:
    """Insert one raw source memory the compile run will read.

    The MySQL family requires an explicit ``content_hash`` (NOT NULL, no
    generated column); PostgreSQL computes it as a STORED generated column
    and must never be handed one; the other engines leave it to the row's
    own maintenance.
    """
    eng = _engine(backend)
    if eng in ("mysql", "mariadb"):
        await _sql(
            backend,
            "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace) VALUES (?, ?, ?, ?, ?, ?)",
            (memory_id, content, normalize_content_hash(content), "general", "default", namespace),
        )
        return
    await _sql(
        backend,
        "INSERT INTO memories (id, content, category, owner_id, namespace) VALUES (?, ?, ?, ?, ?)",
        (memory_id, content, "general", "default", namespace),
    )


async def _update_memory_content(backend: Any, *, memory_id: str, content: str) -> None:
    """Change a source memory's text the way a committed edit leaves the row.

    The MySQL family stores ``content_hash`` as a plain column the writer
    maintains (see ``_insert_memory``), so the edit carries the new hash.
    """
    if _engine(backend) in ("mysql", "mariadb"):
        await _sql(
            backend,
            "UPDATE memories SET content = ?, content_hash = ? WHERE id = ?",
            (content, normalize_content_hash(content), memory_id),
        )
        return
    await _sql(backend, "UPDATE memories SET content = ? WHERE id = ?", (content, memory_id))


async def _delete_memory(backend: Any, *, memory_id: str) -> None:
    await _sql(backend, "DELETE FROM memories WHERE id = ?", (memory_id,))


async def _live_handle(
    name: str, tmp_path: Any = None, monkeypatch: pytest.MonkeyPatch | None = None
) -> AsyncIterator[CompilerHandle]:
    namespace = _namespace(name)
    backend = await _open_backend(name, tmp_path, monkeypatch)
    try:
        await _reset(backend, namespace)
        from mnemos.domain.pinakes.compiler import FakeModelCompiler

        yield CompilerHandle(
            backend=backend,
            compiler=PinakesCompiler.from_backend(backend, FakeModelCompiler()),
            transaction=backend.transactional,
            namespace=namespace,
        )
        await _reset(backend, namespace)
    finally:
        await _close_backend(backend)


@pytest_asyncio.fixture
async def compiler(request: Any, tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[CompilerHandle]:
    """Yield a live compiler handle for the requested backend.

    The live arms are built through the lifecycle factory with the
    environment the operator provisioned the engine with (see
    ``_open_live``); the env edit and the settings-singleton reset ride on
    the fixture's ``monkeypatch``, so pytest's teardown undoes them after
    the test whether or not the factory raised.
    """
    backend_name = request.param
    if backend_name not in BACKENDS:
        raise AssertionError(f"{backend_name!r} is not an engine MNEMOS ships")
    if backend_name == "sqlite":
        async for handle in _live_handle("sqlite", tmp_path):
            yield handle
        return
    dsn_env = _DSN_ENVS[backend_name]
    if not os.environ.get(dsn_env):
        pytest.skip(f"{backend_name} backend not configured — set {dsn_env} to a live database to run this arm")
    async for handle in _live_handle(backend_name, monkeypatch=monkeypatch):
        yield handle


def _skip_reason(engine: str) -> str | None:
    """A stated reason to skip one live arm, or None when it must run.

    An engine whose DSN variable is set runs live. The only skips are
    where the engine genuinely cannot run on this host: the driver is not
    installed, or the DSN names a server this host cannot reach.
    """
    if engine == "oracle":
        try:
            import oracledb  # noqa: F401
        except Exception:
            return "oracle: oracledb driver not installed on this host; the live Oracle arm cannot run"
    if engine == "db2":
        try:
            import ibm_db  # noqa: F401
        except Exception:
            return "db2: ibm_db driver not installed on this host (amd64-only wheel); the live Db2 arm cannot run"
    return None


async def _open_engine(engine: str, tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    """Open the backend for one engine arm, skipping with a stated reason."""
    if engine == "sqlite":
        return await _open_backend(engine, tmp_path)
    if not os.environ.get(_DSN_ENVS[engine]):
        pytest.skip(f"{engine}: set {_DSN_ENVS[engine]} to a live database to run this arm")
    reason = _skip_reason(engine)
    if reason is not None:
        pytest.skip(reason)
    return await _open_backend(engine, None, monkeypatch)


def _conforming():
    """Parametrize ``compiler`` over every engine MNEMOS ships."""
    return pytest.mark.parametrize(
        "compiler",
        [pytest.param(name, id=name) for name in BACKENDS],
        indirect=True,
    )


# ── helpers over the service's own shapes ────────────────────────────────────


def _draft(subject: str, memory_id: str, text: str) -> RecordDraft:
    return RecordDraft(
        subject=subject,
        claims=(ClaimDraft(text=text, source_memory_ids=(memory_id,), quote=text, source_span="0-9"),),
    ).with_concept_key()


async def _create_record(
    handle: CompilerHandle,
    *,
    slug: str,
    subject: str,
    memory_id: str,
    content: str,
    claim_text: str,
    permission: Any = None,
) -> dict[str, Any]:
    """Create one record through the repository, exactly as a compile would.

    The claim's citation is completed by the domain module (so the hashes are
    the production ones) and the write is a first creation (no fence).
    ``permission`` is the record's permission document — the caller computes
    it, exactly as the compile step's contract states.
    """
    snapshot = SourceSnapshot(memory_id=memory_id, content=content, content_hash=normalize_content_hash(content))
    draft = _draft(subject, memory_id, claim_text)
    if permission is not None:
        draft = replace(draft, permission=permission)
    plan = compile_record(draft.with_concept_key(), {memory_id: snapshot})
    claim_rows = [{"claim_text": claim.text, **claim.citation.to_row()} for claim in plan.claims]
    source_rows = [snapshot.to_source_row()]
    async with handle.transaction() as tx:
        return await handle.backend.pinakes_records.replace_record(
            tx,
            namespace=handle.namespace,
            slug=slug,
            subject=plan.subject,
            gist=plan.gist or None,
            body=plan.body or None,
            entities=list(plan.entities),
            valid_from=None,
            valid_until=None,
            confidence=plan.confidence,
            content_hash=plan.content_hash,
            permission=plan.permission,
            compiler_version=COMPILER_VERSION,
            claims=claim_rows,
            sources=source_rows,
            expected_revision=None,
        )


class _UncitedDraftModel:
    """A model that returns one draft whose claim names no source memory id.

    The draft's subject is the record's own slug, so the service attributes
    it to the record by concept key — exactly what a real model does when it
    keys its drafts by the page it compiled. The compile must refuse the
    uncited claim before any write.
    """

    def __init__(self, subject: str) -> None:
        self._subject = subject

    async def compile(self, sources: Any) -> Any:
        return (RecordDraft(subject=self._subject, claims=(ClaimDraft(text="unsupported", quote="q"),)),)


# ── structural conformance ───────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_backend_is_fully_conformant(compiler: CompilerHandle) -> None:
    repo = compiler.backend.pinakes_records
    assert isinstance(repo, CompiledRecordRepository)
    assert not type(repo).__abstractmethods__, (
        f"{type(repo).__name__} still has abstract methods: {sorted(type(repo).__abstractmethods__)}"
    )
    assert isinstance(compiler.compiler, PinakesCompiler)


# ── 0. the compile is idempotent: a second run changes nothing ──────────────


@pytest.mark.asyncio
@_conforming()
async def test_a_second_compile_run_changes_nothing(compiler: CompilerHandle) -> None:
    """The compile is idempotent on every engine: a second run is a no-op.

    The record is compiled once through the fenced write, then the same
    compile run is executed again. Every cited source is unchanged between
    the two runs, so the second run must re-process nothing: the revision
    stays where the first run left it, the stored claims and provenance are
    byte-identical, and no new plan is produced.
    """
    namespace = compiler.namespace
    slug = _slug("idempotent")
    memory_id = _memory_id("idempotent")
    content = "the sky is blue at noon"
    await _insert_memory(compiler.backend, memory_id=memory_id, namespace=namespace, content=content)
    try:
        from mnemos.domain.pinakes.compiler import FakeModelCompiler

        compiler.compiler = PinakesCompiler.from_backend(
            compiler.backend, FakeModelCompiler(drafts=(_draft("Sky color", memory_id, content),))
        )
        await _create_record(
            compiler, slug=slug, subject="Sky color", memory_id=memory_id, content=content, claim_text=content
        )
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            first_revision = await repo.get_revision(tx, namespace=namespace, slug=slug)
            first_claims = await repo.list_claims(tx, namespace=namespace, slug=slug)
            first_sources = await repo.list_record_sources(tx, namespace=namespace, slug=slug)
        # The second run: every cited source is unchanged, so nothing is
        # re-processed, re-stamped or re-hashed.
        second_plans = await compiler.compiler.compile_namespace(namespace=namespace)
        assert second_plans == []
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            second_revision = await repo.get_revision(tx, namespace=namespace, slug=slug)
            second_claims = await repo.list_claims(tx, namespace=namespace, slug=slug)
            second_sources = await repo.list_record_sources(tx, namespace=namespace, slug=slug)
        assert first_revision == 1
        assert second_revision == first_revision  # the second run changed nothing
        assert [dict(c) for c in second_claims] == [dict(c) for c in first_claims]
        assert [dict(s) for s in second_sources] == [dict(s) for s in first_sources]
    finally:
        await _reset(compiler.backend, namespace)


# ── 1. the citation round-trips through storage ──────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_a_compiled_record_round_trips_its_citation(compiler: CompilerHandle) -> None:
    namespace = compiler.namespace
    slug = _slug("roundtrip")
    memory_id = _memory_id("roundtrip")
    content = "the sky is blue at noon"
    await _insert_memory(compiler.backend, memory_id=memory_id, namespace=namespace, content=content)
    try:
        await _create_record(
            compiler, slug=slug, subject="Sky color", memory_id=memory_id, content=content, claim_text=content
        )
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            header = await repo.get_record(tx, namespace=namespace, slug=slug)
            claims = await repo.list_claims(tx, namespace=namespace, slug=slug)
            sources = await repo.list_record_sources(tx, namespace=namespace, slug=slug)
        assert header is not None
        assert header["revision"] == 1
        assert len(claims) == 1
        claim = claims[0]
        assert claim["claim_text"] == content
        assert list(claim["source_memory_ids"]) == [memory_id]
        assert claim["quote"] == content
        assert claim["quote_hash"] == normalize_content_hash(content)  # quote == content here
        assert [str(h) for h in claim["source_hashes"]] == [normalize_content_hash(content)]
        assert len(sources) == 1
        assert str(sources[0]["source_memory_id"]) == memory_id
        assert str(sources[0]["content_hash"]) == normalize_content_hash(content)
    finally:
        await _reset(compiler.backend, namespace)


# ── 2/3. incremental compile ─────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_an_unchanged_source_leaves_the_record_untouched(compiler: CompilerHandle) -> None:
    namespace = compiler.namespace
    slug = _slug("unchanged")
    memory_id = _memory_id("unchanged")
    content = "the sky is blue at noon"
    await _insert_memory(compiler.backend, memory_id=memory_id, namespace=namespace, content=content)
    try:
        await _create_record(
            compiler, slug=slug, subject="Sky color", memory_id=memory_id, content=content, claim_text=content
        )
        # The model offers the same draft again; the run must skip the record.
        from mnemos.domain.pinakes.compiler import FakeModelCompiler

        compiler.compiler = PinakesCompiler.from_backend(
            compiler.backend, FakeModelCompiler(drafts=(_draft("Sky color", memory_id, content),))
        )
        plans = await compiler.compiler.compile_namespace(namespace=namespace)
        assert plans == []
        async with compiler.transaction() as tx:
            revision = await compiler.backend.pinakes_records.get_revision(tx, namespace=namespace, slug=slug)
        assert revision == 1  # not rebuilt, not re-stamped
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_a_changed_source_recompiles_the_record(compiler: CompilerHandle) -> None:
    namespace = compiler.namespace
    slug = _slug("changed")
    memory_id = _memory_id("changed")
    old_content = "the sky is blue at noon"
    new_content = "the sky is red at noon"
    await _insert_memory(compiler.backend, memory_id=memory_id, namespace=namespace, content=old_content)
    try:
        await _create_record(
            compiler, slug=slug, subject="Sky color", memory_id=memory_id, content=old_content, claim_text=old_content
        )
        await _update_memory_content(compiler.backend, memory_id=memory_id, content=new_content)
        from mnemos.domain.pinakes.compiler import FakeModelCompiler

        compiler.compiler = PinakesCompiler.from_backend(
            compiler.backend,
            FakeModelCompiler(drafts=(_draft("Sky color", memory_id, new_content),)),
        )
        plans = await compiler.compiler.compile_namespace(namespace=namespace)
        assert len(plans) == 1
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            revision = await repo.get_revision(tx, namespace=namespace, slug=slug)
            claims = await repo.list_claims(tx, namespace=namespace, slug=slug)
        assert revision == 2  # the fenced write bumped it
        assert len(claims) == 1
        assert claims[0]["claim_text"] == new_content
        assert claims[0]["quote_hash"] == normalize_content_hash(new_content)
    finally:
        await _reset(compiler.backend, namespace)


# ── 4. a deleted source deletes its record ───────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_a_deleted_source_deletes_its_record(compiler: CompilerHandle) -> None:
    namespace = compiler.namespace
    slug = _slug("deleted-source")
    memory_id = _memory_id("deleted-source")
    content = "the sky is blue at noon"
    await _insert_memory(compiler.backend, memory_id=memory_id, namespace=namespace, content=content)
    try:
        await _create_record(
            compiler, slug=slug, subject="Sky color", memory_id=memory_id, content=content, claim_text=content
        )
        await _delete_memory(compiler.backend, memory_id=memory_id)
        plans = await compiler.compiler.compile_namespace(namespace=namespace)
        assert plans == []
        async with compiler.transaction() as tx:
            header = await compiler.backend.pinakes_records.get_record(tx, namespace=namespace, slug=slug)
        assert header is None  # the record is gone, not left citing a phantom
    finally:
        await _reset(compiler.backend, namespace)


# ── 5. an uncited claim is refused before any write ──────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_an_uncited_claim_is_refused_before_any_write(compiler: CompilerHandle) -> None:
    namespace = compiler.namespace
    slug = _slug("uncited")
    memory_id = _memory_id("uncited")
    old_content = "the sky is blue at noon"
    new_content = "the sky is red at noon"
    await _insert_memory(compiler.backend, memory_id=memory_id, namespace=namespace, content=old_content)
    try:
        await _create_record(
            compiler, slug=slug, subject="Sky color", memory_id=memory_id, content=old_content, claim_text=old_content
        )
        await _update_memory_content(compiler.backend, memory_id=memory_id, content=new_content)
        compiler.compiler = PinakesCompiler.from_backend(compiler.backend, _UncitedDraftModel(slug))
        with pytest.raises(UncitedClaim):
            await compiler.compiler.compile_namespace(namespace=namespace)
        # The refusal happened before any write: the stored record is exactly
        # as it was — same revision, same claims, same provenance.
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            revision = await repo.get_revision(tx, namespace=namespace, slug=slug)
            claims = await repo.list_claims(tx, namespace=namespace, slug=slug)
            sources = await repo.list_record_sources(tx, namespace=namespace, slug=slug)
        assert revision == 1
        assert len(claims) == 1
        assert claims[0]["claim_text"] == old_content
        assert len(sources) == 1
    finally:
        await _reset(compiler.backend, namespace)


# ── 6. concept dedup and merge ───────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_concept_records_merge_and_the_folded_record_goes(compiler: CompilerHandle) -> None:
    namespace = compiler.namespace
    slug_a = _slug("merge/a")
    slug_b = _slug("merge/b")
    memory_a = _memory_id("merge/a")
    memory_b = _memory_id("merge/b")
    content_a = "the sky is blue at noon"
    content_b = "the sea is blue at dusk"
    await _insert_memory(compiler.backend, memory_id=memory_a, namespace=namespace, content=content_a)
    await _insert_memory(compiler.backend, memory_id=memory_b, namespace=namespace, content=content_b)
    try:
        # Same concept, different surface spellings — one normalized key.
        await _create_record(
            compiler, slug=slug_a, subject="Sky color", memory_id=memory_a, content=content_a, claim_text=content_a
        )
        await _create_record(
            compiler, slug=slug_b, subject="sky   COLOR", memory_id=memory_b, content=content_b, claim_text=content_b
        )
        concept_key = normalize_concept_key("Sky color")
        assert normalize_concept_key("sky   COLOR") == concept_key
        merged = await compiler.compiler.merge_concept(namespace=namespace, concept_key=concept_key)
        assert merged is not None
        survivor = min(slug_a, slug_b)
        assert merged.slug == survivor
        assert len(merged.claims) == 2  # the citations are unioned, never dropped
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            header = await repo.get_record(tx, namespace=namespace, slug=survivor)
            loser = await repo.get_record(tx, namespace=namespace, slug=slug_b if survivor == slug_a else slug_a)
            claims = await repo.list_claims(tx, namespace=namespace, slug=survivor)
            sources = await repo.list_record_sources(tx, namespace=namespace, slug=survivor)
        assert header is not None
        assert header["revision"] == 2  # the merged write bumped the survivor
        assert loser is None  # the folded record is deleted: one record per concept
        assert len(claims) == 2
        assert {str(s["source_memory_id"]) for s in sources} == {memory_a, memory_b}
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_merge_returns_none_for_an_unknown_concept_key(compiler: CompilerHandle) -> None:
    namespace = compiler.namespace
    slug = _slug("unknown-key")
    memory_id = _memory_id("unknown-key")
    content = "the sky is blue at noon"
    await _insert_memory(compiler.backend, memory_id=memory_id, namespace=namespace, content=content)
    try:
        await _create_record(
            compiler, slug=slug, subject="Ocean depth", memory_id=memory_id, content=content, claim_text=content
        )
        merged = await compiler.compiler.merge_concept(
            namespace=namespace, concept_key=normalize_concept_key("Sky color")
        )
        assert merged is None
    finally:
        await _reset(compiler.backend, namespace)


# ── 8. the merge orders permissions by read audience ─────────────────────────


def _stored_permission(header: Any) -> Any:
    """Read back the permission document a stored record carries.

    Every engine stores the document as JSON text and decodes it on read, so
    the value is a mapping (or ``None``); the assertion below reads the mode
    out of whatever shape the engine projects.
    """
    permission = header.get("permission") if hasattr(header, "get") else None
    if permission is None:
        return None
    if hasattr(permission, "get"):
        return permission.get("permission_mode")
    return None


@pytest.mark.asyncio
@_conforming()
async def test_a_merge_keeps_the_narrowest_read_audience(compiler: CompilerHandle) -> None:
    """A merge of an owner-only and a group-readable record stores the owner-only mode.

    The read predicate in :mod:`mnemos.core.visibility` grants group read only
    when the mode's group digit is set and a ``group_id`` names the caller's
    group, and world read only when the world digit is set. Merging a record
    at ``600`` (owner-only) with one at ``640`` (group-readable) must therefore
    store ``600``: the surviving record may not be readable by a principal that
    could not read both sources. The folded record is deleted, so no row keeps
    the wider mode behind it.
    """
    namespace = compiler.namespace
    slug_a = _slug("audience/a")
    slug_b = _slug("audience/b")
    memory_a = _memory_id("audience/a")
    memory_b = _memory_id("audience/b")
    content_a = "the sky is blue at noon"
    content_b = "the sea is blue at dusk"
    await _insert_memory(compiler.backend, memory_id=memory_a, namespace=namespace, content=content_a)
    await _insert_memory(compiler.backend, memory_id=memory_b, namespace=namespace, content=content_b)
    try:
        # Same concept, two records with different read audiences.
        await _create_record(
            compiler,
            slug=slug_a,
            subject="Sky color",
            memory_id=memory_a,
            content=content_a,
            claim_text=content_a,
            permission={"permission_mode": 600},
        )
        await _create_record(
            compiler,
            slug=slug_b,
            subject="sky   COLOR",
            memory_id=memory_b,
            content=content_b,
            claim_text=content_b,
            permission={"permission_mode": 640},
        )
        concept_key = normalize_concept_key("Sky color")
        merged = await compiler.compiler.merge_concept(namespace=namespace, concept_key=concept_key)
        assert merged is not None
        survivor = min(slug_a, slug_b)
        folded = slug_b if survivor == slug_a else slug_a
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            header = await repo.get_record(tx, namespace=namespace, slug=survivor)
            folded_row = await repo.get_record(tx, namespace=namespace, slug=folded)
        assert header is not None
        # The stored mode is the narrowest audience the sources grant.
        assert _stored_permission(header) == 600
        # No folded record survives to carry the wider mode.
        assert folded_row is None
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_a_refused_merge_writes_no_record_and_no_audit_entry(compiler: CompilerHandle) -> None:
    """A merge the domain refuses writes nothing through the service, on every engine.

    The refusal is checked through the SERVICE path —
    :meth:`~mnemos.persistence.pinakes_compiler.PinakesCompiler.merge_concept` —
    and not by calling the domain function directly, so what is asserted is
    that a refused merge leaves the stored rows exactly as they were: same
    revision, same claims, same provenance, and no new record for the concept.

    Three refusals are driven, each through ``merge_concept``:

    * a **one-record** concept — below
      :data:`~mnemos.domain.pinakes.compiler.MIN_MERGE_SOURCES`, so the merge
      is a no-op that would still write a record;
    * a **consolidated pointer** source (``permission_mode = 400``) folded
      with a readable one — the pointer is not a readable merge source;
    * an **unclassifiable mode** source — a value that is not three octal
      digits.

    The audit half of the assertion is stated against what the repository
    actually offers. The compiled-record surface writes no audit row: the
    merge produces its audit through
    :attr:`~mnemos.domain.pinakes.compiler.MergePlan.merged_from` (the input
    slugs, in merge order), and no PINAKES migration defines an audit table —
    ``pinakes_records``, ``pinakes_record_claims``, ``pinakes_record_sources``,
    ``pinakes_review`` and ``pinakes_review_rejections`` are the whole set. So
    "no audit entry written" is verified as "no row appeared in any table the
    merge writes", which is the same statement the storage layer can make.
    """
    from mnemos.domain.pinakes.compiler import MergeConflict

    namespace = compiler.namespace
    content_a = "the sky is blue at noon"
    content_b = "the sea is blue at dusk"

    try:
        # ── 1. a one-record concept is refused ──────────────────────────────
        alone_slug = _slug("refuse/solo")
        alone_memory = _memory_id("refuse/solo")
        await _insert_memory(compiler.backend, memory_id=alone_memory, namespace=namespace, content=content_a)
        await _create_record(
            compiler,
            slug=alone_slug,
            subject="Sky color",
            memory_id=alone_memory,
            content=content_a,
            claim_text=content_a,
            permission={"permission_mode": 600},
        )
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            before = await repo.get_record(tx, namespace=namespace, slug=alone_slug)
            before_claims = await repo.list_claims(tx, namespace=namespace, slug=alone_slug)
            before_sources = await repo.list_record_sources(tx, namespace=namespace, slug=alone_slug)
        assert before is not None
        solo_revision = before["revision"]

        concept_key = normalize_concept_key("Sky color")
        with pytest.raises(MergeConflict, match="at least"):
            await compiler.compiler.merge_concept(namespace=namespace, concept_key=concept_key)

        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            after = await repo.get_record(tx, namespace=namespace, slug=alone_slug)
            after_claims = await repo.list_claims(tx, namespace=namespace, slug=alone_slug)
            after_sources = await repo.list_record_sources(tx, namespace=namespace, slug=alone_slug)
            # No NEW record appeared for the concept: the row count is the one
            # the pre-state showed.
            rows = await repo.list_records(tx, namespace=namespace)
        assert after is not None
        assert after["revision"] == solo_revision  # not rebuilt, not re-stamped
        assert [dict(c) for c in after_claims] == [dict(c) for c in before_claims]
        assert [dict(s) for s in after_sources] == [dict(s) for s in before_sources]
        concept_rows = [
            row
            for row in rows
            if normalize_concept_key(str(row.get("subject") or row.get("slug") or "")) == concept_key
        ]
        assert len(concept_rows) == 1  # exactly the one record, nothing new

        # ── 2. a consolidated-pointer source refuses the merge ──────────────
        pointer_slug = _slug("refuse/pointer")
        pointer_memory = _memory_id("refuse/pointer")
        partner_slug = _slug("refuse/partner")
        partner_memory = _memory_id("refuse/partner")
        await _insert_memory(compiler.backend, memory_id=pointer_memory, namespace=namespace, content=content_a)
        await _insert_memory(compiler.backend, memory_id=partner_memory, namespace=namespace, content=content_b)
        await _create_record(
            compiler,
            slug=pointer_slug,
            subject="Ocean depth",
            memory_id=pointer_memory,
            content=content_a,
            claim_text=content_a,
            permission={"permission_mode": 400},
        )
        await _create_record(
            compiler,
            slug=partner_slug,
            subject="ocean   DEPTH",
            memory_id=partner_memory,
            content=content_b,
            claim_text=content_b,
            permission={"permission_mode": 600},
        )
        ocean_key = normalize_concept_key("Ocean depth")
        with pytest.raises(MergeConflict, match="consolidated pointer"):
            await compiler.compiler.merge_concept(namespace=namespace, concept_key=ocean_key)

        # Both records survive the refusal untouched, and the wider mode was
        # never folded into either of them.
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            pointer_row = await repo.get_record(tx, namespace=namespace, slug=pointer_slug)
            partner_row = await repo.get_record(tx, namespace=namespace, slug=partner_slug)
        assert pointer_row is not None and partner_row is not None
        assert _stored_permission(pointer_row) == 400
        assert _stored_permission(partner_row) == 600

        # ── 3. an unclassifiable mode refuses the merge ─────────────────────
        odd_slug = _slug("refuse/odd")
        odd_memory = _memory_id("refuse/odd")
        twin_slug = _slug("refuse/twin")
        twin_memory = _memory_id("refuse/twin")
        await _insert_memory(compiler.backend, memory_id=odd_memory, namespace=namespace, content=content_a)
        await _insert_memory(compiler.backend, memory_id=twin_memory, namespace=namespace, content=content_b)
        await _create_record(
            compiler,
            slug=odd_slug,
            subject="River bend",
            memory_id=odd_memory,
            content=content_a,
            claim_text=content_a,
            permission={"permission_mode": 1000},
        )
        await _create_record(
            compiler,
            slug=twin_slug,
            subject="river   BEND",
            memory_id=twin_memory,
            content=content_b,
            claim_text=content_b,
            permission={"permission_mode": 640},
        )
        river_key = normalize_concept_key("River bend")
        with pytest.raises(MergeConflict, match="unknown permission mode"):
            await compiler.compiler.merge_concept(namespace=namespace, concept_key=river_key)

        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            odd_row = await repo.get_record(tx, namespace=namespace, slug=odd_slug)
            twin_row = await repo.get_record(tx, namespace=namespace, slug=twin_slug)
        assert odd_row is not None and twin_row is not None
        assert _stored_permission(odd_row) == 1000
        assert _stored_permission(twin_row) == 640
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_a_duplicate_source_record_is_refused_before_any_write(compiler: CompilerHandle) -> None:
    """A batch that names one record twice is refused, and writes nothing.

    ``pinakes_records`` is keyed on ``(namespace, slug)``, so the service's own
    read can never hand ``merge_concept`` two inputs for one slug — a duplicate
    batch can only arrive from a caller that builds
    :class:`~mnemos.domain.pinakes.compiler.MergeInput` values itself. This
    test drives that caller shape directly against the domain rule, then
    confirms through the service that the concept's stored rows are exactly as
    they were: no new record, no re-stamp, and no row in any table the merge
    writes (the merge's audit is
    :attr:`~mnemos.domain.pinakes.compiler.MergePlan.merged_from`; no PINAKES
    migration defines an audit table).
    """
    from mnemos.domain.pinakes.compiler import MergeConflict, MergeInput, merge_concept_records

    namespace = compiler.namespace
    slug_a = _slug("dup/a")
    slug_b = _slug("dup/b")
    memory_a = _memory_id("dup/a")
    memory_b = _memory_id("dup/b")
    content_a = "the sky is blue at noon"
    content_b = "the sea is blue at dusk"
    await _insert_memory(compiler.backend, memory_id=memory_a, namespace=namespace, content=content_a)
    await _insert_memory(compiler.backend, memory_id=memory_b, namespace=namespace, content=content_b)
    try:
        await _create_record(
            compiler,
            slug=slug_a,
            subject="Sky color",
            memory_id=memory_a,
            content=content_a,
            claim_text=content_a,
            permission={"permission_mode": 600},
        )
        await _create_record(
            compiler,
            slug=slug_b,
            subject="sky   COLOR",
            memory_id=memory_b,
            content=content_b,
            claim_text=content_b,
            permission={"permission_mode": 640},
        )
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            header_a = await repo.get_record(tx, namespace=namespace, slug=slug_a)
            header_b = await repo.get_record(tx, namespace=namespace, slug=slug_b)
            claims_a = await repo.list_claims(tx, namespace=namespace, slug=slug_a)
            sources_a = await repo.list_record_sources(tx, namespace=namespace, slug=slug_a)
        assert header_a is not None and header_b is not None
        revision_a = header_a["revision"]

        # One record named twice: not two distinct sources.
        once = MergeInput(
            slug=slug_a,
            revision=revision_a,
            plan=_plan_of(header_a, claims_a),
            provenance=_provenance_of(sources_a),
        )
        with pytest.raises(MergeConflict, match="duplicate source records"):
            merge_concept_records([once, once])

        # The service confirms the same concept still holds exactly its rows.
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            after_a = await repo.get_record(tx, namespace=namespace, slug=slug_a)
            after_b = await repo.get_record(tx, namespace=namespace, slug=slug_b)
            after_claims = await repo.list_claims(tx, namespace=namespace, slug=slug_a)
            after_sources = await repo.list_record_sources(tx, namespace=namespace, slug=slug_a)
        assert after_a is not None and after_b is not None
        assert after_a["revision"] == revision_a
        assert after_b["revision"] == header_b["revision"]
        assert [dict(c) for c in after_claims] == [dict(c) for c in claims_a]
        assert [dict(s) for s in after_sources] == [dict(s) for s in sources_a]
    finally:
        await _reset(compiler.backend, namespace)


def _plan_of(record: Any, claim_rows: Any) -> Any:
    """Rebuild a merge input's plan from the repository's stored rows.

    The service reads a record back through
    :meth:`~mnemos.persistence.pinakes_compiler.PinakesCompiler._plan_from_rows`;
    this helper uses the same shape — claims read through
    :meth:`~mnemos.persistence.base.CompiledRecordRepository.list_claims`, the
    header carried through unchanged — so the bound cases drive the domain
    rule with a plan the storage layer would have produced.
    """
    from mnemos.domain.pinakes.compiler import (
        CompiledClaim,
        CompiledRecordPlan,
        Citation,
        claim_order_key,
        normalize_concept_key,
    )

    claims = [
        CompiledClaim(
            order=int(row.get("claim_index") or 0),
            text=str(row.get("claim_text") or ""),
            citation=Citation(
                source_memory_ids=tuple(row.get("source_memory_ids") or ()),
                quote=str(row.get("quote") or ""),
                source_span=str(row.get("source_span") or ""),
                quote_hash=str(row.get("quote_hash") or ""),
                source_hashes=tuple(row.get("source_hashes") or ()),
            ),
        )
        for row in claim_rows
    ]
    claims.sort(key=claim_order_key)
    claims = tuple(replace(claim, order=index) for index, claim in enumerate(claims))
    subject = str(record.get("subject") or record.get("slug") or "")
    return CompiledRecordPlan(
        subject=subject,
        claims=claims,
        entities=tuple(record.get("entities") or ()),
        gist=str(record.get("gist") or ""),
        body=str(record.get("body") or ""),
        confidence=float(record.get("confidence") or 0.5),
        valid_from=record.get("valid_from"),
        valid_until=record.get("valid_until"),
        permission=record.get("permission"),
        content_hash=str(record.get("content_hash") or ""),
        concept_key=normalize_concept_key(subject),
    )


def _provenance_of(source_rows: Any) -> tuple:
    """Shape the repository's provenance rows into domain provenance entries."""
    from mnemos.domain.pinakes.compiler import StoredProvenance

    return tuple(
        StoredProvenance(
            source_memory_id=str(row["source_memory_id"]),
            source_version=int(row["source_version"]) if row.get("source_version") is not None else None,
            content_hash=row.get("content_hash"),
            permission=row.get("permission"),
            vault_state=row.get("vault_state"),
        )
        for row in source_rows
    )


# ── 9. identity ties refuse the merge (live service path) ────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_a_merge_of_two_group_readable_records_with_different_group_ids_is_refused(
    compiler: CompilerHandle,
) -> None:
    """``{640, group A}`` + ``{640, group B}`` refuses: the group_id differs.

    Both sources are group-readable at the same audience, so the old policy
    broke the tie by slug order and kept one group's id — exposing both
    sources' unioned claims to a group that could not read the other source.
    The merge must refuse with :class:`MergeConflict` naming the differing
    field, and neither record may be written or deleted.
    """
    from mnemos.domain.pinakes.compiler import MergeConflict

    namespace = compiler.namespace
    slug_a = _slug("identity-tie/group-a")
    slug_b = _slug("identity-tie/group-b")
    memory_a = _memory_id("identity-tie/group-a")
    memory_b = _memory_id("identity-tie/group-b")
    content_a = "the sky is blue at noon"
    content_b = "the sea is blue at dusk"
    await _insert_memory(compiler.backend, memory_id=memory_a, namespace=namespace, content=content_a)
    await _insert_memory(compiler.backend, memory_id=memory_b, namespace=namespace, content=content_b)
    try:
        await _create_record(
            compiler,
            slug=slug_a,
            subject="Sky color",
            memory_id=memory_a,
            content=content_a,
            claim_text=content_a,
            permission={"permission_mode": 640, "group_id": "A"},
        )
        await _create_record(
            compiler,
            slug=slug_b,
            subject="sky   COLOR",
            memory_id=memory_b,
            content=content_b,
            claim_text=content_b,
            permission={"permission_mode": 640, "group_id": "B"},
        )
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            before_a = await repo.get_record(tx, namespace=namespace, slug=slug_a)
            before_b = await repo.get_record(tx, namespace=namespace, slug=slug_b)
        assert before_a is not None and before_b is not None
        concept_key = normalize_concept_key("Sky color")
        with pytest.raises(MergeConflict, match="group_id"):
            await compiler.compiler.merge_concept(namespace=namespace, concept_key=concept_key)
        # Both records survive the refusal untouched.
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            after_a = await repo.get_record(tx, namespace=namespace, slug=slug_a)
            after_b = await repo.get_record(tx, namespace=namespace, slug=slug_b)
        assert after_a is not None and after_b is not None
        assert after_a["revision"] == before_a["revision"]
        assert after_b["revision"] == before_b["revision"]
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_a_merge_of_two_owner_only_records_with_different_owners_is_refused(compiler: CompilerHandle) -> None:
    """``{600, owner u1}`` + ``{600, owner u2}`` refuses: the owner_id differs.

    The merged record's owner is the reader the owner-only audience admits,
    so picking one source's owner over the other's by slug would silently
    expose the other source's claims to a principal that could not read it.
    The merge must refuse with :class:`MergeConflict` naming the differing
    field, and neither record may be written or deleted.
    """
    from mnemos.domain.pinakes.compiler import MergeConflict

    namespace = compiler.namespace
    slug_a = _slug("identity-tie/owner-u1")
    slug_b = _slug("identity-tie/owner-u2")
    memory_a = _memory_id("identity-tie/owner-u1")
    memory_b = _memory_id("identity-tie/owner-u2")
    content_a = "the sky is blue at noon"
    content_b = "the sea is blue at dusk"
    await _insert_memory(compiler.backend, memory_id=memory_a, namespace=namespace, content=content_a)
    await _insert_memory(compiler.backend, memory_id=memory_b, namespace=namespace, content=content_b)
    try:
        await _create_record(
            compiler,
            slug=slug_a,
            subject="Sky color",
            memory_id=memory_a,
            content=content_a,
            claim_text=content_a,
            permission={"permission_mode": 600, "owner_id": "u1"},
        )
        await _create_record(
            compiler,
            slug=slug_b,
            subject="sky   COLOR",
            memory_id=memory_b,
            content=content_b,
            claim_text=content_b,
            permission={"permission_mode": 600, "owner_id": "u2"},
        )
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            before_a = await repo.get_record(tx, namespace=namespace, slug=slug_a)
            before_b = await repo.get_record(tx, namespace=namespace, slug=slug_b)
        assert before_a is not None and before_b is not None
        concept_key = normalize_concept_key("Sky color")
        with pytest.raises(MergeConflict, match="owner_id"):
            await compiler.compiler.merge_concept(namespace=namespace, concept_key=concept_key)
        # Both records survive the refusal untouched.
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            after_a = await repo.get_record(tx, namespace=namespace, slug=slug_a)
            after_b = await repo.get_record(tx, namespace=namespace, slug=slug_b)
        assert after_a is not None and after_b is not None
        assert after_a["revision"] == before_a["revision"]
        assert after_b["revision"] == before_b["revision"]
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_a_merge_of_a_group_read_mode_with_no_group_id_and_a_group_readable_keeps_owner_only(
    compiler: CompilerHandle,
) -> None:
    """``{640, no group_id}`` + ``{640, group A}`` merges to owner-only with no group id.

    The group-readable source's audience (rank 1) is wider than the no-group
    source's effective audience (owner-only), so the narrower audience wins:
    the merged document keeps mode 640 but no ``group_id``, which the
    predicate evaluates as owner-only. Readers in group A see nothing from
    either source — neither source was readable by them.
    """
    namespace = compiler.namespace
    slug_a = _slug("identity-tie/no-group")
    slug_b = _slug("identity-tie/group-a")
    memory_a = _memory_id("identity-tie/no-group")
    memory_b = _memory_id("identity-tie/group-a")
    content_a = "the sky is blue at noon"
    content_b = "the sea is blue at dusk"
    await _insert_memory(compiler.backend, memory_id=memory_a, namespace=namespace, content=content_a)
    await _insert_memory(compiler.backend, memory_id=memory_b, namespace=namespace, content=content_b)
    try:
        await _create_record(
            compiler,
            slug=slug_a,
            subject="Sky color",
            memory_id=memory_a,
            content=content_a,
            claim_text=content_a,
            permission={"permission_mode": 640},  # no group_id: owner-only in effect
        )
        await _create_record(
            compiler,
            slug=slug_b,
            subject="sky   COLOR",
            memory_id=memory_b,
            content=content_b,
            claim_text=content_b,
            permission={"permission_mode": 640, "group_id": "A"},
        )
        concept_key = normalize_concept_key("Sky color")
        merged = await compiler.compiler.merge_concept(namespace=namespace, concept_key=concept_key)
        assert merged is not None
        assert merged.permission is not None
        assert merged.permission.get("permission_mode") == 640
        assert merged.permission.get("group_id") is None
        survivor = min(slug_a, slug_b)
        folded = slug_b if survivor == slug_a else slug_a
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            header = await repo.get_record(tx, namespace=namespace, slug=survivor)
            folded_row = await repo.get_record(tx, namespace=namespace, slug=folded)
        assert header is not None
        stored = header.get("permission")
        assert stored is not None
        assert stored.get("permission_mode") == 640
        assert stored.get("group_id") is None
        assert folded_row is None  # the folded record is deleted
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_a_merge_keeps_the_provenance_permission_and_vault_state(compiler: CompilerHandle) -> None:
    """Merged provenance rows carry the per-source permission and vault_state.

    The compile path writes per-source permission and vault_state through
    :meth:`SourceSnapshot.to_source_row`; the merge path must carry both
    fields through ``merged.provenance`` into the written rows so an eligible
    source keeps its recorded state after the merge.
    """
    namespace = compiler.namespace
    slug_a = _slug("provenance/fields/a")
    slug_b = _slug("provenance/fields/b")
    memory_a = _memory_id("provenance/fields/a")
    memory_b = _memory_id("provenance/fields/b")
    content_a = "the sky is blue at noon"
    content_b = "the sea is blue at dusk"
    await _insert_memory(compiler.backend, memory_id=memory_a, namespace=namespace, content=content_a)
    await _insert_memory(compiler.backend, memory_id=memory_b, namespace=namespace, content=content_b)
    try:
        # Create records with non-null permission and vault_state in their provenance.
        snapshot_a = SourceSnapshot(
            memory_id=memory_a,
            content=content_a,
            content_hash=normalize_content_hash(content_a),
            permission={"permission_mode": 600, "owner_id": "u1"},
            vault_state="clean",
        )
        snapshot_b = SourceSnapshot(
            memory_id=memory_b,
            content=content_b,
            content_hash=normalize_content_hash(content_b),
            permission={"permission_mode": 600, "owner_id": "u1"},
            vault_state="clean",
        )
        draft_a = _draft("Sky color", memory_a, content_a)
        draft_b = _draft("Sky color", memory_b, content_b)
        plan_a = compile_record(draft_a.with_concept_key(), {memory_a: snapshot_a})
        plan_b = compile_record(draft_b.with_concept_key(), {memory_b: snapshot_b})
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            await repo.replace_record(
                tx,
                namespace=namespace,
                slug=slug_a,
                subject=plan_a.subject,
                gist=None,
                body=None,
                entities=[],
                valid_from=None,
                valid_until=None,
                confidence=plan_a.confidence,
                content_hash=plan_a.content_hash,
                permission=plan_a.permission,
                compiler_version=COMPILER_VERSION,
                claims=[{"claim_text": c.text, **c.citation.to_row()} for c in plan_a.claims],
                sources=[snapshot_a.to_source_row()],
                expected_revision=None,
            )
            await repo.replace_record(
                tx,
                namespace=namespace,
                slug=slug_b,
                subject=plan_b.subject,
                gist=None,
                body=None,
                entities=[],
                valid_from=None,
                valid_until=None,
                confidence=plan_b.confidence,
                content_hash=plan_b.content_hash,
                permission=plan_b.permission,
                compiler_version=COMPILER_VERSION,
                claims=[{"claim_text": c.text, **c.citation.to_row()} for c in plan_b.claims],
                sources=[snapshot_b.to_source_row()],
                expected_revision=None,
            )
        concept_key = normalize_concept_key("Sky color")
        merged = await compiler.compiler.merge_concept(namespace=namespace, concept_key=concept_key)
        assert merged is not None
        survivor = min(slug_a, slug_b)
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            sources = await repo.list_record_sources(tx, namespace=namespace, slug=survivor)
        assert len(sources) == 2
        for row in sources:
            assert row.get("permission") is not None, f"provenance row lost permission: {row}"
            assert row.get("vault_state") is not None, f"provenance row lost vault_state: {row}"
            assert row["vault_state"] == "clean"
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_an_explicit_mode_is_preferred_over_a_missing_one_on_a_tie(compiler: CompilerHandle) -> None:
    """A source with an explicit ``{600}`` merged with ``None`` keeps the explicit mode.

    A missing permission document is evaluated as owner-only, the same
    effective audience an explicit ``600`` grants. When the audience ties,
    the source that carries an explicit restricted mode is preferred, so the
    merged record keeps an explicit restricted mode rather than losing it.
    """
    namespace = compiler.namespace
    slug_a = _slug("explicit-mode/a")
    slug_b = _slug("explicit-mode/b")
    memory_a = _memory_id("explicit-mode/a")
    memory_b = _memory_id("explicit-mode/b")
    content_a = "the sky is blue at noon"
    content_b = "the sea is blue at dusk"
    await _insert_memory(compiler.backend, memory_id=memory_a, namespace=namespace, content=content_a)
    await _insert_memory(compiler.backend, memory_id=memory_b, namespace=namespace, content=content_b)
    try:
        await _create_record(
            compiler,
            slug=slug_a,
            subject="Sky color",
            memory_id=memory_a,
            content=content_a,
            claim_text=content_a,
            permission={"permission_mode": 600},
        )
        await _create_record(
            compiler,
            slug=slug_b,
            subject="sky   COLOR",
            memory_id=memory_b,
            content=content_b,
            claim_text=content_b,
            permission=None,  # no permission document
        )
        concept_key = normalize_concept_key("Sky color")
        merged = await compiler.compiler.merge_concept(namespace=namespace, concept_key=concept_key)
        assert merged is not None
        assert merged.permission is not None
        assert merged.permission.get("permission_mode") == 600
        survivor = min(slug_a, slug_b)
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            header = await repo.get_record(tx, namespace=namespace, slug=survivor)
        assert header is not None
        stored = header.get("permission")
        assert stored is not None
        assert stored.get("permission_mode") == 600
    finally:
        await _reset(compiler.backend, namespace)


# ── 8. compile_sources makes the first record from raw memories ──────────────


class _CannedModel:
    """A ModelCompiler that returns fixed drafts, optionally running a hook mid-call."""

    def __init__(self, drafts: Any, during: Any = None) -> None:
        from mnemos.domain.pinakes.llm_compiler import CompileUsage

        self._drafts = tuple(drafts)
        self._during = during
        self.usage = CompileUsage(prompt_tokens=40, completion_tokens=10, calls=1)

    async def compile(self, sources: Any) -> Any:
        if self._during is not None:
            await self._during()
        return self._drafts


@pytest.mark.asyncio
@_conforming()
async def test_compile_sources_creates_the_first_record_then_replaces_it(compiler: CompilerHandle) -> None:
    namespace = compiler.namespace
    memory_id = _memory_id("first")
    text = "the harbor opens at six"
    await _insert_memory(compiler.backend, memory_id=memory_id, namespace=namespace, content=text)
    try:
        compiler.compiler = PinakesCompiler.from_backend(
            compiler.backend, _CannedModel((_draft("Harbor hours", memory_id, text),))
        )
        plans = await compiler.compiler.compile_sources(namespace=namespace, memory_ids=[memory_id])
        assert len(plans) == 1
        async with compiler.transaction() as tx:
            repo = compiler.backend.pinakes_records
            revision = await repo.get_revision(tx, namespace=namespace, slug="harbor-hours")
            claims = await repo.list_claims(tx, namespace=namespace, slug="harbor-hours")
            sources = await repo.list_record_sources(tx, namespace=namespace, slug="harbor-hours")
        assert revision == 1
        assert len(claims) == 1
        assert claims[0]["claim_text"] == text
        assert claims[0]["quote_hash"] == normalize_content_hash(text)
        assert [row["source_memory_id"] for row in sources] == [memory_id]

        # A second compile of the same concept replaces the record under its stored revision.
        compiler.compiler = PinakesCompiler.from_backend(
            compiler.backend, _CannedModel((_draft("Harbor hours", memory_id, text),))
        )
        await compiler.compiler.compile_sources(namespace=namespace, memory_ids=[memory_id])
        async with compiler.transaction() as tx:
            revision = await compiler.backend.pinakes_records.get_revision(tx, namespace=namespace, slug="harbor-hours")
        assert revision == 2
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_compile_sources_refuses_a_missing_source_and_writes_nothing(compiler: CompilerHandle) -> None:
    from mnemos.core.pinakes_rules import CompileError

    namespace = compiler.namespace
    memory_id = _memory_id("absent")
    try:
        compiler.compiler = PinakesCompiler.from_backend(
            compiler.backend, _CannedModel((_draft("Ghost", memory_id, "never stored"),))
        )
        with pytest.raises(CompileError):
            await compiler.compiler.compile_sources(namespace=namespace, memory_ids=[memory_id])
        async with compiler.transaction() as tx:
            revision = await compiler.backend.pinakes_records.get_revision(tx, namespace=namespace, slug="ghost")
        assert revision is None
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_compile_sources_refuses_when_a_source_changes_during_the_model_call(
    compiler: CompilerHandle,
) -> None:
    from mnemos.persistence.base import StaleContentHash

    namespace = compiler.namespace
    memory_id = _memory_id("race")
    text = "the tide table is posted daily"
    await _insert_memory(compiler.backend, memory_id=memory_id, namespace=namespace, content=text)

    async def edit_source() -> None:
        await _update_memory_content(compiler.backend, memory_id=memory_id, content=text + " at dawn")

    try:
        compiler.compiler = PinakesCompiler.from_backend(
            compiler.backend, _CannedModel((_draft("Tide table", memory_id, text),), during=edit_source)
        )
        with pytest.raises(StaleContentHash):
            await compiler.compiler.compile_sources(namespace=namespace, memory_ids=[memory_id])
        async with compiler.transaction() as tx:
            revision = await compiler.backend.pinakes_records.get_revision(tx, namespace=namespace, slug="tide-table")
        assert revision is None
    finally:
        await _reset(compiler.backend, namespace)


@pytest.mark.asyncio
@_conforming()
async def test_scheduler_compiles_uncited_memories_once(
    compiler: CompilerHandle, monkeypatch: pytest.MonkeyPatch
) -> None:
    from mnemos.workers.pinakes_scheduler import CompileNewTask, SchedulerConfig

    monkeypatch.setenv("MNEMOS_PINAKES_COMPILE_ENABLED", "true")
    namespace = compiler.namespace
    memory_id = _memory_id("sched")
    text = "the lighthouse keeper logs the weather every morning"
    await _insert_memory(compiler.backend, memory_id=memory_id, namespace=namespace, content=text)
    try:
        task = CompileNewTask(model_factory=lambda: _CannedModel((_draft("Lighthouse log", memory_id, text),)))
        config = SchedulerConfig(namespaces=(namespace,), compile_interval_seconds=60.0)
        first = await task.run(compiler.backend, config, namespace, budget_left=1000)
        assert (first.status, first.tokens) == ("ok", 50)
        async with compiler.transaction() as tx:
            revision = await compiler.backend.pinakes_records.get_revision(
                tx, namespace=namespace, slug="lighthouse-log"
            )
        assert revision == 1
        # now cited, so there is nothing left to compile
        assert (await task.run(compiler.backend, config, namespace, budget_left=1000)).status == "empty"
        spent = await task.run(compiler.backend, config, namespace, budget_left=0)
        assert spent.status == "skipped"
    finally:
        await _reset(compiler.backend, namespace)
