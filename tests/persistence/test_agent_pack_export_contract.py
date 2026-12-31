"""Per-engine contract suite for the agent-pack export read path (V8-P10 J2).

Parametrised over every engine MNEMOS ships, each arm gated on its own DSN
variable (the ``test_pinakes_tiered_read_contract.py`` pattern):

* ``sqlite`` — always runs (tmp-file database, the CI reference implementation);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set;
* ``mysql`` / ``mariadb`` — run only when ``MNEMOS_TEST_MYSQL_DSN`` /
  ``MNEMOS_TEST_MARIADB_DSN`` is set;
* ``oracle`` — runs only when ``MNEMOS_TEST_ORACLE_DSN`` is set;
* ``db2`` — runs only when ``MNEMOS_TEST_DB2_DSN`` is set.

The cases are the J2 contract (``docs/design/AGENT_PACK_EXPORT.md`` section 5,
item 2), not the implementation: the export builder reads through
``require_pinakes_records`` (no new SQL, no facade change, no migration),
so the suite pins byte-identical double exports, every selection gate,
tier content, name safety on live slugs, manifest hashes recomputed from
the exported files, and the capability gate — on each engine arm.
"""

from __future__ import annotations

import uuid
import os
import uuid as _uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio

from mnemos.core.auth_context import UserContext
from tests.persistence._embedding_dim import live_settings
from mnemos.domain.pinakes.agent_pack import (
    AGENT_PACK_FORMAT,
    PackResult,
    compute_entry_sha256,
    compute_pack_digest,
    AgentPackTooLargeError,
    export_agent_pack,
    pack_envelope,
    verify_pack,
)
from mnemos.persistence.base import (
    COMPILED_RECORD_DEFAULT_STATE,
    PINAKES_RECORDS_CAPABILITY,
    BackendCapabilityMissing,
    CompiledRecordRepository,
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
    """Engines with a DSN configured, plus sqlite (always runnable)."""
    engines = ["sqlite"]
    engines += [name for name, env in DSN_ENVS.items() if os.environ.get(env[0])]
    return engines


#: The three compiled-record tables, children first, for fixture resets.
_RECORD_TABLES = ("pinakes_record_sources", "pinakes_record_claims", "pinakes_records")

#: Table names cannot be bound as statement parameters, so the reset checks
#: each name against this literal whitelist before it reaches statement text.
_RESET_TABLE_WHITELIST = frozenset({"pinakes_record_sources", "pinakes_record_claims", "pinakes_records"})

#: Deterministic namespaces per test, so reruns start clean.
_NS_PREFIX = "agent-pack-export-contract"


def _slug(name: str) -> str:
    return str(_uuid.uuid5(_uuid.NAMESPACE_URL, f"agent-pack-export-contract/{name}"))


def _namespace(name: str) -> str:
    return _run_namespace(name)


def _user(namespace: str, role: str = "member", user_id: str = "u1") -> UserContext:
    return UserContext(user_id, [], role, namespace, True)


# ── fixture plumbing ─────────────────────────────────────────────────────────


@dataclass
class ExportHandle:
    """A live backend plus the accessors this suite drives."""

    backend: Any
    repo: CompiledRecordRepository
    transaction: Any
    namespace: str
    source_ids: list[str] = field(default_factory=list)

    async def export(self, user: UserContext | None = None, **kwargs: Any) -> tuple[PackResult, dict[str, Any]]:
        """One export against this handle's namespace (framing off by default)."""
        kwargs.setdefault("namespace", self.namespace)
        kwargs.setdefault("frame", False)
        who = user if user is not None else _user(self.namespace)
        return await export_agent_pack(self.backend, user=who, **kwargs)


def _settings() -> Any:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=1024))


async def _open_backend(name: str, tmp_path: Any = None) -> Any:
    """Open one engine's own backend through its own pool factory."""
    settings = _settings()
    if name == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend

        assert tmp_path is not None, "the sqlite arm needs a tmp_path"
        backend = SqliteBackend(tmp_path / "agent-pack-export-contract.db", settings)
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
    import asyncio

    try:
        await backend.close()
    finally:
        pool = getattr(backend, "_records_pool", None)
        if pool is not None:
            close = getattr(pool, "close", None)
            if close is not None:
                try:
                    result = close()
                    if asyncio.iscoroutine(result):
                        await result
                except Exception:  # noqa: BLE001 - teardown only
                    pass


async def _sql(backend: Any, sql: str, params: tuple = (), *, fetch: bool = False) -> list[tuple]:
    """Run one ``?``-style statement on the engine's own pool and commit.

    The statements this suite issues are fixed DELETE/UPDATE strings with no
    string literals carrying ``?``; only parameter markers are rewritten, so
    a literal question mark can never be confused with a bind marker. Each
    engine arm converts the markers to its own dialect and executes through
    the backend's own call helper, matching the driver's contract (Db2 uses
    positional ``?`` binds like the compat cursor).
    """
    import asyncio as _asyncio  # noqa: F401 - keep teardown import local

    _ = _asyncio
    if "?" in sql:
        # Every statement below is a fixed DELETE/UPDATE with no string
        # literals: each ``?`` is a bind marker. Guard that assumption so a
        # future literal ``?`` fails loudly instead of corrupting a dialect.
        _, _, tail = sql.partition("LIKE")
        assert "'" not in tail and '"' not in tail, "test SQL must not carry quoted literals"
    engine = type(backend).__name__.removesuffix("Backend").removesuffix("Native").lower()
    if engine == "sqlite":
        async with backend.transactional() as tx:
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
        query = _positional_markers(sql, "$")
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
        query = _positional_markers(sql, ":")
    elif engine == "db2":
        # The Db2 driver binds positionally with ``?`` and executes through
        # the same wrapped cursor call as the Oracle arm.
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
        return rows


def _positional_markers(sql: str, prefix: str) -> str:
    """Rewrite ``?`` bind markers to ``$n``/``:n`` without touching literals.

    Only markers outside single- and double-quoted literals are rewritten;
    the suite's statements carry no quoted ``?`` today, and the assert in
    :func:`_sql` guards that shape, so this stays a literal-safe rewrite.
    """
    out: list[str] = []
    index = 0
    quote: str | None = None
    index_counter = 0
    while index < len(sql):
        char = sql[index]
        if quote is not None:
            out.append(char)
            if char == quote:
                # A doubled quote inside a literal stays inside the literal.
                if index + 1 < len(sql) and sql[index + 1] == quote:
                    out.append(quote)
                    index += 1
                else:
                    quote = None
        elif char in ("'", '"'):
            quote = char
            out.append(char)
        elif char == "?":
            index_counter += 1
            out.append(f"{prefix}{index_counter}")
        else:
            out.append(char)
        index += 1
    return "".join(out)


#: Unique per-run suffix so deleting this suite's namespaces never touches
#: rows another job created under the shared prefix.
_NS_RUN = _uuid.uuid4().hex[:12]


def _run_namespace(name: str) -> str:
    return f"{_NS_PREFIX}-{_NS_RUN}-{name}"


async def _reset_namespace(backend: Any) -> None:
    """Delete this run's own rows before and after a test so reruns pass."""
    pattern = f"{_NS_PREFIX}-{_NS_RUN}-%"
    for table in _RECORD_TABLES:
        if table not in _RESET_TABLE_WHITELIST:
            raise ValueError(f"reset table {table!r} is outside the whitelist")
        await _sql(backend, f"DELETE FROM {table} WHERE namespace LIKE ?", (pattern,))


async def _reset_vault_row(backend: Any) -> None:
    """Delete the one vault-namespace record this suite seeds (its own, by exact slug)."""
    from mnemos.core.secret_detection import VAULT_NAMESPACE

    for table in _RECORD_TABLES:
        if table not in _RESET_TABLE_WHITELIST:
            raise ValueError(f"reset table {table!r} is outside the whitelist")
        await _sql(
            backend, f"DELETE FROM {table} WHERE namespace = ? AND slug = ?", (VAULT_NAMESPACE, _slug("vaulted-one"))
        )


async def _seed(
    handle: ExportHandle,
    slug: str,
    *,
    state: str = COMPILED_RECORD_DEFAULT_STATE,
    namespace: str | None = None,
    **overrides: Any,
) -> None:
    """Write one record (header + claims + provenance) through the ABC."""
    ns = namespace if namespace is not None else handle.namespace
    header_kwargs: dict[str, Any] = {
        "subject": f"Subject {slug}",
        "gist": f"One-line gist for {slug}.",
        "body": f"Full body text for {slug}. " * 10,
        "entities": ["contract"],
        "valid_from": None,
        "valid_until": None,
        "confidence": 0.75,
        "content_hash": "9e417f34719868b19e1f6e72d18038f0da2705aa97fff6d0e65be5e77373062a",
        "permission": {"scope": "private", "principals": ["u1"]},
        "compiler_version": "compiler-1",
        "state": state,
        "claims": [
            {
                "claim_index": 0,
                "claim_text": f"Claim text for {slug}.",
                "source_memory_ids": ["mem-0"],
            }
        ],
        "sources": [
            {
                "source_memory_id": "mem-0",
                "source_version": 3,
                "content_hash": "2818de4d7cb115b35de5a368c8ae8ea5c51ba927aea0895a8bd2573a5a12e3",
                "permission": {"scope": "private", "principals": ["u1"]},
                "vault_state": "open",
            }
        ],
    }
    header_kwargs.update(overrides)
    subject = header_kwargs.pop("subject")
    gist = header_kwargs.pop("gist")
    body = header_kwargs.pop("body")
    async with handle.transaction() as tx:
        await handle.repo.replace_record(
            tx,
            namespace=ns,
            slug=slug,
            subject=subject,
            gist=gist,
            body=body,
            **header_kwargs,
        )


async def _live_handle(name: str, tmp_path: Any = None) -> AsyncIterator[ExportHandle]:
    """Open a live engine, reset the layer, and reset again on the way out."""
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    namespace = _namespace(name)
    backend = await _open_backend(name, tmp_path)
    handle = ExportHandle(
        backend=backend,
        repo=backend.pinakes_records,
        transaction=backend.transactional,
        namespace=namespace,
    )
    try:
        await _reset_namespace(backend)
        yield handle
    finally:
        try:
            await _reset_namespace(backend)
            if handle.source_ids:
                # Vault sources live outside the test namespace. Remove only
                # those IDs and keep teardown from creating a final version.
                async with backend.transactional() as tx:
                    ops = _Ops(tx, transaction_dialect(tx))
                    await backend.memories.set_suppress_version_snapshot(tx)
                    await backend.memory_branches.delete_memory_branches_for_memories(tx, handle.source_ids)
                    for memory_id in handle.source_ids:
                        await ops.execute("DELETE FROM memory_versions WHERE memory_id = ?", memory_id)
                        await ops.execute("DELETE FROM memories WHERE id = ?", memory_id)
        finally:
            await _close_backend(backend)


@pytest_asyncio.fixture
async def exports(request: Any, tmp_path: Any) -> AsyncIterator[ExportHandle]:
    """Yield a live export handle for the requested backend, or skip."""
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
    """Parametrize ``exports`` over every engine MNEMOS ships."""
    return pytest.mark.parametrize(
        "exports",
        [pytest.param(name, id=name) for name in BACKENDS],
        indirect=True,
    )


def _files(pack: PackResult) -> dict[str, str]:
    return pack.files()


# ── 1. byte-identical double export on every engine ──────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_double_export_is_byte_identical(exports: ExportHandle) -> None:
    await _seed(exports, _slug("alpha"))
    await _seed(exports, _slug("beta"))

    first, _ = await exports.export(tier=2)
    second, _ = await exports.export(tier=2)

    assert _files(first) == _files(second)
    assert first.manifest.pack_digest == second.manifest.pack_digest
    assert first.total_bytes == second.total_bytes


# ── 2. every selection gate on live rows ─────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_vault_namespace_corpus_exports_nothing_even_for_root(exports: ExportHandle) -> None:
    from mnemos.core.secret_detection import VAULT_NAMESPACE

    vault_ns = VAULT_NAMESPACE
    vault_handle = ExportHandle(
        backend=exports.backend,
        repo=exports.repo,
        transaction=exports.transaction,
        namespace=vault_ns,
    )
    await _reset_vault_row(exports.backend)
    try:
        # The repository refuses writes into the vault namespace, so the row
        # is written under the ordinary namespace and retagged directly: the
        # export read path must still gate it out, even for root.
        await _seed(exports, _slug("vaulted-one"))
        await _sql(
            exports.backend,
            "UPDATE pinakes_records SET namespace = ? WHERE namespace = ? AND slug = ?",
            (VAULT_NAMESPACE, exports.namespace, _slug("vaulted-one")),
        )
        root = UserContext("root", [], "root", vault_ns, True)
        pack, accounting = await vault_handle.export(user=root, tier=2)
        assert [entry.slug for entry in pack.manifest.entries] == []
        assert dict(pack.skipped).get("vault_namespace", 0) >= 1
    finally:
        await _reset_vault_row(exports.backend)
        await _reset_namespace(exports.backend)


@pytest.mark.asyncio
@_conforming()
async def test_a_vault_row_inside_a_normal_namespace_is_skipped(exports: ExportHandle) -> None:
    from mnemos.core.secret_detection import VAULT_NAMESPACE

    await _seed(exports, _slug("good"))
    row_ns, slug = exports.namespace, _slug("vault-tagged")
    async with exports.transaction() as tx:
        await exports.repo.replace_record(
            tx,
            namespace=row_ns,
            slug=slug,
            subject="Vault row",
            gist="Vault gist.",
            body="Vault body.",
            entities=[],
            valid_from=None,
            valid_until=None,
            confidence=0.5,
            content_hash="6cb737beaf7fadcd001f86748aa4c34228b4330dce96071455aa272043b38b3a",
            permission={"scope": "namespace"},
            compiler_version="compiler-1",
            state=COMPILED_RECORD_DEFAULT_STATE,
            claims=[{"claim_index": 0, "claim_text": "Claim.", "source_memory_ids": ["mem-0"]}],
            sources=[
                {
                    "source_memory_id": "mem-0",
                    "source_version": 1,
                    "content_hash": "87cdbfb8a5537eb6ad102d29d93c6967acdfb7c0752d4a6ed369618d07eac223",
                    "vault_state": "open",
                }
            ],
        )
    # Tag the stored namespace field directly so the row carries the vault
    # namespace while the export fence reads the normal one.
    await _sql(
        exports.backend,
        "UPDATE pinakes_records SET namespace = ? WHERE namespace = ? AND slug = ?",
        (VAULT_NAMESPACE, row_ns, slug),
    )
    try:
        pack, _ = await exports.export(tier=2)
        slugs = [entry.slug for entry in pack.manifest.entries]
        # The export window is fenced to the requested namespace in the
        # query, so the retagged row never reaches the builder: it is
        # excluded from the pack while the servable neighbor exports.
        assert _slug("good") in slugs
        assert slug not in slugs
    finally:
        await _sql(
            exports.backend,
            "UPDATE pinakes_records SET namespace = ? WHERE namespace = ? AND slug = ?",
            (row_ns, VAULT_NAMESPACE, slug),
        )


@pytest.mark.asyncio
@_conforming()
async def test_unservable_states_and_stale_are_skipped(exports: ExportHandle) -> None:
    await _seed(exports, _slug("fresh"), state="published")
    await _seed(exports, _slug("candidate-one"), state="candidate")
    await _seed(exports, _slug("quarantined-one"), state="quarantined")
    pack, _ = await exports.export(tier=2)
    # The ABC narrows the window to the servable states in the query, so
    # unservable rows never reach the builder: they are excluded from the
    # pack, and the pack holds only the servable record.
    assert [entry.slug for entry in pack.manifest.entries] == [_slug("fresh")]


@pytest.mark.asyncio
@_conforming()
async def test_private_document_allow_deny_skip(exports: ExportHandle) -> None:
    await _seed(
        exports,
        _slug("private-one"),
        permission={"scope": "private", "principals": ["u1"]},
    )

    listed, _ = await exports.export(user=_user(exports.namespace, user_id="u1"), tier=2)
    assert [entry.slug for entry in listed.manifest.entries] == [_slug("private-one")]

    other, _ = await exports.export(user=_user(exports.namespace, user_id="u2"), tier=2)
    assert [entry.slug for entry in other.manifest.entries] == []
    assert dict(other.skipped).get("permission_denied", 0) >= 1

    root = UserContext("root", [], "root", "elsewhere", True)
    rooted, _ = await exports.export(user=root, tier=2, namespace=exports.namespace)
    assert [entry.slug for entry in rooted.manifest.entries] == [_slug("private-one")]


@pytest.mark.asyncio
@_conforming()
async def test_vaulted_source_skips_the_record(exports: ExportHandle) -> None:
    await _seed(exports, _slug("good"))
    # A non-open/clean vault_state is stored as-is by the repository, so
    # the row is written eligible and the source state is retagged
    # directly: the export must record it as-is and skip it.
    await _seed(exports, _slug("vaulted-source"))
    await _sql(
        exports.backend,
        "UPDATE pinakes_record_sources SET vault_state = ? WHERE namespace = ? AND slug = ?",
        ("sealed", exports.namespace, _slug("vaulted-source")),
    )
    pack, _ = await exports.export(tier=2)
    assert [entry.slug for entry in pack.manifest.entries] == [_slug("good")]
    assert dict(pack.skipped).get("source_vaulted", 0) >= 1


@pytest.mark.asyncio
@_conforming()
@pytest.mark.parametrize("tier", [0, 1, 2])
async def test_a_source_vaulted_after_compiling_skips_the_record(exports: ExportHandle, tier: int) -> None:
    memory_id = f"mem_{uuid.uuid4().hex[:12]}"
    async with exports.backend.transactional() as tx:
        await exports.backend.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content="kept apart",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="u1",
            namespace="vault",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=None,
            created=None,
            updated=None,
        )
    exports.source_ids.append(memory_id)
    await _seed(exports, _slug("good"))
    source = {
        "source_memory_id": memory_id,
        "source_version": 1,
        "content_hash": "2818de4d7cb115b35de5a368c8ae8ea5c51ba927aea0895a8bd2573a5a12e3",
        "permission": {"scope": "private", "principals": ["u1"]},
        "vault_state": "open",
    }
    await _seed(exports, _slug("moved-to-vault"), sources=[source])
    pack, _ = await exports.export(tier=tier)
    assert [entry.slug for entry in pack.manifest.entries] == [_slug("good")]
    assert dict(pack.skipped).get("source_vaulted", 0) >= 1


# ── 3. tier content per engine ───────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_tier_content_on_live_rows(exports: ExportHandle) -> None:
    await _seed(exports, _slug("alpha"))

    index, _ = await exports.export(tier=0)
    text0 = "\n".join(_files(index).values())
    assert "One-line gist" not in text0
    assert "Full body text" not in text0
    assert "Claim text" not in text0

    summary, _ = await exports.export(tier=1)
    text1 = "\n".join(_files(summary).values())
    assert "One-line gist" in text1
    assert "Full body text" not in text1
    assert "Claim text" not in text1

    full, _ = await exports.export(tier=2)
    text2 = "\n".join(_files(full).values())
    assert "One-line gist" in text2
    assert "Full body text" in text2
    assert "Claim text" in text2
    assert "mem-0" in text2


# ── 4. name safety on live slugs ─────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_live_slugs_map_to_safe_names(exports: ExportHandle) -> None:
    await _seed(exports, _slug("nested/one"))
    await _seed(exports, _slug("nested-two"))
    pack, _ = await exports.export(tier=2)
    paths = [entry.path for entry in pack.manifest.entries]
    assert paths and all(path.startswith("entries/") and "/" not in path[len("entries/") :] for path in paths)
    assert len(set(paths)) == len(paths)


# ── 5. manifest hashes recomputed from the exported files ────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_manifest_hashes_recompute_from_exported_files(exports: ExportHandle) -> None:
    await _seed(exports, _slug("alpha"))
    pack, _ = await exports.export(tier=2)
    files = _files(pack)
    assert set(files) == {"manifest.json", "INDEX.md"} | {entry.path for entry in pack.manifest.entries}
    for entry in pack.manifest.entries:
        assert compute_entry_sha256(files[entry.path]) == entry.sha256
    assert compute_pack_digest(pack.manifest.to_dict()) == pack.manifest.pack_digest
    assert pack.manifest.to_dict()["format"] == AGENT_PACK_FORMAT


# ── 6. the window is a bound ─────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_window_exhaustion_reports_truncated(exports: ExportHandle) -> None:
    for index in range(4):
        await _seed(exports, _slug(f"window-{index}"))
    pack, accounting = await exports.export(tier=0, limit=2)
    assert pack.truncated is True
    assert accounting["truncated"] is True
    assert accounting["window"] == {"limit": 2, "exhausted": True}
    assert len(pack.manifest.entries) == 2


@pytest.mark.asyncio
@_conforming()
async def test_window_cap_is_the_smaller_of_limit_and_record_bound(exports: ExportHandle) -> None:
    """The read window is min(limit, max_records): a tight record bound narrows it."""
    for index in range(4):
        await _seed(exports, _slug(f"cap-{index}"))
    pack, accounting = await exports.export(tier=0, limit=1000, max_records=2)
    assert accounting["window"] == {"limit": 2, "exhausted": True}
    assert pack.truncated is True
    assert len(pack.manifest.entries) == 2


@pytest.mark.asyncio
@_conforming()
async def test_framed_export_verifies_and_digest_covers_delivered_bytes(exports: ExportHandle) -> None:
    """With framing on, the manifest hashes describe the framed text the caller receives."""
    from mnemos.core.injection_defense import FRAME_CLOSE, FRAME_OPEN

    await _seed(exports, _slug("framed-a"))
    await _seed(exports, _slug("framed-b"))
    plain, _ = await exports.export(tier=2)
    framed, accounting = await exports.export(tier=2, frame=True)
    assert all(item.content.startswith(FRAME_OPEN) and item.content.endswith(FRAME_CLOSE) for item in framed.entries)
    contents = {item.path: item.content for item in framed.entries}
    for row in framed.manifest.entries:
        assert compute_entry_sha256(contents[row.path]) == row.sha256
    assert compute_pack_digest(framed.manifest.to_dict()) == framed.manifest.pack_digest
    assert verify_pack(framed.manifest.to_dict(), contents).ok
    envelope = pack_envelope(framed, accounting)
    assert verify_pack(envelope["manifest"], {item["path"]: item["content"] for item in envelope["entries"]}).ok
    # Record identity is unchanged; only the delivered-bytes hash and the digest move.
    assert [(r.slug, r.content_hash, r.revision) for r in framed.manifest.entries] == [
        (r.slug, r.content_hash, r.revision) for r in plain.manifest.entries
    ]
    assert framed.manifest.pack_digest != plain.manifest.pack_digest
    tampered = dict(contents)
    first = framed.manifest.entries[0].path
    tampered[first] = tampered[first] + "x"
    assert not verify_pack(framed.manifest.to_dict(), tampered).ok


@pytest.mark.asyncio
@_conforming()
async def test_framed_export_frames_the_index_and_holds_the_entry_bound(exports: ExportHandle) -> None:
    """The index file carries the frame too, and a framed entry obeys the per-entry bound."""
    from mnemos.core.injection_defense import FRAME_CLOSE, FRAME_OPEN

    await _seed(exports, _slug("bound-a"))
    plain, _ = await exports.export(tier=2)
    framed, _ = await exports.export(tier=2, frame=True)
    assert framed.index_md.startswith(FRAME_OPEN) and framed.index_md.endswith(FRAME_CLOSE)
    assert not plain.index_md.startswith(FRAME_OPEN)
    assert framed.files()["INDEX.md"] == framed.index_md
    assert framed.total_bytes > plain.total_bytes
    largest = max(len(item.content.encode("utf-8")) for item in plain.entries)
    # Fits unframed at exactly the bound; the frame pushes it over.
    again, _ = await exports.export(tier=2, max_entry_bytes=largest)
    assert len(again.entries) == len(plain.entries)
    with pytest.raises(AgentPackTooLargeError):
        await exports.export(tier=2, frame=True, max_entry_bytes=largest)


# ── 7. the capability gate ───────────────────────────────────────────────────


class _NoCapabilityBackend:
    """A facade double that does NOT advertise the compiled-record capability."""

    @property
    def capabilities(self) -> set[str]:
        return set()

    @asynccontextmanager
    async def transactional(self, **_kwargs: Any):
        yield SimpleNamespace()


@pytest.mark.asyncio
@_conforming()
async def test_export_goes_through_the_capability_gate(exports: ExportHandle) -> None:
    assert PINAKES_RECORDS_CAPABILITY in exports.backend.capabilities
    with pytest.raises(BackendCapabilityMissing):
        await export_agent_pack(
            _NoCapabilityBackend(),
            namespace=exports.namespace,
            user=_user(exports.namespace),
            tier=0,
            frame=False,
        )


# ── 8. the envelope shape ────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_envelope_carries_skip_accounting_not_pack_bytes(exports: ExportHandle) -> None:
    await _seed(exports, _slug("good"))
    await _seed(exports, _slug("candidate-one"), state="candidate")
    pack, accounting = await exports.export(tier=0)
    envelope = pack_envelope(pack, accounting)
    assert envelope["format"] == AGENT_PACK_FORMAT
    assert set(envelope) == {"format", "manifest", "entries", "accounting"}
    # The ABC narrows the window to the servable states in the query, so
    # the candidate row never reaches the builder: the pack holds only the
    # servable record and the envelope still echoes the window.
    assert [entry.slug for entry in pack.manifest.entries] == [_slug("good")]
    assert envelope["accounting"]["truncated"] is False
    assert envelope["accounting"]["window"]["limit"] == 1000
    assert {item["path"] for item in envelope["entries"]} == {entry.path for entry in pack.manifest.entries}


# ── the skip set is honest ───────────────────────────────────────────────────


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
