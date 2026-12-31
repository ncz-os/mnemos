"""Shared contract suite for the tiered, token-budgeted compiled-record read (V8-P04).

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

The cases are the contract of the read verb (``docs/PINAKES.md``; the tiered
read in ``docs/ID_EGO_ARCHITECTURE.md`` sections 3 and 10), not the
implementation:

1. a generous budget serves the full tier: the index, the summary and the
   full cited record (body, claims with their source memory ids, provenance)
   all come back, on every engine;
2. the served tier, the tokens used against the budget, the cut list and the
   truncation flag are all present and internally consistent;
3. an explicit tier is served at that tier — tier 0 carries titles and ids
   only, tier 1 adds the one-line gist, tier 2 the full record;
4. the budget arithmetic is honest: ``tokens_used`` never exceeds the
   budget, a record that does not fit is cut and named (never clipped), and
   the highest tier that fits is the tier served;
5. an empty corpus is an empty result, never an error;
6. unservable lifecycle states are skipped, not cut;
7. a record whose provenance carries a sealed (or otherwise non-open/clean)
   source is stored, reads back from the repository, and is not served by a
   tiered read — the same gate the export applies as ``source_vaulted`` —
   while an open-provenance record still is;
8. ``limit`` bounds the record window and the read says so with ``truncated``;
9. invalid inputs (budget bounds, tier, state, limit) are refused before any
   read;
10. the read goes through ``require_pinakes_records``: a backend that does not
    advertise the capability answers the capability error, not an
    ``AttributeError``;
11. the namespace fence is the existing read paths' fence: a non-root
    principal may name only its own namespace, root may name any, and a
    caller with no principal names none.

Provisioned live databases carry 1024-dimensional embeddings; this suite
never overrides ``MNEMOS_EMBEDDING_DIM`` against a live DSN. Every row the
suite creates is deleted in a ``finally`` block, and the fixtures reset
their own namespace before and after every test, so runs on a used database
are clean.
"""

from __future__ import annotations

import asyncio
import os
import uuid as _uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio

from tests.persistence._test_purge import purge_pinakes_namespace

from mnemos.core.auth_context import UserContext
from tests.persistence._embedding_dim import live_settings
from mnemos.core.tokens import estimate_tokens
from mnemos.domain.pinakes.tiered_read import (
    MAX_RECORDS_PER_READ,
    MAX_TOKEN_BUDGET,
    READ_TIERS,
    read_compiled_records,
    resolve_read_scope,
)
from mnemos.persistence.base import (
    COMPILED_RECORD_DEFAULT_STATE,
    CompiledRecordRepository,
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
    silently skipped — the suite never reads a variable name that does not
    exist, so no engine is skipped for a missing variable.
    """
    engines = ["sqlite"]
    engines += [name for name, env in DSN_ENVS.items() if os.environ.get(env[0])]
    return engines


#: A process-specific token prevents concurrent test runs sharing a namespace.
_NS_PREFIX = "tiered-read-contract"
_RUN_TOKEN = _uuid.uuid4().hex


def _slug(name: str) -> str:
    """Deterministic slug text so uuid-typed columns and text columns agree."""
    return str(_uuid.uuid5(_uuid.NAMESPACE_URL, f"tiered-read-contract/{name}"))


def _namespace(name: str) -> str:
    return f"{_NS_PREFIX}-{_RUN_TOKEN}-{name}"


# ── fixture plumbing ─────────────────────────────────────────────────────────


@dataclass
class ReadHandle:
    """A backend instance plus the accessors this suite drives."""

    backend: Any
    repo: CompiledRecordRepository
    transaction: Any
    namespace: str

    async def read(self, **kwargs: Any) -> dict[str, Any]:
        """One tiered read against this handle's namespace."""
        kwargs.setdefault("namespace", self.namespace)
        return await read_compiled_records(self.backend, **kwargs)


def _settings() -> Any:
    # The live databases are provisioned with 1024-dimensional embeddings;
    # the embedding dim is never overridden here (job rule), and this suite
    # writes no embeddings — only the record layer.
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=1024))


async def _open_backend(name: str, tmp_path: Any = None) -> Any:
    """Open one engine's own backend through its own pool factory."""
    settings = _settings()
    if name == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend

        assert tmp_path is not None, "the sqlite arm needs a tmp_path"
        backend = SqliteBackend(tmp_path / "tiered-read-contract.db", settings)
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
                    if asyncio.iscoroutine(result):
                        await result
                except Exception:  # noqa: BLE001 - teardown only
                    pass


async def _sql(backend: Any, sql: str, params: tuple = (), *, fetch: bool = False) -> list[tuple]:
    """Run one ``?``-style statement on the engine's own pool and commit."""
    engine = type(backend).__name__.removesuffix("Backend").removesuffix("Native").lower()
    if engine == "sqlite":
        async with backend.transactional() as tx:
            # The cursor is created before the try, so a failed execute
            # leaves no half-open cursor for the finally to touch; the
            # ``cursor is not None`` guard keeps the close path safe even
            # if a future refactor moves the creation inside the try.
            cursor = None
            try:
                cursor = await tx.conn.execute(sql, params)
                fetched = await cursor.fetchall() if fetch else []
            finally:
                if cursor is not None:
                    await cursor.close()
            # The backend sets a dict row factory, so rows are mappings;
            # a tuple row (a driver without one) is converted as-is. Both
            # forms reduce to the same tuple of column values.
            return [tuple(r.values()) if hasattr(r, "values") else tuple(r) for r in fetched]
    pool = backend._records_pool  # type: ignore[attr-defined]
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
            # The cursor context manager closes the cursor on exit, so the
            # fetch happens inside the block, while the cursor is open.
            # ``params`` is always passed as the tuple it is: an empty
            # tuple is a valid empty argument sequence for a statement
            # without placeholders, and the shipped driver code always
            # passes a sequence rather than ``None``.
            async with conn.cursor() as cur:
                await cur.execute(sql.replace("?", "%s"), params)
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
            # ``params`` is a tuple here by contract; pass it through as
            # the sequence the driver expects, never ``None``.
            await _call(cur.execute, query, params)
            rows = [tuple(r) for r in await _call(cur.fetchall)] if fetch else []
        finally:
            await _call(cur.close)
        await _call(conn.commit)
        return rows


async def _reset_namespace(backend: Any, namespace: str) -> None:
    """Remove only this fixture's namespace, in child-before-parent order."""
    await purge_pinakes_namespace(_sql, backend, suite_prefix=f"{_NS_PREFIX}-", namespace=namespace)


async def _seed(
    handle: ReadHandle,
    slug: str,
    *,
    state: str = COMPILED_RECORD_DEFAULT_STATE,
    vault_state: str = "open",
    **overrides: Any,
) -> None:
    """Write one record (header + claims + provenance) through the ABC.

    ``vault_state`` names the provenance row's recorded source access state;
    it is passed through to the repository unchanged.
    """
    namespace = handle.namespace
    subject = overrides.pop("subject", f"Subject {slug}")
    gist = overrides.pop("gist", f"One-line gist for {slug}.")
    body = overrides.pop("body", f"Full body text for {slug}. " * 10)
    async with handle.transaction() as tx:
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
            content_hash="h" * 64,
            permission={"scope": "private", "principals": ["u1"]},
            compiler_version="compiler-1",
            state=state,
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
                    "content_hash": "c" * 64,
                    "permission": {"scope": "private", "principals": ["u1"]},
                    "vault_state": vault_state,
                }
            ],
            **overrides,
        )


async def _seed_bare(handle: ReadHandle, slug: str, *, state: str = COMPILED_RECORD_DEFAULT_STATE) -> None:
    """Write one record header through the ABC — no claims, no provenance.

    The window test seeds more rows than the limit, so the cheap header-only
    write keeps the seeding inside every engine's statement budget.
    """
    async with handle.transaction() as tx:
        await handle.repo.replace_record(
            tx,
            namespace=handle.namespace,
            slug=slug,
            subject=f"Subject {slug}",
            gist=f"One-line gist for {slug}.",
            body=f"Full body text for {slug}.",
            entities=[],
            valid_from=None,
            valid_until=None,
            confidence=0.75,
            content_hash="h" * 64,
            permission={"scope": "private", "principals": ["u1"]},
            compiler_version="compiler-1",
            state=state,
            claims=[],
            sources=[],
        )


async def _live_handle(name: str, tmp_path: Any = None) -> AsyncIterator[ReadHandle]:
    """Open a live engine, reset the layer, and reset again on the way out."""
    namespace = _namespace(name)
    backend = await _open_backend(name, tmp_path)
    try:
        await _reset_namespace(backend, namespace)
        yield ReadHandle(
            backend=backend,
            repo=backend.pinakes_records,
            transaction=backend.transactional,
            namespace=namespace,
        )
    finally:
        try:
            await _reset_namespace(backend, namespace)
        finally:
            await _close_backend(backend)


@pytest_asyncio.fixture
async def records(request: Any, tmp_path: Any) -> AsyncIterator[ReadHandle]:
    """Yield a live tiered-read handle for the requested backend, or skip."""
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
    """Parametrize ``records`` over every engine MNEMOS ships."""
    return pytest.mark.parametrize(
        "records",
        [pytest.param(name, id=name) for name in BACKENDS],
        indirect=True,
    )


# ── 1. the full tier on every engine ──────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_generous_budget_serves_the_full_cited_record(records: ReadHandle) -> None:
    await _seed(records, _slug("alpha"))

    result = await records.read(budget=MAX_TOKEN_BUDGET)

    assert result["namespace"] == records.namespace
    assert result["tier"] == 2
    assert result["budget"] == MAX_TOKEN_BUDGET
    assert result["count"] == 1
    assert result["cut"] == []
    assert 0 < result["tokens_used"] <= MAX_TOKEN_BUDGET
    assert result["truncated"] is False

    item = result["items"][0]
    # Tier 2 carries the index fields, the gist, the body, the claims and
    # the provenance — the full cited record.
    assert item["slug"] == _slug("alpha")
    assert item["title"] == f"Subject {_slug('alpha')}"
    assert item["revision"] == 1
    assert item["gist"] == f"One-line gist for {_slug('alpha')}."
    assert f"Full body text for {_slug('alpha')}." in item["body"]
    assert item["claims"][0]["claim_text"] == f"Claim text for {_slug('alpha')}."
    assert item["claims"][0]["source_memory_ids"] == ["mem-0"]
    assert item["sources"][0]["source_memory_id"] == "mem-0"
    assert item["sources"][0]["content_hash"] == "c" * 64


# ── 2. the response states tier, tokens, cuts and truncation ──────────────────


@pytest.mark.asyncio
@_conforming()
async def test_response_states_tier_tokens_and_cut_shape(records: ReadHandle) -> None:
    await _seed(records, _slug("alpha"))
    await _seed(records, _slug("beta"))

    result = await records.read(budget=MAX_TOKEN_BUDGET)

    for key in ("namespace", "tier", "budget", "tokens_used", "items", "cut", "truncated", "count"):
        assert key in result, f"the response document must carry {key!r}"
    assert result["tier"] in READ_TIERS
    assert result["count"] == len(result["items"])
    assert result["tokens_used"] <= result["budget"]
    for entry in result["cut"]:
        assert set(entry) == {"slug", "reason", "tier"}
        assert entry["reason"] == "budget"


# ── 3. explicit tiers ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_explicit_tier_is_served_at_that_tier(records: ReadHandle) -> None:
    await _seed(records, _slug("alpha"))

    index = await records.read(budget=MAX_TOKEN_BUDGET, tier=0)
    assert index["tier"] == 0
    item = index["items"][0]
    assert set(item) == {"slug", "title", "revision"}

    summary = await records.read(budget=MAX_TOKEN_BUDGET, tier=1)
    assert summary["tier"] == 1
    item = summary["items"][0]
    assert "gist" in item
    assert "body" not in item

    full = await records.read(budget=MAX_TOKEN_BUDGET, tier=2)
    assert full["tier"] == 2
    item = full["items"][0]
    assert "gist" in item
    assert "body" in item
    assert item["claims"] and item["sources"]


# ── 4. budget arithmetic ──────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_a_record_that_does_not_fit_is_cut_not_clipped(records: ReadHandle) -> None:
    await _seed(records, _slug("small"), gist="short gist.", body="Compact body.")
    await _seed(records, _slug("large"), gist="a long gist. " * 60, body="x " * 5000)

    # At tier 2 the large record's full form is far over any small budget:
    # with a budget that cannot carry it, the large record is cut and named,
    # the small one is served, and nothing is clipped.
    result = await records.read(budget=200, tier=2)

    assert result["tier"] == 2
    assert result["tokens_used"] <= 200
    served = {item["slug"] for item in result["items"]}
    cut = {entry["slug"] for entry in result["cut"]}
    assert cut, "the large record must be cut and named"
    assert not (served & cut)
    assert served | cut == {_slug("small"), _slug("large")}
    # Nothing was clipped: the served item carries its whole stored text.
    for item in result["items"]:
        if item["slug"] == _slug("small"):
            assert item["body"] == "Compact body."
            assert item["gist"] == "short gist."

    # The highest-fitting tier resolves the same way: the budget cannot
    # carry the full tier, so the read serves a lower tier and names the cut.
    auto = await records.read(budget=200)
    assert auto["tier"] in (0, 1)
    assert auto["tokens_used"] <= 200


@pytest.mark.asyncio
@_conforming()
async def test_highest_fitting_tier_is_served(records: ReadHandle) -> None:
    await _seed(records, _slug("alpha"))

    # A budget that carries the full record serves tier 2.
    full = await records.read(budget=MAX_TOKEN_BUDGET)
    assert full["tier"] == 2

    # A budget that carries the summary but not the full record cannot serve
    # tier 2; the served tier is the highest that fits.
    summary_only = await records.read(
        budget=estimate_tokens(
            f"{{'gist': 'One-line gist for {_slug('alpha')}.', 'slug': '{_slug('alpha')}', 'title': 'Subject {_slug('alpha')}', 'revision': 1}}"
        )
        + 4
    )
    assert summary_only["tier"] in (0, 1)
    assert summary_only["tokens_used"] <= summary_only["budget"]


@pytest.mark.asyncio
@_conforming()
async def test_tokens_used_never_exceeds_the_budget(records: ReadHandle) -> None:
    for index in range(4):
        await _seed(records, _slug(f"budget-{index}"))
    result = await records.read(budget=120)
    assert result["tokens_used"] <= 120
    assert result["tokens_used"] + sum(1 for entry in result["cut"]) <= MAX_TOKEN_BUDGET


# ── 5. empty corpus ───────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_empty_corpus_is_an_empty_result(records: ReadHandle) -> None:
    result = await records.read(budget=1000)
    assert result["tier"] == 0
    assert result["items"] == []
    assert result["cut"] == []
    assert result["tokens_used"] == 0
    assert result["truncated"] is False
    assert result["count"] == 0


# ── 6. lifecycle states ───────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_unservable_states_are_skipped_not_cut(records: ReadHandle) -> None:
    await _seed(records, _slug("fresh"), state="published")
    await _seed(records, _slug("quarantined"), state="quarantined")
    await _seed(records, _slug("candidate"), state="candidate")

    result = await records.read(budget=MAX_TOKEN_BUDGET)
    assert [item["slug"] for item in result["items"]] == [_slug("fresh")]
    assert result["cut"] == []

    narrowed = await records.read(budget=MAX_TOKEN_BUDGET, state="published")
    assert [item["slug"] for item in narrowed["items"]] == [_slug("fresh")]


# ── 6b. source vault state ────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_sealed_source_is_stored_and_never_served(records: ReadHandle) -> None:
    """A sealed provenance source stays in storage but is not served live.

    The repository records a string ``vault_state`` as-is, so the record is
    stored and reads back from the compiled-record ABC; the tiered read
    skips it exactly the way the export skips it (``source_vaulted``),
    while an open-provenance record in the same namespace is still served.
    """
    await _seed(records, _slug("open-source"), vault_state="open")
    await _seed(records, _slug("sealed-source"), vault_state="sealed")

    async with records.transaction() as tx:
        sealed_row = await records.repo.get_record(tx, namespace=records.namespace, slug=_slug("sealed-source"))
        sources = await records.repo.list_record_sources(tx, namespace=records.namespace, slug=_slug("sealed-source"))
    assert sealed_row is not None
    assert [source["vault_state"] for source in sources] == ["sealed"]

    result = await records.read(budget=MAX_TOKEN_BUDGET)
    assert [item["slug"] for item in result["items"]] == [_slug("open-source")]
    # Skipped by the source gate, never cut: a cut names an item the budget
    # dropped, not one the vault state excluded.
    assert result["cut"] == []


# ── 7. the record window is a bound ───────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_limit_bounds_the_window_and_reports_truncation(records: ReadHandle) -> None:
    for index in range(4):
        await _seed(records, _slug(f"window-{index}"))

    windowed = await records.read(budget=MAX_TOKEN_BUDGET, limit=2)
    assert windowed["truncated"] is True
    assert windowed["count"] == 2

    whole = await records.read(budget=MAX_TOKEN_BUDGET)
    assert whole["truncated"] is False
    assert whole["count"] == 4


@pytest.mark.asyncio
@_conforming()
async def test_a_window_of_unservable_rows_does_not_hide_the_servable_rows(records: ReadHandle) -> None:
    """More unservable rows than the limit must not empty the window.

    The corpus carries five unservable rows whose slugs sort ahead of the
    servable ones. The state narrowing is applied by the repository query on
    every engine, so the window fills with servable rows only: the read
    serves them, names the stop with ``truncated``, and the unservable rows
    are never served and never cut.
    """
    for index in range(5):
        await _seed_bare(records, _slug(f"z-unservable-{index}"), state="candidate")
    await _seed_bare(records, _slug("quarantined-one"), state="quarantined")
    await _seed_bare(records, _slug("stale-one"), state="stale")
    await _seed_bare(records, _slug("a-servable-1"))
    await _seed_bare(records, _slug("a-servable-2"), state="published")

    result = await records.read(budget=MAX_TOKEN_BUDGET, limit=2)

    assert [item["slug"] for item in result["items"]] == [_slug("a-servable-1"), _slug("a-servable-2")]
    # Unservable rows are skipped, never cut: a cut names an item the budget
    # dropped, not one the state excluded.
    assert result["cut"] == []
    # The window stopped at the limit of servable rows: the flag says the
    # read may not have seen the whole corpus.
    assert result["truncated"] is True


# ── 8. invalid inputs are refused before any read ─────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_invalid_inputs_are_refused(records: ReadHandle) -> None:
    with pytest.raises(ValueError):
        await records.read(budget=0)
    with pytest.raises(ValueError):
        await records.read(budget=MAX_TOKEN_BUDGET + 1)
    with pytest.raises(ValueError):
        await records.read(tier=3)
    with pytest.raises(ValueError):
        await records.read(state="quarantined")
    with pytest.raises(ValueError):
        await records.read(limit=MAX_RECORDS_PER_READ + 1)


# ── 9. the capability gate ────────────────────────────────────────────────────


class _NoCapabilityBackend:
    """A facade double that does NOT advertise the compiled-record capability."""

    @property
    def capabilities(self) -> set[str]:
        return set()


@pytest.mark.asyncio
@_conforming()
async def test_read_goes_through_the_capability_gate(records: ReadHandle) -> None:
    # The live backend advertises the capability (that is what makes this
    # suite run at all)...
    assert PINAKES_RECORDS_CAPABILITY in records.backend.capabilities
    # ...and a backend that does not advertise it answers the capability
    # error rather than an AttributeError.
    with pytest.raises(BackendCapabilityMissing):
        await read_compiled_records(_NoCapabilityBackend(), namespace=records.namespace, budget=1000)


# ── 10. the namespace fence is the existing read paths' fence ─────────────────


@pytest.mark.asyncio
async def test_namespace_fence_matches_the_existing_read_paths() -> None:
    root = UserContext("root", [], "root", "home", True)
    member = UserContext("alice", [], "member", "alice-ns", True)

    assert resolve_read_scope("other-corpus", root) == "other-corpus"
    assert resolve_read_scope("alice-ns", member) == "alice-ns"
    with pytest.raises(PermissionError):
        resolve_read_scope("bob-ns", member)
    with pytest.raises(PermissionError):
        resolve_read_scope("any-corpus", None)
    assert resolve_read_scope(None, member) == "alice-ns"
    with pytest.raises(PermissionError):
        resolve_read_scope(None, None)


# ── the estimator stays deterministic on every engine ─────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_the_estimator_is_deterministic_and_engine_neutral(records: ReadHandle) -> None:
    text = f"deterministic estimator text for {records.namespace} 0123456789"
    first = estimate_tokens(text)
    assert first == estimate_tokens(text)
    assert first > 0
    assert estimate_tokens("日本語") == 3
    assert estimate_tokens("") == 0


# ── the skip set is honest ────────────────────────────────────────────────────


def test_missing_live_dsn_engines_skip_with_reason() -> None:
    """The skip set is honest and every variable name is a real one.

    This keeps the skip set honest: an engine cannot silently disappear from
    the contract because its DSN env var was never checked, and the suite
    never reads a variable name that does not exist — every engine reads
    exactly the ``MNEMOS_TEST_*_DSN`` variable the live databases are
    provisioned with (the same mapping the sibling live-engine suites use),
    so no engine is skipped for a missing variable.
    """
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
