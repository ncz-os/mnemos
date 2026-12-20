"""Shared contract suite for ``KGRepository.fetch_kg_triples_for_page`` (PINAKES 2.4).

Parametrised over every backend that owns a KG repository:

* ``sqlite`` — always runs (tmp-file database, the CI reference implementation);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` (or
  ``MNEMOS_TEST_DB``) is set, otherwise skips with a reason naming the
  variable;
* ``mysql`` / ``mariadb`` — run only when ``MNEMOS_TEST_MYSQL_DSN`` /
  ``MNEMOS_TEST_MARIADB_DSN`` is set;
* ``oracle`` / ``db2`` — run only when ``MNEMOS_TEST_ORACLE_DSN`` /
  ``MNEMOS_TEST_DB2_DSN`` is set.

The cases are the contract, not the implementation:

1. the outbound direction (``subject`` set) reports the page's edges and the
   total matching live rows;
2. the backlink direction (``obj`` set) derives inbound edges at query time —
   no inverse edge is stored;
3. ``predicates`` restricts the read to the named edge types, and an empty
   sequence reads every predicate;
4. ``LIMIT``/``OFFSET`` pages the rows and the returned total is the count of
   matching live rows, not the page length;
5. ``namespace`` and ``owner_id`` scope the read to one corpus and one owner;
6. the row projection carries ``id`` plus the edge fields the wiki verbs read.
"""

from __future__ import annotations

import os
import uuid
from typing import Any

import pytest
import pytest_asyncio

from mnemos.persistence.base import KGRepository

# No module-wide ``pytestmark``: the suite mixes coroutines with sync
# structural checks, and a module-wide mark would stamp ``asyncio`` onto the
# sync tests (pytest-asyncio 1.x warns about that). Every async test is marked
# explicitly through the parametrised fixture below.

_DSN_ENV = {
    "postgres": ("MNEMOS_TEST_POSTGRES_DSN", "MNEMOS_TEST_DB"),
    "mysql": ("MNEMOS_TEST_MYSQL_DSN",),
    "mariadb": ("MNEMOS_TEST_MARIADB_DSN",),
    "oracle": ("MNEMOS_TEST_ORACLE_DSN", "ORACLE_DSN"),
    "db2": ("MNEMOS_TEST_DB2_DSN",),
}


def _dsn_for(engine: str) -> str | None:
    for var in _DSN_ENV.get(engine, ()):
        value = os.environ.get(var)
        if value:
            return value
    return None


def _backend_params() -> list[str]:
    # Always enumerate all six engines so absent live services surface as
    # explicit skips (honest reporting) rather than silently vanishing.
    return ["sqlite", *_DSN_ENV]


@pytest_asyncio.fixture(params=_backend_params())
async def kg_repo(request: Any, tmp_path: Any) -> Any:
    """Yield ``(engine, backend, repo)`` for one backend arm, or skip by name."""
    engine = request.param

    if engine == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend
        from tests.persistence._embedding_dim import provisioned_settings

        # SQLite arms are fresh tmp databases: the local default width is
        # what their vec0 tables are created at, so no live column exists
        # to read and no env override is needed.
        backend = SqliteBackend(
            tmp_path / f"kg-page-{uuid.uuid4().hex[:8]}.sqlite3",
            provisioned_settings(),
        )
        await backend.open()
        try:
            yield (engine, backend, backend.kg_triples)
        finally:
            await backend.close()
        return

    dsn = _dsn_for(engine)
    if not dsn:
        pytest.skip(f"{engine}: requires a configured disposable database service")

    if engine == "db2":
        try:
            import ibm_db  # noqa: F401
        except Exception:
            pytest.skip("db2: ibm_db driver unavailable on this host/arch")

    # Build through the canonical factory so schema ensure + pool setup match
    # production. The embedding width follows the live column through the
    # shared helper (never a pinned literal): the loud startup check refuses
    # a configured width that disagrees with the provisioned column.
    from tests.persistence._embedding_dim import build_live_backend

    backend = await build_live_backend(engine, dsn)
    try:
        yield (engine, backend, backend.kg_triples)
    finally:
        await backend.close()


async def _seed_triple(
    backend: Any,
    tx: Any,
    *,
    triple_id: str,
    subject: str,
    predicate: str,
    obj: str,
    owner_id: str,
    namespace: str,
) -> None:
    await backend.kg_triples.insert_kg_triple(
        tx,
        triple_id=triple_id,
        subject=subject,
        predicate=predicate,
        obj=obj,
        subject_type=None,
        object_type=None,
        valid_from=None,
        valid_until=None,
        memory_id=None,
        confidence=None,
        created=None,
        owner_id=owner_id,
        namespace=namespace,
    )


def _row_fields(rows: list[Any]) -> set[str]:
    """Field names carried by the first row of a page read."""
    assert rows, "the page read returned no rows"
    first = rows[0]
    return set(first.keys()) if hasattr(first, "keys") else set()


@pytest.mark.asyncio
async def test_page_read_reports_outbound_edges_and_total(kg_repo: tuple[str, Any, KGRepository]) -> None:
    engine, backend, repo = kg_repo
    owner = f"kgpage-{uuid.uuid4().hex[:10]}"
    namespace = f"ns-{uuid.uuid4().hex[:10]}"
    async with backend.transactional() as tx:
        await _seed_triple(
            backend,
            tx,
            triple_id=str(uuid.uuid4()),
            subject="overview",
            predicate="links_to",
            obj="access",
            owner_id=owner,
            namespace=namespace,
        )
        await _seed_triple(
            backend,
            tx,
            triple_id=str(uuid.uuid4()),
            subject="overview",
            predicate="cites",
            obj="deploys",
            owner_id=owner,
            namespace=namespace,
        )
        rows, total = await repo.fetch_kg_triples_for_page(
            tx,
            subject="overview",
            obj=None,
            predicates=(),
            namespace=namespace,
            owner_id=owner,
            limit=10,
            offset=0,
        )
    assert total == 2
    assert len(rows) == 2
    predicates = {row["predicate"] for row in rows}
    assert predicates == {"links_to", "cites"}
    assert _row_fields(rows) >= {"id", "subject", "predicate", "object", "namespace", "owner_id"}


@pytest.mark.asyncio
async def test_page_read_derives_backlinks_without_a_stored_inverse(kg_repo: tuple[str, Any, KGRepository]) -> None:
    engine, backend, repo = kg_repo
    owner = f"kgpage-{uuid.uuid4().hex[:10]}"
    namespace = f"ns-{uuid.uuid4().hex[:10]}"
    async with backend.transactional() as tx:
        await _seed_triple(
            backend,
            tx,
            triple_id=str(uuid.uuid4()),
            subject="overview",
            predicate="links_to",
            obj="access",
            owner_id=owner,
            namespace=namespace,
        )
        await _seed_triple(
            backend,
            tx,
            triple_id=str(uuid.uuid4()),
            subject="deploys",
            predicate="cites",
            obj="access",
            owner_id=owner,
            namespace=namespace,
        )
        # The backlink direction reads ``object`` and reports the ``subject``
        # side; no inverse edge was stored.
        rows, total = await repo.fetch_kg_triples_for_page(
            tx,
            subject=None,
            obj="access",
            predicates=(),
            namespace=namespace,
            owner_id=owner,
            limit=10,
            offset=0,
        )
    assert total == 2
    assert {row["subject"] for row in rows} == {"overview", "deploys"}
    assert {row["predicate"] for row in rows} == {"links_to", "cites"}


@pytest.mark.asyncio
async def test_page_read_restricted_to_named_predicates(kg_repo: tuple[str, Any, KGRepository]) -> None:
    engine, backend, repo = kg_repo
    owner = f"kgpage-{uuid.uuid4().hex[:10]}"
    namespace = f"ns-{uuid.uuid4().hex[:10]}"
    async with backend.transactional() as tx:
        for predicate in ("links_to", "cites", "supersedes"):
            await _seed_triple(
                backend,
                tx,
                triple_id=str(uuid.uuid4()),
                subject="overview",
                predicate=predicate,
                obj=f"target-{predicate}",
                owner_id=owner,
                namespace=namespace,
            )
        rows, total = await repo.fetch_kg_triples_for_page(
            tx,
            subject="overview",
            obj=None,
            predicates=("cites", "supersedes"),
            namespace=namespace,
            owner_id=owner,
            limit=10,
            offset=0,
        )
    assert total == 2
    assert {row["predicate"] for row in rows} == {"cites", "supersedes"}


@pytest.mark.asyncio
async def test_page_read_pages_with_limit_and_offset(kg_repo: tuple[str, Any, KGRepository]) -> None:
    engine, backend, repo = kg_repo
    owner = f"kgpage-{uuid.uuid4().hex[:10]}"
    namespace = f"ns-{uuid.uuid4().hex[:10]}"
    async with backend.transactional() as tx:
        for index in range(4):
            await _seed_triple(
                backend,
                tx,
                triple_id=str(uuid.uuid4()),
                subject="overview",
                predicate="links_to",
                obj=f"target-{index:02d}",
                owner_id=owner,
                namespace=namespace,
            )
        first, total = await repo.fetch_kg_triples_for_page(
            tx,
            subject="overview",
            obj=None,
            predicates=("links_to",),
            namespace=namespace,
            owner_id=owner,
            limit=2,
            offset=0,
        )
        second, _ = await repo.fetch_kg_triples_for_page(
            tx,
            subject="overview",
            obj=None,
            predicates=("links_to",),
            namespace=namespace,
            owner_id=owner,
            limit=2,
            offset=2,
        )
    # The total is the count of matching live rows, not the page length.
    assert total == 4
    assert len(first) == 2
    assert len(second) == 2
    assert {row["object"] for row in first}.isdisjoint({row["object"] for row in second})


@pytest.mark.asyncio
async def test_page_read_scopes_to_namespace_and_owner(kg_repo: tuple[str, Any, KGRepository]) -> None:
    engine, backend, repo = kg_repo
    owner = f"kgpage-{uuid.uuid4().hex[:10]}"
    namespace = f"ns-{uuid.uuid4().hex[:10]}"
    foreign_owner = f"foreign-{uuid.uuid4().hex[:10]}"
    async with backend.transactional() as tx:
        await _seed_triple(
            backend,
            tx,
            triple_id=str(uuid.uuid4()),
            subject="overview",
            predicate="links_to",
            obj="access",
            owner_id=owner,
            namespace=namespace,
        )
        await _seed_triple(
            backend,
            tx,
            triple_id=str(uuid.uuid4()),
            subject="overview",
            predicate="links_to",
            obj="access",
            owner_id=foreign_owner,
            namespace=namespace,
        )
        rows, total = await repo.fetch_kg_triples_for_page(
            tx,
            subject="overview",
            obj=None,
            predicates=("links_to",),
            namespace=namespace,
            owner_id=owner,
            limit=10,
            offset=0,
        )
    assert total == 1
    assert len(rows) == 1
    assert rows[0]["owner_id"] == owner


@pytest.mark.asyncio
async def test_page_read_returns_nothing_for_an_absent_endpoint(kg_repo: tuple[str, Any, KGRepository]) -> None:
    engine, backend, repo = kg_repo
    owner = f"kgpage-{uuid.uuid4().hex[:10]}"
    namespace = f"ns-{uuid.uuid4().hex[:10]}"
    async with backend.transactional() as tx:
        rows, total = await repo.fetch_kg_triples_for_page(
            tx,
            subject="absent-page",
            obj=None,
            predicates=("links_to",),
            namespace=namespace,
            owner_id=owner,
            limit=10,
            offset=0,
        )
    assert total == 0
    assert rows == []
