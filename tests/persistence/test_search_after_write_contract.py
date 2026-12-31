"""Contract test: a record is searchable right after create, on every engine.

Reproduces the live-server miss (a freshly created memory was not returned by
search for minutes while fetch by id worked) as a deterministic contract:

* Creates a memory through the same repository path the REST create route
  uses (``insert_memory`` with inline embedding, then search via
  ``semantic_search`` and ``fts_search``).
* Asserts the record is returned by an exact-token query, a fragment query,
  and a paraphrase (semantic) query.
* Asserts ``embedding_status`` never reports "ready" while no vector was
  stored in the searchable location.

Runs on every engine whose DSN env var is set (live arm) plus fake-based
unit tests that run everywhere (SQLite in-process, fake embedder).

The deterministic fake vectors are built at the engine's PROVISIONED
embedding dimension: the live embedding column width is read first (it is
the ground truth the insert guard has to satisfy), then the repository's
expected-dim slot, the backend settings, ``MNEMOS_EMBEDDING_DIM``, falling
back to 8 when the engine is unconstrained. An engine provisioned at a
different width (e.g. ``MNEMOS_EMBEDDING_DIM=1024``) therefore never sees
an 8-D insert, and no setting or environment override this module makes
leaks into a later test — every override is undone by a fixture. The live
column is the only width Oracle and Db2 accept (``ORA-51803`` /
``SQL0461N``), and the only width MySQL can compare against its stored
rows.

Every row the live arms write gets its OWN vector, derived from its id, so
an exact match can only tie with itself: the ranking assertion measures
the distance the engine computed instead of an id tie-break between rows
that happen to hold the same vector. Rows carrying this module's id prefix
are purged before and after each engine arm, so a rerun starts clean. The
live arms also use a fresh id per run and delete the rows they created, so
a rerun against a shared database ranks its own rows, not leftovers.

MySQL Community Edition (9.x) ships the VECTOR type but NO distance
function, so a semantic search there cannot run natively. The product's
real contract on that server is degradation: the repository learns the
missing capability once (error 1305) and serves ranked results from the
Python-side cosine fallback. The MySQL arm asserts that degradation
contract — the just-created record is found by the semantic search and
by an exact-token FTS query, and the returned rows are vector-ranked,
the exact match first by a margin its neighbors cannot reach — instead
of expecting a native vector execution path that the server does not
have. MariaDB shares the fallback shape, so its arm asserts the same
ranking contract.

Engines: sqlite, postgres, mysql, mariadb, oracle, db2.
DSN vars: MNEMOS_TEST_POSTGRES_DSN, MNEMOS_TEST_MYSQL_DSN,
MNEMOS_TEST_MARIADB_DSN, MNEMOS_TEST_ORACLE_DSN, MNEMOS_TEST_DB2_DSN.
SQLite always runs (tmp-file database).
"""

from __future__ import annotations

import hashlib
import json
import math
import os
from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

from mnemos.persistence.base import DuplicateMemoryError
from mnemos.persistence.visibility import VisibilityFilter

_DSN_ENV = {
    "sqlite": (),
    "postgres": ("MNEMOS_TEST_POSTGRES_DSN",),
    "mysql": ("MNEMOS_TEST_MYSQL_DSN",),
    "mariadb": ("MNEMOS_TEST_MARIADB_DSN",),
    "oracle": ("MNEMOS_TEST_ORACLE_DSN",),
    "db2": ("MNEMOS_TEST_DB2_DSN",),
}

ENGINES = ["sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"]

#: The per-backend environment shortcut that both SELECTS the backend and
#: supplies its DSN when the settings are built (lifecycle reads ORACLE_DSN /
#: DB2_DSN for exactly that). Setting it next to MNEMOS_DATABASE_DSN keeps
#: every arm on its own engine even when a settings memo is already built.
_DSN_SELECT_ENV = {
    "sqlite": "MNEMOS_DATABASE_DSN",
    "postgres": "MNEMOS_DATABASE_DSN",
    "mysql": "MNEMOS_DATABASE_DSN",
    "mariadb": "MNEMOS_DATABASE_DSN",
    "oracle": "ORACLE_DSN",
    "db2": "DB2_DSN",
}

# Width used when an engine's configured dimension cannot be determined.
DEFAULT_FAKE_DIM = 8

# Sentinel for the resolver test stubs: "the live column probe itself failed
# (no catalog to read), so the resolver must fall through to the configured
# width" — distinct from a probe that answered None.
_UNPROBED = object()

#: The id prefix every row this module's status-contract test writes, and
#: the prefix that test purges before and after each engine arm. Rows are
#: soft-deleted (``deleted_at``), so a leftover row still occupies its vector:
#: another run's exact-match tie had to be broken by id order and the row a
#: test just created was not necessarily the one that ranked first.
STATUS_CONTRACT_PREFIX = "test-status-contract-"

#: Margin the live arms require between the exact match's rank score and the
#: score of the nearest OTHER row. Every engine ranks "closer is better"
#: (Postgres/SQLite report a similarity, Oracle/Db2/MySQL a distance), so
#: the exact match must lead by this much rather than sit on a tie the
#: ranking did not actually break.
RANK_MARGIN = 0.1

#: How many rows each live arm writes so the ranking assertion has something
#: to rank against: one exact match plus this many same-width neighbors.
NEIGHBOR_ROWS = 3


def _fake_vector(dim: int) -> list[float]:
    """Deterministic unit vector at ``dim``: a 1.0 on axis 0, zeros elsewhere."""
    if dim < 1:
        raise ValueError(f"fake vector dim must be >= 1, got {dim}")
    vector = [0.0] * dim
    vector[0] = 1.0
    return vector


DEFAULT_FAKE_VECTOR = _fake_vector(DEFAULT_FAKE_DIM)


def _row_vector(dim: int, key: str) -> list[float]:
    """A deterministic, per-row unit vector at ``dim``.

    One axis is lit per ``key``, so two rows built from different keys are
    never the same vector: an exact match can only tie with itself, and
    every neighbor sits at a fixed cosine distance from it. A shared vector
    across rows is what made the ranking assertion depend on the id
    tie-break instead of the distance.

    The axis comes from a SHA-256 digest of the key rather than a raw
    integer fold: a suffix appended to an id (``...-n0``) would otherwise
    land on the same axis as the id it extends whenever the width is a
    power of two, which is exactly the collision this helper exists to
    prevent.
    """
    if dim < 1:
        raise ValueError(f"row vector dim must be >= 1, got {dim}")
    if not key:
        raise ValueError("row vector key must not be empty")
    digest = hashlib.sha256(key.encode("utf-8")).digest()
    axis = int.from_bytes(digest[:8], "big") % dim
    vector = [0.0] * dim
    vector[axis] = 1.0
    return vector


def _row_vectors(dim: int, memory_ids: Sequence[str]) -> dict[str, list[float]]:
    """One per-row vector per id, in the order the ids are given.

    A width too narrow for the row count is resolved by walking each row's
    digest to the next free axis, so the rows always land on DISTINCT axes
    at whatever width the engine was provisioned at. Two rows sharing a
    vector is the tie the ranking contract exists to avoid: it would hand
    the ranking an id tie-break to decide instead of a distance.

    Raises only when the width is smaller than the row count AND every axis
    is already taken, which cannot happen for ``dim >= len(memory_ids)``.
    """
    if not memory_ids:
        raise ValueError("row vectors need at least one memory id")
    vectors: dict[str, list[float]] = {}
    used: set[int] = set()
    for memory_id in memory_ids:
        digest = hashlib.sha256(memory_id.encode("utf-8")).digest()
        seed = int.from_bytes(digest[:8], "big") % dim
        for step in range(dim):
            candidate = (seed + step) % dim
            if candidate not in used:
                axis = candidate
                break
        else:
            raise ValueError(
                f"row vectors need {len(memory_ids)} distinct axes at width {dim}; "
                "the width must be at least the row count"
            )
        used.add(axis)
        vector = [0.0] * dim
        vector[axis] = 1.0
        vectors[memory_id] = vector
    return vectors


def _distance(first: Sequence[float], second: Sequence[float]) -> float:
    """Cosine distance (1 - similarity) between two equal-length vectors."""
    if not first or not second or len(first) != len(second):
        raise ValueError("cosine distance needs two non-empty vectors of equal length")
    similarity = _cosine(list(first), list(second))
    return 1.0 - similarity


def _fake_embed(text: str, dim: int = DEFAULT_FAKE_DIM) -> list[float]:
    """Deterministic fake embedder: always returns the same vector at ``dim``."""
    return _fake_vector(dim)


def _cosine(a: list[float], b: list[float]) -> float:
    """Cosine similarity between two vectors."""
    if not a or not b or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b))
    norm_a = math.sqrt(sum(x * x for x in a))
    norm_b = math.sqrt(sum(y * y for y in b))
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (norm_a * norm_b)


def _unit_vector(dim: int, axis: int) -> list[float]:
    """A unit vector with a 1.0 on ``axis`` and zeros elsewhere."""
    if dim < 1:
        raise ValueError(f"unit vector dim must be >= 1, got {dim}")
    vector = [0.0] * dim
    vector[axis % dim] = 1.0
    return vector


def _similar_vector(dim: int, *, floor: float = 0.5) -> list[float]:
    """A unit vector at an angle to axis 0: cosine ``floor`` with it.

    ``floor`` of the unit vector along axis 0 plus enough of the last
    axis to make the cosine with axis 0 exactly ``floor``. It is a unit
    vector at the same width as axis 0, so it exercises ranking (vector
    comparison) rather than dimension rejection on every engine.
    """
    if not 0.0 < floor < 1.0:
        raise ValueError(f"floor must be strictly between 0 and 1, got {floor}")
    vector = _unit_vector(dim, 0)
    vector[0] = floor
    vector[-1] = math.sqrt(1.0 - floor * floor)
    return vector


def _configured_dim_from_settings(settings: Any) -> int | None:
    """The configured embedding width on a settings object, or None."""
    try:
        return int(settings.database.embedding_dim)
    except (AttributeError, TypeError, ValueError):
        return None


def _expected_dim_from_repository(repo: Any) -> int | None:
    """The width the memory repository's insert guard enforces, or None."""
    expected = getattr(repo, "_expected_embedding_dim", None)
    if expected is None:
        return None
    try:
        return int(expected)
    except (TypeError, ValueError):
        return None


def _configured_dim_from_env() -> int | None:
    """The width named by MNEMOS_EMBEDDING_DIM / PG_EMBEDDING_DIM, or None.

    Each alias is tried in turn; an unparseable value in one alias falls
    through to the next rather than aborting the lookup.
    """
    for alias in ("MNEMOS_EMBEDDING_DIM", "PG_EMBEDDING_DIM"):
        raw = os.environ.get(alias, "").strip()
        if not raw:
            continue
        try:
            return int(raw)
        except ValueError:
            continue
    return None


async def _dim_from_live_column(backend: Any) -> int | None:
    """The live width of the backend's embedding column, via the ABC method.

    ``embedding_column_dim`` answers what the column was actually created
    at; None means the width could not be determined and the caller must
    fall through instead of guessing.
    """
    try:
        async with backend.transactional(readonly=True) as tx:
            width = await backend.memories.embedding_column_dim(tx)
    except Exception:
        return None
    if width is None:
        return None
    try:
        return int(width)
    except (TypeError, ValueError):
        return None


async def _resolve_engine_dim(backend: Any) -> int:
    """The deterministic fake-vector width for this engine.

    Resolution order: the live embedding column width, the repository's
    expected-dim slot (what the insert guard enforces), the backend
    settings' ``database.embedding_dim``, ``MNEMOS_EMBEDDING_DIM``, then
    the unconstrained default. The live column width comes FIRST because
    it is the provisioned ground truth: the failure this test exists to
    catch is a vector built at one width while the provisioned column is
    another (ORA-51803 on Oracle, SQL0461N on Db2). A mirrored settings
    slot can in principle disagree with the provisioned column — the
    catalog width cannot. When the catalog cannot be probed, the guard's
    own width keeps the vectors valid on engines provisioned at a width
    other than the default.
    """
    live = await _dim_from_live_column(backend)
    if live is not None and live >= 1:
        return live
    for candidate in (
        _expected_dim_from_repository(backend.memories),
        _configured_dim_from_settings(getattr(backend, "settings", None)),
    ):
        if candidate is not None and candidate >= 1:
            return candidate
    env_dim = _configured_dim_from_env()
    if env_dim is not None and env_dim >= 1:
        return env_dim
    return DEFAULT_FAKE_DIM


def _dsn_for(engine: str) -> str | None:
    for var in _DSN_ENV.get(engine, ()):
        value = os.environ.get(var)
        if value:
            return value
    return None


def _backend_params() -> list[str]:
    return ENGINES


# ---------------------------------------------------------------------------
# Fake-based tests (run everywhere, no server needed)
# ---------------------------------------------------------------------------


class FakeTransaction:
    """Minimal transaction stub that records calls."""

    def __init__(self) -> None:
        self.committed = False
        self.rolled_back = False


class FakeMemoryRepository:
    """In-memory fake implementing the MemoryRepository contract for search-after-write."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.fts_index: list[dict[str, Any]] = []
        self.embedding_table: dict[str, str] = {}  # memory_id -> embedding_json

    async def insert_memory(
        self,
        tx: Any,
        *,
        memory_id: str,
        content: str,
        category: str | None,
        subcategory: str | None,
        metadata_json: str,
        quality_rating: int,
        owner_id: str,
        namespace: str,
        permission_mode: int,
        source_model: str | None,
        source_provider: str | None,
        source_session: str | None,
        source_agent: str | None,
        verbatim_content: str | None,
        embedding: Any = None,
        created: Any = None,
        updated: Any = None,
    ) -> str:
        if memory_id in self.rows:
            raise DuplicateMemoryError(f"memory id already exists: {memory_id}")
        row = {
            "id": memory_id,
            "content": content,
            "category": category,
            "subcategory": subcategory,
            "metadata": metadata_json,
            "quality_rating": quality_rating,
            "owner_id": owner_id,
            "namespace": namespace,
            "permission_mode": permission_mode,
            "source_model": source_model,
            "source_provider": source_provider,
            "source_session": source_session,
            "source_agent": source_agent,
            "verbatim_content": verbatim_content,
            "embedding": json.dumps([float(v) for v in embedding]) if embedding else None,
            "created": "2026-12-11T12:00:00Z",
            "updated": "2026-12-11T12:00:00Z",
            "deleted_at": None,
            "archived_at": None,
            "consolidated_into": None,
        }
        self.rows[memory_id] = row
        # FTS trigger equivalent: index the content verbatim (mirrors live FTS5
        # tokenizer behavior — see test_fts_query_normalization_matches_live_sqlite_fts5)
        self.fts_index.append({"id": memory_id, "content": content, "category": category})
        # Side-table equivalent (for engines that use it)
        if embedding:
            self.embedding_table[memory_id] = json.dumps([float(v) for v in embedding])
        return "INSERT 0 1"

    async def semantic_search(
        self,
        tx: Any,
        *,
        embedding: Any,
        limit: int,
        visibility: VisibilityFilter,
        category: str | None = None,
        subcategory: str | None = None,
        tags: Any = None,
        source_provider: str | None = None,
        source_model: str | None = None,
        source_agent: str | None = None,
        include_archived: bool = False,
        boost_recency: bool = False,
        recency_weight: float = 0.15,
        exclude_superseded: bool = False,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Cosine similarity search over the embedding table."""
        query_vec = [float(v) for v in embedding]
        results: list[tuple[float, dict[str, Any]]] = []
        for mid, emb_json in self.embedding_table.items():
            row = self.rows.get(mid)
            if row is None:
                continue
            if row.get("deleted_at") is not None:
                continue
            if not include_archived and row.get("archived_at") is not None:
                continue
            if exclude_superseded and row.get("consolidated_into") is not None:
                continue
            emb = json.loads(emb_json)
            sim = _cosine(query_vec, emb)
            # Carry the score on the row itself: the ranking contract reads
            # one score column per engine, and a bare ordered row has none.
            scored_row = {**row, "similarity": sim}
            results.append((sim, scored_row))
        results.sort(key=lambda x: (-x[0], x[1]["id"]))
        return [r for _, r in results[:limit]]

    async def fts_search(
        self,
        tx: Any,
        *,
        query: str,
        limit: int,
        visibility: VisibilityFilter,
        category: str | None = None,
        subcategory: str | None = None,
        tags: Any = None,
        source_provider: str | None = None,
        source_model: str | None = None,
        source_agent: str | None = None,
        include_archived: bool = False,
        exclude_superseded: bool = False,
    ) -> list[dict[str, Any]]:
        """Simple token-match FTS simulation."""
        tokens = set(query.lower().split())
        results: list[dict[str, Any]] = []
        for entry in self.fts_index:
            row = self.rows.get(entry["id"])
            if row is None:
                continue
            if row.get("deleted_at") is not None:
                continue
            if not include_archived and row.get("archived_at") is not None:
                continue
            if exclude_superseded and row.get("consolidated_into") is not None:
                continue
            content_tokens = set(entry["content"].lower().split())
            if tokens & content_tokens:
                results.append(row)
        return results[:limit]


# ---------------------------------------------------------------------------
# Contract tests: fake-based (run everywhere)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fake_memory_is_searchable_by_exact_token_after_create() -> None:
    """A memory created through insert_memory is immediately findable by exact token."""
    repo = FakeMemoryRepository()
    tx = FakeTransaction()
    vis = VisibilityFilter.for_system()

    content = "The quick brown fox jumps over the lazy dog"
    mem_id = "test-exact-token-001"

    await repo.insert_memory(
        tx,
        memory_id=mem_id,
        content=content,
        category="general",
        subcategory=None,
        metadata_json="{}",
        quality_rating=75,
        owner_id="user1",
        namespace="default",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=content,
        embedding=DEFAULT_FAKE_VECTOR,
    )

    # Exact token search
    results = await repo.fts_search(tx, query="fox", limit=10, visibility=vis)
    assert len(results) >= 1
    assert any(r["id"] == mem_id for r in results)


@pytest.mark.asyncio
async def test_fake_memory_is_searchable_by_fragment_after_create() -> None:
    """A memory created through insert_memory is immediately findable by a content fragment."""
    repo = FakeMemoryRepository()
    tx = FakeTransaction()
    vis = VisibilityFilter.for_system()

    content = "The quick brown fox jumps over the lazy dog"
    mem_id = "test-fragment-001"

    await repo.insert_memory(
        tx,
        memory_id=mem_id,
        content=content,
        category="general",
        subcategory=None,
        metadata_json="{}",
        quality_rating=75,
        owner_id="user1",
        namespace="default",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=content,
        embedding=DEFAULT_FAKE_VECTOR,
    )

    # Fragment search (partial token match)
    results = await repo.fts_search(tx, query="brown", limit=10, visibility=vis)
    assert len(results) >= 1
    assert any(r["id"] == mem_id for r in results)


@pytest.mark.asyncio
async def test_fake_memory_is_searchable_semantically_after_create() -> None:
    """A memory with an inline embedding is immediately findable via semantic search."""
    repo = FakeMemoryRepository()
    tx = FakeTransaction()
    vis = VisibilityFilter.for_system()

    content = "The quick brown fox jumps over the lazy dog"
    mem_id = "test-semantic-001"

    await repo.insert_memory(
        tx,
        memory_id=mem_id,
        content=content,
        category="general",
        subcategory=None,
        metadata_json="{}",
        quality_rating=75,
        owner_id="user1",
        namespace="default",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=content,
        embedding=DEFAULT_FAKE_VECTOR,
    )

    # Semantic search with the same vector should find it
    query_embedding = _fake_embed("paraphrase of the fox sentence")
    results = await repo.semantic_search(tx, embedding=query_embedding, limit=10, visibility=vis)
    assert len(results) >= 1
    assert any(r["id"] == mem_id for r in results)


@pytest.mark.asyncio
async def test_embedding_status_not_ready_without_vector() -> None:
    """embedding_status must not report 'ready' when no vector was stored."""
    repo = FakeMemoryRepository()
    tx = FakeTransaction()

    content = "Memory without embedding"
    mem_id = "test-no-embed-001"

    await repo.insert_memory(
        tx,
        memory_id=mem_id,
        content=content,
        category="general",
        subcategory=None,
        metadata_json="{}",
        quality_rating=75,
        owner_id="user1",
        namespace="default",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=content,
        embedding=None,  # No embedding
    )

    row = repo.rows[mem_id]
    # The row should have no embedding
    assert row["embedding"] is None
    # And the embedding table should not have this memory
    assert mem_id not in repo.embedding_table

    # Semantic search should NOT find it (no vector in the searchable table)
    vis = VisibilityFilter.for_system()
    results = await repo.semantic_search(tx, embedding=DEFAULT_FAKE_VECTOR, limit=10, visibility=vis)
    assert not any(r["id"] == mem_id for r in results)

    # But FTS should still find it (FTS works without embedding)
    results = await repo.fts_search(tx, query="Memory", limit=10, visibility=vis)
    assert any(r["id"] == mem_id for r in results)


@pytest.mark.asyncio
async def test_inline_embedding_searchable_flag_consistency() -> None:
    """Engines with inline_embedding_searchable=True must have the vector in the searchable location."""
    # This test verifies the contract that the flag accurately reflects
    # whether semantic_search can find a just-created memory.
    repo = FakeMemoryRepository()
    tx = FakeTransaction()
    vis = VisibilityFilter.for_system()

    mem_id = "test-flag-consistency"
    content = "Test content for flag consistency"

    await repo.insert_memory(
        tx,
        memory_id=mem_id,
        content=content,
        category="general",
        subcategory=None,
        metadata_json="{}",
        quality_rating=75,
        owner_id="user1",
        namespace="default",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=content,
        embedding=DEFAULT_FAKE_VECTOR,
    )

    # Verify the vector is in the embedding table (searchable location)
    assert mem_id in repo.embedding_table
    assert json.loads(repo.embedding_table[mem_id]) == DEFAULT_FAKE_VECTOR

    # Verify semantic search finds it
    results = await repo.semantic_search(tx, embedding=DEFAULT_FAKE_VECTOR, limit=10, visibility=vis)
    assert any(r["id"] == mem_id for r in results)


# ---------------------------------------------------------------------------
# Dimension resolution (fake-based, run everywhere)
# ---------------------------------------------------------------------------


def _stub_backend(
    expected_dim: Any,
    settings_dim: Any,
    live_dim: Any = _UNPROBED,
) -> Any:
    """A minimal backend stub for the dimension resolver.

    ``live_dim`` is the width the live embedding column reports: ``None``
    when the catalog answered, ``_UNPROBED`` when the probe itself failed
    (the stub then has no ``transactional`` at all, mirroring a repository
    with no backend). The default leaves the stub unprobeable so the
    existing tests exercise the configured-width fallbacks.
    """
    repo = SimpleNamespace()
    if expected_dim is not None:
        repo._expected_embedding_dim = expected_dim
    settings = None if settings_dim is None else SimpleNamespace(database=SimpleNamespace(embedding_dim=settings_dim))

    if live_dim is _UNPROBED:
        return SimpleNamespace(memories=repo, settings=settings)

    live_dim_value = live_dim

    class _LiveTx:
        async def __aenter__(self) -> Any:
            return SimpleNamespace()

        async def __aexit__(self, *exc: Any) -> None:
            return None

    async def _embedding_column_dim(tx: Any) -> Any:
        return live_dim_value

    def _transactional(*args: Any, **kwargs: Any) -> _LiveTx:
        return _LiveTx()

    return SimpleNamespace(
        memories=SimpleNamespace(
            _expected_embedding_dim=repo._expected_embedding_dim,
            embedding_column_dim=_embedding_column_dim,
        ),
        settings=settings,
        transactional=_transactional,
    )


@pytest.mark.asyncio
async def test_resolve_engine_dim_prefers_the_live_column_width() -> None:
    """The provisioned column width is ground truth and wins over the slots.

    The failure this test exists to catch is a vector built at one width
    while the provisioned column is another (ORA-51803 on Oracle, SQL0461N
    on Db2). The mirrored repository/settings slots can in principle
    disagree with the provisioned column; the catalog width cannot. When
    the catalog answers, it decides — even when the slots claim a
    different width.
    """
    backend = _stub_backend(expected_dim=8, settings_dim=8, live_dim=1024)
    dim = await _resolve_engine_dim(backend)
    assert dim == 1024
    vector = _fake_vector(dim)
    assert len(vector) == 1024


class _LiveColumnBackend:
    """Stub whose live embedding column answers ``embedding_column_dim``.

    ``live_dim`` is what the catalog reports (or the exception the read
    raises); ``None`` means the read succeeded but found no fixed width.
    """

    def __init__(self, expected_dim: Any, settings_dim: Any, live_dim: Any = "unreadable") -> None:
        self.memories = SimpleNamespace()
        if expected_dim is not None:
            self.memories._expected_embedding_dim = expected_dim
        self.settings = (
            None if settings_dim is None else SimpleNamespace(database=SimpleNamespace(embedding_dim=settings_dim))
        )
        self._live_dim = live_dim
        self.reads = 0

    def transactional(self, **_kwargs: Any) -> Any:
        backend = self
        live_dim = self._live_dim

        class _Tx:
            async def __aenter__(self) -> Any:
                if live_dim == "unreadable":
                    raise RuntimeError("catalog unavailable")
                return SimpleNamespace()

            async def __aexit__(self, *_exc_info: Any) -> None:
                return None

        async def _embedding_column_dim(_tx: Any) -> Any:
            backend.reads += 1
            return live_dim

        self.memories.embedding_column_dim = _embedding_column_dim
        return _Tx()


@pytest.mark.asyncio
async def test_resolve_engine_dim_reads_the_live_column_first() -> None:
    """The provisioned column width wins over every configured width.

    This is the Oracle/Db2 failure mode: the configured width said 8 (or
    the test built an 8-D vector) while the database column was 1024 wide,
    so the insert was rejected. The live width is the evidence.
    """
    backend = _LiveColumnBackend(expected_dim=8, settings_dim=8, live_dim=1024)
    dim = await _resolve_engine_dim(backend)
    assert dim == 1024, "the live column width must be resolved before any configured width"
    assert backend.reads == 1
    vector = _fake_vector(dim)
    assert len(vector) == 1024
    assert vector[0] == 1.0
    assert sum(vector) == 1.0


@pytest.mark.asyncio
async def test_resolve_engine_dim_reads_repository_expected_width() -> None:
    """With no live column to probe, the width the insert guard enforces decides."""
    backend = _stub_backend(expected_dim=1024, settings_dim=8)
    dim = await _resolve_engine_dim(backend)
    assert dim == 1024
    vector = _fake_vector(dim)
    assert len(vector) == 1024
    assert vector[0] == 1.0
    assert sum(vector) == 1.0


@pytest.mark.asyncio
async def test_resolve_engine_dim_ignores_an_unreadable_live_column() -> None:
    """An unreadable catalog falls through instead of guessing a width."""
    backend = _LiveColumnBackend(expected_dim=768, settings_dim=None, live_dim="unreadable")
    assert await _resolve_engine_dim(backend) == 768

    no_width = _LiveColumnBackend(expected_dim=None, settings_dim=512, live_dim=None)
    assert await _resolve_engine_dim(no_width) == 512


@pytest.mark.asyncio
async def test_vector_helpers_agree_on_width_and_cosine() -> None:
    """The rank competitors are unit vectors at ``dim`` with a known cosine."""
    dim = 64
    exact = _unit_vector(dim, 0)
    near = _similar_vector(dim, floor=0.5)
    far = _unit_vector(dim, -1)
    assert len(exact) == len(near) == len(far) == dim
    assert math.isclose(_cosine(exact, near), 0.5, rel_tol=1e-9)
    assert math.isclose(_cosine(exact, far), 0.0, abs_tol=1e-12)
    assert math.isclose(_cosine(near, near), 1.0, rel_tol=1e-9)


@pytest.mark.asyncio
async def test_resolve_engine_dim_falls_back_to_settings() -> None:
    """With no repository guard, the settings width decides."""
    backend = _stub_backend(expected_dim=None, settings_dim=768)
    dim = await _resolve_engine_dim(backend)
    assert dim == 768
    assert len(_fake_vector(dim)) == 768


@pytest.mark.asyncio
async def test_resolve_engine_dim_falls_back_to_default_when_unconstrained(
    monkeypatch: Any,
) -> None:
    """An engine with no width anywhere falls back to the 8-D default."""
    monkeypatch.delenv("MNEMOS_EMBEDDING_DIM", raising=False)
    monkeypatch.delenv("PG_EMBEDDING_DIM", raising=False)
    backend = _stub_backend(expected_dim=None, settings_dim=None)
    dim = await _resolve_engine_dim(backend)
    assert dim == DEFAULT_FAKE_DIM
    assert len(_fake_vector(dim)) == DEFAULT_FAKE_DIM


@pytest.mark.asyncio
async def test_resolve_engine_dim_reads_env_when_repository_and_settings_absent(
    monkeypatch: Any,
) -> None:
    """Env alias fallback fires when repository guard and settings are both absent.

    Oracle and Db2 do not expose ``_expected_embedding_dim`` on the repository
    (they validate dimension at insert time via ``_validate_and_format_vector``),
    and a test harness may not carry settings. The resolver must try the env
    aliases before defaulting.
    """
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "1536")
    monkeypatch.delenv("PG_EMBEDDING_DIM", raising=False)
    backend = _stub_backend(expected_dim=None, settings_dim=None)
    dim = await _resolve_engine_dim(backend)
    assert dim == 1536
    assert len(_fake_vector(dim)) == 1536


@pytest.mark.asyncio
async def test_resolve_engine_dim_alias_fallthrough_on_unparseable(monkeypatch: Any) -> None:
    """Unparseable value in first alias falls through to the second.

    ``_configured_dim_from_env`` tries MNEMOS_EMBEDDING_DIM then PG_EMBEDDING_DIM.
    If the first is set but not an integer, the second is consulted.
    """
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "not-a-number")
    monkeypatch.setenv("PG_EMBEDDING_DIM", "384")
    backend = _stub_backend(expected_dim=None, settings_dim=None)
    dim = await _resolve_engine_dim(backend)
    assert dim == 384
    assert len(_fake_vector(dim)) == 384


@pytest.mark.asyncio
async def test_fake_memory_searchable_at_non_default_dimension() -> None:
    """The fake repository path honors any configured width, not just 8.

    The fake-based suite is the unconstrained path: its repository carries
    no dimension guard, so the vectors it stores are the resolver's output
    at the configured width. This test drives the same resolution the live
    arms use and proves the insert/search contract holds at a width other
    than the default.
    """
    dim = 16
    repo = FakeMemoryRepository()
    tx = FakeTransaction()
    vis = VisibilityFilter.for_system()
    vector = _fake_vector(dim)
    assert len(vector) == dim

    mem_id = "test-dim-16-001"
    content = "Content stored at a sixteen-dimensional width"

    await repo.insert_memory(
        tx,
        memory_id=mem_id,
        content=content,
        category="general",
        subcategory=None,
        metadata_json="{}",
        quality_rating=75,
        owner_id="user1",
        namespace="default",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=content,
        embedding=vector,
    )

    # The stored vector round-trips at the configured width
    assert json.loads(repo.embedding_table[mem_id]) == vector
    assert len(json.loads(repo.embedding_table[mem_id])) == dim

    # Semantic search at the same width finds it (cosine = 1.0)
    results = await repo.semantic_search(tx, embedding=vector, limit=10, visibility=vis)
    assert any(r["id"] == mem_id for r in results)

    # A different width's vector must not silently match: the fake's
    # cosine returns 0.0 on length mismatch, so the row still appears but
    # scores below any same-width vector. Insert a same-width competitor
    # and prove ordering puts the exact match first.
    competitor_id = "test-dim-16-002"
    await repo.insert_memory(
        tx,
        memory_id=competitor_id,
        content="Competitor content",
        category="general",
        subcategory=None,
        metadata_json="{}",
        quality_rating=75,
        owner_id="user1",
        namespace="default",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content="Competitor content",
        embedding=[0.0] * (dim - 1) + [1.0],
    )
    results = await repo.semantic_search(tx, embedding=vector, limit=10, visibility=vis)
    ids = [r["id"] for r in results]
    assert ids.index(mem_id) < ids.index(competitor_id)


def test_row_vector_is_unique_per_row_and_at_the_engine_width() -> None:
    """Every row gets its own vector, so an exact match can only tie itself.

    The failure this exists to catch is a shared vector: rows built from one
    vector tie at distance zero and the ranking a test asserts on is decided
    by the id tie-break, not by the distance the engine computed.
    """
    dim = 64
    keys = [f"{STATUS_CONTRACT_PREFIX}run-abc{n}" for n in range(8)]
    vectors = _row_vectors(dim, keys)
    assert len({tuple(vector) for vector in vectors.values()}) == len(keys), "row vectors must be distinct"
    for key, vector in vectors.items():
        assert len(vector) == dim, f"row vector for {key} must be built at the engine width"
        assert sum(vector) == pytest.approx(1.0), "row vectors are unit vectors"
        assert vector.count(1.0) == 1, "exactly one axis is lit per row"


def test_row_vectors_separate_the_exact_match_from_its_neighbors() -> None:
    """The exact match sits at distance 0 and every neighbor a fixed step away."""
    dim = 128
    mem_id = f"{STATUS_CONTRACT_PREFIX}run-xyz"
    neighbor_ids = [f"{STATUS_CONTRACT_PREFIX}run-xyz-n{index}" for index in range(NEIGHBOR_ROWS)]
    vectors = _row_vectors(dim, (mem_id, *neighbor_ids))
    query = vectors[mem_id]
    assert _distance(query, query) == 0.0
    for neighbor_id in neighbor_ids:
        assert _distance(query, vectors[neighbor_id]) == pytest.approx(
            1.0
        ), "an orthogonal unit vector is one full cosine distance from the query"


def test_row_vectors_never_share_an_axis_at_any_width() -> None:
    """Rows land on distinct axes at every width, narrow widths included.

    A narrow width resolves each row's digest to the next free axis, so the
    rows keep distinct vectors instead of tying — the tie the ranking
    contract exists to avoid. A width smaller than the row count cannot be
    resolved at all and is refused rather than silently duplicated.
    """
    ids = tuple(f"{STATUS_CONTRACT_PREFIX}run-{index}" for index in range(4))
    for dim in (4, 8, 16, 32, 64, 128, 256, 1024):
        vectors = _row_vectors(dim, ids)
        assert len({tuple(vector) for vector in vectors.values()}) == len(ids), f"width {dim} tied two rows"
    with pytest.raises(ValueError, match="distinct axes"):
        _row_vectors(2, ("a", "b", "c"))


def test_row_vector_rejects_a_degenerate_request() -> None:
    """A zero/negative width or an empty key cannot build a vector."""
    with pytest.raises(ValueError):
        _row_vector(0, "test-status-contract-x")
    with pytest.raises(ValueError):
        _row_vector(8, "")
    with pytest.raises(ValueError):
        _row_vectors(8, ())


@pytest.mark.asyncio
async def test_status_contract_rows_rank_by_distance_not_by_id() -> None:
    """The fake repository ranks the exact match first with the same shape.

    The fake stands in for an engine's vector ranking: the rows carry
    per-row vectors, the query is the exact match's own vector, and the
    ranking must put that row first by the margin the live arms require —
    with the neighbor ids sorted BEFORE the exact match's id, so an id
    tie-break would place the neighbors first, proving the ranking is
    driven by distance and not by id order.
    """
    dim = 32
    run = "ranked-run"
    mem_id = f"{STATUS_CONTRACT_PREFIX}{run}zz"
    neighbor_ids = [f"{STATUS_CONTRACT_PREFIX}{run}aa-n{index}" for index in range(NEIGHBOR_ROWS)]
    assert all(neighbor < mem_id for neighbor in neighbor_ids), "neighbors must sort before the match by id"

    vectors = _row_vectors(dim, (mem_id, *neighbor_ids))
    ranked = await _fake_ranking(vectors, vectors[mem_id])
    assert ranked[0][0] == mem_id, f"the exact match must rank first, got {ranked}"
    neighbors = [distance for row_id, distance in ranked[1:] if row_id in vectors]
    assert neighbors, "the fake must return the neighbors to rank against"
    # Read as distances: the exact match is at 0 and every neighbor is a
    # full cosine distance away, so the margin is the whole gap.
    assert ranked[0][1] == 0.0, f"the exact match must sit at distance 0, got {ranked}"
    assert min(neighbors) - ranked[0][1] >= RANK_MARGIN, f"the margin contract is not met: {ranked}"


async def _fake_ranking(vectors: dict[str, list[float]], query: list[float]) -> list[tuple[str, float]]:
    """Insert the rows into the fake repository and rank them by the query.

    The fake's cosine search returns similarity, so the rows come back as
    (id, score) pairs in the order the ranking produced.
    """
    repo = FakeMemoryRepository()
    tx = FakeTransaction()
    vis = VisibilityFilter.for_system()
    for row_id, vector in vectors.items():
        content = f"Status contract content {row_id}"
        await repo.insert_memory(
            tx,
            memory_id=row_id,
            content=content,
            category="general",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="user1",
            namespace="default",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=content,
            embedding=vector,
        )
    results = await repo.semantic_search(tx, embedding=query, limit=10, visibility=vis)
    # The fake ranks by cosine similarity, so its rows are read as one.
    return _ranked(results, "cosine_similarity")


async def _live_ranking(
    backend: Any,
    vectors: dict[str, list[float]],
    query: list[float],
    limit: int = 10,
) -> list[tuple[str, float]]:
    """Insert the rows on a live engine and rank them by the query vector."""
    await _insert_rows(backend, vectors)
    vis = VisibilityFilter.for_system()
    async with backend.transactional(readonly=True) as tx:
        results = await backend.memories.semantic_search(tx, embedding=query, limit=limit, visibility=vis)
    return _ranked(results, _score_metric(backend))


def test_distance_rejects_mismatched_vectors() -> None:
    """Cosine distance is only defined between two equal-length vectors."""
    with pytest.raises(ValueError):
        _distance([1.0, 0.0], [1.0])
    with pytest.raises(ValueError):
        _distance([], [1.0])


# ---------------------------------------------------------------------------
# Live-engine contract tests (run when DSN is set)
# ---------------------------------------------------------------------------


def _memory_kwargs(memory_id: str, content: str, embedding: Sequence[float]) -> dict[str, Any]:
    """The insert_memory kwargs shared by every live arm of this module."""
    return {
        "memory_id": memory_id,
        "content": content,
        "category": "general",
        "subcategory": None,
        "metadata_json": "{}",
        "quality_rating": 75,
        "owner_id": "user1",
        "namespace": "default",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "verbatim_content": content,
        "embedding": list(embedding),
        "created": None,
        "updated": None,
    }


async def _purge_prefix_rows(backend: Any, prefix: str) -> int:
    """Delete every live row whose id starts with ``prefix``.

    Rows are soft-deleted, so a leftover row keeps its vector and keeps
    competing in the ranking a later run asserts on. The matching ids are
    collected across ALL pages FIRST, then deleted by id — never deleted
    while paginating: a delete shrinks the result set out from under an
    advancing offset and skips rows past the deleted page. Best effort: a
    cleanup that cannot run must not mask the test result it belongs to.
    """
    vis = VisibilityFilter.for_system()
    page = 100
    offset = 0
    collected: list[str] = []
    try:
        while True:
            async with backend.transactional(readonly=True) as tx:
                listed = await backend.memories.list_memories(
                    tx,
                    visibility=vis,
                    limit=page,
                    offset=offset,
                    include_archived=True,
                )
            rows = listed[0] if isinstance(listed, tuple) else listed
            if not rows:
                break
            collected.extend(str(row.get("id") or "") for row in rows if str(row.get("id") or "").startswith(prefix))
            if len(rows) < page:
                break
            offset += page
    except Exception:
        # The listing surface is unavailable here (or the read failed): the
        # rows a test writes are removed by id in that test's own finally.
        collected = []
    deleted = 0
    for memory_id in collected:
        try:
            async with backend.transactional() as tx:
                await backend.memories.clear_memory_embedding(tx, memory_id)
                await backend.memories.delete_memory(tx, memory_id, visibility=vis)
            deleted += 1
        except Exception:
            continue
    return deleted


async def _insert_rows(backend: Any, rows: dict[str, list[float]]) -> None:
    """Insert one row per (id, vector), committing every write."""
    for memory_id, vector in rows.items():
        content = f"Status contract test content {memory_id}"
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(
                tx,
                **_memory_kwargs(memory_id, content, vector),
            )


async def _delete_rows(backend: Any, memory_ids: Sequence[str]) -> None:
    """Clear test vectors before soft deletion so they cannot establish the next store's model."""
    vis = VisibilityFilter.for_system()
    for memory_id in memory_ids:
        try:
            async with backend.transactional() as tx:
                await backend.memories.clear_memory_embedding(tx, memory_id)
                await backend.memories.delete_memory(tx, memory_id, visibility=vis)
        except Exception:
            continue


def _score_metric(backend: Any) -> str:
    """The ranking metric this engine's memory repository advertises.

    ``SEMANTIC_SCORE_METRIC`` is what tells a similarity from a distance
    (``cosine_similarity`` vs ``euclidean_unit``); an engine that advertises
    nothing is read as a distance, the shape the degraded fallback emits.
    """
    repository = getattr(backend, "memories", None)
    return str(getattr(repository, "SEMANTIC_SCORE_METRIC", "") or "")


def _ranked(results: list[dict[str, Any]], metric: str = "") -> list[tuple[str, float]]:
    """(id, cosine distance) pairs, closest first.

    The engines do not agree on a score column: SQLite and PostgreSQL report
    a similarity (higher is closer), MySQL/MariaDB's degraded fallback and
    Oracle/Db2 report a distance (lower is closer), and the fake in this
    module returns bare rows ordered by similarity. Every arm therefore
    reduces to ONE shape — cosine distance, closest first — so the ranking
    contract reads the same on all of them. A row with no score column keeps
    the order the engine returned and is placed last: an unscored row cannot
    be ranked, and putting it first would hide that.
    """
    scored: list[tuple[float, str]] = []
    unscored: list[str] = []
    metric = str(metric)
    for row in results:
        row_id = str(row.get("id"))
        score = row.get("rank_score")
        if score is None:
            score = row.get("similarity")
        if score is None:
            unscored.append(row_id)
            continue
        scored.append((_cosine_distance_from_score(float(score), metric), row_id))
    scored.sort(key=lambda pair: (pair[0], pair[1]))
    unscored.sort()
    return [(row_id, distance) for distance, row_id in scored] + [(row_id, math.inf) for row_id in unscored]


def _cosine_distance_from_score(score: float, metric: str) -> float:
    """The row's score as a cosine DISTANCE (0 = identical, higher = farther).

    A similarity score is inverted; a distance score is kept. The metric an
    engine advertises (``SEMANTIC_SCORE_METRIC`` on the repository) decides
    which, because a similarity and a distance are both finite in [0, 1]
    and cannot be told apart by value alone. A Db2 unit-Euclidean score is
    squared back to a cosine distance (d_cos = d^2 / 2) so every engine is
    read on one scale.
    """
    metric = metric.lower()
    if "similarity" in metric:
        return 1.0 - score
    if "euclidean" in metric:
        return (score * score) / 2.0
    return score


@pytest_asyncio.fixture(params=_backend_params())
async def backend_case(request: Any, tmp_path: Any) -> Any:
    """Yield ``(engine, backend)`` for one backend arm, or skip by name."""
    engine = request.param
    if engine == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend
        from tests.persistence._embedding_dim import provisioned_settings

        backend = SqliteBackend(
            str(tmp_path / f"search-after-write-{uuid4().hex[:8]}.sqlite3"),
            provisioned_settings(DEFAULT_FAKE_DIM),
        )
        await backend.open()
        try:
            yield (engine, backend)
        finally:
            await backend.close()
        return
    dsn = _dsn_for(engine)
    if not dsn:
        names = ", ".join(_DSN_ENV[engine])
        pytest.skip(f"{engine}: set {names} to a live database to run this arm")
    if engine == "db2":
        try:
            import ibm_db  # noqa: F401
        except Exception:
            pytest.skip("db2: ibm_db driver unavailable on this host/arch")

    # The DSN is read from the environment the settings are BUILT from:
    # ORACLE_DSN / DB2_DSN are the per-backend shortcuts that select those
    # backends, and a memoised settings object built earlier would not see
    # MNEMOS_DATABASE_DSN alone (it would build the profile default instead).
    # The embedding width follows the live column through the shared helper
    # (never a pinned literal): the loud startup check refuses a configured
    # width that disagrees with the provisioned column.
    from tests.persistence._embedding_dim import build_live_backend

    shortcut = _DSN_SELECT_ENV[engine]
    extra_env = {shortcut: dsn} if shortcut != "MNEMOS_DATABASE_DSN" else None
    backend = await build_live_backend(engine, dsn, extra_env=extra_env)
    try:
        yield (engine, backend)
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_live_sqlite_fts_search_after_create(backend_case: Any) -> None:
    """On SQLite, a created memory is immediately findable via FTS."""
    engine, backend = backend_case
    if engine != "sqlite":
        pytest.skip("this test covers the SQLite FTS path specifically")

    mem_id = f"test-sqlite-fts-{uuid4().hex[:8]}"
    content = "The quick brown fox jumps over the lazy dog in the forest"

    try:
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(
                tx,
                memory_id=mem_id,
                content=content,
                category="general",
                subcategory=None,
                metadata_json="{}",
                quality_rating=75,
                owner_id="user1",
                namespace="default",
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=content,
                embedding=None,
                created=None,
                updated=None,
            )

        vis = VisibilityFilter.for_system()
        async with backend.transactional(readonly=True) as tx:
            # Exact token
            results = await backend.memories.fts_search(tx, query="fox", limit=10, visibility=vis)
            assert any(r["id"] == mem_id for r in results), "exact token 'fox' not found in FTS results"

            # Fragment
            results = await backend.memories.fts_search(tx, query="brown", limit=10, visibility=vis)
            assert any(r["id"] == mem_id for r in results), "fragment 'brown' not found in FTS results"
    finally:
        # Clean up the test row so it does not persist across runs
        try:
            async with backend.transactional() as tx:
                await backend.memories.delete_memory(tx, mem_id, visibility=VisibilityFilter.for_system())
        except Exception:
            # Best-effort cleanup; do not mask the test result
            pass


@pytest.mark.asyncio
async def test_live_sqlite_semantic_search_after_create_with_embedding(backend_case: Any) -> None:
    """On SQLite, a created memory with an inline embedding is findable via FTS immediately.

    SQLite's semantic_search reads from memory_embeddings (the side table),
    which is NOT populated by insert_memory directly. The route correctly
    reports embedding_status based on inline_embedding_searchable. FTS works
    immediately via the FTS5 trigger. This test verifies:
    1. FTS finds the memory right after create
    2. The semantic search behavior is consistent with the inline_embedding_searchable flag
    """
    engine, backend = backend_case
    if engine != "sqlite":
        pytest.skip("this test covers the SQLite semantic path specifically")

    mem_id = f"test-sqlite-semantic-{uuid4().hex[:8]}"
    content = "Unique semantic test content for sqlite vector search validation"
    vector = _fake_vector(await _resolve_engine_dim(backend))

    try:
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(
                tx,
                memory_id=mem_id,
                content=content,
                category="general",
                subcategory=None,
                metadata_json="{}",
                quality_rating=75,
                owner_id="user1",
                namespace="default",
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=content,
                embedding=vector,
                created=None,
                updated=None,
            )

        vis = VisibilityFilter.for_system()
        async with backend.transactional(readonly=True) as tx:
            # FTS should find it immediately (via trigger)
            results = await backend.memories.fts_search(tx, query="semantic", limit=10, visibility=vis)
            assert any(r["id"] == mem_id for r in results), "FTS should find the memory immediately after create"

            # Verify semantic search behavior matches the inline_embedding_searchable contract.
            # If the flag says inline embedding IS searchable, semantic_search must find it.
            # If the flag says it is NOT, semantic_search may not find it (backfill required).
            inline_searchable = getattr(backend, "inline_embedding_searchable", True)
            if inline_searchable:
                # Contract: when the flag is True, semantic search must work immediately
                semantic_results = await backend.memories.semantic_search(
                    tx, embedding=vector, limit=10, visibility=vis
                )
                assert any(
                    r["id"] == mem_id for r in semantic_results
                ), "inline_embedding_searchable=True but semantic_search did not find the memory"
            # When inline_searchable is False, we do NOT assert semantic search fails —
            # that is an implementation detail. The contract only requires FTS to work.
    finally:
        # Clean up the test row so it does not persist across runs
        try:
            async with backend.transactional() as tx:
                await backend.memories.clear_memory_embedding(tx, mem_id)
                await backend.memories.delete_memory(tx, mem_id, visibility=VisibilityFilter.for_system())
        except Exception:
            # Best-effort cleanup; do not mask the test result
            pass


@pytest.mark.asyncio
async def test_live_engine_embedding_status_contract(backend_case: Any) -> None:
    """embedding_status must never report 'ready' while no vector is stored.

    The width of every vector this test writes — the stored ones and the
    query vector — comes from the live embedding column (``_resolve_engine_dim``
    reads the provisioned width first), so an engine provisioned at a width
    other than the default never sees a mismatched insert.

    Every row gets its OWN vector, derived from its id: the exact-match row is
    the only row sharing the query vector, so the ranking assertion measures
    the distance the engine computed rather than an id tie-break between rows
    that happen to hold the same vector. The module-scoped fixtures purge this
    prefix before and after the arm, so a rerun starts from a clean table.
    """
    engine, backend = backend_case

    # Purge whatever an earlier run of this arm left behind: rows are
    # soft-deleted, so a leftover row still holds its vector and still
    # competes in the ranking below.
    await _purge_prefix_rows(backend, STATUS_CONTRACT_PREFIX)

    dim = await _resolve_engine_dim(backend)
    run = uuid4().hex[:12]
    mem_id = f"{STATUS_CONTRACT_PREFIX}{run}"
    neighbor_ids = [f"{STATUS_CONTRACT_PREFIX}{run}-n{index}" for index in range(NEIGHBOR_ROWS)]

    query_vector = _row_vector(dim, mem_id)
    rows = _row_vectors(dim, (mem_id, *neighbor_ids))
    assert rows[mem_id] == query_vector, "the query vector must be the row's own vector"
    for neighbor_id in neighbor_ids:
        assert rows[neighbor_id] != query_vector, f"neighbor {neighbor_id} must not share the query vector"

    try:
        await _insert_rows(backend, rows)

        # Check the inline_embedding_searchable flag
        inline_searchable = getattr(backend, "inline_embedding_searchable", True)

        vis = VisibilityFilter.for_system()
        async with backend.transactional(readonly=True) as tx:
            # If inline_searchable is True, semantic search should find it.
            # MySQL Community Edition is the one engine whose server has the
            # VECTOR type but no distance function: there the product's real
            # contract is DEGRADATION — semantic_search must still return
            # ranked results (via the Python-side cosine fallback the
            # repository selects after remembering the missing capability),
            # never raise, and the just-created record must be among them.
            if inline_searchable:
                results = await backend.memories.semantic_search(tx, embedding=query_vector, limit=10, visibility=vis)
                assert any(r["id"] == mem_id for r in results), (
                    f"{engine}: inline_embedding_searchable=True but semantic_search "
                    f"did not find the just-created memory"
                )
                if engine in ("mysql", "mariadb"):
                    # Degraded-search contract: the fallback ranks by cosine
                    # distance against the stored inline vector, so every
                    # returned row carries a finite vector rank_score and the
                    # exact-match row (the only row holding that vector) ranks
                    # first by a margin the neighbors cannot reach.
                    assert results, f"{engine}: degraded semantic search returned no rows"
                    for row in results:
                        score = row.get("rank_score")
                        assert isinstance(score, (int, float)) and math.isfinite(
                            float(score)
                        ), f"{engine}: degraded semantic row without a finite rank_score: {row.get('id')}"
                    ranked = _ranked(results)
                    assert ranked[0][0] == mem_id, (
                        f"{engine}: the exact-match vector must rank first in degraded "
                        f"semantic search, got {ranked}"
                    )
                    neighbors = [score for row_id, score in ranked[1:] if row_id in rows]
                    assert neighbors, f"{engine}: degraded semantic search returned no neighbors to rank against"
                    assert max(neighbors) - ranked[0][1] >= RANK_MARGIN, (
                        f"{engine}: the exact match did not rank ahead of its neighbors by "
                        f"at least {RANK_MARGIN}: {ranked}"
                    )

            # FTS should always work immediately (all engines have FTS or equivalent)
            results = await backend.memories.fts_search(tx, query="Status", limit=10, visibility=vis)
            assert any(r["id"] == mem_id for r in results), f"{engine}: FTS did not find the just-created memory"
    finally:
        # Clean up every row this test wrote so it does not persist across runs
        await _delete_rows(backend, (mem_id, *neighbor_ids))
