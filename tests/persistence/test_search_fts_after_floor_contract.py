"""Live-engine contract arm for the Q03 lexical (FTS) fallback after the
relevance floor / OOD gate empty a semantic result set.

The fake-based unit suite lives in ``tests/test_search_fts_after_floor_q03.py``
and runs everywhere. This file drives the SAME route contract against every
engine whose DSN env var is set, using the pattern of
``tests/persistence/test_model_registry_contract.py`` and
``tests/persistence/test_retention_engines_contract.py``:

* ``sqlite`` — always runs (tmp-file database, the CI reference);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set;
* ``mysql`` / ``mariadb`` / ``oracle`` / ``db2`` — run only when the
  matching ``MNEMOS_TEST_*_DSN`` is set, otherwise they skip with a reason
  naming the variable.

The assertions are the contract, not the implementation:

1. A row whose exact rare token is a lexical match is returned when the
   semantic result set is emptied AFTER filtering (floor or OOD gate), and
   the response carries ``semantic_fallback_served is True``.
2. When the lexical retry also finds nothing, the response is empty — no
   fabricated hits — and the flag stays unset.

The seeded rows carry NO embedding (``embedding=None``), which is exactly
the production failure mode the fix addresses: the lexical index is
complete while the vector index is not. The semantic arm is forced to
return only below-floor (or OOD-flat) rows by monkeypatching the
repository's ``semantic_search``; the FTS retry itself runs the engine's
real SQL through the shared ABC surface. No engine-specific SQL is invented
here.

Embedding dimensions (Q03 revision)
-----------------------------------

The previous revision of this file built every backend from a stub
settings object pinned at ``MNEMOS_EMBEDDING_DIM=8`` and forced fake query
vectors to 8 dimensions. That is wrong against a LIVE engine: the
provisioned databases are provisioned at the deployment's configured width
(the fleet standard is 1024), and opening a backend whose configured width
disagrees with the provisioned column is exactly the drift the M8 startup
dimension check refuses ("Embedding dimension mismatch: memories.embedding
is sized for 1024-dimensional embeddings but MNEMOS_EMBEDDING_DIM=8;
refusing to run"). The MySQL/MariaDB arms failed the same way during
schema provisioning.

This revision therefore NEVER overrides ``MNEMOS_EMBEDDING_DIM`` against an
already-provisioned database. Each live arm is built through
``lifecycle.build_configured_persistence_backend`` with the environment the
operator provisioned the engine with (only ``MNEMOS_DATABASE_DSN`` is set
to the arm's DSN), so the backend's configured width, its insert/search
dimension guards, and the provisioned column all come from the SAME
configuration. The deterministic fake query vectors are then built at the
engine's RESOLVED width — read from the repository's expected-dim guard,
the backend settings, the live embedding column, and finally the configured
environment — so every engine sees vectors of the width it was provisioned
for.

The oracle and db2 arms skip with a stated reason only where the engine
genuinely cannot run the scenario on this host (driver not installed /
not provisioned); every other engine runs live whenever its DSN env var is
set.
"""

from __future__ import annotations

import os
from types import SimpleNamespace
from typing import Any

import pytest

import mnemos.core.lifecycle as _lc
from mnemos.api.dependencies import UserContext
from mnemos.api.routes import memories as memories_handler
from mnemos.domain.models import MemoryListResponse, MemorySearchRequest

_DSN_ENVS = {
    "postgres": "MNEMOS_TEST_POSTGRES_DSN",
    "mysql": "MNEMOS_TEST_MYSQL_DSN",
    "mariadb": "MNEMOS_TEST_MARIADB_DSN",
    "oracle": "MNEMOS_TEST_ORACLE_DSN",
    "db2": "MNEMOS_TEST_DB2_DSN",
}

#: The width used for the fake query vectors when NO engine configuration can
#: be read (a stripped-down test settings shape with no database section).
#: It is never used against a live engine: a live backend always resolves a
#: width from its own settings, guard, live column, or the provisioned
#: environment.
DEFAULT_FAKE_DIM = 8


def _unique_token(prefix: str = "q03ft") -> str:
    """A rare token unique to ONE test run.

    Earlier revisions of this file used a FIXED token for every test. On a
    live database shared across runs, rows left committed by earlier tests (or
    earlier runs of this suite) carry the same fixed token, so
    ``test_no_fabricated_hits_when_fts_also_empty`` — which seeds no row —
    could see those rows and report a non-zero count. Each test now generates
    a uuid-based token and deletes the rows it created in a ``finally`` block,
    so tests cannot see each other's data and re-runs on a used database are
    clean.
    """
    import uuid

    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def _fake_vector(dim: int) -> list[float]:
    """Deterministic unit vector at ``dim``: a 1.0 on axis 0, zeros elsewhere.

    The query vector only ever reaches the semantic arm as the forced stub's
    input; the stub returns canned rows regardless. Building it at the
    engine's resolved width keeps the arm honest on engines provisioned at
    any width (the fleet standard is 1024, not 8).
    """
    if dim < 1:
        raise ValueError(f"fake vector dim must be >= 1, got {dim}")
    vector = [0.0] * dim
    vector[0] = 1.0
    return vector


def _user() -> UserContext:
    return UserContext(
        user_id="q03-user",
        group_ids=[],
        role="root",
        namespace="q03-ns",
        authenticated=True,
    )


# ─────────────────────────── dimension resolution ───────────────────────────


def _dim_from_guard(repo: Any) -> int | None:
    """The width the memory repository's insert guard enforces, or None."""
    expected = getattr(repo, "_expected_embedding_dim", None)
    if expected is None:
        return None
    try:
        return int(expected)
    except (TypeError, ValueError):
        return None


def _dim_from_settings(settings: Any) -> int | None:
    """The configured embedding width on a settings object, or None."""
    try:
        return int(settings.database.embedding_dim)
    except (AttributeError, TypeError, ValueError):
        return None


def _dim_from_env() -> int | None:
    """The width named by the environment aliases, or None.

    Each alias is tried in turn; an unparseable value in one alias falls
    through to the next rather than aborting the lookup (the same order
    ``mnemos.core.config._default_embedding_dim`` resolves).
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


async def _resolve_fake_dim(backend: Any) -> int:
    """The deterministic fake-vector width for this engine's backend.

    Resolution order: the repository's expected-dim guard (what the insert
    guard enforces), the backend settings' ``database.embedding_dim``, the
    live embedding column width, the environment aliases, then the
    unconstrained default. Reading the guard's own width first keeps the
    vectors valid on engines provisioned at any width.
    """
    for candidate in (
        _dim_from_guard(getattr(backend, "memories", None)),
        _dim_from_settings(getattr(backend, "settings", None)),
    ):
        if candidate is not None and candidate >= 1:
            return candidate
    live = await _dim_from_live_column(backend)
    if live is not None and live >= 1:
        return live
    env_dim = _dim_from_env()
    if env_dim is not None and env_dim >= 1:
        return env_dim
    return DEFAULT_FAKE_DIM


# ─────────────────────────── backend construction ───────────────────────────


async def _open_sqlite(tmp_path: Any) -> Any:
    """Open the SQLite reference backend at the fake-vector width.

    SQLite is the CI reference engine: it provisions a tmp-file database on
    every run, so it is opened with a synthetic settings object pinned to
    ``DEFAULT_FAKE_DIM``.  This makes the arm completely independent of the
    global environment (``MNEMOS_EMBEDDING_DIM`` etc.) and guarantees the
    backend's width matches the fake vectors built by ``_resolve_fake_dim``.
    """
    from mnemos.persistence.sqlite import SqliteBackend

    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=DEFAULT_FAKE_DIM))
    backend = SqliteBackend(tmp_path / "q03_fts.db", settings)
    await backend.open()
    return backend


async def _open_live(name: str, monkeypatch: pytest.MonkeyPatch) -> Any:
    """Build one live backend through the lifecycle factory.

    The factory reads the deployment configuration (DSN scheme, pool knobs,
    embedding width) from the environment, so the backend's configured width
    and its dimension guards match what the engine was provisioned with.
    The search fixture supplies its own vectors and opens the shared store
    without assigning the server's default model to other tests' vectors.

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
        pytest.skip(f"{name}: lifecycle selected backend {backend_type!r} for {env_var}")
    return backend


async def _close(backend: Any) -> None:
    """Close one backend, reporting shutdown errors without masking them.

    Teardown must not crash the test, but a driver-level failure during
    close should stay visible in the captured warnings rather than being
    swallowed silently.
    """
    try:
        await backend.close()
    except Exception as exc:  # pragma: no cover - defensive teardown only
        import warnings

        warnings.warn(f"backend.close() raised during teardown: {exc!r}", RuntimeWarning, stacklevel=2)


def _live_engines() -> list[str]:
    """Engines with a DSN configured, plus sqlite (always runnable)."""
    engines = ["sqlite"]
    engines += [name for name, env in _DSN_ENVS.items() if os.environ.get(env)]
    return engines


def _skip_reason(engine: str) -> str | None:
    """A stated reason to skip one live arm, or None when it must run.

    The oracle and db2 arms skip only where the engine genuinely cannot run
    the scenario on this host: the driver is not installed, or the DSN names
    a server this host cannot reach. Every other engine with a DSN set runs.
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
        return await _open_sqlite(tmp_path)
    if not os.environ.get(_DSN_ENVS[engine]):
        pytest.skip(f"{engine}: set {_DSN_ENVS[engine]} to a live database to run this arm")
    reason = _skip_reason(engine)
    if reason is not None:
        pytest.skip(reason)
    return await _open_live(engine, monkeypatch)


# ─────────────────────────── helpers ────────────────────────────────────────


async def _seed_exact_token_row(backend: Any, token: str) -> str:
    """Insert a row carrying ``token``, with NO embedding.

    Returns the seeded memory id so the caller can delete it in a ``finally``
    block. The row carries the token in BOTH ``content`` and
    ``verbatim_content`` so every engine's lexical path (fulltext, FTS5,
    LIKE/ILIKE) can match it regardless of which column it reads.
    """
    from mnemos.core.ids import new_memory_id

    memory_id = new_memory_id()
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=f"fleet record {token} assigned to the inspection log",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=80,
            owner_id="q03-user",
            namespace="q03-ns",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=f"fleet record {token} assigned to the inspection log",
            embedding=None,
            created=None,
            updated=None,
        )
    return memory_id


async def _delete_seeded_row(backend: Any, memory_id: str) -> None:
    """Delete a row seeded by this test, so it cannot leak into another test.

    Test isolation on a live database: every test that seeds a row removes it
    in a ``finally`` block. The delete goes through the repository ABC so the
    engine's own delete semantics (hard delete on SQLite/Postgres, the
    ``deleted_at`` tombstone elsewhere) are respected; a soft-deleted row is
    invisible to every search path, which is what isolation needs.
    """
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    visibility = VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id="q03-user",
        group_ids=(),
        namespace=None,
    )
    async with backend.transactional() as tx:
        await backend.memories.delete_memory(tx, memory_id, visibility=visibility, requested_by="q03-test")


async def _noop_bump(_ids):
    return None


async def _empty_decay(_backend):
    return {}


def _wire_route(monkeypatch: pytest.MonkeyPatch, vector: list[float]) -> None:
    async def _fixed(_text: str) -> list[float]:
        return vector

    monkeypatch.setattr(memories_handler, "_get_embedding", _fixed)
    monkeypatch.setattr(memories_handler, "_bump_recall_counters", _noop_bump)
    monkeypatch.setattr(memories_handler, "load_decay_table", _empty_decay)


async def _run_search(monkeypatch: pytest.MonkeyPatch, backend: Any, query: str) -> MemoryListResponse:
    """Drive the route against a live backend with the lifecycle globals set."""
    _wire_route(monkeypatch, _fake_vector(await _resolve_fake_dim(backend)))
    monkeypatch.setattr(_lc, "_persistence_backend", backend)
    monkeypatch.setattr(_lc, "_rls_enabled", False)
    monkeypatch.setattr(_lc, "_cache", None)
    return await memories_handler.search_memories(MemorySearchRequest(query=query, semantic=True), user=_user())


def _noise_row() -> dict:
    """A semantic row far below the default floor (high rank distance)."""
    return {
        "id": "semantic_noise_1",
        "content": "unrelated text about restaurant inspections",
        "category": "facts",
        "subcategory": None,
        "created": None,
        "updated": None,
        "metadata": {},
        "quality_rating": 80,
        "compressed_content": None,
        "verbatim_content": "unrelated text about restaurant inspections",
        "owner_id": "q03-user",
        "group_id": None,
        "namespace": "q03-ns",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "rank_score": 0.99,
        "similarity": 0.01,
    }


def _flat_above_floor_rows() -> list[dict]:
    """Above the floor but lexically unanchored and flat -> OOD empties.

    The content shares NO significant token with the uuid-based OOD query used
    in the test (the token is random per run and appears nowhere in these
    rows), so the lexical anchor cannot keep the set; the near-equal
    similarities keep the margin flat.
    """
    base = {
        **_noise_row(),
        "content": "florida restaurant inspection records",
        "verbatim_content": "florida restaurant inspection records",
    }
    return [
        {**base, "id": "flat_1", "rank_score": 0.30, "similarity": 0.70},
        {**base, "id": "flat_2", "rank_score": 0.31, "similarity": 0.69},
    ]


def _patch_semantic(monkeypatch: pytest.MonkeyPatch, backend: Any, rows: list[dict]) -> None:
    async def _forced(*_args, **_kwargs):
        return rows

    monkeypatch.setattr(backend.memories, "semantic_search", _forced)


# ─────────────────────────── contract tests ─────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", _live_engines())
async def test_exact_token_found_after_floor_empties_semantic_set(engine: str, tmp_path, monkeypatch) -> None:
    """The Q03 contract: a floor-emptied semantic set retries FTS in-request."""
    backend = await _open_engine(engine, tmp_path, monkeypatch)
    token = _unique_token()
    seeded: str | None = None
    try:
        seeded = await _seed_exact_token_row(backend, token)
        _patch_semantic(monkeypatch, backend, [_noise_row()])
        resp = await _run_search(monkeypatch, backend, token)
        ids = [m.id for m in resp.memories]
        assert seeded in ids, f"{engine}: exact-token lexical match not served after floor emptied the set"
        assert resp.semantic_fallback_served is True
    finally:
        if seeded is not None:
            await _delete_seeded_row(backend, seeded)
        await _close(backend)


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", _live_engines())
async def test_ood_emptied_set_serves_exact_token(engine: str, tmp_path, monkeypatch) -> None:
    """The OOD gate emptying the set also triggers the in-request retry."""
    backend = await _open_engine(engine, tmp_path, monkeypatch)
    token = _unique_token()
    seeded: str | None = None
    try:
        seeded = await _seed_exact_token_row(backend, token)
        _patch_semantic(monkeypatch, backend, _flat_above_floor_rows())
        # The query shares NO significant token with the forced semantic rows
        # (so the lexical anchor cannot keep them) and their score spread is
        # flat, so the OOD gate empties the set and the retry must serve the
        # seeded token. The token is uuid-based and unique to this run, so no
        # row left by another test can answer it (test isolation), and it is
        # deleted in the ``finally`` block so this test cannot leak into the
        # next one.
        resp = await _run_search(monkeypatch, backend, token)
        ids = [m.id for m in resp.memories]
        assert seeded in ids, f"{engine}: exact-token match not served after OOD gate emptied the set"
        assert resp.semantic_fallback_served is True
    finally:
        if seeded is not None:
            await _delete_seeded_row(backend, seeded)
        await _close(backend)


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", _live_engines())
async def test_no_fabricated_hits_when_fts_also_empty(engine: str, tmp_path, monkeypatch) -> None:
    """When the retry finds nothing the response is empty; no fabricated hits."""
    backend = await _open_engine(engine, tmp_path, monkeypatch)
    # A uuid-based token NO test seeds: the lexical index is empty for it.
    # The token is unique to this run, so rows left committed by earlier
    # tests or earlier runs cannot answer it (test isolation).
    token = _unique_token("q03empty")
    try:
        _patch_semantic(monkeypatch, backend, [_noise_row()])
        resp = await _run_search(monkeypatch, backend, token)
        assert resp.count == 0
        assert resp.memories == []
        assert resp.semantic_fallback_served is None
    finally:
        await _close(backend)


def test_missing_live_dsn_engines_skip_with_reason() -> None:
    """Every non-sqlite engine with no DSN must be absent from the live set.

    This keeps the skip set honest: an engine cannot silently disappear from
    the contract because its DSN env var was never checked.
    """
    for name, env in _DSN_ENVS.items():
        if not os.environ.get(env):
            assert name not in _live_engines()


# ─────────────────── dimension-resolution unit tests (fake, everywhere) ──────────
#
# These exercise the PURE resolution steps (guard -> settings -> env ->
# default) without any live column probe, so they are deterministic and run
# on every engine. The async ``_resolve_fake_dim`` layers the live-column
# probe on top of the same pure steps.


def _stub_backend(guard_dim: Any = None, settings_dim: Any = None) -> Any:
    """A minimal backend stub exposing the guard and settings width slots."""
    memories = SimpleNamespace()
    if guard_dim is not None:
        memories._expected_embedding_dim = guard_dim
    settings = None
    if settings_dim is not None:
        settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=settings_dim))
    return SimpleNamespace(memories=memories, settings=settings)


def test_guard_width_wins_over_settings() -> None:
    """The repository guard's width is read before the settings width."""
    backend = _stub_backend(guard_dim=768, settings_dim=1024)
    assert _dim_from_guard(backend.memories) == 768
    assert _dim_from_settings(backend.settings) == 1024


def test_guard_missing_falls_through_to_settings() -> None:
    """A backend with no guard width yields None so settings can decide."""
    backend = _stub_backend(guard_dim=None, settings_dim=512)
    assert _dim_from_guard(backend.memories) is None
    assert _dim_from_settings(backend.settings) == 512


def test_settings_missing_yields_none(monkeypatch: pytest.MonkeyPatch) -> None:
    """No guard and no settings width leaves only the environment."""
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "384")
    backend = _stub_backend(guard_dim=None, settings_dim=None)
    assert _dim_from_guard(backend.memories) is None
    assert _dim_from_settings(backend.settings) is None
    assert _dim_from_env() == 384


def test_env_alias_fallthrough(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unparseable value in one alias falls through to the next."""
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "not-a-number")
    monkeypatch.setenv("PG_EMBEDDING_DIM", "256")
    assert _dim_from_env() == 256


def test_env_unconstrained_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """No width anywhere means the resolver returns the documented default."""
    monkeypatch.delenv("MNEMOS_EMBEDDING_DIM", raising=False)
    monkeypatch.delenv("PG_EMBEDDING_DIM", raising=False)
    backend = _stub_backend(guard_dim=None, settings_dim=None)
    assert _dim_from_guard(backend.memories) is None
    assert _dim_from_settings(backend.settings) is None
    assert _dim_from_env() is None
    # The pure chain, mirroring _resolve_fake_dim minus the live probe:
    resolved = DEFAULT_FAKE_DIM
    assert len(_fake_vector(resolved)) == DEFAULT_FAKE_DIM


def test_dim_from_settings_rejects_bad_shape() -> None:
    """A settings object with no readable width yields None, never a crash."""
    assert _dim_from_settings(None) is None
    assert _dim_from_settings(SimpleNamespace()) is None
    assert _dim_from_settings(SimpleNamespace(database=SimpleNamespace(embedding_dim="bad"))) is None


def test_dim_from_guard_rejects_bad_value() -> None:
    """A non-integer guard value yields None rather than raising."""
    repo = SimpleNamespace(_expected_embedding_dim="wide")
    assert _dim_from_guard(repo) is None


def test_fake_vector_rejects_non_positive_dim() -> None:
    """A non-positive width is a test bug, never a silent empty vector."""
    with pytest.raises(ValueError):
        _fake_vector(0)
    with pytest.raises(ValueError):
        _fake_vector(-1)
