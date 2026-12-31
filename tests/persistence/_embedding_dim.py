"""Shared embedding-dimension fixture plumbing for the persistence contract suites.

The contract suites in ``tests/persistence`` run their live arms against
shared disposable databases (``MNEMOS_TEST_POSTGRES_DSN``,
``MNEMOS_TEST_MYSQL_DSN``, ``MNEMOS_TEST_MARIADB_DSN``,
``MNEMOS_TEST_ORACLE_DSN``, ``MNEMOS_TEST_DB2_DSN``). Those databases are
provisioned at the fleet's live width, which is NOT the ``8`` the fixtures
used to pin historically: the loud startup dimension check (every engine
raises ``mnemos.persistence.schema.EmbeddingDimMismatch`` when
``MNEMOS_EMBEDDING_DIM`` disagrees with the provisioned ``memories.embedding``
column) therefore refused every arm that configured ``8`` against a
live 1024-wide column.

This module owns the ONE fixture-side answer to that:

* :func:`read_provisioned_width` reads the live column width of an already
  open pool with the PRODUCT reader
  (``mnemos.persistence.schema.read_*_embedding_column_dim``) for any
  engine — postgres, mysql, mariadb, oracle or db2 — so a fixture that
  builds its backend directly from a pool factory can mirror the
  provisioned width into its settings before the build. ``None`` means
  "no vector column or the width is unreadable" — never a guess.
* :func:`provisioned_embedding_width` reads the same width through the
  backend facade's ABC method (``backend.embedding_column_dim``) for a
  backend that is already constructed.
* :func:`configured_embedding_dim` is a context manager that sets
  ``MNEMOS_EMBEDDING_DIM`` to the provisioned width for the duration of a
  backend build, and restores the caller's previous value in ``finally``.
  When the width is ``None`` (SQLite without sqlite-vec, an unreadable
  catalog) the caller's own value is left untouched.
* :func:`build_live_backend` wraps the canonical lifecycle factory with
  that context manager and restores the process environment afterwards.
  Oracle and Db2 are selected through the ``ORACLE_DSN`` / ``DB2_DSN``
  environment shortcuts (which also supply their DSN); the shortcut is
  applied from the backend ``name`` unless ``extra_env`` already names
  it, so the width probe and the engine build can never disagree about
  which engine is being built. :func:`selection_extra_env` exposes the
  same mapping for call sites that pass ``extra_env`` explicitly.
* :func:`provisioned_settings` mirrors the provisioned width into a
  ``SimpleNamespace`` settings shape for backends built directly from a
  pool factory, so the settings slot and the live column agree. Only
  ``None`` (no readable width) falls back to the local default; ``0``
  is a width like any other and is mirrored verbatim.

No fixture may assign ``MNEMOS_EMBEDDING_DIM`` to a string constant: the
guard test ``tests/persistence/test_contract_fixture_dim_guard.py``
enforces that with an AST scan. The startup check itself stays loud —
nothing here catches ``EmbeddingDimMismatch`` or weakens it.
"""

from __future__ import annotations

import contextlib
import inspect
import os
from types import SimpleNamespace
from typing import Any

from mnemos.core.config import FLEET_EMBEDDING_DIM

DIM_ENV = "MNEMOS_EMBEDDING_DIM"

# The first suite to open a fresh shared database sets the width for every suite.
DEFAULT_LOCAL_DIM = FLEET_EMBEDDING_DIM

#: The per-backend environment shortcut that both SELECTS the backend and
#: supplies its DSN when the settings are built (the lifecycle reads
#: ``ORACLE_DSN`` / ``DB2_DSN`` for exactly that). Every other engine is
#: selected through the ``MNEMOS_DATABASE_DSN`` scheme, so it needs no
#: shortcut of its own.
SELECT_ENV_BY_BACKEND = {
    "oracle": "ORACLE_DSN",
    "db2": "DB2_DSN",
}


def selection_extra_env(name: str, dsn: str) -> dict[str, str] | None:
    """The ``extra_env`` that keeps a live build on the engine ``name`` selects.

    Oracle and Db2 select their backend through the ``ORACLE_DSN`` /
    ``DB2_DSN`` shortcut, which also supplies the DSN — setting it beside
    ``MNEMOS_DATABASE_DSN`` keeps the arm on its own engine even when a
    settings memo is already built. Every other engine selects through the
    ``MNEMOS_DATABASE_DSN`` scheme and needs no extra variable (``None``).
    """
    shortcut = SELECT_ENV_BY_BACKEND.get(name)
    return {shortcut: dsn} if shortcut else None


#: The engines :func:`read_provisioned_width` knows: the live engines the
#: contract suites run against. Each has one PRODUCT reader in
#: ``mnemos.persistence.schema``.
_READERS = ("postgres", "mysql", "mariadb", "oracle", "db2")


async def read_provisioned_width(engine: str, pool: Any) -> int | None:
    """The provisioned embedding width of ``pool``'s engine, or ``None``.

    Reads the live column with the PRODUCT reader for ``engine`` (one of
    ``postgres``, ``mysql``, ``mariadb``, ``oracle``, ``db2``) through a
    freshly acquired connection, so the width a fixture mirrors into its
    settings is the width the loud startup check will compare against.
    MariaDB reads the SAME target its backend's startup check inspects
    (the ``memory_embeddings`` join table, via the backend class's
    ``_embedding_column_target``), never ``memories``. ``None`` means "no
    vector column or the width is unreadable" — never a guess. A reader
    that raises answers ``None`` too: a fixture probe must never fail a
    suite on its own.
    """
    from mnemos.persistence import schema

    try:
        if engine == "postgres":
            async with pool.acquire() as conn:
                return await schema.read_postgres_embedding_column_dim(conn)
        if engine in ("mysql", "mariadb"):
            if engine == "mysql":
                from mnemos.persistence.mysql import MysqlBackend

                cls = MysqlBackend
            else:
                from mnemos.persistence.mariadb import MariadbBackend

                cls = MariadbBackend
            table, column = cls._embedding_column_target
            async with pool.acquire() as conn:
                return await schema.read_mysql_embedding_column_dim(conn, table, column)
        if engine == "oracle":
            async with pool.acquire() as conn:
                return await schema.read_oracle_embedding_column_dim(conn)
        if engine == "db2":
            async with pool.acquire() as conn:
                return await schema.read_db2_embedding_column_dim(conn)
    except Exception:  # noqa: BLE001 — probe must never fail the fixture
        return None
    raise AssertionError(f"unknown engine {engine!r}: expected one of {_READERS}")


async def provisioned_embedding_width(backend: Any) -> int | None:
    """The live width of ``backend``'s embedding column, or ``None``.

    Reads through the backend facade's ``embedding_column_dim`` exposure
    (every shipped backend — sqlite, postgres, mysql, mariadb, oracle,
    db2 — implements it on top of the PRODUCT catalog readers
    ``mnemos.persistence.schema.read_*_embedding_column_dim``), called
    WITHOUT a transaction so the facade acquires its own connection. A
    facade without the method, a backend that is not open, a missing
    table/column, an unreadable catalog or a driver error all answer
    ``None`` — never a guess. A fixture probe must never fail a suite on
    its own; the startup check remains the single loud authority on a
    real mismatch.
    """
    try:
        width = await backend.embedding_column_dim()
    except Exception:  # noqa: BLE001 — probe must never fail the fixture
        return None
    if width is None:
        return None
    try:
        return int(width)
    except (TypeError, ValueError):
        return None


async def _probe_width_via_settings(name: str, dsn: str) -> int | None:
    """Build the engine's backend with an UNCONSTRAINED width and read its column.

    The startup check compares the configured width against the live
    column and refuses on disagreement, so a probe cannot simply build
    with a pinned width. Instead it builds with whatever width the
    environment resolves and reads the column through the facade's ABC
    method — the same reader the startup check uses. The build either
    succeeds (the column is readable and matches) or raises
    ``EmbeddingDimMismatch`` (the column exists and disagrees); the
    mismatch's own ``column_dim`` attribute carries the provisioned
    width, so the probe recovers it from the exception instead of
    treating the refusal as a failure.

    ``name`` selects the per-backend environment shortcut (``ORACLE_DSN``
    / ``DB2_DSN``) the same way :func:`build_live_backend` does.
    """
    import mnemos.core.config as config
    import mnemos.core.lifecycle as lifecycle
    from mnemos.persistence.schema import EmbeddingDimMismatch

    prior_dsn = os.environ.get("MNEMOS_DATABASE_DSN")
    shortcut = SELECT_ENV_BY_BACKEND.get(name)
    prior_shortcut = os.environ.get(shortcut) if shortcut else None
    config._settings = None
    try:
        os.environ["MNEMOS_DATABASE_DSN"] = dsn
        if shortcut:
            os.environ[shortcut] = dsn
        with no_embedder():
            _, backend = await lifecycle.build_configured_persistence_backend(config.get_settings())
    except EmbeddingDimMismatch as exc:
        # The loud check fired: the column exists and disagrees with the
        # resolved width. Its ``column_dim`` IS the provisioned width.
        return exc.column_dim
    except Exception:  # noqa: BLE001 — a probe that cannot build answers None
        return None
    finally:
        if prior_dsn is None:
            os.environ.pop("MNEMOS_DATABASE_DSN", None)
        else:
            os.environ["MNEMOS_DATABASE_DSN"] = prior_dsn
        if shortcut is not None:
            if prior_shortcut is None:
                os.environ.pop(shortcut, None)
            else:
                os.environ[shortcut] = prior_shortcut
        config._settings = None
    try:
        return await provisioned_embedding_width(backend)
    finally:
        close = getattr(backend, "close", None)
        if close is not None:
            result = close()
            if inspect.isawaitable(result):
                await result


@contextlib.contextmanager
def configured_embedding_dim(width: int | None):
    """Set ``MNEMOS_EMBEDDING_DIM`` to ``width`` for the duration, then restore.

    ``width=None`` (no vector column, or the width is unreadable) leaves
    the caller's own value untouched. The previous value is restored in
    ``finally``, whether the body raised or not.
    """
    prior = os.environ.get(DIM_ENV)
    if width is not None:
        os.environ[DIM_ENV] = str(width)
    try:
        yield
    finally:
        if prior is None:
            os.environ.pop(DIM_ENV, None)
        else:
            os.environ[DIM_ENV] = prior


@contextlib.contextmanager
def no_embedder():
    """Open a shared test database without an embedding model of this node.

    The suites leave vectors of made-up models, or of none, in it. A server
    that has a model refuses such a store.
    """
    # An empty file path explicitly disables the local producer. Even an
    # unreachable HTTP endpoint has a default model with a fixed width.
    overrides = {
        "MNEMOS_EMBED_BACKEND": "llamacpp",
        "MNEMOS_EMBED_MODEL_PATH": "",
        "MNEMOS_EMBED_MODEL": "",
        "MNEMOS_EMBED_SPACE_MODEL": "",
        "MNEMOS_EMBED_HTTP_MODEL": "",
        "MNEMOS_EMBED_HTTP_URL": "",
    }
    prior = {name: os.environ.get(name) for name in overrides}
    os.environ.update(overrides)
    try:
        yield
    finally:
        for name, value in prior.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def provisioned_settings(width: int | None = None, **extra: Any) -> Any:
    """A settings shape mirroring ``width`` into ``database.embedding_dim``.

    Used by fixtures that build a backend directly from a pool factory
    (``SimpleNamespace(database=SimpleNamespace(embedding_dim=...))``):
    the mirrored width is what the backend's own startup check compares
    against the live column, so mirroring the provisioned width keeps the
    two in agreement. ``extra`` names additional settings attributes the
    suite already passes (``db2_dialect="compat"`` and friends). Only a
    ``None`` width (no readable width) falls back to the local default —
    an engine with no vector column has nothing to disagree with; ``0``
    is a width like any other and is mirrored verbatim.
    """
    return SimpleNamespace(
        database=SimpleNamespace(
            embedding_dim=int(width) if width is not None else DEFAULT_LOCAL_DIM,
            **extra,
        )
    )


async def live_settings(engine: str, pool: Any, *, default: int = FLEET_EMBEDDING_DIM, **extra: Any) -> Any:
    """Settings for a backend built on ``pool`` against a shared live database.

    The width is the one the live column already has, whichever suite
    provisioned the database first. ``default`` is used only when there is no
    readable vector column yet, which is when this build provisions it.
    """
    width = await read_provisioned_width(engine, pool)
    return provisioned_settings(default if width is None else width, **extra)


async def build_live_backend(
    name: str,
    dsn: str,
    *,
    width: int | None = None,
    extra_env: dict[str, str] | None = None,
) -> Any:
    """Build a live backend through the canonical lifecycle factory.

    ``MNEMOS_EMBEDDING_DIM`` is pinned to ``width`` (when not ``None``)
    for the build only, and the process environment is restored in
    ``finally`` — the same shape the fixtures hand-rolled before, but
    without the pinned literal and with the provisioned width instead.
    When ``width`` is ``None`` the provisioned width is PROBED first
    (:func:`_probe_width_via_settings`), so a factory build never runs
    against a column whose width the environment disagrees with — the
    loud startup check stays in charge, and the fixture simply answers
    what the column was provisioned at. The DSN is selected through
    ``MNEMOS_DATABASE_DSN`` and the per-backend selection shortcuts: for
    Oracle and Db2 the ``ORACLE_DSN`` / ``DB2_DSN`` shortcut (which also
    supplies their DSN) is applied automatically from ``name`` — the same
    mapping the width probe uses, so the probe and the build can never
    disagree about the engine — unless ``extra_env`` already names that
    variable, in which case the caller's value wins.
    """
    import mnemos.core.config as config
    import mnemos.core.lifecycle as lifecycle

    if width is None:
        width = await _probe_width_via_settings(name, dsn)
    env = dict(extra_env or {})
    shortcut = SELECT_ENV_BY_BACKEND.get(name)
    if shortcut and shortcut not in env:
        env[shortcut] = dsn
    prior_dsn = os.environ.get("MNEMOS_DATABASE_DSN")
    prior_extra = {key: os.environ.get(key) for key in env}
    config._settings = None
    try:
        with configured_embedding_dim(width), no_embedder():
            os.environ["MNEMOS_DATABASE_DSN"] = dsn
            for key, value in env.items():
                os.environ[key] = value
            _, backend = await lifecycle.build_configured_persistence_backend(config.get_settings())
    finally:
        if prior_dsn is None:
            os.environ.pop("MNEMOS_DATABASE_DSN", None)
        else:
            os.environ["MNEMOS_DATABASE_DSN"] = prior_dsn
        for key, value in prior_extra.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        config._settings = None
    return backend
