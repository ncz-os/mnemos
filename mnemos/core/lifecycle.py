"""Shared globals, lifespan, and DB/cache helpers for MNEMOS API."""

import importlib
import ipaddress
import json
import logging
import os
import sys

from collections.abc import Callable
from dataclasses import dataclass
from contextlib import asynccontextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any, Optional, Protocol
from urllib.parse import urlparse

import asyncpg
from fastapi import HTTPException

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
from mnemos.core.config import (
    PG_CONFIG,
    db2_dsn_env,
    get_settings,
    load_toml_config,
    oracle_dsn_env,
    required_capabilities_env,
)
from mnemos.persistence.pool import PoolManager
from mnemos.core.replica_mode import replica_mode_enabled

# Redis is not a runtime dependency. The optional aioredis cache this shim
# existed for was never read by anything and has been removed; rate limiting
# defaults to memory:// and can be pointed at any limits-supported store via
# RATE_LIMIT_STORAGE_URI when a shared counter is needed (multi-worker or
# multi-node). Nothing here imports redis.
logger = logging.getLogger(__name__)
_SEARCH_FILTER_COLUMNS = ("category", "subcategory", "source_provider", "source_model", "source_agent", "namespace")
_SEARCH_FILTER_COLUMN_ALLOWLIST = frozenset(_SEARCH_FILTER_COLUMNS)


def _search_filter_pairs(category, subcategory, source_provider, source_model, source_agent, namespace):
    """Bind search filter values to their fixed, allowlisted column names.

    The columns come only from ``_SEARCH_FILTER_COLUMNS`` — never from caller
    input — and the values are bound as parameters, never interpolated. Using
    explicit ``zip(..., strict=True)`` makes a column/value length mismatch
    raise instead of silently dropping a filter clause.
    """
    values = (category, subcategory, source_provider, source_model, source_agent, namespace)
    return list(zip(_SEARCH_FILTER_COLUMNS, values, strict=True))


class PersistenceBackend(Protocol):
    @property
    def capabilities(self) -> set[str]: ...

    async def close(self) -> None: ...


# Background task registries — keep finite webhook sends out of the cancel-first
# worker pool so graceful shutdown can let them finalize their leases.
_background_tasks: set = set()
_worker_tasks: set = set()
_delivery_attempt_tasks: set = set()
_MAX_PENDING_DELIVERIES = get_settings().webhook.pending_limit
_WORKER_SHUTDOWN_CANCEL_SECONDS = get_settings().runtime.worker_shutdown_cancel_seconds
_FINAL_CANCEL_WAIT_SECONDS = 5.0


WEBHOOK_SHUTDOWN_DRAIN_SECONDS = float(get_settings().webhook.shutdown_drain_seconds)

# Worker health tracking
_worker_status: dict = {
    "distillation_worker": "idle",  # idle, healthy, error
    "deletion_request_worker": "idle",
    "hard_deletion_request_worker": "idle",
    "persephone_archival_worker": "idle",
    "audit_sealer_worker": "disabled",
    "last_heartbeat": None,
}


def _schedule_tracked(coro, registry: set):
    import asyncio as _asyncio

    task = _asyncio.create_task(coro)
    registry.add(task)
    task.add_done_callback(registry.discard)
    return task


def _schedule_background(coro):
    """Schedule a generic finite background task with lifecycle tracking."""
    return _schedule_tracked(coro, _background_tasks)


def _schedule_worker(coro):
    """Schedule a perpetual worker loop that shutdown cancels in phase 1."""
    return _schedule_tracked(coro, _worker_tasks)


def _schedule_delivery_attempt(coro):
    """Schedule a finite webhook send that graceful shutdown drains before cancel."""
    if len(_delivery_attempt_tasks) >= _MAX_PENDING_DELIVERIES:
        coro.close()
        return None
    return _schedule_tracked(coro, _delivery_attempt_tasks)


_auth_configurer = None
_provider_manifest_reloader = None
_lifespan_worker_factories: dict = {}


def register_auth_configurer(configurer) -> None:
    """Register the API-owned auth configurer without making core import API."""
    global _auth_configurer
    _auth_configurer = configurer


def register_provider_manifest_reloader(reloader) -> None:
    """Register the domain-owned provider manifest reload hook."""
    global _provider_manifest_reloader
    _provider_manifest_reloader = reloader


def register_lifespan_worker(name: str, factory, *, honor_worker_enabled: bool = False) -> None:
    """Register an app worker factory called with the lifecycle DB pool."""
    _lifespan_worker_factories[name] = (factory, honor_worker_enabled)


_post_db_startup_hooks: dict = {}
_lifespan_cleanup_hooks: dict = {}


def register_post_db_startup_hook(name: str, hook) -> None:
    """Register an awaitable startup hook to run AFTER the DB pool is up.

    The hook signature is ``async def hook(pool, settings) -> None``. It
    may use :func:`schedule_worker` to spawn additional perpetual loops
    (e.g. one consumer per federation peer). Errors raised by hooks are
    logged with the registered name and do NOT block startup — startup
    optionality is the contract for NATS-backed extensions.

    Idempotent on ``name`` — re-registering with the same name replaces
    the previous hook rather than appending. This matches
    :func:`register_lifespan_worker` semantics and prevents duplicate
    NATS consumers / webhook trigger loops if the api hook module is
    reloaded mid-process.

    Why this exists: lets api/webhook/federation/etc layers register
    their boot wiring against core/lifecycle without core needing to
    import those modules. Closes the import-linter "core does not
    import api/domain/db/webhooks/mcp/etc" contract that NATS slice 1-4
    work had broken with module-load-time federation + webhook imports
    inside the lifespan generator.
    """
    _post_db_startup_hooks[name] = hook


async def _run_post_db_startup_hooks(db_handle: Any, settings: Any) -> None:
    """Run registered post-DB hooks with the active backend handle.

    Replica mode: every registered post-DB hook launches a writing
    consumer loop (federation NATS consumers, webhook NATS trigger,
    PANTHEON routing audit consumer) via ``schedule_worker``. They run
    AFTER the lifespan worker-skip block, so they need their own gate —
    on a read-only standby the primary runs these consumers and the
    results arrive via WAL replay.
    """
    if db_handle is None:
        return
    if replica_mode_enabled():
        logger.info(
            "[REPLICA] post-DB startup hooks skipped (read-only standby): %s",
            ", ".join(_post_db_startup_hooks) or "(none registered)",
        )
        return
    for hook_name, hook in _post_db_startup_hooks.items():
        try:
            await hook(db_handle, settings)
        except Exception:
            logger.exception("[startup] %s hook failed", hook_name)


def register_lifespan_cleanup_hook(name: str, hook) -> None:
    """Register an awaitable shutdown hook by name.

    The hook signature is ``async def hook() -> None``. It runs during
    lifespan teardown after tracked tasks have drained and before the
    lifecycle-owned database and Redis clients are closed. Re-registering
    the same name replaces the previous hook to keep module reloads
    idempotent.
    """
    _lifespan_cleanup_hooks[name] = hook


def schedule_worker(coro):
    """Public alias for the perpetual-worker scheduler.

    Registered post-DB hooks (federation NATS consumers, webhook NATS
    triggers, etc.) need to spawn long-lived loops alongside what
    register_lifespan_worker covers. The underscore-prefixed
    _schedule_worker remains the in-module name; this public alias
    is the supported API for hooks living outside core.
    """
    return _schedule_worker(coro)


async def _run_distillation_worker(pool=None):
    """Compatibility shim for the registered distillation worker supervisor."""
    factory_entry = _lifespan_worker_factories.get("distillation_worker")
    if factory_entry is None:
        _worker_status["distillation_worker"] = "unavailable"
        return
    factory, _honor_worker_enabled = factory_entry
    await factory(pool)


async def _cancel_tracked_tasks(tasks: set, *, label: str, timeout: float) -> None:
    if not tasks:
        return

    import asyncio as _asyncio

    snapshot = list(tasks)
    logger.info(f"Cancelling {len(snapshot)} {label} task(s)…")
    for task in snapshot:
        task.cancel()

    done, pending = await _asyncio.wait(snapshot, timeout=timeout)
    if done:
        await _asyncio.gather(*done, return_exceptions=True)

    if pending:
        logger.warning(
            "%d %s task(s) did not stop within %.1fs; continuing shutdown",
            len(pending),
            label,
            timeout,
        )
        for task in pending:
            task.cancel()
        stopped, still_pending = await _asyncio.wait(pending, timeout=_FINAL_CANCEL_WAIT_SECONDS)
        if stopped:
            await _asyncio.gather(*stopped, return_exceptions=True)
        if still_pending:
            logger.error(
                "%d %s task(s) ignored cancellation for another %.1fs",
                len(still_pending),
                label,
                _FINAL_CANCEL_WAIT_SECONDS,
            )


async def _drain_delivery_attempt_tasks() -> None:
    if not _delivery_attempt_tasks:
        return

    import asyncio as _asyncio

    tasks = list(_delivery_attempt_tasks)
    logger.info(
        "Waiting up to %.1fs for %d webhook delivery attempt task(s) to finalize",
        WEBHOOK_SHUTDOWN_DRAIN_SECONDS,
        len(tasks),
    )
    done, pending = await _asyncio.wait(tasks, timeout=WEBHOOK_SHUTDOWN_DRAIN_SECONDS)
    if done:
        await _asyncio.gather(*done, return_exceptions=True)

    if pending:
        logger.error(
            "Cancelling %d webhook delivery attempt task(s) after %.1fs drain; "
            "these deliveries may replay on restart if the HTTP side effect already happened",
            len(pending),
            WEBHOOK_SHUTDOWN_DRAIN_SECONDS,
        )
        for task in pending:
            task.cancel()
        stopped, still_pending = await _asyncio.wait(pending, timeout=_FINAL_CANCEL_WAIT_SECONDS)
        if stopped:
            await _asyncio.gather(*stopped, return_exceptions=True)
        if still_pending:
            logger.error(
                "%d webhook delivery attempt task(s) ignored last-resort cancellation for %.1fs",
                len(still_pending),
                _FINAL_CANCEL_WAIT_SECONDS,
            )


# DB config sourced from config.PG_CONFIG (env > config.toml > defaults)

# Embeddings: mnemos/runtime/embedder.py.

# ── Singleton globals ────────────────────────────────────────────────────────
_pool: Optional[asyncpg.Pool] = None
_pool_manager: Optional[PoolManager] = None
_persistence_backend: PersistenceBackend | None = None
_cache: Optional[Any] = None
_rls_enabled: bool = False  # set from config at startup; read by handlers


def _build_postgres_backend(pool, settings):
    """Build the current persistence backend without a static core -> db edge."""
    return ENGINES["postgres"].backend_class()(pool, settings)


#: Whether opening a backend may create or upgrade its schema.
_provision_schema: ContextVar[bool] = ContextVar("mnemos_provision_schema", default=True)


async def _open_backend(backend) -> None:
    """Open ``backend``; only a provisioning caller creates or upgrades its schema."""
    if _provision_schema.get():
        await backend.open()
    else:
        await backend.open_existing()


async def _build_sqlite_backend(db_path, settings):
    """Build and open the SQLite persistence backend."""
    backend = ENGINES["sqlite"].backend_class()(db_path, settings)
    await _open_backend(backend)
    return backend


def _select_persistence_backend(settings) -> str:
    """Resolve which persistence backend the deployment runs on.

    Precedence (highest first):

    1. An explicitly configured DSN (``database.dsn`` / ``database.url``) —
       the scheme decides. A DSN with an UNKNOWN scheme is a configuration
       error, never a silent fall back to Postgres: falling back would
       connect to the wrong database and, for a credential-shaped DSN, leak
       it to a Postgres server.
    2. An explicitly configured backend name.
    3. The per-backend environment shortcuts ``ORACLE_DSN`` / ``DB2_DSN`` —
       these select the backend AND supply its DSN (see
       :func:`_oracle_dsn_from_settings` / :func:`_db2_dsn_from_settings`).
    4. An explicit Postgres connection config (host/port/database/user).
    5. The configured backend name (when it is not "auto").
    6. The DSN scheme, when the DSN was not explicitly configured.
    7. The profile default (sqlite on edge/dev, postgres otherwise).

    An explicit backend name that CONFLICTS with an explicitly configured
    DSN scheme logs a warning and the DSN wins, because the DSN names the
    server to actually connect to.
    """
    database_settings = getattr(settings, "database", None)
    if database_settings is None:
        return "postgres"
    explicit_database_fields = _explicit_fields(settings, "database")
    configured = getattr(database_settings, "backend", "auto").strip().lower()
    for field_name in ("dsn", "url"):
        database_url = getattr(database_settings, field_name, "").strip().lower()
        if database_url and field_name in explicit_database_fields:
            url_backend = _backend_from_database_url(database_url)
            if url_backend is None:
                if _is_libpq_keyword_dsn(database_url):
                    # libpq keyword/value form ("host=... dbname=...") has no
                    # scheme and is Postgres-only by definition.
                    url_backend = "postgres"
                else:
                    raise ValueError(
                        f"Unsupported database DSN scheme in {field_name!r}: {_dsn_scheme(database_url)!r}. "
                        "Expected one of postgres, postgresql, sqlite, oracle, db2, mysql, mariadb."
                    )
            if "backend" in explicit_database_fields and configured != "auto":
                explicit_backend = _normalize_backend_name(configured)
                if explicit_backend != url_backend:
                    logger.warning(
                        "Explicit persistence backend %r conflicts with the configured "
                        "database DSN scheme %r; using the DSN scheme %r.",
                        explicit_backend,
                        _dsn_scheme(database_url),
                        url_backend,
                    )
            return url_backend

    if "backend" in explicit_database_fields and configured != "auto":
        return _normalize_backend_name(configured)
    # Per-backend env var shortcuts: ORACLE_DSN / DB2_DSN override
    # explicit postgres connection defaults (host/port/user). The DSN
    # itself is read back through _oracle_dsn_from_settings /
    # _db2_dsn_from_settings, which fall back to these env vars.
    if oracle_dsn_env():
        return "oracle"
    if db2_dsn_env():
        return "db2"

    if _has_explicit_postgres_connection_config(settings):
        return "postgres"
    if configured != "auto":
        return _normalize_backend_name(configured)

    for field_name in ("dsn", "url"):
        database_url = getattr(database_settings, field_name, "").strip().lower()
        url_backend = _backend_from_database_url(database_url)
        if url_backend is not None:
            return url_backend

    profile = getattr(settings, "profile", getattr(getattr(settings, "server", None), "profile", "server"))
    if profile in {"edge", "dev"}:
        return "sqlite"
    return "postgres"


def _normalize_backend_name(configured: str) -> str:
    for spec in ENGINES.values():
        if configured == spec.name or configured in spec.aliases:
            return spec.name
    if configured == "auto":
        return "auto"
    raise ValueError(
        f"Unsupported persistence backend {configured!r}; expected postgres, sqlite, oracle, db2, mysql, mariadb, or auto"
    )


def _backend_from_database_url(database_url: str) -> str | None:
    scheme, separator, _ = database_url.partition(":")
    if separator:
        for spec in ENGINES.values():
            if scheme == spec.name or scheme in spec.scheme_aliases:
                return spec.name
    return None


def _dsn_scheme(database_url: str) -> str:
    """Return the URL scheme of a DSN without its credentials.

    Used in log lines and error messages: a DSN can carry a password, so
    only the scheme is ever logged.
    """
    scheme, separator, _rest = database_url.partition("://")
    if not separator:
        return "<no scheme>"
    return scheme


def _is_libpq_keyword_dsn(database_url: str) -> bool:
    """Return whether a DSN uses the libpq keyword/value form.

    ``host=localhost port=5432 dbname=mnemos`` is a valid asyncpg DSN and
    has no scheme. It is Postgres-only by definition, so it is not an
    "unknown scheme" error.
    """
    if "=" not in database_url:
        return False
    if "://" in database_url:
        return False
    first_token = database_url.split(None, 1)[0]
    return "=" in first_token and first_token.split("=", 1)[0].isidentifier()


def _parse_required_capabilities(raw: str) -> set[str]:
    return {part.strip().lower() for part in raw.replace(";", ",").split(",") if part.strip()}


def _log_and_validate_backend_capabilities(backend_type: str, backend: object) -> None:
    capabilities = set(getattr(backend, ENGINES[backend_type].capability_attribute, set()))
    logger.info(
        "%s persistence capabilities: %s",
        backend_type,
        ", ".join(sorted(capabilities)) if capabilities else "(none)",
    )
    required = _parse_required_capabilities(required_capabilities_env())
    missing = required - capabilities
    if missing:
        raise RuntimeError(
            f"Persistence backend {backend_type!r} missing required capabilities: {', '.join(sorted(missing))}"
        )


def _explicit_fields(settings, group: str) -> set[str]:
    explicit_fields = getattr(settings, "explicit_fields", None)
    if callable(explicit_fields):
        return explicit_fields(group)
    return set()


def _has_explicit_postgres_connection_config(settings) -> bool:
    explicit_database_fields = _explicit_fields(settings, "database")
    return bool(explicit_database_fields & {"host", "port", "database", "user"})


def _database_dsn_from_settings(settings) -> str:
    database_settings = getattr(settings, "database", None)
    if database_settings is None:
        return ""
    for field_name in ("dsn", "url"):
        database_url = getattr(database_settings, field_name, "").strip()
        if database_url.startswith(("postgres:", "postgresql:")) or "=" in database_url:
            return database_url
    return ""


def _oracle_dsn_from_settings(settings) -> str:
    """Return the Oracle DSN to connect with.

    The configured ``database.dsn`` / ``database.url`` wins when it carries
    an ``oracle://`` scheme. Otherwise the ``ORACLE_DSN`` environment
    shortcut is used: it also SELECTS the Oracle backend in
    :func:`_select_persistence_backend`, so the DSN has to be readable from
    the same place the selection is made from — otherwise the backend is
    chosen but startup fails with "no oracle:// DSN configured".
    """
    database_settings = getattr(settings, "database", None)
    if database_settings is not None:
        for field_name in ("dsn", "url"):
            database_url = getattr(database_settings, field_name, "").strip()
            if database_url.startswith(("oracle:", "oracle+oracledb:")):
                return database_url
    return oracle_dsn_env()


async def _build_oracle_backend(dsn, settings):
    """Build and open the Oracle persistence backend.

    Per Oracle eng review (O9 / R3): the ``backend.open()`` call after
    construction validates the production-posture knobs from
    ``create_oracle_pool`` (statement_cache_size, session_callback,
    NLS pinning, optional PDB switch) at startup rather than at first
    request. Mirrors the SQLite and Db2 startup contracts so all
    backends share the same factory shape.
    """
    return await _open_pooled_backend(ENGINES["oracle"], dsn, settings)


def _db2_dsn_from_settings(settings) -> str:
    """Return the IBM Db2 DSN to connect with.

    Mirrors :func:`_oracle_dsn_from_settings`: the configured
    ``database.dsn`` / ``database.url`` wins when it carries a ``db2://``
    scheme, otherwise the ``DB2_DSN`` environment shortcut is used — it is
    what selects the Db2 backend in :func:`_select_persistence_backend`.
    """
    database_settings = getattr(settings, "database", None)
    if database_settings is not None:
        for field_name in ("dsn", "url"):
            database_url = getattr(database_settings, field_name, "").strip()
            if database_url.startswith(("db2:", "ibm_db2:", "db2+ibm_db:")):
                return database_url
    return db2_dsn_env()


async def _build_db2_backend(dsn, settings):
    """Build and open the IBM Db2 persistence backend.

    Obeys ``MNEMOS_DB2_DIALECT``: ``compat`` (default) uses
    :class:`~mnemos.persistence.db2.Db2Backend` with cursor-layer
    Oracle→Db2 translation; ``native`` uses
    :class:`~mnemos.persistence.db2.Db2BackendNative` with pass-through
    cursors. Unknown values warn and fall back to ``compat``.

    ``backend.open()`` runs the ``DB2_VECTOR_INDEXING`` registry probe
    added in the prior Db2 hardening pass — this applies to both
    compat and native paths.
    """
    import logging as _build_logging

    _db2_log = _build_logging.getLogger(__name__)

    spec = ENGINES["db2"]
    db2_module = importlib.import_module(spec.module_path)
    min_size = PG_CONFIG.get("pool_min_size", 1)
    max_size = PG_CONFIG.get("pool_max_size", 8)

    dialect = getattr(settings.database, "db2_dialect", "compat")
    valid = {"compat", "native"}
    if dialect not in valid:
        _db2_log.warning(
            "MNEMOS_DB2_DIALECT=%r is not one of %s; falling back to 'compat'.",
            dialect,
            sorted(valid),
        )
        dialect = "compat"

    if dialect == "native":
        pool = await db2_module.create_db2_native_pool(dsn, min_size=min_size, max_size=max_size)
        backend = db2_module.Db2BackendNative(pool, settings)
    else:
        pool = await db2_module.create_db2_pool(dsn, min_size=min_size, max_size=max_size)
        backend = getattr(db2_module, spec.class_name)(pool, settings)

    await _open_backend(backend)
    return backend


def _mysql_dsn_from_settings(settings) -> str:
    database_settings = getattr(settings, "database", None)
    if database_settings is None:
        return ""
    for field_name in ("dsn", "url"):
        database_url = getattr(database_settings, field_name, "").strip()
        if database_url.startswith(("mysql:", "mysql+aiomysql:")):
            return database_url
    return ""


def _mariadb_dsn_from_settings(settings) -> str:
    database_settings = getattr(settings, "database", None)
    if database_settings is None:
        return ""
    for field_name in ("dsn", "url"):
        database_url = getattr(database_settings, field_name, "").strip()
        if database_url.startswith(("mariadb:", "mariadb+aiomysql:")):
            return database_url
    return ""


async def _build_mysql_backend(dsn: str, settings: Any):
    """Build and open the MySQL 9.0+ persistence backend."""
    return await _open_pooled_backend(ENGINES["mysql"], dsn, settings)


async def _build_mariadb_backend(dsn: str, settings: Any):
    """Build and open the MariaDB 11.7+ persistence backend."""
    return await _open_pooled_backend(ENGINES["mariadb"], dsn, settings)


async def open_existing_persistence_backend(
    settings: Any | None = None, *, adds_vectors: bool = False
) -> tuple[str, Any]:
    """Open the configured backend as it is: no schema is created or upgraded.

    ``adds_vectors`` is for work that embeds memories beside the stored
    vectors: it is held to the store's model like a start of the server.
    """
    token = _provision_schema.set(False)
    try:
        opened = await _build_backend(
            await settle_embedding_store(settings or get_settings(), maintenance=not adds_vectors)
        )
    finally:
        _provision_schema.reset(token)
    if adds_vectors:
        from mnemos.persistence.stored_width import require_inline_vectors_repaired

        try:
            await require_inline_vectors_repaired(opened[1])
        except BaseException:
            await _close_quietly(opened[1])
            raise
    return opened


async def settle_embedding_store(settings: Any, *, maintenance: bool = False) -> Any:
    """Keep an existing store on the vector width and the model it has; return the settings to use.

    The default model may change between releases. Without a configured width
    and model, a store that holds vectors decides both. A configured model is
    never replaced: one that the store's vectors do not come from is refused
    before the store is opened for use, and nothing in the store is changed.
    ``maintenance`` opens such a store all the same, for the commands that
    inspect or move it.
    """
    from mnemos.core import config

    if settings is not config.get_settings():
        return settings  # the caller's own settings, not this process's
    config.set_store_embedding_dim(None)
    settings = config.get_settings()
    problem = config.embed_model_choice_error(defer_implicit=True)
    if problem is not None:
        raise RuntimeError(problem)
    stated = config.explicit_embedding_dim()
    stored = await _stored_vectors(settings)
    # Opening PostgreSQL can select HTTP embedding by detecting a standby.
    if problem := config.embed_model_choice_error(defer_implicit=True):
        raise RuntimeError(problem)
    width = stated if stated is not None else stored.width
    held = stored.populated or stored.claim is not None
    # An empty vec0 table or a fixed Oracle or Db2 column still binds the
    # store. PostgreSQL and the MySQL family can resize unused columns.
    if stated is not None and not maintenance and (
        held or _select_persistence_backend(settings) in {"sqlite", "oracle", "db2"}
    ):
        stored.refuse_width(stated, "the configured width of this server")
    if stated is None and stored.width not in (None, settings.database.embedding_dim):
        logger.info("[EMBED] the store is %d dimensions wide; keeping that width", stored.width)
    # A claim binds the store when no memory in use holds a vector, too.
    space = _space_of_store(stored, width, maintenance=maintenance) if held else None
    config.set_store_embedding_dim(width, space)
    producer = config.embed_producer_model_env()
    settled = config.get_settings()
    if not maintenance:
        _refuse_contradiction(stored, width, space, producer, effective_width=settled.database.embedding_dim)
        if config.embed_local_model_is_implicit() and config.embed_space_model_env():
            if problem := config.embed_model_choice_error():
                raise RuntimeError(problem)
    config.note_database_width(width or getattr(settled.database, "embedding_dim", None))
    if not maintenance and config.embed_local_model_selected():
        from mnemos.runtime.embedder import verify_gguf_space

        await verify_gguf_space(space, required_width=settled.database.embedding_dim)
    return settled


def _refuse_contradiction(
    stored: Any, width: int | None, space: str | None, producer: str | None, *, effective_width: int | None = None
) -> None:
    """Refuse a configured model or store pin that cannot agree with the store, before anything is written."""
    from mnemos.core import config
    from mnemos.core.embedding_identity import (
        can_have_width,
        known_width,
        space_satisfies,
        vector_space,
    )
    from mnemos.persistence.stored_width import StoredVectorsError

    if space is not None and producer is not None and not config.embed_producer_can_serve(producer, space):
        raise RuntimeError(_other_model(vector_space(producer), stored))
    pin = config.embed_space_model_env()
    pinned = vector_space(pin)
    spaces = stored.store_spaces
    if pinned is not None and spaces and not any(space_satisfies(item, pinned) for item in spaces):
        raise RuntimeError(_other_model(pinned, stored))
    if (
        width is None
        and producer is not None
        and producer.lower().endswith(".cix")
        and known_width(producer) is None
        and config.explicit_embedding_dim() is None
    ):
        raise StoredVectorsError(
            f"the width of the compiled model {vector_space(producer)} is not known; set MNEMOS_EMBEDDING_DIM "
            "to the number of dimensions it returns. Nothing was changed"
        )
    width = effective_width if effective_width is not None else width
    if width is None:
        return
    if pinned is not None and not can_have_width(pin, width):
        raise StoredVectorsError(f"MNEMOS_EMBED_SPACE_MODEL={pinned} does not support the database width of {width}")
    if space is not None and not can_have_width(space, width):
        raise StoredVectorsError(f"the recorded model {space} does not support the database width of {width}")
    fits = can_have_width(producer, width) if config.embed_uses_http() else known_width(producer) in (None, width)
    if not fits:
        wide = f"this store is {width} wide" if stored.width is not None else f"the configured width is {width}"
        raise StoredVectorsError(
            f"the embedding model {vector_space(producer)} produces {known_width(producer)} dimensions and "
            f"{wide}; nothing was changed. Name the model of this store "
            "(MNEMOS_EMBED_MODEL, or MNEMOS_EMBED_HTTP_MODEL for an endpoint), or create a new store "
            "(docs/EMBEDDING_MODEL.md)"
        )


def _other_model(space: str | None, stored: Any) -> str:
    return (
        f"the configured embedding model is {space} but the vectors of this store come from "
        f"{stored.model_names()}; nothing was changed. Configure that model, or move the store with "
        "`mnemos db reembed` (docs/EMBEDDING_MODEL.md)"
    )


def _space_of_store(stored: Any, width: int | None, *, maintenance: bool) -> str | None:
    """The recorded space this store is used with, or ``None`` when its vectors name no model.

    Raises when the store's model is not the configured one, or when nothing
    says which model it is.
    """
    from mnemos.core import config
    from mnemos.core.embedding_identity import vector_space
    from mnemos.core.embedding_presets import NOMIC, PRESETS, preset_of_width

    default = config.embed_model_is_default()
    spaces = stored.store_spaces
    if not spaces:
        # Vectors of a version that kept no records. Those versions ran one
        # model by default, the nomic file; any other model had to be named.
        if not maintenance and not config.embed_historical_producer_known(width):
            preset = next((item for item in PRESETS if item.width == width and item != NOMIC), None)
            named = f"MNEMOS_EMBED_MODEL={preset.name} if it was {preset.name}, otherwise " if preset else ""
            raise RuntimeError(
                f"this store holds {width}-dimensional vectors that do not say which model produced them, and "
                f"these settings do not establish it. Name it: {named}the settings of the model that was in use "
                "(for example MNEMOS_EMBED_MODEL, MNEMOS_EMBED_BACKEND with its model setting, or "
                "MNEMOS_EMBED_HTTP_MODEL) (docs/EMBEDDING_MODEL.md). Nothing was changed"
            )
        return None
    implicit = default or (config.embed_space_model_env() and config.embed_local_model_is_implicit())
    if implicit:
        named = [item.name for item in PRESETS if item.name in spaces]
        if len(named) == 1:
            return named[0]
    if maintenance:
        return None  # the commands name their model, and compare it with the store themselves
    producer = config.embed_producer_model_env()
    if implicit and producer is not None and (preset := preset_of_width(width)) is not None:
        producer = preset.name
    if producer is None:
        return spaces[0] if len(spaces) == 1 else None
    shared = [space for space in spaces if config.embed_producer_can_serve(producer, space)]
    exact = vector_space(producer)
    if "@" in str(exact) and exact not in spaces and not config.embed_space_model_env():
        raise RuntimeError(_other_model(exact, stored))
    if shared:
        return exact if exact in shared else shared[0] if len(shared) == 1 else None
    raise RuntimeError(_other_model(exact, stored))


async def _stored_vectors(settings: Any) -> Any:
    """What the configured store holds, read without creating or upgrading it."""
    from mnemos.persistence.stored_width import StoredVectors, read_stored_vectors

    if _select_persistence_backend(settings) == "sqlite" and not Path(_sqlite_path_from_settings(settings)).is_file():
        return StoredVectors()  # a new store
    token = _provision_schema.set(False)
    try:
        _, backend = await _build_backend(settings)
    finally:
        _provision_schema.reset(token)
    try:
        return await read_stored_vectors(backend)
    finally:
        await _close_quietly(backend)


async def build_configured_persistence_backend(settings: Any | None = None) -> tuple[str, Any]:
    """Open the configured persistence backend without starting the API lifespan."""
    return await _build_backend(await settle_embedding_store(settings or get_settings()))


async def _build_backend(settings: Any) -> tuple[str, Any]:
    backend_type = _select_persistence_backend(settings)
    spec = ENGINES[backend_type]
    connection = spec.connection(settings)
    if spec.name != "postgres":
        return backend_type, await spec.build(connection, settings)

    raw_pool = await _create_postgres_pool(connection)
    from mnemos.persistence.pool import wrap_pool_with_timeout

    backend = spec.build(wrap_pool_with_timeout(raw_pool), settings)
    try:
        await _open_backend(backend)
    except BaseException:
        await _close_quietly(backend)
        raise
    return backend_type, backend


async def _create_postgres_pool(database_dsn):
    pool_kwargs = {
        "min_size": PG_CONFIG["pool_min_size"],
        "max_size": PG_CONFIG["pool_max_size"],
    }
    if database_dsn:
        return await asyncpg.create_pool(database_dsn, **pool_kwargs)
    return await asyncpg.create_pool(
        user=PG_CONFIG["user"],
        password=PG_CONFIG["password"],
        database=PG_CONFIG["database"],
        host=PG_CONFIG["host"],
        port=PG_CONFIG["port"],
        **pool_kwargs,
    )


def _sqlite_path_from_settings(settings):
    database_settings = getattr(settings, "database", None)
    database_urls = []
    if database_settings is not None:
        database_urls = [
            getattr(database_settings, "dsn", "").strip(),
            getattr(database_settings, "url", "").strip(),
        ]
    for database_url in database_urls:
        if not database_url.startswith("sqlite:"):
            continue
        parsed = urlparse(database_url)
        if parsed.path in {"", "/:memory:"}:
            return parsed.netloc or ":memory:"
        return parsed.path
    return Path(getattr(database_settings, "sqlite_path", "~/.mnemos/mnemos.db")).expanduser()


@dataclass(frozen=True)
class EngineSpec:
    name: str
    label: str
    aliases: tuple[str, ...]
    scheme_aliases: tuple[str, ...]
    module_path: str
    class_name: str
    read_connection: Callable
    missing_dsn: str | None
    migration_dir: str
    build: Callable
    capability_attribute: str = "capabilities"

    def backend_class(self):
        return getattr(importlib.import_module(self.module_path), self.class_name)

    def connection(self, settings):
        value = self.read_connection(settings)
        if self.missing_dsn and not value:
            raise RuntimeError(self.missing_dsn)
        return value


async def _open_pooled_backend(spec, dsn, settings):
    module = importlib.import_module(spec.module_path)
    create_pool = getattr(module, f"create_{spec.name}_pool")
    pool = await create_pool(
        dsn,
        min_size=PG_CONFIG.get("pool_min_size", 1),
        max_size=PG_CONFIG.get("pool_max_size", 8),
        settings=settings,
    )
    backend = getattr(module, spec.class_name)(pool, settings)
    try:
        await _open_backend(backend)
    except BaseException:
        # A refused open must not leave the pool behind: its connections can
        # still hold an open transaction, and the metadata lock of that
        # transaction blocks the schema statements of the next open.
        await _close_quietly(backend)
        raise
    return backend


async def _close_quietly(backend) -> None:
    try:
        await backend.close()
    except Exception:  # noqa: BLE001 - the open failure is the error to report
        logger.warning("closing the backend failed", exc_info=True)


ENGINES = {
    spec.name: spec
    for spec in (
        EngineSpec(
            "postgres",
            "Postgres",
            ("postgresql", "pg"),
            ("postgresql",),
            "mnemos.persistence.postgres",
            "PostgresBackend",
            _database_dsn_from_settings,
            None,
            "migrations",
            lambda connection, settings: _build_postgres_backend(connection, settings),
        ),
        EngineSpec(
            "sqlite",
            "SQLite",
            ("sqlite3",),
            (),
            "mnemos.persistence.sqlite",
            "SqliteBackend",
            _sqlite_path_from_settings,
            None,
            "migrations_sqlite",
            lambda connection, settings: _build_sqlite_backend(connection, settings),
        ),
        EngineSpec(
            "oracle",
            "Oracle",
            ("oracledb", "oracle+oracledb"),
            ("oracle+oracledb",),
            "mnemos.persistence.oracle",
            "OracleBackend",
            _oracle_dsn_from_settings,
            "Oracle backend selected but no oracle:// DSN configured. Set MNEMOS_DATABASE_DSN=oracle://user:pass@host:port/service",
            "migrations_oracle",
            lambda connection, settings: _build_oracle_backend(connection, settings),
        ),
        EngineSpec(
            "db2",
            "Db2",
            ("ibm_db2", "ibmdb2", "db2+ibm_db"),
            ("ibm_db2", "db2+ibm_db"),
            "mnemos.persistence.db2",
            "Db2Backend",
            _db2_dsn_from_settings,
            "Db2 backend selected but no db2:// DSN configured. Set MNEMOS_DATABASE_DSN=db2://user:pass@host:port/database",
            "migrations_db2",
            lambda connection, settings: _build_db2_backend(connection, settings),
        ),
        EngineSpec(
            "mysql",
            "MySQL",
            ("mysql+aiomysql",),
            ("mysql+aiomysql",),
            "mnemos.persistence.mysql",
            "MysqlBackend",
            _mysql_dsn_from_settings,
            "MySQL backend selected but no mysql:// DSN configured. Set MNEMOS_DATABASE_DSN=mysql://user:pass@host:3306/mnemos",
            "migrations_mysql",
            lambda connection, settings: _build_mysql_backend(connection, settings),
        ),
        EngineSpec(
            "mariadb",
            "MariaDB",
            ("mariadb+aiomysql",),
            ("mariadb+aiomysql",),
            "mnemos.persistence.mariadb",
            "MariadbBackend",
            _mariadb_dsn_from_settings,
            "MariaDB backend selected but no mariadb:// DSN configured. Set MNEMOS_DATABASE_DSN=mariadb://user:pass@host:3306/mnemos",
            "migrations_mariadb",
            lambda connection, settings: _build_mariadb_backend(connection, settings),
        ),
    )
}


def _load_config() -> dict:
    """Load config.toml from standard locations. Returns empty dict if not found.

    Delegates to the settings loader instead of keeping a second candidate
    list here: the old copy knew only ``<repo>/config.toml`` and
    ``/etc/mnemos/config.toml``, so a deployment pointed at a config with
    ``MNEMOS_CONFIG_PATH`` silently read no file at all and ``[multiuser]
    rls_enabled`` stayed at its default. One reader, one answer.
    """
    return load_toml_config()


def _configured_federation_peer_urls() -> list[str]:
    raw = get_settings().federation.peers.strip()
    if not raw:
        return []

    try:
        decoded = json.loads(raw)
    except json.JSONDecodeError:
        decoded = None

    if isinstance(decoded, list):
        urls: list[str] = []
        for item in decoded:
            if isinstance(item, str):
                urls.append(item.strip())
            elif isinstance(item, dict):
                url = item.get("base_url") or item.get("url")
                if isinstance(url, str):
                    urls.append(url.strip())
        return [url for url in urls if url]

    urls = []
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        if "=" in token:
            token = token.split("=", 1)[1].strip()
        urls.append(token)
    return urls


def _peer_url_looks_same_lan(url: str) -> bool:
    parsed = urlparse(url if "://" in url else f"//{url}")
    hostname = parsed.hostname
    if not hostname:
        return False
    if hostname.lower() == "localhost":
        return True
    try:
        peer_ip = ipaddress.ip_address(hostname)
    except ValueError:
        return False
    return peer_ip.is_private or peer_ip.is_loopback or peer_ip.is_link_local


def _warn_if_multi_worker_without_redis(settings) -> None:
    """Warn when multiple workers are configured without a shared state backend."""
    workers = getattr(getattr(settings, "server", None), "workers", 1)
    if workers > 1:
        storage_uri = getattr(getattr(settings, "rate_limit", None), "storage_uri", "")
        is_redis = storage_uri.startswith("redis://") if storage_uri else False
        if not is_redis:
            logger.warning(
                "multi-worker without Redis will produce drift: "
                "rate limit and circuit breaker state will not be shared across workers"
            )


async def _log_federation_startup_guidance(pool: asyncpg.Pool | None) -> None:
    configured_peer_urls = _configured_federation_peer_urls()
    db_peer_urls: list[str] = []
    if pool is not None:
        try:
            async with pool.acquire() as conn:
                rows = await conn.fetch("SELECT base_url FROM federation_peers WHERE enabled")
            db_peer_urls = [row["base_url"] for row in rows if row["base_url"]]
        except Exception as exc:
            logger.debug("federation startup guidance skipped DB peer scan: %s", exc)

    if get_settings().federation.enabled and not configured_peer_urls and not db_peer_urls:
        logger.info("federation enabled but no peers configured — federation pulls and exports are inactive.")

    for peer_url in [*configured_peer_urls, *db_peer_urls]:
        if _peer_url_looks_same_lan(peer_url):
            logger.warning(
                "federation peer %s appears to be same-LAN; for single-site HA, "
                "Postgres streaming replication is faster and simpler — see DEPLOYMENT.md",
                peer_url,
            )


async def _check_embedding_records(backend: Any) -> None:
    """Complete older embedding-model records, then report vectors of mixed or unknown origin."""
    try:
        while True:
            async with backend.transactional() as tx:
                if not await backend.memories.complete_embedding_records(tx):
                    break
        # A store written before the claim was kept takes it from its vectors in use.
        async with backend.transactional() as tx:
            await backend.memories.adopt_embedding_claim(tx)
        async with backend.transactional() as tx:
            summary = await backend.memories.embedding_space_summary(tx)
    except Exception:
        logger.warning("[EMBED] could not check which models the stored vectors come from", exc_info=True)
        return
    spaces = sorted({str(item["vector_space"]) for item in summary["spaces"]})
    if len(spaces) > 1:
        logger.warning(
            "[EMBED] the store holds vectors of %d models (%s); a search compares only its own model's. "
            "See `mnemos db embedding-models`.",
            len(spaces),
            ", ".join(spaces),
        )
    if summary["without_model"]:
        logger.warning(
            "[EMBED] %d stored vector(s) have no recorded model. State it with "
            "`mnemos db attribute-embeddings --model NAME` once you know it.",
            summary["without_model"],
        )


# ── App lifespan ─────────────────────────────────────────────────────────────


@asynccontextmanager
async def lifespan(app):
    """Release acquired resources on every exit path."""
    try:
        async with _lifespan_resources(app):
            yield
    finally:
        await _shutdown_resources(app)


@asynccontextmanager
async def _lifespan_resources(app):
    """FastAPI lifespan: initialize and teardown DB pool, Redis, and workers."""
    global _pool, _pool_manager, _persistence_backend, _cache, _rls_enabled, _worker_status

    # Before anything is initialized or any port is served: refuse to come up as
    # an unauthenticated, network-reachable API. `mnemos serve` validates its own
    # bind and records it; a direct uvicorn/gunicorn launch (which is how the
    # published images start) leaves no record, so the bind is treated as
    # reachable and the check fails closed.
    from mnemos.core import network_guard

    _bind_refusal = network_guard.refusal_reason(network_guard.validated_bind_host(), "the MNEMOS API")
    if _bind_refusal is not None:
        raise RuntimeError(_bind_refusal)

    logger.info("Starting MNEMOS API Server v3.0.0 (gateway + sessions + DAG + workers)")

    config = _load_config()
    settings = await settle_embedding_store(get_settings())

    backend_type = _select_persistence_backend(settings)
    try:
        spec = ENGINES[backend_type]
        if spec.name != "postgres":
            if spec.name == "sqlite":
                _pool = None
                _pool_manager = None
            connection = spec.connection(settings)
            _pool = None
            _pool_manager = None
            _persistence_backend = await spec.build(connection, settings)
            app.state.pool = None
            app.state.pool_manager = None
            app.state.persistence_backend = _persistence_backend
            if spec.name == "sqlite":
                logger.info("SQLite persistence backend initialized (%s)", connection)
            else:
                logger.info(
                    "%s persistence backend initialized (pool min=%s max=%s)",
                    spec.label,
                    PG_CONFIG.get("pool_min_size"),
                    PG_CONFIG.get("pool_max_size"),
                )
        else:
            _raw_pool = await _create_postgres_pool(spec.connection(settings))
            # Wrap the raw asyncpg pool so direct ``_pool.acquire()``
            # call sites inherit the configured acquire timeout
            # uniformly. PoolManager already applies the timeout on
            # its ``.acquire()`` method; the wrap closes the gap for
            # the legacy paths that still acquire directly off the
            # lifecycle pool (the direct ``._pool`` access documented
            # in mnemos.persistence.pool's TimeoutPool docstring).
            # Recounted 2026-10-23 against master 0073bb49 with
            # ``grep -rc '_lc\\._pool' mnemos --include=*.py``
            # (outside mnemos/persistence/): 27 references (this
            # file's only contribution is this comment, phrased so it
            # does not match the pattern). The F-06 table in
            # docs/FEATURES_TO_BE_DONE.md, counted 2026-10-18, reads
            # 28. The count that doc tracks converges further under
            # F-06, so the number is stated there, not repeated in
            # code. See mnemos.persistence.pool.TimeoutPool docstring.
            from mnemos.persistence.pool import wrap_pool_with_timeout

            _pool = wrap_pool_with_timeout(_raw_pool)
            _pool_manager = PoolManager(_pool)
            _persistence_backend = spec.build(_pool, settings)
            await _persistence_backend.open()
            app.state.pool = _pool  # auth.py reads this via request.app.state.pool
            app.state.pool_manager = _pool_manager
            app.state.persistence_backend = _persistence_backend
            logger.info(
                f"asyncpg connection pool initialized "
                f"(min={PG_CONFIG['pool_min_size']}, max={PG_CONFIG['pool_max_size']})"
            )
            if replica_mode_enabled():
                logger.info(
                    "[REPLICA] Postgres hot-standby detected (pg_is_in_recovery=true): "
                    "serving READ-ONLY API — migrations skipped, mutations return 503"
                )
    except Exception as e:
        logger.error(f"Failed to initialize {backend_type} persistence backend: {e}", exc_info=True)
        raise

    _log_and_validate_backend_capabilities(backend_type, _persistence_backend)

    # Layered-install fail-fast (GRAEAE de8f4b2b): refuse to start if an enabled
    # feature layer (graeae/hive) needs a capability this backend lacks. See
    # docs/LAYERED_INSTALL.md. core is always supported; default flags = all on.
    from mnemos.persistence.base import assert_backend_supports_layers, backend_supported_layers

    _active_layers = set(settings.layers.active_layers)
    if settings.layers.strict_layers:
        assert_backend_supports_layers(_persistence_backend, _active_layers)
    else:
        # The layer flags default to on, so a backend that cannot serve one of
        # them (MySQL/MariaDB have no 'consultations' capability, which GRAEAE
        # requires) would otherwise fail EVERY start with the documented
        # configuration. strict_layers is the setting that asks for that hard
        # failure; without it, drop the unsupported layers loudly and serve what
        # the backend can actually do.
        _unsupported = _active_layers - backend_supported_layers(_persistence_backend)
        if _unsupported:
            logger.error(
                "persistence backend %r cannot serve enabled layer(s) %s; disabling them for "
                "this process. Those features will be unavailable. Choose a backend that "
                "implements them, or set MNEMOS_STRICT_LAYERS=1 to refuse startup instead.",
                type(_persistence_backend).__name__,
                sorted(_unsupported),
            )
            for _layer in _unsupported:
                _flag = f"enable_{_layer}"
                if hasattr(settings.layers, _flag):
                    object.__setattr__(settings.layers, _flag, False)

    # Configure auth (personal profile: auth.enabled=false -> no-op beyond singleton).
    if _auth_configurer is not None:
        _auth_configurer(None)

    # Refresh GRAEAE provider manifest from model_registry in the background
    # so startup doesn't block on per-provider HTTP probes (each can take up
    # to ~12s with httpx default timeouts; 8 providers × up to 6 candidates
    # would otherwise stall lifespan completion for several minutes on a slow
    # upstream and tie up a DB connection the whole time). The engine starts
    # with the hardcoded _BUILTIN_PROVIDERS defaults and rotates as soon as
    # the background task lands. POST /admin/graeae/reload-providers is also
    # available for on-demand refresh (and is what the daily systemd timer
    # uses after sync_provider_models.py finishes).
    #
    # Replica mode: this reload writes provider-manifest rows, so it is
    # skipped entirely on a read-only standby — the manifest is already
    # replicated from the primary via WAL.
    if _provider_manifest_reloader is not None and _pool is not None and not replica_mode_enabled():
        import asyncio as _asyncio_for_reload

        async def _bg_provider_manifest_reload():
            try:
                await _asyncio_for_reload.wait_for(
                    _provider_manifest_reloader(_pool),
                    timeout=120,
                )
            except _asyncio_for_reload.TimeoutError:
                logger.warning(
                    "[GRAEAE] background manifest reload exceeded 120s - "
                    "keeping built-in defaults; daily timer will retry",
                )
            except Exception as e:
                logger.warning(f"[GRAEAE] background manifest reload failed: {e}")

        _schedule_background(_bg_provider_manifest_reload())

    # RLS enforcement flag
    _rls_enabled = config.get("multiuser", {}).get("rls_enabled", False)
    if _rls_enabled:
        logger.info("Row Level Security: ENABLED (team/enterprise profile)")
    else:
        logger.info("Row Level Security: DISABLED (personal profile)")

    await _log_federation_startup_guidance(_pool)

    if _persistence_backend is not None:
        from functools import partial

        from mnemos.core.config import set_store_claim_reader
        from mnemos.persistence.stored_width import store_spaces_when_free

        set_store_claim_reader(partial(store_spaces_when_free, _persistence_backend))

    # Writes (record completion), so never on a read-only standby.
    if _persistence_backend is not None and not replica_mode_enabled():
        _schedule_background(_check_embedding_records(_persistence_backend))

        from mnemos.runtime.embed_model_fetch import provide_embedding_model

        _schedule_background(
            provide_embedding_model(_persistence_backend, validated_width=settings.database.embedding_dim)
        )

    # No Redis cache. This block used to open an aioredis connection, ping it,
    # and publish it as app.state.cache -- which nothing ever read. It was a
    # connection opened per boot for no consumer, and the only reason the
    # package needed redis at runtime.
    _cache = None
    app.state.cache = None

    # Start registered background workers. API owns registrations so core stays
    # below API/domain/webhook/worker packages in the dependency graph.
    #
    # Replica mode: every registered worker performs writes (compression
    # queue processing, deletion-request handling, archival, audit-chain
    # sealing, federation sync, etc.). On a read-only standby they are all
    # skipped — the primary runs them; this host only serves reads.
    worker_enabled = config.get("worker", {}).get("enabled", True)
    if not worker_enabled:
        _worker_status["distillation_worker"] = "disabled"
    scheduled_workers = 0
    worker_handle = _pool if _pool is not None else _persistence_backend
    if replica_mode_enabled():
        # Replica mode: every registered worker performs writes (compression
        # queue processing, deletion-request handling, archival, audit-chain
        # sealing, federation sync, etc.). On a read-only standby they are all
        # skipped — the primary runs them; this host only serves reads.
        # The flag is set unconditionally so health/stats report the skip
        # even when no worker factory is registered yet.
        for _worker_name in _lifespan_worker_factories:
            _worker_status[_worker_name] = "disabled"
        _worker_status["distillation_worker"] = "disabled"
        _worker_status["deletion_request_worker"] = "disabled"
        _worker_status["hard_deletion_request_worker"] = "disabled"
        _worker_status["persephone_archival_worker"] = "disabled"
        _worker_status["audit_sealer_worker"] = "disabled"
        logger.info("[REPLICA] background workers skipped (read-only standby)")
        worker_enabled = False
    if worker_handle is not None:
        for worker_name, (factory, honor_worker_enabled) in _lifespan_worker_factories.items():
            if replica_mode_enabled():
                # Replica mode: skip EVERY registered worker, including the
                # ones registered with honor_worker_enabled=False (persephone
                # archival, morpheus queued runs, webhook repair/delivery,
                # federation sync, federation local-embed). They all write;
                # the general worker switch alone only gates the honor=True
                # subset, which used to let the rest launch on a standby.
                logger.info("%s skipped (read-only standby)", worker_name)
                continue
            if _pool is None and worker_name not in {
                "deletion_request_worker",
                "hard_deletion_request_worker",
                "retention_worker",
                "persephone archival worker",
                "audit_sealer_worker",
            }:
                continue
            if honor_worker_enabled and not worker_enabled:
                logger.info("%s disabled", worker_name)
                if worker_name == "distillation_worker":
                    _worker_status["distillation_worker"] = "disabled"
                if worker_name == "deletion_request_worker":
                    _worker_status["deletion_request_worker"] = "disabled"
                if worker_name == "hard_deletion_request_worker":
                    _worker_status["hard_deletion_request_worker"] = "disabled"
                if worker_name == "audit_sealer_worker":
                    _worker_status["audit_sealer_worker"] = "disabled"
                    from mnemos.core.config import audit_chain_enabled_flag

                    if audit_chain_enabled_flag():
                        logger.warning(
                            "Audit chain writes are enabled but the audit sealer worker is disabled by the general worker switch"
                        )
                continue
            worker_coro = factory(worker_handle)
            if worker_coro is None:
                logger.info("%s disabled", worker_name)
                if worker_name == "distillation_worker":
                    _worker_status["distillation_worker"] = "disabled"
                if worker_name == "deletion_request_worker":
                    _worker_status["deletion_request_worker"] = "disabled"
                if worker_name == "hard_deletion_request_worker":
                    _worker_status["hard_deletion_request_worker"] = "disabled"
                continue
            logger.info("Launching %s", worker_name)
            _schedule_worker(worker_coro)
            scheduled_workers += 1
    if scheduled_workers:
        import asyncio as _asyncio

        await _asyncio.sleep(0.5)  # Give worker time to initialize
    elif not worker_enabled:
        logger.info("Background distillation worker disabled")
        _worker_status["distillation_worker"] = "disabled"

    # OAuth expired-session GC worker (v3.0.0, item 13: backend-neutral via OAuthRepository)
    #
    # Replica mode: this loop deletes expired sessions, so it is skipped on a
    # read-only standby — session GC runs on the primary and replicates.
    if _persistence_backend is not None and not replica_mode_enabled():
        import asyncio as _asyncio
        from datetime import datetime as _datetime, timedelta as _timedelta, timezone as _timezone

        from mnemos.persistence.base import OAUTH_CAPABILITY

        _oauth_repo = _persistence_backend.oauth
        if OAUTH_CAPABILITY not in _persistence_backend.capabilities:
            logger.info("OAuth persistence capability unavailable; oauth gc worker skipped")
        else:
            _expired_grace = _timedelta(days=7)
            _revoked_grace = _timedelta(days=30)

            async def _oauth_gc_loop():
                while True:
                    try:
                        await _asyncio.sleep(3600)  # hourly
                        now = _datetime.now(_timezone.utc)
                        async with _persistence_backend.transactional() as tx:
                            deleted = await _oauth_repo.gc_expired_sessions(
                                tx,
                                now=now,
                                expired_grace=_expired_grace,
                                revoked_grace=_revoked_grace,
                            )
                        if deleted:
                            logger.info(f"oauth gc: deleted {deleted} expired sessions")
                    except _asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception("oauth gc iteration failed")

            _schedule_worker(_oauth_gc_loop())

    # NATS JetStream connection (v4.2 MQ substrate). Optional — if
    # MNEMOS_NATS_URL is unset, this is a no-op. Failures are logged
    # and do NOT block startup; publishers fall back to silent skip.
    try:
        from mnemos.nats import connect_nats as _connect_nats

        await _connect_nats(settings.nats.url, settings.nats.token)
    except Exception:
        logger.exception("[NATS] startup hook failed; publishing disabled")

    # A new install with authentication on has no key to sign in with.
    if _persistence_backend is not None and not replica_mode_enabled():
        from mnemos.persistence.bootstrap_key import seed_bootstrap_api_key

        await seed_bootstrap_api_key(_persistence_backend, settings)

    # Post-DB startup hooks (federation NATS consumers, webhook NATS
    # triggers, etc.). Hooks register at API-layer boot time via
    # register_post_db_startup_hook so core/lifecycle does not need
    # to import federation / webhook modules at runtime. Postgres-era
    # hooks still receive the asyncpg pool; non-Postgres hooks receive
    # the active persistence backend.
    await _run_post_db_startup_hooks(_pool if _pool is not None else _persistence_backend, settings)

    yield


async def _shutdown_resources(app):
    """Close resources independently in dependency order."""
    global _persistence_backend, _pool, _pool_manager, _cache, _rls_enabled

    async def close_one(label, action):
        try:
            await action()
        except BaseException:
            logger.exception("[shutdown] %s cleanup failed", label)

    await close_one(
        "workers", lambda: _cancel_tracked_tasks(_worker_tasks, label="worker", timeout=_WORKER_SHUTDOWN_CANCEL_SECONDS)
    )
    await close_one("delivery", _drain_delivery_attempt_tasks)
    await close_one(
        "background",
        lambda: _cancel_tracked_tasks(_background_tasks, label="background", timeout=_WORKER_SHUTDOWN_CANCEL_SECONDS),
    )
    for name, hook in list(_lifespan_cleanup_hooks.items()):
        await close_one(name, hook)
    try:
        if _persistence_backend is not None:
            await close_one("database", _persistence_backend.close)
        elif _pool is not None:
            await close_one("database", _pool.close)
        if _cache is not None:
            await close_one("cache", _cache.aclose)
    finally:
        from mnemos.core.config import set_store_claim_reader

        set_store_claim_reader(None)
        _persistence_backend = None
        _pool = None
        _pool_manager = None
        _cache = None
        _rls_enabled = False
        state = getattr(app, "state", None)
        if state is not None:
            for name in ("pool", "pool_manager", "persistence_backend", "cache"):
                setattr(state, name, None)
    logger.info("Shutting down MNEMOS API Server")


# ── Shared helpers ────────────────────────────────────────────────────────────


# #184: removed `_get_db` — dead code. Callers use
# `get_pool_manager().acquire()` directly (which the
# `require_postgres_pool_or_503` helper enforces).


def get_pool_manager() -> PoolManager:
    """Return the lifecycle-owned pool manager singleton.

    F-06 (c): the lifecycle is the raw-pool OWNER — it constructs the
    asyncpg pool and owns this module-global. Legitimate owner access,
    not a route bypassing the persistence ABC (§0b).
    """
    global _pool_manager
    if _pool_manager is None or (_pool is not None and _pool_manager.pool is not _pool):
        if not _pool:
            raise HTTPException(status_code=503, detail="Database pool not available")
        _pool_manager = PoolManager(_pool)
    return _pool_manager


def get_persistence_backend() -> PersistenceBackend:
    """Return the lifecycle-owned persistence backend singleton."""
    if _persistence_backend is None:
        raise HTTPException(status_code=503, detail="Persistence backend not available")
    return _persistence_backend


def get_temporary_legacy_webhook_pool() -> Optional[asyncpg.Pool]:
    """Temporary Postgres-only bridge: the raw-asyncpg fallback pool the
    pre-item-7 webhook state machine still runs against while
    ``test_webhook_retry_state.py`` migrates to the ABC. It is not a
    supported production handle and must not spread — it disappears with
    the legacy migration window.

    The raw pool is only a valid webhook handle when *no* persistence
    backend is installed — with any of the six backends present, the
    ``WebhookRepository`` ABC owns claim / guard / finalize / store and the
    raw asyncpg pool (Postgres-only) is not a handle those call paths may
    consult. That rule used to live in three separate ``_lc._pool`` reads
    inside ``mnemos/webhooks/{lease,finalize,workers}.py`` (F-06 residue);
    it now lives here once, at the pool's own owner, and the webhooks
    package calls this accessor instead of naming the attribute.
    Returns ``None`` when the fallback window is closed — never a
    fabricated handle.
    """
    if _persistence_backend is not None:
        return None
    return _pool


# ── Visibility epoch ────────────────────────────────────────────────────────
#
# Monotonic counter bumped on every visibility-narrowing mutation (delete,
# archive, permission tighten, ACL revoke). Search-cache keys embed the value
# read at request start, so an in-flight write landing after a bump is stored
# under the old epoch -- orphaned, never read. That is what closes the
# write-after-invalidate (TOCTOU) window.
#
# MERGE RESOLUTION (2026-07-30): this counter arrived on Redis INCR, and the
# NATS migration removes Redis from this module. Those two changes were each
# correct alone and could not both hold as written. Rather than pick a side, the
# counter moves to NATS JetStream KV alongside the other resilience primitives.
# Call sites are unchanged; only the substrate is.
#
# JetStream KV has no atomic counter, so the bump is a compare-and-swap retry
# loop (see NatsVisibilityEpoch). On an unreachable store it degrades to a
# coarse time bucket rather than a constant: a frozen epoch stops rotating
# cache keys, which silently re-opens the exact window this closes.

_vis_epoch_impl: Any | None = None


def _vis_epoch() -> Any:
    """Lazily build the shared epoch counter.

    Constructed on first use, not at import, so importing this module does not
    open a NATS connection and tests can substitute their own.
    """
    global _vis_epoch_impl
    if _vis_epoch_impl is None:
        from mnemos.core.resilience import NatsVisibilityEpoch  # noqa: PLC0415

        _vis_epoch_impl = NatsVisibilityEpoch(None, settings=get_settings())
    return _vis_epoch_impl


# Callbacks fired when the visibility epoch advances.
#
# A REGISTRY, not an import. The obvious version imported
# mnemos.mcp.http directly, but that module validates MNEMOS_MCP_TOKEN at
# import time and calls sys.exit when it is unset -- and SystemExit derives
# from BaseException, so a routine `except Exception` around the import would
# NOT have caught it. Every visibility-narrowing mutation on a host without
# that variable would have killed the process.
#
# Optional surfaces register themselves instead; core imports nothing.
_vis_epoch_listeners: list[Any] = []


def register_visibility_epoch_listener(fn: Any) -> None:
    """Register a callback invoked with the new epoch after every bump."""
    if fn not in _vis_epoch_listeners:
        _vis_epoch_listeners.append(fn)


def _notify_visibility_epoch(epoch: int) -> None:
    for fn in list(_vis_epoch_listeners):
        try:
            fn(epoch)
        except Exception:
            # A listener must never break the mutation that triggered it.
            logger.debug("[epoch] listener failed", exc_info=True)


async def _vis_epoch_get_incr() -> int:
    """Bump the epoch and return the new value.

    Also drops the MCP principal-context cache. That cache holds `role` and
    `namespace` -- authorization inputs -- for five minutes with nothing else
    invalidating it, so an ACL revoke was honoured late there even once the
    search cache was fixed. Every caller of this function is performing a
    visibility-narrowing mutation, which is exactly when that cache is wrong.
    """
    epoch = await _vis_epoch().bump()
    _notify_visibility_epoch(epoch)
    return epoch


async def bump_visibility_epoch(
    context: str,
    *,
    drop_stats_keys: tuple[str, ...] = (),
) -> None:
    """Best-effort post-mutation invalidation; never raises.

    Drops any requested stats cache keys when a cache is configured, then
    bumps the visibility epoch. The epoch invalidates the MCP principal-context
    cache (role / namespace authorization inputs), so a failed bump is logged
    at WARNING with the caller context instead of being swallowed silently.
    """
    if drop_stats_keys and _cache:
        try:
            for key in drop_stats_keys:
                await _cache.delete(key)
        except Exception:
            logger.warning(
                "failed to drop stats cache keys for %s",
                context,
                exc_info=True,
            )
    try:
        await _vis_epoch_get_incr()
    except Exception:
        logger.warning(
            "visibility epoch bump failed for %s",
            context,
            exc_info=True,
        )


async def stats_cache_get(key: str) -> Optional[str]:
    """Read a stats cache entry when a cache is configured; never raises."""
    if not _cache:
        return None
    try:
        return await _cache.get(key)
    except Exception as e:
        logger.warning(f"[CACHE] /stats read error: {e}")
        return None


async def stats_cache_setex(key: str, ttl: int, value: str) -> None:
    """Write a stats cache entry when a cache is configured; never raises."""
    if not _cache:
        return
    try:
        await _cache.setex(key, ttl, value)
    except Exception as e:
        logger.warning(f"[CACHE] /stats write error: {e}")


def visibility_epoch_cached() -> int:
    """Read the last epoch this process has seen, WITHOUT any I/O.

    A synchronous snapshot for callers that need an inexpensive
    invalidation key and cannot await (e.g. the MCP SSE bridge, whose
    per-stream envelopes are keyed on it). The value is the high-water
    mark maintained in-process by :class:`NatsVisibilityEpoch`, so it
    advances on every local bump and on every observed shared bump; it
    never goes backward. Returns 0 before anything has been observed.
    """
    return _vis_epoch().observed_epoch()


async def _get_embedding(text: str) -> list:
    """Get embedding vector for `text`. Returns [] on failure.

    The process-wide embedder decides which backend and model produce it; see
    ``mnemos/runtime/embedder.py`` and ``docs/EMBEDDING_MODEL.md``.
    """
    from mnemos.runtime.embedder import embed_text

    return await embed_text(text)


async def _vector_search(
    conn,
    embedding: list,
    limit: int,
    category=None,
    subcategory=None,
    select_cols=None,
    source_provider=None,
    source_model=None,
    source_agent=None,
    namespace=None,
    owner_id=None,
    group_ids=None,
) -> list:
    """pgvector cosine similarity search. Returns rows ordered by similarity desc.

    The vector is always $1 — used in both the SELECT similarity expression and
    the ORDER BY clause.  Passing it as a parameter (not interpolated into the
    query string) eliminates any injection risk from a poisoned embedding response.
    Supports optional provenance filters (source_provider, source_model,
    source_agent, namespace) ANDed into the WHERE clause.

    When the caller passes ``owner_id``, the visibility predicate is the
    full v1_multiuser-mirror from mnemos.core.visibility — owner / federation /
    world-readable / group-readable.
    Non-root callers from /memories/search pin owner_id=user.user_id and
    pass group_ids=user.group_ids; the same predicate is used by list/get,
    so a memory visible to one read path is visible to all.

    ``group_ids`` may be an empty list; omitted group_ids are treated as
    no group memberships.
    """
    if select_cols is None:
        select_cols = "*"
    # float() cast guards against non-numeric values in the embedding response
    vec_str = "[" + ",".join(str(float(x)) for x in embedding) + "]"
    # $1 is the vector — referenced in SELECT and ORDER BY, never interpolated
    sim_col = "1 - (embedding <=> $1::vector) AS similarity"

    # Dynamic WHERE builder: $1=vec_str, filter params at $2+, limit always last
    params: list = [vec_str]
    conditions: list = ["embedding IS NOT NULL", "deleted_at IS NULL", "archived_at IS NULL"]
    for col, val in _search_filter_pairs(category, subcategory, source_provider, source_model, source_agent, namespace):
        if val is not None:
            params.append(val)
            conditions.append(f"{col}=${len(params)}")
    if owner_id is not None:
        from mnemos.core.visibility import read_visibility_predicate

        clause, vis_params = read_visibility_predicate(
            owner_id,
            list(group_ids or []),
            len(params) + 1,
        )
        conditions.append(clause)
        params.extend(vis_params)
    params.append(limit)
    limit_ph = f"${len(params)}"

    where = " AND ".join(conditions)
    sql = (
        f"SELECT {select_cols}, {sim_col} FROM memories "
        f"WHERE {where} ORDER BY embedding <=> $1::vector LIMIT {limit_ph}"
    )
    try:
        return await conn.fetch(sql, *params)
    except Exception as e:
        logger.error(f"[VECTOR] pgvector search failed: {e}", exc_info=True)
        return []


async def _fts_fetch(
    conn,
    query: str,
    limit: int,
    category=None,
    subcategory=None,
    select_cols=None,
    source_provider=None,
    source_model=None,
    source_agent=None,
    namespace=None,
    owner_id=None,
    group_ids=None,
):
    """FTS search with ILIKE fallback. Shared by /memories/search and /memories/rehydrate.

    Uses plainto_tsquery (not to_tsquery) so user input is treated as plain text —
    tsquery operators like |, !, & are not interpreted.  This prevents tsquery
    operator injection while preserving full-text search quality.
    Supports optional provenance filters (source_provider, source_model,
    source_agent, namespace) ANDed into the WHERE clause.

    When the caller passes ``owner_id``, the visibility predicate is the
    full v1_multiuser-mirror — owner / federation / world-readable /
    group-readable. Same shape used by list/get; consistent across all read
    paths so a row visible via one path is visible via all. ``group_ids`` may
    be an empty list; omitted group_ids are treated as no group memberships.
    """
    if select_cols is None:
        select_cols = "*"
    clean_query = query.strip()
    rank_col = "ts_rank(to_tsvector('english', content), plainto_tsquery('english', $1)) as rank"

    def _build_filters(start_params: list) -> tuple[list, list]:
        """Append provenance + visibility conditions to start_params.
        Returns (conditions, params) so callers can add their own
        leading conditions (e.g. the FTS match).
        """
        params = list(start_params)
        conditions: list = []
        for col, val in _search_filter_pairs(
            category, subcategory, source_provider, source_model, source_agent, namespace
        ):
            if val is not None:
                params.append(val)
                conditions.append(f"{col}=${len(params)}")
        if owner_id is not None:
            from mnemos.core.visibility import read_visibility_predicate

            clause, vis_params = read_visibility_predicate(
                owner_id,
                list(group_ids or []),
                len(params) + 1,
            )
            conditions.append(clause)
            params.extend(vis_params)
        return conditions, params

    # FTS path: $1=query, $2=limit; filter params at $3+
    fts_conditions, fts_params = _build_filters([clean_query, limit])
    fts_conditions = [
        "to_tsvector('english', content) @@ plainto_tsquery('english', $1)",
        "deleted_at IS NULL",
        "archived_at IS NULL",
    ] + fts_conditions
    where = " AND ".join(fts_conditions)
    sql = f"SELECT {select_cols}, {rank_col} FROM memories WHERE {where} ORDER BY rank DESC LIMIT $2"
    try:
        return await conn.fetch(sql, *fts_params)
    except Exception:
        logger.warning(f"[FTS] falling back to ILIKE for: {query[:50]!r}")
        like_q = f"%{query}%"
        # ILIKE path: $1=like_q, $2=limit; filter params at $3+
        ilike_conditions, ilike_params = _build_filters([like_q, limit])
        ilike_conditions = ["content ILIKE $1", "deleted_at IS NULL", "archived_at IS NULL"] + ilike_conditions
        ilike_where = " AND ".join(ilike_conditions)
        ilike_sql = f"SELECT {select_cols} FROM memories WHERE {ilike_where} ORDER BY created DESC LIMIT $2"
        try:
            return await conn.fetch(ilike_sql, *ilike_params)
        except Exception as e2:
            logger.error(f"[FTS] Both FTS and ILIKE failed: {e2}", exc_info=True)
            return []
