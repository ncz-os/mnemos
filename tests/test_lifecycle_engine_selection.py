from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from mnemos.core import lifecycle as lc


@pytest.mark.parametrize(
    "engine, aliases",
    [
        ("postgres", ("postgres", "postgresql", "pg")),
        ("sqlite", ("sqlite", "sqlite3")),
        ("oracle", ("oracle", "oracledb", "oracle+oracledb")),
        ("db2", ("db2", "ibm_db2", "ibmdb2", "db2+ibm_db")),
        ("mysql", ("mysql", "mysql+aiomysql")),
        ("mariadb", ("mariadb", "mariadb+aiomysql")),
        ("auto", ("auto",)),
    ],
)
def test_backend_names(engine, aliases):
    for alias in aliases:
        assert lc._normalize_backend_name(alias) == engine


@pytest.fixture
def deployment(monkeypatch):
    settings = SimpleNamespace(database=SimpleNamespace(sqlite_path="test.db"))
    monkeypatch.setattr(lc, "get_settings", lambda: settings)
    monkeypatch.setattr(lc, "_load_config", dict)
    monkeypatch.setenv("_MNEMOS_BIND_VALIDATED_HOST", "127.0.0.1")
    for name in ("oracle_dsn_env", "db2_dsn_env"):
        monkeypatch.setattr(lc, name, lambda: "")
    for name in ("_pool", "_pool_manager", "_persistence_backend"):
        monkeypatch.setattr(lc, name, None)
    return settings


@pytest.mark.asyncio
@pytest.mark.parametrize("lifespan", [False, True])
@pytest.mark.parametrize(
    "engine,label,example",
    [
        ("oracle", "Oracle", "host:port/service"),
        ("db2", "Db2", "host:port/database"),
        ("mysql", "MySQL", "host:3306/mnemos"),
        ("mariadb", "MariaDB", "host:3306/mnemos"),
    ],
)
async def test_required_dsn(monkeypatch, deployment, engine, label, example, lifespan):
    deployment.database.backend = engine
    with pytest.raises(RuntimeError) as error:
        if lifespan:
            async with lc._lifespan_resources(SimpleNamespace(state=SimpleNamespace())):
                pytest.fail("startup unexpectedly succeeded")
        else:
            await lc.build_configured_persistence_backend(deployment)
    assert str(error.value) == (
        f"{label} backend selected but no {engine}:// DSN configured. "
        f"Set MNEMOS_DATABASE_DSN={engine}://user:pass@{example}"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ["postgres", "sqlite", "oracle", "db2", "mysql", "mariadb"])
async def test_startup_backend_and_pool_state(monkeypatch, deployment, engine):
    class DatabaseReady(Exception):
        pass

    deployment.database.backend = engine
    backend = SimpleNamespace(open=AsyncMock())
    builder = Mock(return_value=backend) if engine == "postgres" else AsyncMock(return_value=backend)
    monkeypatch.setattr(lc, f"_build_{engine}_backend", builder)
    create_pool = AsyncMock()
    monkeypatch.setattr(lc.asyncpg, "create_pool", create_pool)
    if engine not in {"postgres", "sqlite"}:
        deployment.database.dsn = f"{engine}://db/service"
    app = SimpleNamespace(state=SimpleNamespace())
    monkeypatch.setattr(lc, "_log_and_validate_backend_capabilities", Mock(side_effect=DatabaseReady))
    with pytest.raises(DatabaseReady):
        async with lc._lifespan_resources(app):
            pytest.fail("expected to stop after database initialization")
    assert app.state.persistence_backend is backend
    if engine == "postgres":
        create_pool.assert_awaited_once_with(
            **{key: lc.PG_CONFIG[key] for key in ("user", "password", "database", "host", "port")},
            min_size=lc.PG_CONFIG["pool_min_size"],
            max_size=lc.PG_CONFIG["pool_max_size"],
        )
        builder.assert_called_once_with(app.state.pool, deployment)
        backend.open.assert_awaited_once_with()
        assert app.state.pool_manager is lc._pool_manager is not None
    else:
        builder.assert_awaited_once_with(Path("test.db") if engine == "sqlite" else deployment.database.dsn, deployment)
        assert app.state.pool is app.state.pool_manager is None


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ["compat", "native"])
async def test_build_db2_backend_dialect_selector(monkeypatch, dialect):
    """Pin the MNEMOS_DB2_DIALECT selector of ``_build_db2_backend``.

    ``native`` must construct ``Db2BackendNative`` over
    ``create_db2_native_pool``; ``compat`` (and any unknown value, which
    falls back to ``compat`` with a warning) must construct the spec's
    compat class ``Db2Backend`` over ``create_db2_pool``. The EngineSpec
    refactor routed the compat lookup through ``spec.class_name``; this
    guards against losing the conditional native path or silently
    collapsing both dialects onto one backend class.
    """
    import mnemos.persistence.db2 as db2_module

    settings = SimpleNamespace(database=SimpleNamespace(db2_dialect=dialect))
    calls = []

    async def native_pool(dsn, **kwargs):
        calls.append("native_pool")
        return object()

    async def compat_pool(dsn, **kwargs):
        calls.append("compat_pool")
        return object()

    monkeypatch.setattr(db2_module, "create_db2_native_pool", native_pool)
    monkeypatch.setattr(db2_module, "create_db2_pool", compat_pool)

    built = {}

    class _SentinelBackend:
        def __init__(self, pool, settings):
            built["pool"] = pool
            built["settings"] = settings
            self.opened = False

        async def open(self):
            built["opened"] = True

    native_cls = type("Db2BackendNativeSentinel", (_SentinelBackend,), {})
    compat_cls = type("Db2BackendSentinel", (_SentinelBackend,), {})
    monkeypatch.setattr(db2_module, "Db2BackendNative", native_cls)
    monkeypatch.setattr(db2_module, "Db2Backend", compat_cls)

    backend = await lc._build_db2_backend("db2://test/dsn", settings)
    assert isinstance(backend, _SentinelBackend)
    assert built["opened"] is True
    if dialect == "native":
        assert isinstance(backend, native_cls)
        assert calls == ["native_pool"]
        assert lc.ENGINES["db2"].class_name != "Db2BackendNative"
    else:
        assert isinstance(backend, compat_cls)
        assert calls == ["compat_pool"]
        assert lc.ENGINES["db2"].class_name == "Db2Backend"


@pytest.mark.asyncio
async def test_build_db2_backend_unknown_dialect_warns_and_falls_back(monkeypatch, caplog):
    """An unknown ``MNEMOS_DB2_DIALECT`` warns and builds the compat backend."""
    import logging

    import mnemos.persistence.db2 as db2_module

    settings = SimpleNamespace(database=SimpleNamespace(db2_dialect="oracle-ish"))
    pool_calls = []

    async def native_pool(dsn, **kwargs):
        pool_calls.append("native_pool")
        return object()

    async def compat_pool(dsn, **kwargs):
        pool_calls.append("compat_pool")
        return object()

    monkeypatch.setattr(db2_module, "create_db2_native_pool", native_pool)
    monkeypatch.setattr(db2_module, "create_db2_pool", compat_pool)

    compat_cls = type("Db2BackendSentinel", (), {"__init__": lambda self, pool, settings: None, "open": AsyncMock()})
    monkeypatch.setattr(db2_module, "Db2Backend", compat_cls)

    with caplog.at_level(logging.WARNING, logger=lc.__name__):
        backend = await lc._build_db2_backend("db2://test/dsn", settings)
    assert isinstance(backend, compat_cls)
    assert pool_calls == ["compat_pool"]
    assert any("falling back" in record.message for record in caplog.records)
