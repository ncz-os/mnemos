"""Backend names, driver loading and connection arguments. Importing this module opens no connections."""

from __future__ import annotations

from importlib import import_module
from types import ModuleType
from typing import Any
from urllib.parse import unquote, urlsplit

# The Db2 DB-API wrapper ships in the ibm_db distribution.
_DRIVERS = {
    "sqlite": "aiosqlite",
    "postgres": "asyncpg",
    "oracle": "oracledb",
    "db2": "ibm_db_dbi",
    "mysql": "aiomysql",
}
BACKENDS = tuple(_DRIVERS)
_ALIASES = {"mariadb": "mysql", "postgresql": "postgres"}


def normalize_backend(name: str) -> str:
    """Return the canonical name for dialect and driver selection."""
    name = name.strip().lower()
    name = _ALIASES.get(name, name)
    if name not in _DRIVERS:
        raise ValueError(
            "Unknown backend. Choose sqlite, postgres, oracle, db2, mysql or mariadb."
        )
    return name


class DriverUnavailableError(ImportError):
    """The selected database driver or one of its native libraries could not load."""


def require_driver(backend: str) -> ModuleType:
    name = normalize_backend(backend)
    module = _DRIVERS[name]
    try:
        return import_module(module)
    except (ImportError, OSError) as exc:
        install = "aiosqlite" if name == "sqlite" else f"epimone[{name}]"
        raise DriverUnavailableError(
            f"{name} requires {module}. Install '{install}' and its native prerequisites."
        ) from exc


def _url(dsn: str, backend: str):
    parsed = urlsplit(dsn)
    scheme = parsed.scheme.split("+", 1)[0]
    if normalize_backend(scheme) != backend:
        raise ValueError(f"Expected a {backend} DSN.")
    return parsed


def parse_mysql_dsn(dsn: str) -> dict[str, Any]:
    """Extract aiomysql endpoint arguments. The caller sets session options."""
    parsed = _url(dsn, "mysql") if dsn else urlsplit("")
    return {
        "host": parsed.hostname or "127.0.0.1",
        "port": parsed.port or 3306,
        "user": unquote(parsed.username or "root"),
        "password": unquote(parsed.password or ""),
        "db": parsed.path.lstrip("/") or None,
    }


def parse_oracle_dsn(dsn: str, *, default_service: str = "ORCLPDB1") -> dict[str, str]:
    """Extract oracledb endpoint arguments. Native connect strings and TNS aliases pass through."""
    if "://" not in dsn or dsn.lower().startswith(("tcp://", "tcps://")):
        return {"dsn": dsn}
    parsed = _url(dsn, "oracle")
    host = parsed.hostname or "127.0.0.1"
    if ":" in host:
        host = f"[{host}]"
    service = parsed.path.lstrip("/") or default_service
    return {
        "user": unquote(parsed.username or ""),
        "password": unquote(parsed.password or ""),
        "dsn": f"{host}:{parsed.port or 1521}/{service}",
    }


def parse_db2_dsn(dsn: str, *, default_database: str | None = None) -> dict[str, str]:
    """Extract CLI attributes from a URL or a cataloged data-source name."""
    if "://" not in dsn:
        return {"DSN": dsn}
    parsed = _url(dsn, "db2")
    database = parsed.path.lstrip("/") or default_database
    if not database:
        raise ValueError("Db2 requires a database in its URL or a default_database.")
    return {
        "DATABASE": database,
        "HOSTNAME": parsed.hostname or "localhost",
        "PORT": str(parsed.port or 50000),
        "PROTOCOL": "TCPIP",
        "UID": unquote(parsed.username or "db2inst1"),
        "PWD": unquote(parsed.password or ""),
    }


def db2_dsn_string(parts: dict[str, str]) -> str:
    """Join parsed Db2 attributes, rejecting embedded CLI delimiters."""
    for key, value in parts.items():
        if (
            not key.isascii()
            or not key.isalpha()
            or any(ch in value for ch in (";", "=", "\x00"))
        ):
            raise ValueError("Invalid Db2 DSN attribute")
    return ";".join(f"{key}={value}" for key, value in parts.items()) + ";"


def parse_dsn(backend: str, dsn: str) -> dict[str, Any]:
    """Return endpoint keyword arguments for the selected driver's connect function."""
    backend = normalize_backend(backend)
    if backend == "mysql":
        return parse_mysql_dsn(dsn)
    if backend == "oracle":
        return parse_oracle_dsn(dsn)
    if backend == "db2":
        return {"dsn": db2_dsn_string(parse_db2_dsn(dsn)), "user": "", "password": ""}
    if backend == "postgres":
        # asyncpg handles URI credentials, server settings and multi-host syntax.
        return {"dsn": dsn}
    if dsn.startswith("sqlite:///"):
        path = dsn.removeprefix("sqlite:///")
        if "?" in path:
            return {"database": "file:" + path, "uri": True}
        return {"database": unquote(path)}
    if dsn.startswith("file:"):
        return {"database": dsn, "uri": True}
    if "://" in dsn:
        raise ValueError("SQLite requires a path, file URI or sqlite:/// URL.")
    return {"database": dsn}
