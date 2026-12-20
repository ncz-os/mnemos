"""Opt-in pytest fixtures. Enable with pytest_plugins = ["epimone.testing"]."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from types import ModuleType

import pytest

from .backends import BACKENDS, normalize_backend, require_driver


@dataclass(frozen=True)
class ContractBackend:
    """Endpoint for one contract invocation. Consumer fixtures manage schema and transactions."""

    name: str
    dsn: str = field(repr=False)
    driver: ModuleType


@pytest.fixture(params=(*BACKENDS, "mariadb"))
def contract_backend(request, tmp_path) -> ContractBackend:
    """Always provision a fresh SQLite path. Other cases opt in with an explicit test DSN."""
    name = request.param
    if name == "sqlite":
        dsn = str(tmp_path / "contract.sqlite3")
    else:
        variable = f"EPIMONE_TEST_{name.upper()}_DSN"
        dsn = os.environ.get(variable, "")
        if not dsn.strip():
            pytest.skip(f"Set {variable} to run the {name} contract.")
    return ContractBackend(normalize_backend(name), dsn, require_driver(name))
