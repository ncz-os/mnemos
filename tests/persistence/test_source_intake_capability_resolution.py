"""Source-intake capability resolution across every persistence facade."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from mnemos.persistence.base import (
    BackendCapabilityMissing,
    SOURCE_INTAKE_CAPABILITY,
    require_source_intake,
)
from mnemos.persistence.db2 import Db2Backend, Db2BackendNative, Db2SourceIntakeRepository
from mnemos.persistence.mariadb import MariadbBackend, MariadbSourceIntakeRepository
from mnemos.persistence.mysql import MysqlBackend, MysqlSourceIntakeRepository
from mnemos.persistence.oracle import OracleBackend
from mnemos.persistence.source_intake_oracle import OracleSourceIntakeRepository
from mnemos.persistence.postgres import PostgresBackend, PostgresSourceIntakeRepository
from mnemos.persistence.sqlite import SqliteBackend, SqliteSourceIntakeRepository


@pytest.mark.parametrize(
    ("backend_cls", "repository_cls"),
    [
        (SqliteBackend, SqliteSourceIntakeRepository),
        (PostgresBackend, PostgresSourceIntakeRepository),
        (MysqlBackend, MysqlSourceIntakeRepository),
        (MariadbBackend, MariadbSourceIntakeRepository),
        (OracleBackend, OracleSourceIntakeRepository),
        (Db2Backend, Db2SourceIntakeRepository),
        (Db2BackendNative, Db2SourceIntakeRepository),
    ],
    ids=["sqlite", "postgres", "mysql", "mariadb", "oracle", "db2-compat", "db2-native"],
)
def test_source_intake_capability_resolves_to_facade_repository(backend_cls, repository_cls) -> None:
    backend = backend_cls.__new__(backend_cls)
    repository = repository_cls(None)
    backend._source_intake = repository

    assert backend_cls._supports_source_intake_persistence is True
    assert isinstance(getattr(backend_cls, "source_intake", None), property)
    assert SOURCE_INTAKE_CAPABILITY in backend.capabilities
    assert require_source_intake(backend) is repository
    assert backend.source_intake is repository


def test_require_source_intake_refuses_backend_without_capability() -> None:
    unsupported = SimpleNamespace(capabilities=set(), source_intake=object())

    with pytest.raises(BackendCapabilityMissing):
        require_source_intake(unsupported)
