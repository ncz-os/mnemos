from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from mnemos.persistence.base import (
    ACL_CAPABILITY,
    AGENT_IDENTITY_CAPABILITY,
    ALL_CAPABILITIES,
    AclPersistence,
    BackendCapabilityMissing,
    AuditPersistence,
    ConsultationsPersistence,
    CorePersistence,
    ExportSnapshotPersistence,
    FederationPersistence,
    OAuthPersistence,
    PinakesRecordsPersistence,
    PinakesReviewPersistence,
    RetrievalWeightPersistence,
    RETRIEVAL_WEIGHT_CAPABILITY,
    PINAKES_RECORDS_CAPABILITY,
    SOURCE_INTAKE_CAPABILITY,
    SessionsPersistence,
    StatePersistence,
    require_retrieval_weights,
)
from mnemos.persistence.db2 import Db2Backend
from mnemos.persistence.mariadb import MariadbBackend
from mnemos.persistence.mysql import MysqlBackend
from mnemos.persistence.oracle import OracleBackend
from mnemos.persistence.postgres import PostgresBackend
from mnemos.persistence.sqlite import SqliteBackend


def _settings() -> SimpleNamespace:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=768, db2_dialect="compat"))


def _protocol_results(backend: object) -> dict[str, bool]:
    return {
        "core": isinstance(backend, CorePersistence),
        "oauth": isinstance(backend, OAuthPersistence),
        "sessions": isinstance(backend, SessionsPersistence),
        "consultations": isinstance(backend, ConsultationsPersistence),
        "federation": isinstance(backend, FederationPersistence),
        "audit": isinstance(backend, AuditPersistence),
        "state": isinstance(backend, StatePersistence),
        # Added with the PINAKES review lifecycle (roadmap P3): the
        # protocol is advertised by every engine, so it belongs in the
        # enumerated results like the rest.
        "pinakes_review": isinstance(backend, PinakesReviewPersistence),
        # CROSS-T29: same — every engine serves export snapshots.
        "export_snapshot": isinstance(backend, ExportSnapshotPersistence),
        # Added with the PINAKES compiled-record layer (CROSS-T26a): the
        # protocol is advertised by every engine that ships the record tables
        # and the repository — SQLite, PostgreSQL, MySQL, MariaDB, Oracle, and Db2.
        "pinakes_records": isinstance(backend, PinakesRecordsPersistence),
        "acl": isinstance(backend, AclPersistence),
        "retrieval_weight": isinstance(backend, RetrievalWeightPersistence),
    }


def test_sqlite_backend_advertises_all_capabilities(tmp_path: Path) -> None:
    backend = SqliteBackend(tmp_path / "mnemos.db", _settings())

    # Agent identities (V8-AI) and source intake (V8-P11) are advertised by
    # SQLite and PostgreSQL only.
    assert backend.capabilities == set(ALL_CAPABILITIES) | {
        AGENT_IDENTITY_CAPABILITY,
        SOURCE_INTAKE_CAPABILITY,
        RETRIEVAL_WEIGHT_CAPABILITY,
    }
    assert _protocol_results(backend) == {
        **{capability: True for capability in ALL_CAPABILITIES},
        ACL_CAPABILITY: False,
        "retrieval_weight": True,
    }


def test_postgres_backend_advertises_all_capabilities() -> None:
    backend = PostgresBackend(pool=object(), settings=_settings())

    assert backend.capabilities == set(ALL_CAPABILITIES) | {
        ACL_CAPABILITY,
        AGENT_IDENTITY_CAPABILITY,
        SOURCE_INTAKE_CAPABILITY,
        RETRIEVAL_WEIGHT_CAPABILITY,
    }
    assert _protocol_results(backend) == {
        **{capability: True for capability in ALL_CAPABILITIES},
        ACL_CAPABILITY: True,
        "retrieval_weight": True,
    }


def test_oracle_backend_advertises_all_capabilities() -> None:
    backend = OracleBackend(pool=object(), settings=_settings())

    assert backend.capabilities == set(ALL_CAPABILITIES) | {
        ACL_CAPABILITY,
        AGENT_IDENTITY_CAPABILITY,
        SOURCE_INTAKE_CAPABILITY,
        RETRIEVAL_WEIGHT_CAPABILITY,
    }
    assert _protocol_results(backend) == {
        **{capability: True for capability in ALL_CAPABILITIES},
        ACL_CAPABILITY: True,
        "retrieval_weight": True,
    }
    assert require_retrieval_weights(backend) is backend.retrieval_weights


def test_db2_backend_advertises_all_capabilities() -> None:
    backend = Db2Backend(pool=object(), settings=_settings())

    # The compiled-record layer (CROSS-T26a) ships its Db2 migration
    # (0086_pinakes_compiled_records.sql) and its native repository
    # (mnemos/persistence/db2_pinakes_records.py), so Db2 advertises the
    # whole base capability set like SQLite and PostgreSQL do.
    assert backend.capabilities == set(ALL_CAPABILITIES) | {
        ACL_CAPABILITY,
        AGENT_IDENTITY_CAPABILITY,
        SOURCE_INTAKE_CAPABILITY,
    }
    # ``retrieval_weight`` is excluded from the protocol comparison: on
    # Python >= 3.13 the runtime_checkable isinstance check is a static probe
    # that sees the inherited property, so it cannot report the opt-out. The
    # capability advertisement and the hidden accessor below are the contract.
    assert {k: v for k, v in _protocol_results(backend).items() if k != "retrieval_weight"} == {
        **{capability: True for capability in ALL_CAPABILITIES},
        ACL_CAPABILITY: True,
    }
    # Db2 subclasses OracleBackend; without an explicit opt-out it would
    # inherit the Oracle repository wired to a Db2 pool. The accessor fails
    # closed, so hasattr is False and require_retrieval_weights raises the
    # 503-mapped BackendCapabilityMissing. isinstance is deliberately not
    # asserted: on Python >= 3.13 a runtime_checkable protocol check is a
    # static structural probe that still sees the inherited property.
    assert RETRIEVAL_WEIGHT_CAPABILITY not in backend.capabilities
    assert RETRIEVAL_WEIGHT_CAPABILITY not in backend.capability_details
    assert backend._supports_retrieval_weight_persistence is False
    assert not hasattr(backend, "retrieval_weights")
    with pytest.raises(AttributeError):
        _ = backend.retrieval_weights
    with pytest.raises(BackendCapabilityMissing):
        require_retrieval_weights(backend)


def test_mysql_backend_advertises_compiled_records() -> None:
    """The MySQL family serves the compiled-record layer (V8-P02a): the
    neutral adapter is wired on the facade and the capability is advertised,
    so ``require_pinakes_records`` returns the repository."""
    from unittest.mock import MagicMock

    from mnemos.persistence.base import CORE_CAPABILITY, require_pinakes_records

    pool = MagicMock()
    backend = MysqlBackend(pool, _settings())

    assert PINAKES_RECORDS_CAPABILITY in backend.capabilities
    assert CORE_CAPABILITY in backend.capabilities
    assert _protocol_results(backend)["pinakes_records"] is True
    assert require_pinakes_records(backend) is backend.pinakes_records


def test_mariadb_backend_advertises_compiled_records() -> None:
    from unittest.mock import MagicMock

    from mnemos.persistence.base import CORE_CAPABILITY, require_pinakes_records

    pool = MagicMock()
    backend = MariadbBackend(pool, _settings())

    assert PINAKES_RECORDS_CAPABILITY in backend.capabilities
    assert CORE_CAPABILITY in backend.capabilities
    assert _protocol_results(backend)["pinakes_records"] is True
    assert require_pinakes_records(backend) is backend.pinakes_records


def test_mysql_backend_advertises_acl_capability() -> None:
    # The MySQL family is a multi-user backend: it serves the ACL
    # management surface (``MysqlAclRepository`` on the inline
    # ``memory_acl`` schema), so it advertises ``ACL_CAPABILITY`` like
    # Postgres / Oracle / Db2 do. The coarse capability set is the
    # family's own (``MYSQL_CAPABILITY_DETAILS`` is reported separately
    # through ``capability_details``), so the assertion pins the ACL
    # claim and the protocol conformance, not the whole set.
    backend = MysqlBackend(pool=object(), settings=_settings())

    assert ACL_CAPABILITY in backend.capabilities
    assert _protocol_results(backend)["acl"] is True
    assert isinstance(backend, AclPersistence)
    assert RETRIEVAL_WEIGHT_CAPABILITY in backend.capabilities
    assert _protocol_results(backend)["retrieval_weight"] is True


def test_mariadb_backend_advertises_acl_capability() -> None:
    # MariaDB inherits the MySQL ACL repository and the capability claim
    # unchanged (the 0073 migrations are DDL-identical).
    backend = MariadbBackend(pool=object(), settings=_settings())

    assert ACL_CAPABILITY in backend.capabilities
    assert _protocol_results(backend)["acl"] is True
    assert isinstance(backend, AclPersistence)
    assert RETRIEVAL_WEIGHT_CAPABILITY in backend.capabilities
    assert _protocol_results(backend)["retrieval_weight"] is True
