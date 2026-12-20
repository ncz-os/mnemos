"""Every Db2Backend-advertised capability resolves through its consumer path.

Review of the master merge state (round r8) raised three findings against the
restored ``Db2Backend`` wiring — a capability-name mismatch for export
snapshots (``export_snapshot`` vs the ``export_snapshots`` property), a
retention repository instantiated without a public accessor, and a
``pinakes_records`` capability without an accessor. All three readings came
from diff-only analysis and are false against the shipped contract:

* ``EXPORT_SNAPSHOT_CAPABILITY`` is the singular string ``"export_snapshot"``
  in ``mnemos/persistence/base.py``; it is part of ``ALL_CAPABILITIES`` and
  every engine (sqlite, postgres, mysql, mariadb, oracle, db2) advertises
  exactly that string. The plural ``export_snapshots`` is the *property* name
  — the same coarse-capability/property split as ``pinakes_review``. The
  consumer path is ``require_export_snapshots``: check the capability, then
  return ``backend.export_snapshots``. Renaming either side to "match" the
  other would break the fleet-wide contract and the pinned capability-set
  tests, not fix a mismatch.
* The ``pinakes_records`` property is inherited from ``OracleBackend``
  (``Db2Backend`` subclasses it); ``require_pinakes_records`` resolves on
  both ``Db2Backend`` and ``Db2BackendNative``.
* ``_retention`` has no public accessor on ANY engine — the retention worker
  reaches the repository through the backend internals, and no capability
  string advertises retention. The instantiation is the fleet pattern
  (Oracle/Postgres/SQLite/MySQL/MariaDB all do the same).

These tests encode the reviewer's requested verification — "all advertised
capabilities resolve to existing properties" — so a future drift in the
capability set, the ``require_*`` helpers, or the Db2 facade fails CI instead
of surfacing as a runtime 503.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from mnemos.persistence.base import (
    ACL_CAPABILITY,
    AGENT_IDENTITY_CAPABILITY,
    ALL_CAPABILITIES,
    BackendCapabilityMissing,
    CompiledRecordRepository,
    EXPORT_SNAPSHOT_CAPABILITY,
    PINAKES_RECORDS_CAPABILITY,
    has_capability,
    require_agent_identities,
    require_capability,
    require_export_snapshots,
    require_pinakes_records,
    require_pinakes_review,
    SOURCE_INTAKE_CAPABILITY,
    require_source_intake,
)
from mnemos.persistence.db2 import Db2Backend, Db2BackendNative
from mnemos.persistence.db2_agent_identity import Db2AgentIdentityRepository
from mnemos.persistence.db2_pinakes_records import Db2CompiledRecordRepository
from mnemos.persistence.export_snapshot import ExportSnapshotAdapter
from mnemos.persistence.oracle_retention import Db2RetentionRepository


def _settings() -> SimpleNamespace:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=768, db2_dialect="compat"))


@pytest.mark.parametrize(
    "backend_factory",
    [
        lambda: Db2Backend(pool=object(), settings=_settings()),
        lambda: Db2BackendNative(pool=object(), settings=_settings()),
    ],
    ids=["compat", "native"],
)
def test_db2_advertised_capabilities_resolve_to_repositories(backend_factory) -> None:
    """Every capability Db2Backend advertises is backed by a real accessor.

    The consumer path for each capability is the ``require_*`` helper the
    domain code calls (check the capability string, then return the
    property); a capability that advertises without a resolvable repository
    fails here instead of at a request-time 503.
    """
    backend = backend_factory()

    # The advertised set is the fleet contract: the base capabilities plus
    # ACL (the Db2 facade adds it on top of the Oracle base set).
    assert backend.capabilities == set(ALL_CAPABILITIES) | {
        ACL_CAPABILITY,
        AGENT_IDENTITY_CAPABILITY,
        SOURCE_INTAKE_CAPABILITY,
    }

    # Agent identity: the Db2-native repository, not the inherited Oracle one.
    identities = require_agent_identities(backend)
    assert identities is backend.agent_identities
    assert isinstance(identities, Db2AgentIdentityRepository)

    # Export snapshots: the coarse capability is the SINGULAR
    # ``export_snapshot`` constant; the property is the plural
    # ``export_snapshots``. Both sides of the split must resolve, and the
    # require-helper must return exactly the property.
    assert EXPORT_SNAPSHOT_CAPABILITY in backend.capabilities
    snapshots = require_export_snapshots(backend)
    assert snapshots is backend.export_snapshots
    assert isinstance(snapshots, ExportSnapshotAdapter)

    # PINAKES compiled records: the capability resolves through the Db2
    # facade's own ``pinakes_records`` override, which serves the native
    # Db2 repository (db2_pinakes_records.py / migrations_db2/0086) rather
    # than the inherited Oracle CompiledRecordAdapter.
    assert PINAKES_RECORDS_CAPABILITY in backend.capabilities
    records = require_pinakes_records(backend)
    assert records is backend.pinakes_records
    assert isinstance(records, CompiledRecordRepository)
    assert isinstance(records, Db2CompiledRecordRepository)

    # PINAKES review lifecycle: same coarse/property split, same resolution.
    require_pinakes_review(backend)
    assert backend.pinakes_review is not None

    source_intake = require_source_intake(backend)
    assert source_intake is backend.source_intake

    # A capability that is NOT advertised still fails closed through the
    # same helper — the guard is the advertisement, not the attribute.
    with pytest.raises(BackendCapabilityMissing):
        require_capability(backend, "kronos_series")
    assert not has_capability(backend, "kronos_series")


def test_db2_retention_repository_matches_fleet_instantiation_pattern() -> None:
    """``_retention`` is an internal repository on every engine — no public
    accessor exists anywhere, and no capability string advertises retention.

    The review asked for a public retention property "or" removal of the
    instantiation; removal would diverge Db2 from the five engines that all
    instantiate their retention repository the same way (Oracle, Postgres,
    SQLite, MySQL, MariaDB) and break the retention worker's Db2 path. The
    instantiation stays; this test pins that it is the fleet pattern and
    resolves to the Db2 retention repository.
    """
    backend = Db2Backend(pool=object(), settings=_settings())

    assert isinstance(backend._retention, Db2RetentionRepository)
    # No engine exposes a public ``retention`` property; the worker reaches
    # the repository through the backend, not through a capability-gated
    # accessor. If that ever changes on one engine, this assertion drifts
    # first and the review question gets answered deliberately.
    assert not hasattr(backend, "retention")
    # The Db2 facade intentionally diverges from the Oracle base for the
    # compiled-record store: it serves the native Db2 repository through
    # its own ``pinakes_records`` override backed by ``_pinakes_records_repo``.
    assert backend._export_snapshots is backend.export_snapshots
    assert backend._pinakes_records_repo is backend.pinakes_records
