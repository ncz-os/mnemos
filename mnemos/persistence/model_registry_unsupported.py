"""Named non-conformance for the model-registry contract (phase 2).

Phase 1.5 ships ``ModelRegistryRepository`` (``mnemos.persistence.base``) with
a full SQLite implementation and a partial Postgres one. Phase 2 closed the
gap on SQLite, Postgres, MySQL and MariaDB (their repository classes live in
``mnemos.persistence.sqlite`` / ``postgres`` / ``mysql`` / ``mariadb``) and on
Oracle (``OracleModelRegistryRepository`` in
``mnemos.persistence.oracle_model_registry``). Phase 2 closed the last gap on
Db2 too: ``mnemos.persistence.db2_model_registry`` hosts the real
``Db2ModelRegistryRepository``, whose physical shape is the one
``migrations_db2/0073`` + ``0074`` establish.

Every backend now implements the contract, so this module keeps only the base
placeholder class — the one the ABC's ``UnsupportedModelRegistryRepository``
provides — so the contract suite's "unsupported backend" skip path stays
testable without a real registry anywhere in the tree.
"""

from __future__ import annotations

from mnemos.persistence.base import UnsupportedModelRegistryRepository

__all__ = [
    "UnsupportedModelRegistryRepository",
]
