"""Shared webhook schema provisioning for integration tests.

Finding #1 of the E7 delivery-contract review: the live MySQL/MariaDB,
Oracle and Db2 arms of ``tests/persistence/test_webhook_delivery_contract.py``
only opened a pool and yielded a bare repository, never provisioning the
webhook tables. Against a fresh database the first ``create_subscription``
raised "table does not exist". The sibling repository test modules each
already carry an idempotent ``_ensure_webhook_schema`` helper plus the
dialect-specific ``WEBHOOK_SCHEMA_DDL``; this module re-exports those so
the contract test (and any future suite) can provision the schema from a
single, shared source instead of duplicating hundreds of lines of DDL.

Every helper exported here is idempotent and safe to call repeatedly —
the contract suite's engine fixture is function-scoped, so each test
provisions the schema again against the same database:

* MySQL/MariaDB uses ``CREATE TABLE IF NOT EXISTS`` and ``DROP TRIGGER IF
  EXISTS`` so re-provisioning is a no-op;
* Oracle swallows ORA-00955 (name already used) and ORA-01408 (duplicate
  column list) on the functional unique indexes, letting every other error
  propagate;
* Db2 builds its schema from the REAL migrations rather than a private DDL
  copy: ``tests/test_db2_webhook_repository.py`` extracts the legacy
  ``webhook_subscriptions`` / ``webhook_deliveries`` ``CREATE TABLE``
  statements from ``0001_core_schema.sql`` and applies the full
  ``0083_webhook_repository.sql`` evolution on top, splitting with the
  production ``split_db2_statements`` runner and tolerating the benign
  "already exists" / no-op replay results via
  ``mnemos.persistence.schema._is_benign_db2_error``. Re-provisioning an
  already-provisioned database is a no-op, and the test schema stays in
  lockstep with what production actually applies.

The helpers provision the TABLES once per database; the ROWS, not the
tables, are what each test cleans up — the contract suite tracks the
``owner_id`` values it creates and deletes its delivery/subscription rows
on teardown.
"""

from __future__ import annotations

# Re-export the dialect-specific DDL and idempotent provisioning helpers
# from the sibling repository test modules. ``tests`` is a package (it has
# an ``__init__.py``), so these are ordinary package-absolute imports — the
# same pattern ``tests/conftest.py`` already uses for
# ``tests.oauth_backend_helpers`` and ``tests.test_mcp_oauth_integration``.
#
# The sibling modules gate their driver imports (``ibm_db_dbi`` /
# ``oracledb`` / ``aiomysql``) behind try/except at module load and read
# their DSN from the environment, so importing them here is safe even when
# the driver or DSN is absent — the contract test only calls these helpers
# on the arms that already confirmed a live DSN.
from tests.test_mysql_webhook_repository import (  # noqa: F401
    WEBHOOK_SCHEMA_DDL as MYSQL_WEBHOOK_SCHEMA_DDL,
    _ensure_webhook_schema as ensure_mysql_webhook_schema,
)
from tests.test_oracle_webhook_repository import (  # noqa: F401
    WEBHOOK_SCHEMA_DDL as ORACLE_WEBHOOK_SCHEMA_DDL,
    _ensure_webhook_schema as ensure_oracle_webhook_schema,
)
from tests.test_db2_webhook_repository import (  # noqa: F401
    _ensure_webhook_schema as ensure_db2_webhook_schema,
)

__all__ = [
    "MYSQL_WEBHOOK_SCHEMA_DDL",
    "ORACLE_WEBHOOK_SCHEMA_DDL",
    "ensure_mysql_webhook_schema",
    "ensure_oracle_webhook_schema",
    "ensure_db2_webhook_schema",
]
