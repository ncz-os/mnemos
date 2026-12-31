"""The cross-backend import, export and restore checks on a live Oracle and Db2.

Each arm runs only when ``MNEMOS_TEST_ORACLE_DSN`` or ``MNEMOS_TEST_DB2_DSN``
names a schema this suite may fill and empty.
"""

from __future__ import annotations

import inspect
import os

import pytest
import pytest_asyncio

from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests import test_mif_compiled_records_cross_backend as compiled
from tests import test_mif_compiled_restore_follows_bundle_deletions as compiled_deletions
from tests import test_portability_fixes_r2_cross_backend as r2
from tests import test_portability_fixes_r3_cross_backend as r3
from tests import test_portability_fixes_r4_cross_backend as r4
from tests import test_portability_fixes_r7b_cross_backend as r7b
from tests import test_portability_restore_boundaries_cross_backend as boundaries
from tests import test_release_claims_cross_backend as release
from tests import test_release_claims_restore as restore
from tests import test_restore_history_scopes_cross_backend as history
from tests.persistence._embedding_dim import build_live_backend, provisioned_embedding_width
from tests.test_metadata_update_keeps_server_keys import (  # noqa: F401
    store,
    test_metadata_updates_keep_recorded_spans_for_unchanged_text,
    test_verbatim_update_keeps_coordinates_for_unchanged_text,
)
from tests.test_mif_bundle_edge_cases_cross_backend import (  # noqa: F401
    sqlite_store,
    test_authored_replacement_uses_stored_target_scope,
    test_full_bundle_keeps_literal_empty_category,
    test_native_and_concept_id_overlap_is_checked_before_insertion,
    test_native_sidecars_require_an_admitted_native_id,
    test_native_tags_stay_separate_from_taxonomy_and_metadata,
    test_sqlite_backup_with_divergent_main_preserves_retained_versions,
    test_unnumbered_main_keeps_the_initial_snapshot,
)
from tests.test_mif_compiled_records_cross_backend import signing  # noqa: F401  (fixture)
from tests.test_portability_scope_and_restore_cross_backend import (  # noqa: F401
    test_bundle_reconciles_projected_citations_with_the_concept,
    test_extended_vault_citations_require_a_representable_list,
)

_TABLES = (
    "pinakes_record_claims",
    "pinakes_record_sources",
    "pinakes_records",
    "memory_embedding_models",
    "memory_compressed_variants",
    "kg_triples",
    "memory_archive",
    "memory_branches",
    "memory_versions",
    "memories",
    # Deleting a memory leaves its last version behind on some engines.
    "memory_versions",
    "deletion_log",
)


async def _empty(store) -> None:  # noqa: F811 (imported pytest fixture)
    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        for table in _TABLES:
            await ops.execute(f"DELETE FROM {table}")


@pytest_asyncio.fixture(params=["oracle", "db2"])
async def backend(request, monkeypatch):
    name = request.param
    variable = f"MNEMOS_TEST_{name.upper()}_DSN"
    dsn = os.getenv(variable)
    if not dsn:
        pytest.skip(f"set {variable} for the live {name} checks")
    # The schema is shared with the other live suites: its width is kept.
    monkeypatch.delenv("MNEMOS_EMBEDDING_DIM", raising=False)
    store = await build_live_backend(name, dsn)  # noqa: F811 (imported pytest fixture)
    try:
        width = await provisioned_embedding_width(store)
        if width is not None:
            monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", str(width))
        await _empty(store)
        yield name, store
        await _empty(store)
    finally:
        await store.close()


# Collect every shared check that takes a store, where ``backend`` is this file's.
for _module, _tag in (
    (r2, "r2"),
    (r3, "r3"),
    (r4, "r4"),
    (r7b, "r7b"),
    (boundaries, "boundaries"),
    (compiled, "compiled"),
    (compiled_deletions, "compiled_deletions"),
    (history, "history"),
    (release, "release"),
    (restore, "restore"),
):
    for _name, _check in list(vars(_module).items()):
        if _name.startswith("test_") and "backend" in inspect.signature(_check).parameters:
            globals()[f"test_{_tag}_{_name.removeprefix('test_')}"] = pytest.mark.asyncio(_check)
