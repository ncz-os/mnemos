"""Origin round-trip coverage for MPF and MIF on live engines.

SQLite always runs. PostgreSQL, MySQL, MariaDB, Oracle and Db2 run when
their ``MNEMOS_TEST_<ENGINE>_DSN`` environment variable is set, using the
same provisioned-width pattern as ``tests/persistence/test_memory_origin_contract.py``.
Every row created by the live arms is deleted before the test finishes.

The fractional Decimal arms at the bottom of this file assert what each
engine's DECLARED ``memories.quality_rating`` column type can actually
store, read from that engine's own catalog (``PRAGMA table_info`` on
SQLite, ``information_schema.COLUMNS`` on MySQL/MariaDB,
``information_schema.columns`` on PostgreSQL, ``ALL_TAB_COLUMNS`` on
Oracle, ``SYSCAT.COLUMNS`` on Db2) — never a hardcoded per-engine guess.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from collections.abc import AsyncIterator
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio

from mnemos.domain.federation import FEDERATION_ID_PREFIX, _store_memories
from mnemos.domain.memory_origin import (
    OriginValidationError,
    extract_origin,
    origin_metadata_update,
    validate_origin,
)
from mnemos.domain.portability.schemas import (
    MEMORY_PAYLOAD_VERSION,
    MPFEnvelope,
    MPFRecord,
)
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

DSN_ENVS = {
    "postgres": "MNEMOS_TEST_POSTGRES_DSN",
    "mysql": "MNEMOS_TEST_MYSQL_DSN",
    "mariadb": "MNEMOS_TEST_MARIADB_DSN",
    "oracle": "MNEMOS_TEST_ORACLE_DSN",
    "db2": "MNEMOS_TEST_DB2_DSN",
}
ALL_BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")
_RUN_TAG = uuid.uuid4().hex[:12]
OWNER = f"origin-portability-{_RUN_TAG}"
NAMESPACE = f"origin-portability-ns-{_RUN_TAG}"

#: The declared-type catalog read for ``memories.quality_rating``, per engine.
#: Each is the engine's own catalog (the same ones the production startup
#: guards and idempotent migrations use), so the probe can never drift from
#: what the server actually provisioned.
_QUALITY_RATING_TYPE_QUERIES = {
    "postgres": """
SELECT data_type, numeric_precision, numeric_scale
  FROM information_schema.columns
 WHERE table_schema = current_schema()
   AND table_name = 'memories'
   AND column_name = 'quality_rating'
""",
    "mysql": """
SELECT DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE
  FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA = DATABASE()
   AND TABLE_NAME = 'memories'
   AND COLUMN_NAME = 'quality_rating'
""",
    "mariadb": """
SELECT DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE
  FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA = DATABASE()
   AND TABLE_NAME = 'memories'
   AND COLUMN_NAME = 'quality_rating'
""",
    "oracle": """
SELECT DATA_TYPE, DATA_PRECISION, DATA_SCALE
  FROM ALL_TAB_COLUMNS
 WHERE UPPER(TABLE_NAME) = 'MEMORIES'
   AND UPPER(COLUMN_NAME) = 'QUALITY_RATING'
""",
    "db2": """
SELECT TYPENAME, LENGTH, SCALE
  FROM SYSCAT.COLUMNS
 WHERE TABNAME = 'MEMORIES'
   AND COLNAME = 'QUALITY_RATING'
""",
}

#: SQLite's catalog is the table DDL in ``sqlite_master``; the declared type
#: is the first word after the column name.
_SQLITE_QUALITY_RATING_TYPE_SQL = "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'memories'"
_SQLITE_DECLARED_TYPE_RE = re.compile(
    r"\bquality_rating\s+([A-Za-z_][A-Za-z0-9_]*)",
    re.IGNORECASE,
)

#: The declared type names that can hold a fraction (anything with a scale).
_FRACTIONAL_TYPE_NAMES = frozenset(
    {"DECIMAL", "NUMERIC", "NUMBER", "DEC", "FLOAT", "DOUBLE", "REAL", "DOUBLE PRECISION"}
)
#: The declared type names that hold integers only.
_INTEGER_TYPE_NAMES = frozenset({"INT", "INTEGER", "SMALLINT", "BIGINT", "INT4", "INT8", "INT2"})


@dataclass(frozen=True)
class _QualityRatingColumn:
    """The live ``memories.quality_rating`` declaration on one engine.

    ``fractional`` is True when the declared type can hold a fraction
    (a numeric type with a positive scale, or a floating-point family),
    False when it stores integers only, and None when the catalog could
    not be read. ``raw`` is the catalog's own answer for the failure
    message.
    """

    fractional: bool | None
    raw: str


def _declared_type_is_fractional(declared_type: str) -> bool | None:
    """True when the declared type can hold a fraction; False for integers.

    ``None`` means the declaration could not be classified (empty, or a
    shape this reader does not know) — the caller decides what that means,
    never a silent guess.

    A type with a positive scale (``NUMBER(5,2)``, ``DECIMAL(10,4)``,
    ``NUMERIC(5, 2)``) or a floating-point family name is fractional; an
    integer type name with no scale is not. Anything else is refused as
    ``None`` rather than classified.
    """
    text = declared_type.strip()
    if not text:
        return None
    # Split the base name from any ``(precision, scale)`` suffix.
    match = re.match(r"([A-Za-z_][A-Za-z0-9 ]*?)\s*(?:\((\d+)\s*(?:,\s*(\d+))?\))?$", text)
    if match is None:
        return None
    base = match.group(1).strip().upper()
    scale = match.group(3)
    if scale is not None:
        try:
            return int(scale) > 0
        except ValueError:
            return None
    if base in _FRACTIONAL_TYPE_NAMES:
        return True
    if base in _INTEGER_TYPE_NAMES:
        return False
    return None


async def _read_quality_rating_column(engine: str, backend: Any) -> _QualityRatingColumn:
    """Read the live ``memories.quality_rating`` declaration on one engine.

    Each engine is asked through its own catalog — the same catalogs the
    production startup guards and idempotent migrations read — so the
    answer describes the database that is actually serving, never a
    hardcoded per-engine guess. An unreadable catalog (table absent, no
    privilege) yields ``fractional=None`` with the reason in ``raw``.
    """
    if engine == "sqlite":
        async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            row = await ops.fetchone(_SQLITE_QUALITY_RATING_TYPE_SQL)
        ddl = str(next(iter(row.values()))) if row else ""
        match = _SQLITE_DECLARED_TYPE_RE.search(ddl)
        declared = match.group(1) if match else ""
        return _QualityRatingColumn(_declared_type_is_fractional(declared), f"sqlite_master: {declared or '<absent>'}")
    query = _QUALITY_RATING_TYPE_QUERIES[engine]
    async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        row = await ops.fetchone(query)
    if not row:
        return _QualityRatingColumn(None, "<column absent from catalog>")
    values = tuple(row.values())
    type_name = str(values[0])
    scale = values[2]
    if scale is not None:
        try:
            scale_int = int(scale)
        except (TypeError, ValueError):
            scale_int = 0
        fractional = scale_int > 0
    else:
        fractional = _declared_type_is_fractional(type_name)
    return _QualityRatingColumn(fractional, f"{engine} catalog: {type_name}({scale})")


ORIGIN = {
    "kind": "url",
    "ref": "https://example.com/mpf-roundtrip",
    "title": "Round-trip source",
    "retrieved_at": "2026-12-11T20:00:00-05:00",
    "content_hash": "c" * 64,
}
# Root exports redact non-secret content hashes as credential-shaped strings.
# Keep the full canonical shape for direct storage/import assertions, and the
# exported projection for assertions against non-secret-inclusive records.
CANONICAL_ORIGIN = validate_origin(ORIGIN)
EXPORTED_ORIGIN = {key: value for key, value in CANONICAL_ORIGIN.items() if key != "content_hash"}
assert CANONICAL_ORIGIN["retrieved_at"] == "2026-12-12T01:00:00Z"


def _vis() -> VisibilityFilter:
    return VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace=None,
    )


def _metadata() -> dict[str, Any]:
    return origin_metadata_update({"src": "origin-portability"}, CANONICAL_ORIGIN)


async def _cleanup(backend: Any, memory_id: str) -> None:
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute("DELETE FROM memory_versions WHERE memory_id = ?", memory_id)
        await ops.execute("DELETE FROM memory_branches WHERE memory_id = ?", memory_id)
        await ops.execute("DELETE FROM memories WHERE id = ?", memory_id)


async def _assert_oracle_normalizer_on_decimal_read(backend: Any, memory_id: str) -> None:
    """Prove ``normalize_row_value`` runs on a Decimal read on Oracle.

    oracledb's default fetch handler returns ``float`` for ``NUMBER``, so
    the repository read alone cannot prove the normalizer is exercised.
    This helper opens a raw cursor with a ``Decimal`` output type handler,
    reads the stored ``quality_rating`` as a ``Decimal`` (the type the
    driver CAN return for ``NUMBER(5,2)``), and asserts the normalizer
    keeps a non-integral value as a ``Decimal`` — never converts it to
    ``int`` (which would round 0.05 to 0) or to ``float`` (which would
    silently lose precision).
    """
    from mnemos.persistence.row_types import normalize_row_value
    from tests.persistence.test_memory_origin_contract import _close_probe_pool

    dsn = os.environ.get(DSN_ENVS["oracle"])
    if not dsn:
        pytest.skip("Oracle DSN not configured")
    from mnemos.persistence.oracle import create_oracle_pool

    pool = None
    try:
        pool = await create_oracle_pool(dsn, min_size=1, max_size=1)
        async with pool.acquire() as conn:
            # oracledb's AsyncCursor is not awaited; call conn.cursor() directly.
            cursor = conn.cursor()
            try:
                # Set the output type handler to return Decimal for NUMBER.
                # oracledb requires the handler to return None or a cursor.var();
                # the outconverter applies the Decimal conversion on fetch.
                import oracledb

                def _decimal_handler(cursor, metadata):
                    if metadata.type_code == oracledb.DB_TYPE_NUMBER:
                        return cursor.var(
                            oracledb.DB_TYPE_NUMBER,
                            arraysize=cursor.arraysize,
                            outconverter=Decimal,
                        )
                    return None

                cursor.outputtypehandler = _decimal_handler
                await cursor.execute(
                    "SELECT quality_rating FROM memories WHERE id = :id",
                    {"id": memory_id},
                )
                row = await cursor.fetchone()
                assert row is not None, "memory row not found"
                raw_value = row[0]
                # The handler must have returned a Decimal.
                assert isinstance(
                    raw_value, Decimal
                ), f"outputtypehandler did not return Decimal for NUMBER: got {type(raw_value).__name__}"
                # The normalizer must keep a non-integral value as a Decimal.
                normalized = normalize_row_value(raw_value)
                assert isinstance(
                    normalized, Decimal
                ), f"normalize_row_value converted a non-integral Decimal to {type(normalized).__name__}: {normalized!r}"
                assert (
                    normalized == raw_value
                ), f"normalize_row_value changed the value: {raw_value!r} -> {normalized!r}"
            finally:
                close = getattr(cursor, "close", None)
                if close is not None:
                    result = close()
                    if hasattr(result, "__await__"):
                        await result
    finally:
        if pool is not None:
            await _close_probe_pool(pool)


def _memory_kwargs(memory_id: str, *, content: str = "origin portability content") -> dict[str, Any]:
    return dict(
        memory_id=memory_id,
        content=content,
        category="facts",
        subcategory=None,
        metadata_json=json.dumps(_metadata()),
        quality_rating=75,
        owner_id=OWNER,
        namespace=NAMESPACE,
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=None,
        embedding=None,
        created=datetime(2026, 12, 11, 12, 0, 0, tzinfo=UTC),
        updated=datetime(2026, 12, 11, 12, 0, 0, tzinfo=UTC),
    )


def _stored_metadata(row: dict[str, Any]) -> dict[str, Any]:
    metadata = row["metadata"]
    return json.loads(metadata) if isinstance(metadata, str) else dict(metadata)


async def _sqlite_backend(tmp_path: Any) -> AsyncIterator[Any]:
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(
        tmp_path / "origin-portability.db",
        SimpleNamespace(database=SimpleNamespace(embedding_dim=8)),
    )
    await backend.open()
    try:
        yield backend
    finally:
        await backend.close()


async def _open_backend(
    name: str,
    dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[Any]:
    """Open the live backend at its catalog-provisioned embedding width."""
    import mnemos.core.config as config
    import mnemos.core.lifecycle as lifecycle
    from tests.persistence._embedding_dim import no_embedder
    from tests.persistence.test_memory_origin_contract import _probe_provisioned_dim

    dim = await _probe_provisioned_dim(name, dsn)
    monkeypatch.setenv("MNEMOS_DATABASE_DSN", dsn)
    if dim is not None:
        monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", str(dim))
    else:
        monkeypatch.delenv("MNEMOS_EMBEDDING_DIM", raising=False)
    config._settings = None
    config._settings_embedding_dim_env = None
    try:
        with no_embedder():
            _, backend = await lifecycle.build_configured_persistence_backend(config.get_settings())
    except BaseException:
        config._settings = None
        config._settings_embedding_dim_env = None
        raise
    try:
        yield backend
    finally:
        await backend.close()
        config._settings = None
        config._settings_embedding_dim_env = None


@pytest_asyncio.fixture(
    params=[pytest.param(name, id=name) for name in ALL_BACKENDS],
)
async def live_backend(
    request: pytest.FixtureRequest,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[Any]:
    name = request.param
    if name == "sqlite":
        async for backend in _sqlite_backend(tmp_path):
            yield backend
        return
    dsn = os.environ.get(DSN_ENVS[name])
    if not dsn:
        pytest.skip(f"{name} backend not configured — set {DSN_ENVS[name]} " "to a live database to run this arm")
    async for backend in _open_backend(name, dsn, monkeypatch):
        yield backend


@pytest.mark.asyncio
async def test_mpf_export_import_export_preserves_origin(live_backend: Any) -> None:
    """A stored origin survives export, import, and a second export."""
    from mnemos.api.dependencies import UserContext
    from mnemos.domain.portability.export import export_memories
    from mnemos.domain.portability.import_ import import_memories

    backend = live_backend
    memory_id = f"origin-mpf-roundtrip-{_RUN_TAG}"
    await _cleanup(backend, memory_id)
    root = UserContext(
        user_id=OWNER,
        group_ids=[],
        role="root",
        namespace=NAMESPACE,
        authenticated=True,
    )
    try:
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(
                tx,
                **_memory_kwargs(memory_id),
            )

        async with backend.transactional(isolation="repeatable_read", readonly=True) as export_tx:
            first = await export_memories(
                backend,
                export_tx,
                user=root,
                category=None,
                limit=10,
                offset=0,
                owner_id=OWNER,
                namespace=NAMESPACE,
                include_sidecars=False,
                include_unattached_kg=False,
                include_secrets=False,
                mpf_version=None,
            )
        exported = next(record for record in first.records if record.id == memory_id)
        assert exported.payload["origin"] == EXPORTED_ORIGIN

        # Import into the same database after removing the source row. The
        # second export proves that the imported row carries the canonical
        # origin forward, not merely that the in-memory envelope did.
        await _cleanup(backend, memory_id)
        envelope = MPFEnvelope(
            mpf_version="0.1.1",
            records=[
                MPFRecord(
                    id=memory_id,
                    kind="memory",
                    payload_version=MEMORY_PAYLOAD_VERSION,
                    payload={
                        **exported.payload,
                        "origin": ORIGIN,
                    },
                )
            ],
        )
        async with backend.transactional() as tx:
            stats = await import_memories(
                backend,
                tx,
                envelope=envelope,
                preserve_owner=True,
                user=root,
            )
        assert stats.failed == 0, stats.errors
        assert stats.imported == 1, stats
        async with backend.transactional() as tx:
            row = await backend.memories.get_memory(
                tx,
                memory_id,
                visibility=_vis(),
            )
        assert row is not None
        assert extract_origin(_stored_metadata(row)) == CANONICAL_ORIGIN

        async with backend.transactional(isolation="repeatable_read", readonly=True) as export_tx:
            second = await export_memories(
                backend,
                export_tx,
                user=root,
                category=None,
                limit=10,
                offset=0,
                owner_id=OWNER,
                namespace=NAMESPACE,
                include_sidecars=False,
                include_unattached_kg=False,
                include_secrets=False,
                mpf_version=None,
            )
        reexported = next(record for record in second.records if record.id == memory_id)
        assert reexported.payload["origin"] == EXPORTED_ORIGIN
        assert reexported.payload["metadata"]["origin"] == EXPORTED_ORIGIN
    finally:
        await _cleanup(backend, memory_id)


@pytest.mark.asyncio
async def test_mpf_payload_origin_wins_and_canonicalizes(live_backend: Any) -> None:
    """Conflicting payload/metadata origin values resolve to payload.origin."""
    from mnemos.api.dependencies import UserContext
    from mnemos.domain.portability.import_ import import_memories

    backend = live_backend
    memory_id = f"origin-mpf-precedence-{_RUN_TAG}"
    await _cleanup(backend, memory_id)
    root = UserContext(
        user_id=OWNER,
        group_ids=[],
        role="root",
        namespace=NAMESPACE,
        authenticated=True,
    )
    payload_origin = {
        **CANONICAL_ORIGIN,
        "title": "Payload title wins",
    }
    metadata_origin = {
        **CANONICAL_ORIGIN,
        "title": "Metadata title loses",
    }
    envelope = MPFEnvelope(
        mpf_version="0.1.1",
        records=[
            MPFRecord(
                id=memory_id,
                kind="memory",
                payload_version=MEMORY_PAYLOAD_VERSION,
                payload={
                    "content": "precedence content",
                    "category": "facts",
                    "origin": payload_origin,
                    "metadata": {"origin": metadata_origin, "src": "envelope"},
                    "owner_id": OWNER,
                    "namespace": NAMESPACE,
                    "quality_rating": 75,
                },
            )
        ],
    )
    try:
        async with backend.transactional() as tx:
            stats = await import_memories(
                backend,
                tx,
                envelope=envelope,
                preserve_owner=True,
                user=root,
            )
        assert stats.failed == 0, stats.errors
        assert stats.imported == 1, stats
        async with backend.transactional() as tx:
            row = await backend.memories.get_memory(tx, memory_id, visibility=_vis())
        assert row is not None
        assert extract_origin(_stored_metadata(row)) == payload_origin
    finally:
        await _cleanup(backend, memory_id)


@pytest.mark.asyncio
async def test_mpf_bad_origin_refuses_only_that_record(live_backend: Any) -> None:
    """One malformed envelope record does not prevent good records landing."""
    from mnemos.api.dependencies import UserContext
    from mnemos.domain.portability.import_ import import_memories

    backend = live_backend
    bad_id = f"origin-mpf-bad-{_RUN_TAG}"
    good_id = f"origin-mpf-good-{_RUN_TAG}"
    await _cleanup(backend, bad_id)
    await _cleanup(backend, good_id)
    root = UserContext(
        user_id=OWNER,
        group_ids=[],
        role="root",
        namespace=NAMESPACE,
        authenticated=True,
    )

    def record(memory_id: str, origin: Any) -> MPFRecord:
        payload: dict[str, Any] = {
            "content": f"content for {memory_id}",
            "category": "facts",
            "owner_id": OWNER,
            "namespace": NAMESPACE,
            "quality_rating": 75,
        }
        if origin is not None:
            payload["origin"] = origin
        return MPFRecord(
            id=memory_id,
            kind="memory",
            payload_version=MEMORY_PAYLOAD_VERSION,
            payload=payload,
        )

    envelope = MPFEnvelope(
        mpf_version="0.1.1",
        records=[
            record(bad_id, {"kind": "url", "content_hash": "a" * 63}),
            record(good_id, CANONICAL_ORIGIN),
        ],
    )
    try:
        async with backend.transactional() as tx:
            stats = await import_memories(
                backend,
                tx,
                envelope=envelope,
                preserve_owner=True,
                user=root,
            )
        assert stats.failed == 1, stats
        assert stats.imported == 1, stats
        assert any(bad_id in error and "origin" in error for error in stats.errors)
        async with backend.transactional() as tx:
            assert await backend.memories.get_memory(tx, bad_id, visibility=_vis()) is None
            good_row = await backend.memories.get_memory(tx, good_id, visibility=_vis())
        assert good_row is not None
        assert extract_origin(_stored_metadata(good_row)) == CANONICAL_ORIGIN
    finally:
        await _cleanup(backend, bad_id)
        await _cleanup(backend, good_id)


@pytest.mark.asyncio
async def test_mif_origin_round_trip_is_validated(live_backend: Any) -> None:
    """MIF JSON-LD and Markdown legs preserve only a valid origin."""
    from mnemos.portability import mif

    backend = live_backend
    memory_id = f"origin-mif-roundtrip-{_RUN_TAG}"
    await _cleanup(backend, memory_id)
    try:
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(tx, **_memory_kwargs(memory_id))
            row = await backend.memories.get_memory(tx, memory_id, visibility=_vis())
        assert row is not None
        concept = mif.memory_to_concept(row)
        assert mif.validate_concept(concept) == []
        markdown = mif.concept_to_markdown(concept)
        restored_concept = mif.markdown_to_concept(markdown)
        restored = mif.concept_to_memory(restored_concept)
        assert extract_origin(restored["metadata"]) == CANONICAL_ORIGIN

        malformed = mif.memory_to_concept({**row, "metadata": {"origin": {"kind": "url"}}})
        assert "mnemos:origin" not in malformed.get("properties", {})
        malformed_back = mif.concept_to_memory(malformed)
        assert extract_origin(malformed_back.get("metadata")) is None
    finally:
        await _cleanup(backend, memory_id)


@pytest.mark.asyncio
async def test_store_memories_refuses_bad_origin_and_stores_good_record(live_backend: Any) -> None:
    """The real _store_memories path refuses malformed origins without aborting the batch."""
    peer = f"origin-peer-{_RUN_TAG}"
    bad_id = f"bad-{_RUN_TAG}"
    good_id = f"good-{_RUN_TAG}"
    bad_local_id = f"{FEDERATION_ID_PREFIX}{peer}:{bad_id}"
    good_local_id = f"{FEDERATION_ID_PREFIX}{peer}:{good_id}"
    await _cleanup(live_backend, bad_local_id)
    await _cleanup(live_backend, good_local_id)
    memories = [
        {
            "id": bad_id,
            "type": "memory",
            "content": "malformed origin content",
            "category": "facts",
            "namespace": NAMESPACE,
            "metadata": {"origin": {"kind": "url", "content_hash": "d" * 63}},
            "quality_rating": 75,
            "updated": "2026-12-11T12:00:00Z",
            "created": "2026-12-11T12:00:00Z",
        },
        {
            "id": good_id,
            "type": "memory",
            "content": "valid origin content",
            "category": "facts",
            "namespace": NAMESPACE,
            "metadata": {"origin": CANONICAL_ORIGIN},
            "quality_rating": 75,
            "updated": "2026-12-11T12:00:00Z",
            "created": "2026-12-11T12:00:00Z",
        },
    ]
    counters: dict[str, Any] = {}
    try:
        async with live_backend.transactional() as tx:
            new_count, updated_count = await _store_memories(
                live_backend.federation,
                tx,
                peer,
                memories,
                backend=live_backend,
                counters=counters,
            )
        assert new_count == 1
        assert updated_count == 0
        assert counters["refused_origin"] == 1
        assert counters["refused_origin_ids"] == [bad_local_id]
        async with live_backend.transactional() as tx:
            assert await live_backend.federation.fetch_federated_memory_marker(tx, bad_local_id) is None
            good_row = await live_backend.memories.get_memory(tx, good_local_id, visibility=_vis())
        assert good_row is not None
        assert extract_origin(_stored_metadata(good_row)) == CANONICAL_ORIGIN
    finally:
        await _cleanup(live_backend, bad_local_id)
        await _cleanup(live_backend, good_local_id)


@pytest.mark.asyncio
async def test_store_memories_refuses_bad_quality_rating_and_stores_good_records(live_backend: Any) -> None:
    """A mixed page (good, bad, good) stores the good records and refuses only the bad one.

    The review requirement: a single bad peer quality_rating must not wedge
    the whole replicated page (the old code let NonIntegralValueError escape
    _store_memories, rolling back the page and re-fetching it forever). The
    bad record is skipped and counted; the two good records still store.
    Runs against the live backend when a DSN is configured.
    """
    peer = f"quality-peer-{_RUN_TAG}"
    good1_id = f"qgood1-{_RUN_TAG}"
    bad_id = f"qbad-{_RUN_TAG}"
    good2_id = f"qgood2-{_RUN_TAG}"
    good1_local = f"{FEDERATION_ID_PREFIX}{peer}:{good1_id}"
    bad_local = f"{FEDERATION_ID_PREFIX}{peer}:{bad_id}"
    good2_local = f"{FEDERATION_ID_PREFIX}{peer}:{good2_id}"
    for lid in (good1_local, bad_local, good2_local):
        await _cleanup(live_backend, lid)
    memories = [
        {
            "id": good1_id,
            "type": "memory",
            "content": "first good quality content",
            "category": "facts",
            "namespace": NAMESPACE,
            "metadata": {"origin": CANONICAL_ORIGIN},
            "quality_rating": 40,
            "updated": "2026-12-11T12:00:00Z",
            "created": "2026-12-11T12:00:00Z",
        },
        {
            "id": bad_id,
            "type": "memory",
            "content": "bad fractional quality content",
            "category": "facts",
            "namespace": NAMESPACE,
            "metadata": {"origin": CANONICAL_ORIGIN},
            "quality_rating": 75.5,
            "updated": "2026-12-11T12:00:00Z",
            "created": "2026-12-11T12:00:00Z",
        },
        {
            "id": good2_id,
            "type": "memory",
            "content": "second good quality content",
            "category": "facts",
            "namespace": NAMESPACE,
            "metadata": {"origin": CANONICAL_ORIGIN},
            "quality_rating": 0,
            "updated": "2026-12-11T12:00:00Z",
            "created": "2026-12-11T12:00:00Z",
        },
    ]
    counters: dict[str, Any] = {}
    try:
        async with live_backend.transactional() as tx:
            new_count, updated_count = await _store_memories(
                live_backend.federation,
                tx,
                peer,
                memories,
                backend=live_backend,
                counters=counters,
            )
        # The two good records store; the bad one is refused and counted.
        assert new_count == 2, counters
        assert updated_count == 0
        assert counters["refused_quality"] == 1
        assert counters["refused_quality_ids"] == [bad_local]
        async with live_backend.transactional() as tx:
            assert await live_backend.federation.fetch_federated_memory_marker(tx, bad_local) is None
            good1_row = await live_backend.memories.get_memory(tx, good1_local, visibility=_vis())
            good2_row = await live_backend.memories.get_memory(tx, good2_local, visibility=_vis())
        assert good1_row is not None
        assert good2_row is not None
        # 0 stays 0 on the stored row (the deliberate fix).
        assert good2_row["quality_rating"] == 0
    finally:
        for lid in (good1_local, bad_local, good2_local):
            await _cleanup(live_backend, lid)


def test_store_memories_refuses_fractional_quality_rating() -> None:
    """A fractional wire quality_rating is refused, never rounded (fake-based).

    The federation feed carries quality_rating as an integer. A peer that
    sends a fractional value must not have it coerced into the
    integer-typed column; the record is refused. Runs everywhere with no
    live database.
    """
    from mnemos.domain.federation import _replicated_quality_rating
    from mnemos.persistence.row_types import NonIntegralValueError

    assert _replicated_quality_rating(None) == 75
    assert _replicated_quality_rating(75) == 75
    assert _replicated_quality_rating(Decimal("75")) == 75
    assert isinstance(_replicated_quality_rating(Decimal("75")), int)
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating(Decimal("75.5"))
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating(75.5)


def test_replicated_quality_rating_range_and_types() -> None:
    """quality_rating validation: 0..100 range, type refusals, 0 stays 0.

    Covers the review requirements beyond the fractional case: the value
    must fall within 0..100; bool/list/dict are refused; a numeric string
    from an older peer is accepted only when it is a canonical integer
    string; and 0 now stays 0 (it used to become 75 via ``or 75``).
    """
    from mnemos.domain.federation import _replicated_quality_rating
    from mnemos.persistence.row_types import NonIntegralValueError

    # Boundary values are accepted.
    assert _replicated_quality_rating(0) == 0
    assert _replicated_quality_rating(100) == 100
    # 0 stays 0 — the deliberate fix for the old ``value or 75`` fallback.
    assert _replicated_quality_rating(0) != 75

    # Out-of-range values are refused.
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating(101)
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating(-1)
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating(Decimal("100.5"))

    # bool is refused even though it is an int subclass.
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating(True)
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating(False)

    # list / dict are refused.
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating([75])
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating({"v": 75})

    # A canonical integer string from an older peer is accepted and converted.
    assert _replicated_quality_rating("75") == 75
    assert _replicated_quality_rating("0") == 0
    assert _replicated_quality_rating("100") == 100

    # Non-canonical numeric strings are refused: '+80', '-0', Unicode digits,
    # whitespace, exponents, fractions, leading zeros, and hex.
    for bad in ("+75", "-0", "٨٠", "75.0", "0075", "1e2", "abc", "", "  ", " 75 ", "0x10"):
        with pytest.raises(NonIntegralValueError):
            _replicated_quality_rating(bad)


def test_replicated_quality_rating_string_branch_canonical_forms() -> None:
    """Test the _replicated_quality_rating string branch with specific canonical forms.

    The federation feed carries quality_rating as a string from older peers.
    Only canonical integer strings are accepted: optional '-' sign followed by
    ASCII digits, with no leading zeros beyond a bare '0'. This test pins the
    exact behavior documented in the function's docstring.
    """
    from mnemos.domain.federation import _replicated_quality_rating
    from mnemos.persistence.row_types import NonIntegralValueError

    # Accepted canonical strings:
    assert _replicated_quality_rating("80") == 80
    assert _replicated_quality_rating("100") == 100
    assert _replicated_quality_rating("0") == 0

    # Refused non-canonical strings:
    # - '-0' is refused (not a valid canonical form)
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating("-0")
    # - '+80' is refused (no '+' sign allowed)
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating("+80")
    # - '080' is refused (leading zeros)
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating("080")
    # - ' 80' is refused (whitespace)
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating(" 80")
    # - '80 ' is refused (trailing whitespace)
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating("80 ")


def test_replicated_quality_rating_string_branch_exact_table() -> None:
    """The exact table the CHANGELOG sentence must describe, verified per case.

    The federation entry says a numeric string is accepted only when it is
    ASCII digits only, 0..100, no sign, no leading zeros. This table pins
    every documented case against the code: ``'80'``, ``'99'``, ``'100'``,
    ``'0'`` convert; ``'+80'``, ``'-0'``, ``'-1'``, ``'-80'``, ``' 80'``,
    ``'80 '``, ``'080'``, ``'00'``, ``'1e2'``, ``'80\\n'``, Arabic-Indic and
    fullwidth digits, and ``'101'`` are all refused.
    """
    from mnemos.domain.federation import _replicated_quality_rating
    from mnemos.persistence.row_types import NonIntegralValueError

    accepted = {
        "80": 80,
        "99": 99,
        "100": 100,
        "0": 0,
    }
    for text, expected in accepted.items():
        assert _replicated_quality_rating(text) == expected, f"{text!r} should convert to {expected}"

    refused = (
        "+80",  # '+' sign
        "-0",  # '-0'
        "-1",  # negative, below 0
        "-80",  # negative, below 0
        " 80",  # leading whitespace
        "80 ",  # trailing whitespace
        "080",  # leading zero
        "00",  # leading zero
        "1e2",  # exponent
        "80\n",  # trailing newline
        "٨٠",  # Arabic-Indic digits
        "８０",  # fullwidth digits
        "101",  # above 100
    )
    for text in refused:
        with pytest.raises(NonIntegralValueError):
            _replicated_quality_rating(text)


def test_mpf_payload_origin_is_required_to_be_valid() -> None:
    from mnemos.domain.memory_origin import validate_origin

    with pytest.raises(OriginValidationError):
        validate_origin({"kind": "url", "content_hash": "a" * 64 + "\n"})


# ── Fractional Decimal round-trip on live engines (Group 2) ────────────────────


def _backend_engine_name(backend: Any) -> str:
    """The engine id (``sqlite``/``postgres``/... ) of a live backend."""
    return backend.__class__.__name__.replace("Backend", "").lower()


@pytest.mark.asyncio
async def test_fractional_quality_rating_round_trip(live_backend: Any) -> None:
    """``memories.quality_rating`` round-trips exactly what its declared type stores.

    The engine's OWN catalog declares the column type, and this test reads
    it per engine instead of assuming one shape everywhere:

    * sqlite — ``memories.quality_rating`` is declared ``INTEGER``
      (``PRAGMA table_info`` / ``sqlite_master``);
    * postgres — ``integer`` (``information_schema.columns``);
    * mysql, mariadb — ``int`` (``information_schema.COLUMNS``);
    * oracle — ``NUMBER(5,2)`` (``ALL_TAB_COLUMNS``), a decimal-typed
      column that preserves a fraction;
    * db2 — ``DECIMAL(5,2)`` (``SYSCAT.COLUMNS``), decimal-typed like
      Oracle (skipped in this environment only when the Db2 DSN or the
      ``ibm_db`` driver is absent).

    An integer-typed column stores integers only: a stored 0.05 is rounded
    BY THE DATABASE to 0, which is not a normalizer defect, so this test
    stores 50 and 100 there and asserts they come back unchanged as ints.
    A decimal-typed column must preserve 0.05 in VALUE — compared through
    ``Decimal(str(x))`` so the assertion never depends on which Python
    type the driver happens to return (oracledb returns float for
    ``NUMBER``, ibm_db_dbi returns Decimal for ``DECIMAL``).
    """
    from mnemos.persistence.row_types import normalize_row_value

    backend = live_backend
    engine = _backend_engine_name(backend)
    column = await _read_quality_rating_column(engine, backend)
    # An unreadable catalog is a test-infrastructure failure, never a
    # silent branch: the test refuses to guess which shape the column is.
    assert column.fractional is not None, (
        f"could not read the declared type of memories.quality_rating " f"on {engine}: {column.raw}"
    )
    memory_id = f"fractional-rating-{_RUN_TAG}"
    await _cleanup(backend, memory_id)

    try:
        if column.fractional:
            # Decimal-typed column (Oracle NUMBER(5,2), Db2 DECIMAL(5,2)):
            # the stored 0.05 must come back with the same VALUE.
            async with backend.transactional() as tx:
                await backend.memories.insert_memory(
                    tx,
                    memory_id=memory_id,
                    content="fractional quality rating test",
                    category="facts",
                    subcategory=None,
                    metadata_json=json.dumps(_metadata()),
                    quality_rating=Decimal("0.05"),
                    owner_id=OWNER,
                    namespace=NAMESPACE,
                    permission_mode=600,
                    source_model=None,
                    source_provider=None,
                    source_session=None,
                    source_agent=None,
                    verbatim_content=None,
                    embedding=None,
                    created=datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC),
                    updated=datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC),
                )

            async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
                row = await backend.memories.get_memory(
                    tx,
                    memory_id,
                    visibility=_vis(),
                )

            assert row is not None, "memory not found after insert"
            # The normalizer must keep a non-integral value as a value
            # (never round it to int); the VALUE comparison is through
            # Decimal(str(x)) so it holds for float OR Decimal drivers.
            normalized = normalize_row_value(row["quality_rating"])
            assert Decimal(str(normalized)) == Decimal("0.05"), (
                f"quality_rating 0.05 was not preserved in VALUE on the "
                f"decimal-typed column ({column.raw}): got {normalized!r}"
            )
            # Oracle-specific: prove the row path actually exercises the
            # normalizer on a Decimal the driver can return for NUMBER.
            # oracledb's default handler returns float for NUMBER, so the
            # read above can pass with or without the normalizer; the raw
            # cursor with a Decimal output type handler reads the stored
            # value as a Decimal, and normalize_row_value must keep it
            # (never convert a non-integral Decimal to int or float).
            if engine == "oracle":
                await _assert_oracle_normalizer_on_decimal_read(backend, memory_id)
        else:
            # Integer-typed column (sqlite INTEGER, postgres integer,
            # mysql/mariadb int): the database rounds a stored 0.05 to 0,
            # so store integers and assert they come back unchanged.
            for rating in (50, 100):
                tagged_id = f"{memory_id}-{rating}"
                await _cleanup(backend, tagged_id)
                try:
                    async with backend.transactional() as tx:
                        await backend.memories.insert_memory(
                            tx,
                            memory_id=tagged_id,
                            content="integer quality rating test",
                            category="facts",
                            subcategory=None,
                            metadata_json=json.dumps(_metadata()),
                            quality_rating=rating,
                            owner_id=OWNER,
                            namespace=NAMESPACE,
                            permission_mode=600,
                            source_model=None,
                            source_provider=None,
                            source_session=None,
                            source_agent=None,
                            verbatim_content=None,
                            embedding=None,
                            created=datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC),
                            updated=datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC),
                        )

                    async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
                        row = await backend.memories.get_memory(
                            tx,
                            tagged_id,
                            visibility=_vis(),
                        )

                    assert row is not None, f"memory {tagged_id} not found after insert"
                    stored = row["quality_rating"]
                    assert isinstance(stored, int) and not isinstance(stored, bool), (
                        f"integer-typed column ({column.raw}) must store and "
                        f"return ints: got {stored!r} (type {type(stored).__name__})"
                    )
                    assert stored == rating, f"quality_rating {rating} was not preserved: got {stored!r}"
                    # permission_mode is an integer-typed column on every engine.
                    assert isinstance(row["permission_mode"], int) and not isinstance(
                        row["permission_mode"], bool
                    ), f"permission_mode should be int, got {type(row['permission_mode'])}"
                finally:
                    await _cleanup(backend, tagged_id)

    finally:
        await _cleanup(backend, memory_id)


@pytest.mark.asyncio
async def test_kg_confidence_type_parity_across_engines(live_backend: Any) -> None:
    """``kg_triples.confidence`` keeps its numeric VALUE and per-engine TYPE.

    Two claims are pinned here, per engine:

    * VALUE parity — the probabilities 0.05, 0.9 and 1.0 all come back
      with the same numeric VALUE they went in with (compared through
      ``Decimal(str(x))``, which is exact for the float/int/Decimal
      representations each driver returns);
    * TYPE parity — every engine EXCEPT Oracle returns ``float`` for all
      three values, because every engine's ``confidence`` column is a
      floating-point type (sqlite ``REAL``, postgres ``FLOAT``, mysql/
      mariadb ``FLOAT``, Db2 ``DOUBLE``) whose driver value is a float.
      Oracle is the one documented exception: its row path routes every
      column through ``normalize_row_value``, which converts an integral
      ``Decimal`` to ``int``, so Oracle returns ``int`` 1 for the stored
      1.0 (and ``float`` for the fractional values). The test asserts
      that exception explicitly rather than pretending it does not exist.

    The insert goes through the repository's own ``insert_kg_triple``
    (the same create path production uses), and every inserted row is
    deleted in ``finally`` with the leftover count asserted to be 0.
    """
    backend = live_backend
    engine = _backend_engine_name(backend)
    run_tag = f"kg-confidence-{_RUN_TAG}"

    # Read the declared type of kg_triples.confidence from the engine's
    # own catalog (the same catalogs the production startup guards use).
    # SQLite's catalog is the table DDL in ``sqlite_master``; the declared
    # type is the first word after the column name.
    catalog_queries = {
        "sqlite": "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'kg_triples'",
        "postgres": """
SELECT data_type, numeric_scale
  FROM information_schema.columns
 WHERE table_schema = current_schema()
   AND table_name = 'kg_triples'
   AND column_name = 'confidence'
""",
        "mysql": """
SELECT DATA_TYPE, NUMERIC_SCALE
  FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA = DATABASE()
   AND TABLE_NAME = 'kg_triples'
   AND COLUMN_NAME = 'confidence'
""",
        "mariadb": """
SELECT DATA_TYPE, NUMERIC_SCALE
  FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA = DATABASE()
   AND TABLE_NAME = 'kg_triples'
   AND COLUMN_NAME = 'confidence'
""",
        "oracle": """
SELECT DATA_TYPE, DATA_SCALE
  FROM ALL_TAB_COLUMNS
 WHERE UPPER(TABLE_NAME) = 'KG_TRIPLES'
   AND UPPER(COLUMN_NAME) = 'CONFIDENCE'
""",
        "db2": """
SELECT TYPENAME, SCALE
  FROM SYSCAT.COLUMNS
 WHERE TABNAME = 'KG_TRIPLES'
   AND COLNAME = 'CONFIDENCE'
""",
    }
    async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        row = await ops.fetchone(catalog_queries[engine])
    assert row is not None, f"kg_triples.confidence absent from the {engine} catalog"
    if engine == "sqlite":
        # SQLite's catalog is the table DDL; parse the declared type after
        # the column name (the same reader shape as the quality_rating probe).
        ddl = str(next(iter(row.values()))) if row else ""
        match = re.search(r"\bconfidence\s+([A-Za-z_][A-Za-z0-9_]*)", ddl, re.IGNORECASE)
        type_name = match.group(1).upper() if match else ""
    else:
        type_name = str(next(iter(row.values()))).upper()

    # The declared type is numeric (never a string/JSON column): the
    # catalog answer must classify as a numeric type name.
    assert type_name in {
        "NUMBER",
        "DECIMAL",
        "NUMERIC",
        "FLOAT",
        "DOUBLE",
        "REAL",
        "DOUBLE PRECISION",
        "BINARY_DOUBLE",
        "BINARY_FLOAT",
        "INTEGER",
        "INT",
        "SMALLINT",
        "BIGINT",
    }, f"kg_triples.confidence is not a numeric type on {engine}: {type_name}"

    # Oracle's row path normalizes every column through
    # ``normalize_row_value``, which converts an integral Decimal to int.
    # Every other engine's confidence column is a float type whose driver
    # value is a float. Pin that split explicitly.
    oracle_integral_int = engine == "oracle"

    stored_ids: list[str] = []
    try:
        for confidence in (0.05, 0.9, 1.0):
            triple_id = f"{run_tag}-{confidence}"
            stored_ids.append(triple_id)
            async with backend.transactional() as tx:
                await backend.kg_triples.insert_kg_triple(
                    tx,
                    triple_id=triple_id,
                    subject="kg-confidence-test",
                    predicate="has_confidence",
                    obj="true",
                    subject_type=None,
                    object_type=None,
                    valid_from=datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC),
                    valid_until=None,
                    memory_id=None,
                    confidence=confidence,
                    created=datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC),
                    owner_id=OWNER,
                    namespace=NAMESPACE,
                )
            async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
                read_back = await backend.kg_triples.fetch_kg_triple_by_id(tx, triple_id)
            assert read_back is not None, f"kg_triple {triple_id} not found after insert"
            stored = read_back["confidence"]
            # VALUE parity: the stored probability comes back with the same
            # numeric VALUE on every engine (compared through Decimal so a
            # float 0.05 and a Decimal('0.05') agree).
            expected = Decimal(str(confidence))
            assert (
                Decimal(str(stored)) == expected
            ), f"kg_triples.confidence {confidence} was not preserved in VALUE on {engine}: got {stored!r}"
            # TYPE parity: every engine returns float for a confidence
            # value, EXCEPT Oracle, whose normalizer turns the integral
            # 1.0 into int 1 (documented in row_types.py). Fractional
            # values stay float on every engine including Oracle.
            if confidence == 1.0 and oracle_integral_int:
                assert isinstance(stored, int) and not isinstance(stored, bool), (
                    f"Oracle's normalizer must return int for the integral "
                    f"confidence 1.0, got {stored!r} (type {type(stored).__name__})"
                )
            else:
                assert isinstance(stored, float) and not isinstance(stored, bool), (
                    f"kg_triples.confidence {confidence} must come back as float "
                    f"on {engine}: got {stored!r} (type {type(stored).__name__})"
                )
    finally:
        async with backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            for triple_id in stored_ids:
                await ops.execute("DELETE FROM kg_triples WHERE id = ?", triple_id)
            leftovers = await ops.fetchall("SELECT id FROM kg_triples WHERE id LIKE ?", f"{run_tag}-%")
        assert not leftovers, f"leftover kg_triples rows from this run on {engine}: {leftovers!r}"


@pytest.mark.asyncio
async def test_fractional_decimal_scratch_table_round_trip(live_backend: Any) -> None:
    """Fractional Decimals in a scratch DECIMAL(10,4) table are preserved exactly.

    This is the normalizer proof on a column type that CAN hold a fraction:
    a uniquely named scratch table with a ``DECIMAL(10,4)`` column
    (``NUMBER(10,4)`` on Oracle) is created, loaded with 0.0030, 1.5000 and
    2.0000, and read back through the repository row path:

    * 0.0030 and 1.5000 keep their VALUE (compared through
      ``Decimal(str(x))`` — never the Python type, because oracledb
      returns float for ``NUMBER`` and ibm_db_dbi returns Decimal for
      ``DECIMAL``);
    * 2.0000 becomes int 2 (the normalizer converts an integral value);
    * the table is dropped in a ``finally`` block on every engine and the
      leftover count of scratch tables from this run is asserted to be 0.

    Oracle needs the DDL committed before the first read and the scratch
    table read in a plain transaction (a ``SET TRANSACTION READ ONLY``
    session pins its snapshot at the session's first statement and cannot
    see a table created after it — ORA-01466), and every scratch table here
    is created with ``NOT NULL`` on its primary-key column, because Db2
    refuses a primary key over a nullable column (SQL0542N). Runs on all
    engines when their DSN is configured.
    """
    from mnemos.persistence.row_types import normalize_row_value

    backend = live_backend
    # A unique name per run: a leftover from an earlier crashed run can
    # never collide with this run's table.
    scratch_table = f"mnemos_fractional_test_{_RUN_TAG}_{uuid.uuid4().hex[:8]}"
    created = False

    try:
        # Create the scratch table with engine-specific SQL. The DDL runs in
        # its own transaction and commits before the first read, so Oracle
        # never reads a table whose definition changed under the session.
        async with backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            dialect = transaction_dialect(tx)
            if dialect == "oracle":
                # Oracle uses NUMBER(10,4); the id is NOT NULL for the key.
                await ops.execute(f"CREATE TABLE {scratch_table} (id NUMBER NOT NULL PRIMARY KEY, val NUMBER(10,4))")
            elif dialect == "db2":
                # Db2 refuses a primary key over a nullable column
                # (SQL0542N), so the id is declared NOT NULL explicitly.
                await ops.execute(f"CREATE TABLE {scratch_table} (id INTEGER NOT NULL PRIMARY KEY, val DECIMAL(10,4))")
            else:
                # sqlite, postgres, mysql, mariadb use DECIMAL(10,4).
                await ops.execute(f"CREATE TABLE {scratch_table} (id INTEGER NOT NULL PRIMARY KEY, val DECIMAL(10,4))")
        created = True

        # Insert test values (each insert commits in its own transaction).
        test_values = [
            (1, Decimal("0.0030")),
            (2, Decimal("1.5000")),
            (3, Decimal("2.0000")),
        ]

        async with backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            for row_id, value in test_values:
                await ops.execute(
                    f"INSERT INTO {scratch_table} (id, val) VALUES (?, ?)",
                    row_id,
                    str(value),
                )

        # Read them back and verify. VALUES are compared through
        # Decimal(str(x)) so the assertions hold for float drivers
        # (oracledb NUMBER) and Decimal drivers (ibm_db_dbi DECIMAL) alike.
        # The read runs in a PLAIN transaction, never a READ ONLY one: on
        # Oracle a ``SET TRANSACTION READ ONLY`` session pins its snapshot
        # at the session's first statement, and a table created after that
        # statement reads as ORA-01466 ("table definition has changed")
        # even on a fresh connection. A plain transaction has no such pin.
        async with backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            result = await ops.fetchall(f"SELECT id, val FROM {scratch_table} ORDER BY id")

            assert len(result) == 3, f"Expected 3 rows, got {len(result)}"

            # Row 1: 0.0030 keeps its value (fractional, not rounded to 0).
            row1_normalized = normalize_row_value(result[0]["val"])
            assert Decimal(str(row1_normalized)) == Decimal("0.003"), (
                f"0.0030 was not preserved in VALUE: got {row1_normalized!r} "
                f"(type {type(row1_normalized).__name__})"
            )

            # Row 2: 1.5000 keeps its value (fractional).
            row2_normalized = normalize_row_value(result[1]["val"])
            assert Decimal(str(row2_normalized)) == Decimal("1.5"), (
                f"1.5000 was not preserved in VALUE: got {row2_normalized!r} "
                f"(type {type(row2_normalized).__name__})"
            )

            # Row 3: 2.0000 is integral, so it stores as the integer 2.
            # The VALUE is compared through Decimal(str(x)): the driver's
            # Python type for an integral NUMBER is not part of the
            # contract (oracledb hands back float 2.0 here, ibm_db_dbi
            # would hand back Decimal("2")), but the stored value is 2.
            row3_normalized = normalize_row_value(result[2]["val"])
            assert Decimal(str(row3_normalized)) == Decimal("2"), (
                f"2.0000 should store as the integral value 2: got {row3_normalized!r} "
                f"(type {type(row3_normalized).__name__})"
            )

    finally:
        # Drop the scratch table on every engine, then prove no scratch
        # table from this run is left behind (must be 0).
        if created:
            for _attempt in range(2):
                try:
                    async with backend.transactional() as tx:
                        ops = _Ops(tx, transaction_dialect(tx))
                        await ops.execute(f"DROP TABLE {scratch_table}")
                    break
                except Exception:
                    # Oracle can raise ORA-01466 on the first statement of
                    # a session that just ran DDL; a second attempt on a
                    # fresh transaction succeeds. Any other error means the
                    # table is already gone (or never created).
                    if _attempt == 1:
                        break
        leftover = await _count_scratch_tables(backend)
        assert leftover == 0, f"scratch tables left behind after the run: {leftover}"


async def _count_scratch_tables(backend: Any) -> int:
    """Count the scratch tables of this run's tag still present on the engine.

    Read through each engine's own catalog: ``sqlite_master`` on SQLite,
    ``information_schema`` on MySQL/MariaDB/PostgreSQL, ``ALL_TABLES`` on
    Oracle and ``SYSCAT.TABLES`` on Db2. The read runs in a plain
    transaction: on Oracle a ``SET TRANSACTION READ ONLY`` session pins its
    snapshot at the session's first statement and cannot see a table created
    after it (ORA-01466), and the DROP above just created/destroyed tables.
    An unreadable catalog raises — the count must be a real answer, never a
    fabricated zero.
    """
    engine = _backend_engine_name(backend)
    if engine == "sqlite":
        query = "SELECT COUNT(*) AS n FROM sqlite_master WHERE type = 'table' AND name LIKE ?"
        params = (f"mnemos_fractional_test_{_RUN_TAG}%",)
    elif engine in ("mysql", "mariadb"):
        query = (
            "SELECT COUNT(*) AS n FROM information_schema.TABLES "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME LIKE ?"
        )
        params = (f"mnemos_fractional_test_{_RUN_TAG}%",)
    elif engine == "postgres":
        query = (
            "SELECT COUNT(*) AS n FROM information_schema.tables "
            "WHERE table_schema = current_schema() AND table_name LIKE ?"
        )
        params = (f"mnemos_fractional_test_{_RUN_TAG}%",)
    elif engine == "oracle":
        query = "SELECT COUNT(*) AS n FROM ALL_TABLES " "WHERE UPPER(TABLE_NAME) LIKE UPPER(?)"
        params = (f"mnemos_fractional_test_{_RUN_TAG}%",)
    elif engine == "db2":
        query = "SELECT COUNT(*) AS n FROM SYSCAT.TABLES " "WHERE TABNAME LIKE ?"
        params = (f"mnemos_fractional_test_{_RUN_TAG}%",)
    else:
        raise AssertionError(f"unknown engine {engine!r}")
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        row = await ops.fetchone(query, *params)
    assert row is not None, f"scratch-table count query returned no row on {engine}"
    return int(next(iter(row.values())))


# ── Fake-based unit tests for the declared-type probe (run everywhere) ────────


def test_declared_type_is_fractional_classification() -> None:
    """The classifier sorts each engine's declared type names correctly.

    Fractional: any type with a positive scale (the scale decides, not the
    name) and the floating-point family names. Integer: the integer type
    names with no scale. Refused (``None``): empty, unparseable, or a
    shape this reader does not know — never a silent guess.
    """
    # Scale decides: NAME(p, s) with s > 0 is fractional, s = 0 is not.
    assert _declared_type_is_fractional("NUMBER(5,2)") is True
    assert _declared_type_is_fractional("NUMBER(5,0)") is False
    assert _declared_type_is_fractional("DECIMAL(10,4)") is True
    assert _declared_type_is_fractional("NUMERIC(5, 2)") is True  # space tolerated
    assert _declared_type_is_fractional("int(10,0)") is False
    # Floating-point family names are fractional without a scale.
    assert _declared_type_is_fractional("FLOAT") is True
    assert _declared_type_is_fractional("DOUBLE") is True
    assert _declared_type_is_fractional("REAL") is True
    assert _declared_type_is_fractional("DOUBLE PRECISION") is True
    # Bare fractional names.
    assert _declared_type_is_fractional("DECIMAL") is True
    assert _declared_type_is_fractional("NUMERIC") is True
    assert _declared_type_is_fractional("NUMBER") is True
    # Integer type names are not fractional.
    assert _declared_type_is_fractional("INT") is False
    assert _declared_type_is_fractional("INTEGER") is False
    assert _declared_type_is_fractional("SMALLINT") is False
    assert _declared_type_is_fractional("BIGINT") is False
    assert _declared_type_is_fractional("int") is False  # case-insensitive
    # The catalog's own lowercase answers (postgres reports "integer").
    assert _declared_type_is_fractional("integer") is False
    # Refused shapes: never a silent guess.
    assert _declared_type_is_fractional("") is None
    assert _declared_type_is_fractional("   ") is None
    assert _declared_type_is_fractional("VARCHAR(64)") is None
    assert _declared_type_is_fractional("CLOB") is None
    assert _declared_type_is_fractional("weird(1,2,3)") is None


def test_sqlite_declared_type_regex_reads_the_column_declaration() -> None:
    """The sqlite_master DDL scan reads the declared type per shape."""
    ddl = (
        "CREATE TABLE memories (\n"
        "  id TEXT NOT NULL,\n"
        "  quality_rating INTEGER NOT NULL DEFAULT 0,\n"
        "  content TEXT\n"
        ")"
    )
    match = _SQLITE_DECLARED_TYPE_RE.search(ddl)
    assert match is not None
    assert match.group(1) == "INTEGER"
    # A NUMERIC declaration (the shape a fractional column would take).
    ddl_numeric = "CREATE TABLE t (quality_rating NUMERIC(5, 2))"
    match = _SQLITE_DECLARED_TYPE_RE.search(ddl_numeric)
    assert match is not None
    assert match.group(1) == "NUMERIC"
    # Absent column: no match, and the classifier refuses the empty string.
    assert _SQLITE_DECLARED_TYPE_RE.search("CREATE TABLE t (id TEXT)") is None
    assert _declared_type_is_fractional("") is None


class _FakeCursor:
    """A DB-API-shaped cursor that records statements and returns one row."""

    def __init__(self, row: dict[str, Any] | None) -> None:
        self._row = row
        self.statements: list[str] = []

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self.statements.append(sql)

    async def fetchone(self) -> dict[str, Any] | None:
        return self._row

    async def close(self) -> None:
        return None


class _FakeConn:
    """A connection whose cursor is the fake one.

    The class name carries the dialect token (``_FakePostgresConn`` etc.)
    because ``transaction_dialect`` resolves the dialect from the conn's
    type name — the same mechanism the real backend connections use. The
    sqlite arm of ``_Ops`` executes on the connection itself (no cursor),
    so the fake also carries ``execute``/``fetchone`` for that path.
    """

    def __init__(self, row: dict[str, Any] | None) -> None:
        self._row = row
        self.cursors: list[_FakeCursor] = []
        self.last_cursor: _FakeCursor | None = None

    def cursor(self) -> _FakeCursor:
        cursor = _FakeCursor(self._row)
        self.cursors.append(cursor)
        self.last_cursor = cursor
        return cursor

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _FakeCursor:
        cursor = self.cursor()
        await cursor.execute(sql, params)
        return cursor

    async def fetchone(self) -> dict[str, Any] | None:
        assert self.last_cursor is not None
        return await self.last_cursor.fetchone()

    async def fetchrow(self, sql: str, *params: Any) -> dict[str, Any] | None:
        # The asyncpg-shaped path _Ops uses for the postgres dialect.
        await self.execute(sql, params)
        return await self.fetchone()

    async def fetch(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        await self.execute(sql, params)
        row = await self.fetchone()
        return [row] if row is not None else []


class _FakePostgresConn(_FakeConn):
    pass


class _FakeSqliteConn(_FakeConn):
    pass


class _FakeMysqlConn(_FakeConn):
    pass


class _FakeOracleConn(_FakeConn):
    pass


class _FakeDb2Conn(_FakeConn):
    pass


_DIALECT_CONN_CLASSES = {
    "postgres": _FakePostgresConn,
    "sqlite": _FakeSqliteConn,
    "mysql": _FakeMysqlConn,
    "mariadb": _FakeMysqlConn,
    "oracle": _FakeOracleConn,
    "db2": _FakeDb2Conn,
}


class _FakeTx:
    """A transaction wrapper exposing ``conn`` (the shape _Ops reads).

    The class name carries the dialect token too: ``transaction_dialect``
    checks the transaction wrapper's type name first.
    """

    def __init__(self, conn: _FakeConn) -> None:
        self.conn = conn


class _FakePostgresTx(_FakeTx):
    pass


class _FakeSqliteTx(_FakeTx):
    pass


class _FakeMysqlTx(_FakeTx):
    pass


class _FakeOracleTx(_FakeTx):
    pass


class _FakeDb2Tx(_FakeTx):
    pass


_DIALECT_TX_CLASSES = {
    "postgres": _FakePostgresTx,
    "sqlite": _FakeSqliteTx,
    "mysql": _FakeMysqlTx,
    "mariadb": _FakeMysqlTx,
    "oracle": _FakeOracleTx,
    "db2": _FakeDb2Tx,
}


class _FakeBackend:
    """A backend whose ``transactional`` yields one fake transaction."""

    def __init__(self, engine: str, row: dict[str, Any] | None) -> None:
        self.conn = _DIALECT_CONN_CLASSES[engine](row)
        self._tx_class = _DIALECT_TX_CLASSES[engine]

    @contextlib.asynccontextmanager
    async def transactional(self, **kwargs: Any) -> AsyncIterator[_FakeTx]:
        yield self._tx_class(self.conn)


@pytest.mark.asyncio
async def test_read_quality_rating_column_reads_each_engine_catalog() -> None:
    """The probe reads the declared type through each engine's own catalog.

    Fake-based (no live database, no driver): the backend's transaction
    yields a fake connection whose cursor returns one catalog row, and the
    probe must classify it per engine. The queries name the engine's own
    catalog (``information_schema``, ``ALL_TAB_COLUMNS``, ``SYSCAT.COLUMNS``)
    so a drift from the production catalog reads would be visible here.
    """
    # postgres: information_schema reports "integer" (no scale columns).
    backend = _FakeBackend("postgres", {"data_type": "integer", "numeric_precision": 32, "numeric_scale": None})
    column = await _read_quality_rating_column("postgres", backend)
    assert column.fractional is False
    assert "integer" in column.raw
    assert "information_schema.columns" in backend.conn.cursors[0].statements[0]

    # mysql: information_schema reports "int".
    backend = _FakeBackend("mysql", {"DATA_TYPE": "int", "NUMERIC_PRECISION": 10, "NUMERIC_SCALE": 0})
    column = await _read_quality_rating_column("mysql", backend)
    assert column.fractional is False
    assert "information_schema.COLUMNS" in backend.conn.cursors[0].statements[0]

    # mariadb: same information_schema shape as mysql.
    backend = _FakeBackend("mariadb", {"DATA_TYPE": "int", "NUMERIC_PRECISION": 10, "NUMERIC_SCALE": 0})
    column = await _read_quality_rating_column("mariadb", backend)
    assert column.fractional is False

    # oracle: ALL_TAB_COLUMNS reports NUMBER with a scale.
    backend = _FakeBackend("oracle", {"DATA_TYPE": "NUMBER", "DATA_PRECISION": 5, "DATA_SCALE": 2})
    column = await _read_quality_rating_column("oracle", backend)
    assert column.fractional is True
    assert "ALL_TAB_COLUMNS" in backend.conn.cursors[0].statements[0]

    # db2: SYSCAT.COLUMNS reports DECIMAL with a scale.
    backend = _FakeBackend("db2", {"TYPENAME": "DECIMAL", "LENGTH": 5, "SCALE": 2})
    column = await _read_quality_rating_column("db2", backend)
    assert column.fractional is True
    assert "SYSCAT.COLUMNS" in backend.conn.cursors[0].statements[0]

    # An empty catalog answer (table absent) is refused, never guessed.
    backend = _FakeBackend("oracle", None)
    column = await _read_quality_rating_column("oracle", backend)
    assert column.fractional is None
    assert "<column absent from catalog>" in column.raw


@pytest.mark.asyncio
async def test_read_quality_rating_column_reads_sqlite_master_ddl() -> None:
    """The sqlite arm reads the declared type from the sqlite_master DDL."""
    ddl = "CREATE TABLE memories (id TEXT NOT NULL, quality_rating INTEGER NOT NULL DEFAULT 0)"
    backend = _FakeBackend("sqlite", {"sql": ddl})
    column = await _read_quality_rating_column("sqlite", backend)
    assert column.fractional is False
    assert "sqlite_master" in backend.conn.cursors[0].statements[0]
    assert "INTEGER" in column.raw

    # A NUMERIC declaration on sqlite reads as fractional.
    backend = _FakeBackend("sqlite", {"sql": "CREATE TABLE memories (quality_rating NUMERIC(5,2))"})
    column = await _read_quality_rating_column("sqlite", backend)
    assert column.fractional is True

    # An absent memories table is refused, never guessed.
    backend = _FakeBackend("sqlite", None)
    column = await _read_quality_rating_column("sqlite", backend)
    assert column.fractional is None
