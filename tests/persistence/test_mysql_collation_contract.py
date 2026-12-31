"""MySQL 9 / MariaDB collation contract: explicit collation everywhere.

On MySQL 9 the server default collation is ``utf8mb4_0900_ai_ci`` while the
MNEMOS schema declares ``utf8mb4_unicode_ci`` (``utf8mb4_bin`` for the OAuth
identity tables). Any table or column that relies on the database default
silently inherits ``utf8mb4_0900_ai_ci`` and then joins and unique keys
against ``utf8mb4_unicode_ci`` tables fail with
``ER_CANT_AGGREGATE_2COLLATIONS``.

Live arms (run only when the matching DSN env var is set, otherwise skip):

* ``mysql`` — ``MNEMOS_TEST_MYSQL_DSN`` (or ``MNEMOS_TEST_MYSQL``);
* ``mariadb`` — ``MNEMOS_TEST_MARIADB_DSN`` (or ``MNEMOS_TEST_MARIADB``).

Each arm provisions a fresh disposable database created with **no**
``CHARACTER SET`` / ``COLLATE`` clause at all — the server default, exactly
the failing shape — opens the backend (whose ``open()`` provisions the inline
DDL plus the migration-file statements), then applies every migration file
from the engine's own directory (``migrations_mysql`` / ``migrations_mariadb``)
in order, and finally:

1. asserts every migrated text table/column resolves to the expected
   collation through ``information_schema`` (``utf8mb4_unicode_ci``,
   ``utf8mb4_bin`` for the OAuth identity tables), and
2. runs joins across the migrated tables (``memories`` / ``memory_tags`` /
   ``federation_changes`` / ``deletion_requests`` / ``memory_archive`` /
   ``deletion_log``) so a collation mismatch would raise instead of
   passing silently.

Fake-based unit tests below run everywhere with no server: they assert the
same invariants against the checked-in migration files and inline DDL
strings directly (every ``CREATE TABLE`` carries an explicit table-level
collation; every ``ADD COLUMN`` of a text type carries an explicit column
collation; JSON/BLOB columns carry none because the engines reject it).
"""

from __future__ import annotations

import json
import os
import re
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest
import pytest_asyncio

_MIGRATION_ROOT = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations"

# Tables that intentionally use the binary collation (exact principal and
# token identity); everything else must be utf8mb4_unicode_ci.
_BIN_TABLES = frozenset(
    {
        "users",
        "user_groups",
        "api_keys",
        "oauth_providers",
        "oauth_identities",
        "oauth_sessions",
        "oauth_mcp_clients",
        "oauth_mcp_authorization_codes",
        "oauth_mcp_tokens",
        "oauth_mcp_signing_keys",
    }
)

_EXPECTED_TABLE_COLLATION = "utf8mb4_unicode_ci"
_EXPECTED_BIN_COLLATION = "utf8mb4_bin"

# Collations MySQL/MariaDB report for string columns; BLOB-backed types and
# JSON report NULL / none and must stay collation-free.
_TEXT_TYPES = ("char", "varchar", "text", "longtext", "mediumtext", "tinytext")


# Deliberate per-column collations declared in the DDL (not inherited).
_EXPLICIT_COLUMN_COLLATIONS = {
    ("memory_tags", "tag"): "utf8mb4_bin",
    # Audit caller and tool identifiers and outcome codes are case-sensitive.
    **{("mcp_audit_log", column): "utf8mb4_bin" for column in ("caller_user_id", "tool", "outcome")},
    # Retrieval-weight dedup keys are opaque ids: compared case-sensitively.
    ("memory_retrieval_weight_transitions", "signal_id"): "utf8mb4_bin",
    ("memory_retrieval_weight_transitions", "subject_id"): "utf8mb4_bin",
    # Model names and versions are identifiers: compared case-sensitively.
    ("memory_embedding_models", "model"): "utf8mb4_bin",
    ("memory_embedding_models", "model_version"): "utf8mb4_bin",
    ("memory_embedding_models", "vector_space"): "utf8mb4_bin",
    ("embedding_store_claim", "vector_space"): "utf8mb4_bin",
    # Identity strings compare case-sensitively; the DDL says so explicitly.
    **{
        (table, column): "utf8mb4_bin"
        for table in ("agent_identities", "agent_identity_key_history")
        for column in ("user_id", "label", "owner_id", "enrolled_by", "rotated_by")
    },
    # Namespace is a tenant fence: two names that differ only by case are distinct.
    **{
        (table, "namespace"): "utf8mb4_bin"
        for table in (
            "pinakes_review",
            "pinakes_review_rejections",
            "pinakes_records",
            "pinakes_record_claims",
            "pinakes_record_sources",
        )
    },
    # Tenant and principal identifiers follow the same rule (0099).
    **{
        (table, column): "utf8mb4_bin"
        for table, columns in {
            "deletion_log": ("memory_id", "owner_id", "namespace"),
            "deletion_requests": ("target_user_id", "target_namespace"),
            "entities": ("owner_id", "namespace"),
            "graeae_consultations": ("owner_id", "namespace"),
            "intake_sources": ("owner_id", "namespace"),
            "journal": ("owner_id", "namespace"),
            "kg_triples": ("owner_id", "namespace"),
            "memories": ("owner_id", "namespace", "group_id"),
            "memory_acl": ("principal",),
            "memory_compressed_variants": ("owner_id",),
            "memory_compression_candidates": ("owner_id",),
            "memory_compression_queue": ("owner_id",),
            "memory_retrieval_weight_transitions": ("owner_id", "namespace"),
            "memory_versions": ("owner_id", "namespace", "group_id"),
            "morpheus_runs": ("namespace",),
            "pinakes_schedule_audit": ("namespace",),
            "pinakes_schedule_claims": ("namespace",),
            "sessions": ("user_id", "namespace"),
            "state": ("owner_id", "namespace"),
            "webhook_subscriptions": ("owner_id", "namespace"),
        }.items()
        for column in columns
    },
    **{
        (table, "slug"): "utf8mb4_bin"
        for table in (
            "pinakes_review",
            "pinakes_review_rejections",
            "pinakes_records",
            "pinakes_record_claims",
            "pinakes_record_sources",
        )
    },
}


def _expected_table_collation(table: str) -> str:
    return _EXPECTED_BIN_COLLATION if table in _BIN_TABLES else _EXPECTED_TABLE_COLLATION


def _id(name: str) -> str:
    """Deterministic id so reruns and sibling tests never collide."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"collation-contract/{name}"))


# ── DSN plumbing ─────────────────────────────────────────────────────────────


def _dsn(engine: str) -> str | None:
    """The configured DSN for ``mysql`` or ``mariadb``, or ``None``."""
    primary = os.environ.get(f"MNEMOS_TEST_{engine.upper()}_DSN")
    if primary:
        return primary
    return os.environ.get(f"MNEMOS_TEST_{engine.upper()}")


def _settings() -> Any:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=3))


async def _sql(pool: Any, sql: str, params: tuple = ()) -> list[tuple]:
    """Run one statement on an aiomysql pool and commit; return rows."""
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql, params or None)
            try:
                rows = [tuple(r) for r in await cur.fetchall()]
            except Exception:  # noqa: BLE001 - non-SELECT statements have no rows
                rows = []
        await conn.commit()
        return rows


@pytest_asyncio.fixture(params=["mysql", "mariadb"])
async def collation_db(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch):
    """Provision a disposable database with the SERVER DEFAULT collation.

    No ``CHARACTER SET`` / ``COLLATE`` clause: on MySQL 9 the database
    inherits ``utf8mb4_0900_ai_ci``, the exact shape that used to leak into
    tables created without an explicit collation.
    """
    engine = request.param
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    dsn = _dsn(engine)
    if not dsn:
        pytest.skip(
            f"set MNEMOS_TEST_{engine.upper()}_DSN (or MNEMOS_TEST_{engine.upper()}) for live collation-contract tests"
        )
    import aiomysql

    parsed = urlsplit(dsn)
    name = "mnemos_col_" + uuid.uuid4().hex[:16]
    admin = await aiomysql.connect(
        host=parsed.hostname,
        port=parsed.port or 3306,
        user=parsed.username,
        password=parsed.password or "",
        autocommit=True,
    )
    pool = None
    backend = None
    try:
        async with admin.cursor() as cursor:
            await cursor.execute(f"CREATE DATABASE `{name}`")
        if engine == "mysql":
            from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

            pool = await create_mysql_pool(
                urlunsplit(parsed._replace(path="/" + name)), min_size=1, max_size=2, settings=_settings()
            )
            backend = MysqlBackend(pool, _settings())
        else:
            from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool

            pool = await create_mariadb_pool(
                urlunsplit(parsed._replace(path="/" + name)), min_size=1, max_size=2, settings=_settings()
            )
            backend = MariadbBackend(pool, _settings())
        await backend.open()
        yield backend, pool, engine
    finally:
        if backend is not None:
            await backend.close()
        async with admin.cursor() as cursor:
            await cursor.execute(f"DROP DATABASE IF EXISTS `{name}`")
        admin.close()


def _migration_files(engine: str) -> list[Path]:
    directory = _MIGRATION_ROOT / ("migrations_mysql" if engine == "mysql" else "migrations_mariadb")
    return sorted(directory.glob("*.sql"))


def _split_for_test(sql: str) -> list[str]:
    """Split migration text the way the backend does, plus DELIMITER support.

    The shared ``_split_mysql_statements`` helper understands trigger
    ``BEGIN ... END`` bodies but not the ``DELIMITER`` client command used
    by the 0077 phase-2 procedure. That file is rewritten to plain ``;``
    statements here (``DELIMITER`` lines dropped, ``END$$`` restored to
    ``END;``) before the shared splitter runs.
    """
    from mnemos.persistence.mysql import _split_mysql_statements

    lines = [line for line in sql.splitlines() if not line.strip().upper().startswith("DELIMITER")]
    sql = "\n".join(lines).replace("END$$", "END;")
    return _split_mysql_statements(sql)


def _mysql_errno(exc: Exception) -> int | None:
    code = getattr(exc, "args", None)
    if code and isinstance(code[0], int):
        return int(code[0])
    return None  # noqa: TRY300 - errno probe, not a raise path


async def _table_collations(pool: Any) -> dict[str, str]:
    """Map every table in the disposable database to its TABLE_COLLATION."""
    rows = await _sql(
        pool,
        "SELECT TABLE_NAME, TABLE_COLLATION FROM information_schema.TABLES "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE'",
    )
    return {str(name): str(collation) for name, collation in rows}


async def _text_column_collations(pool: Any) -> list[tuple[str, str, str]]:
    """List ``(table, column, collation)`` for every text-typed column."""
    like = " OR ".join(f"DATA_TYPE LIKE '{kind}%'" for kind in ("char", "varchar", "text"))
    rows = await _sql(
        pool,
        "SELECT TABLE_NAME, COLUMN_NAME, COLLATION_NAME FROM information_schema.COLUMNS "
        f"WHERE TABLE_SCHEMA = DATABASE() AND ({like}) AND COLLATION_NAME IS NOT NULL",
    )
    return [(str(t), str(c), str(coll)) for t, c, coll in rows]


async def _apply_all_migrations(pool: Any, engine: str) -> None:
    """Apply every migration file for ``engine`` in order, replay-safe."""
    for path in _migration_files(engine):
        sql = path.read_text(encoding="utf-8")
        for statement in _split_for_test(sql):
            text = statement.strip().rstrip(";").strip()
            if not text or text.startswith("--") and set(text) <= {"-", " ", "\n"}:
                continue
            upper = text.upper()
            # ``AFTER UPDATE OF <cols>`` triggers in the migration files are not
            # valid MySQL/MariaDB syntax; the backend installs the journal
            # triggers from its inline DDL instead, so skip only that shape.
            if re.match(r"CREATE\s+TRIGGER\s+\w+\s+AFTER\s+UPDATE\s+OF\b", upper):
                continue
            try:
                await _sql(pool, text)
            except Exception as exc:  # noqa: BLE001 - replay tolerance mirrors provisioning
                errno = _mysql_errno(exc)
                # 1050 table exists, 1060 duplicate column, 1061 duplicate key,
                # 1068 multiple primary key, 1091 missing index on DROP,
                # 1280 wrong index name on DROP (MariaDB), 1359 trigger exists.
                # 1054 unknown column / 1146 missing table: statements that
                # target pgvector-era objects the MySQL family never creates
                # (the backend does not execute them either).
                if errno in (1054, 1146) and ("CREATE" in upper or "ALTER" in upper):
                    continue
                if errno in (1050, 1060, 1061, 1068, 1091, 1280, 1359) and (
                    "CREATE" in upper or "ALTER" in upper or "DROP" in upper or "CALL" in upper
                ):
                    continue
                raise


async def _reset(pool: Any, engine: str) -> None:
    """Delete every row this module creates so reruns pass."""
    await _sql(pool, "DELETE FROM federation_changes WHERE memory_id = %s", (_id("join-mem"),))
    await _sql(pool, "DELETE FROM memory_tags WHERE memory_id = %s", (_id("join-mem"),))
    await _sql(pool, "DELETE FROM deletion_log WHERE memory_id = %s", (_id("join-mem"),))
    if engine == "mysql":
        await _sql(pool, "DELETE FROM deletion_requests WHERE id = %s", (_id("join-del"),))
        await _sql(pool, "DELETE FROM memory_archive WHERE id = %s", (_id("join-mem"),))
    await _sql(
        pool,
        "DELETE FROM memories WHERE id = %s",
        (_id("join-mem"),),
    )


async def _seed_join_rows(pool: Any, engine: str) -> None:
    mid = _id("join-mem")
    await _sql(
        pool,
        "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (mid, "collation join probe", "hash-join", "cat-join", "owner-join", "ns-join"),
    )
    await _sql(
        pool,
        "INSERT INTO memory_tags (memory_id, tag) VALUES (%s, %s)",
        (mid, "tag-join"),
    )
    if engine == "mysql":
        await _sql(
            pool,
            "INSERT INTO deletion_requests (id, target_user_id, requested_by) VALUES (%s, %s, %s)",
            (_id("join-del"), "owner-join", "owner-join"),
        )
        await _sql(
            pool,
            "INSERT INTO memory_archive (id, compressed_content, original_size_bytes, "
            "compressed_size_bytes) VALUES (%s, UNHEX(%s), %s, %s)",
            (mid, "78", 1, 1),
        )
    await _sql(
        pool,
        "INSERT INTO deletion_log (id, memory_id, content_hash, requested_by, requested_at, "
        "request_kind) VALUES (%s, %s, %s, %s, %s, %s)",
        (_id("join-log"), mid, "hash-join", "owner-join", _naive_utc(), "test"),
    )
    # The journal triggers fire on the memories insert above; one backfill
    # row covers file-only paths that provisioning already applied.
    await _sql(
        pool,
        "INSERT IGNORE INTO federation_changes "
        "(memory_id, changed_at, old_public, old_exportable, new_public, new_exportable) "
        "VALUES (%s, %s, 0, 0, 1, 1)",
        (mid, _naive_utc()),
    )


def _naive_utc() -> Any:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).replace(tzinfo=None)


async def _memory_key_columns(pool: Any) -> set[tuple[str, str]]:
    """``memories.id``, the branch names and every column that names a memory by its id."""
    named = {("memories", "id"), ("memory_versions", "memory_id"), ("memory_versions", "branch")}
    named |= {("memory_branches", "memory_id"), ("memory_branches", "name")}
    # These name a memory without a foreign key and follow the same rule.
    named |= {("kg_triples", "memory_id"), ("memories", "consolidated_into")}
    named |= {
        ("consultation_memory_refs", "memory_id"),
        ("memory_compression_queue", "memory_id"),
        ("morpheus_extract_failures", "memory_id"),
        ("morpheus_extract_run_memories", "memory_id"),
        ("pinakes_record_sources", "source_memory_id"),
        ("federation_changes", "memory_id"),
        ("federation_receive_state", "remote_id"),
    }
    async with pool.acquire() as conn, conn.cursor() as cursor:
        await cursor.execute(
            "SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
            "WHERE TABLE_SCHEMA = DATABASE() AND REFERENCED_TABLE_NAME = 'memories' AND REFERENCED_COLUMN_NAME = 'id'"
        )
        return named | {(str(table), str(column)) for table, column in await cursor.fetchall()}


@pytest.mark.asyncio
async def test_server_default_database_provisions_explicit_collations(
    collation_db: Any,
) -> None:
    """Every migrated table/column resolves to the explicit collation."""
    backend, pool, engine = collation_db
    del backend
    await _apply_all_migrations(pool, engine)
    tables = await _table_collations(pool)
    assert tables, "expected provisioned tables in the disposable database"
    for table, collation in tables.items():
        assert collation == _expected_table_collation(table), (
            f"{table}: collation {collation!r} inherits the database default; "
            f"expected {_expected_table_collation(table)!r}"
        )
    columns = await _text_column_collations(pool)
    assert columns, "expected text columns in the disposable database"
    assert tables.get("mcp_audit_log") == _EXPECTED_TABLE_COLLATION
    for column in ("caller_user_id", "tool", "outcome"):
        assert ("mcp_audit_log", column, _EXPECTED_BIN_COLLATION) in columns
    keys = await _memory_key_columns(pool)
    for table, column, collation in columns:
        expected = _expected_table_collation(table)
        # Memory ids and branch names compare case-sensitively.
        if (table, column) in keys:
            assert collation.endswith("_bin"), f"{table}.{column}: collation {collation!r}"
            continue
        # Columns with an explicit, deliberate override in the DDL: the
        # case-sensitive tag column and ascii id columns (FK-compatible).
        if (table, column) in _EXPLICIT_COLUMN_COLLATIONS:
            assert collation == _EXPLICIT_COLUMN_COLLATIONS[(table, column)]
            continue
        if collation.startswith("ascii_"):
            continue
        assert (
            collation == expected
        ), f"{table}.{column}: collation {collation!r} inherits the database default; expected {expected!r}"


@pytest.mark.asyncio
async def test_deletion_records_keep_their_spelling_through_upgrade(collation_db: Any) -> None:
    backend, pool, _engine = collation_db
    await _sql(pool, "ALTER TABLE deletion_log MODIFY memory_id VARCHAR(64) COLLATE utf8mb4_unicode_ci NOT NULL")
    args = dict(
        owner_id="alice",
        namespace="work",
        requested_by="alice",
        requested_at=None,
        executed_at=None,
        request_kind="admin_purge",
        reason=None,
        source=None,
    )
    async with backend.transactional() as tx:
        assert await backend.memories.restore_deletion_record(tx, memory_id="Doc", **args) == "inserted"
        assert not await backend.memories.fetch_deleted_memory_ids(tx, ["doc"], current=True)
        assert await backend.memories.restore_deletion_record(tx, memory_id="doc", **args) == "inserted"
    await backend.open()
    async with backend.transactional() as tx:
        for mid in ("Doc", "doc"):
            assert await backend.memories.fetch_deleted_memory_ids(tx, [mid]) == [mid]
            assert await backend.memories.restore_deletion_record(tx, memory_id=mid, **args) == "exists"
    assert len(await _sql(pool, "SELECT id FROM deletion_log WHERE memory_id = 'Doc'")) == 1


@pytest.mark.asyncio
async def test_journal_upgrade_seeds_and_replays_each_spelling(collation_db: Any, monkeypatch) -> None:
    from mnemos.domain.federation import _store_memories
    from mnemos.persistence import federation_journal as journal

    backend, pool, _engine = collation_db
    for mid in ("Doc", "doc"):
        await _sql(
            pool,
            "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace, permission_mode) "
            "VALUES (%s, %s, SHA2(%s, 256), 'facts', 'alice', 'work', 644)",
            (mid, mid, mid),
        )
    await _sql(pool, "DELETE FROM federation_changes WHERE memory_id = 'doc'")
    await _sql(pool, "ALTER TABLE federation_changes MODIFY memory_id VARCHAR(255) COLLATE utf8mb4_unicode_ci NOT NULL")
    await _sql(
        pool, "ALTER TABLE federation_receive_state MODIFY remote_id VARCHAR(255) COLLATE utf8mb4_unicode_ci NOT NULL"
    )
    await _sql(pool, "INSERT INTO federation_peers (id, name) VALUES ('p', 'peer')")
    await _sql(pool, "INSERT INTO federation_receive_state VALUES ('peer','Doc',1,NULL,0), ('peer','single',40,NULL,1)")
    await _sql(pool, "UPDATE federation_receive_state SET last_sequence=42, withdrawn=1 WHERE remote_id='doc'")
    await _sql(pool, "INSERT INTO federation_peer_cursors VALUES ('p','old',NULL)")
    # A first run reached the commit immediately before the key conversion.
    async with pool.acquire() as conn, conn.cursor() as cursor:
        await journal.preserve_mysql_receive_state(cursor)
    await backend.open()
    assert await _sql(
        pool, "SELECT remote_id, last_sequence FROM federation_receive_legacy "
        "WHERE peer_name = 'peer' AND withdrawn = 1 ORDER BY remote_id"
    ) == [("Doc", 42), ("single", 40)]
    async with backend.transactional() as tx:
        assert await journal.replay_checkpoint(tx, "p", "peer") == ("old", 42)
        feed = await backend.federation.feed_query(
            tx, since_updated=None, since_id=None, namespaces=[], categories=[], limit=50, prefer_compressed=False
        )
        assert {row["id"] for row in feed} == {"Doc", "doc"}
        assert not await journal.accept_event(tx, "peer", "Doc", sequence=None, remote_updated=None, withdrawn=False)
        for mid in ("Doc", "doc", "single"):
            assert not await journal.accept_event(tx, "peer", mid, sequence=20, remote_updated=None, withdrawn=False)
        assert not await journal.accept_event(
            tx, "peer", "single", sequence=40, event_sequence=40, remote_updated=None, withdrawn=False,
        )
        assert await _store_memories(
            backend.federation, tx, "peer",
            [{"id": "single", "content": "earlier", "federation_sequence": 20, "updated": "2020-01-01T00:00:00Z"}],
        ) == (0, 0)
        assert not await journal.is_withdrawn(tx, "peer", "single")
        ids = ["fed:peer:Doc", "fed:peer:doc", "fed:peer:single", "fed:other:doc"]
        assert set(await backend.memories.fetch_deleted_memory_ids(tx, ids)) == set(ids[:3])
        with pytest.raises(RuntimeError, match="pending federation receive groups"):
            await backend.memories.fetch_withdrawn_replica_ids(tx)
        assert await journal.accept_event(tx, "peer", "single", sequence=40, remote_updated=None, withdrawn=True)
        assert await journal.is_withdrawn(tx, "peer", "single")
        assert await journal.accept_event(tx, "peer", "Doc", sequence=43, remote_updated=None, withdrawn=False)
    await backend.open()
    async with backend.transactional() as tx:
        assert set(await backend.memories.fetch_deleted_memory_ids(tx, ids, current=True)) == set(ids[1:3])
        assert not await journal.accept_event(tx, "peer", "doc", sequence=20, remote_updated=None, withdrawn=False)
        assert await journal.accept_event(tx, "peer", "doc", sequence=42, remote_updated=None, withdrawn=True)
        assert set(await backend.memories.fetch_withdrawn_replica_ids(tx, current=True)) == set(ids[1:3])
        assert await journal.accept_event(tx, "peer", "doc", sequence=44, remote_updated=None, withdrawn=False)
        assert await backend.memories.fetch_deleted_memory_ids(tx, ids, current=True) == ["fed:peer:single"]
        await journal.save_peer_cursor(tx, "p", "new", None)
    await backend.open()
    assert await _sql(pool, "SELECT cursor_value FROM federation_peer_cursors") == [("new",)]
    await _sql(pool, "UPDATE federation_changes SET changed_at='2000-01-01'")
    monkeypatch.setattr("mnemos.core.config.federation_journal_compaction_enabled", lambda: True)
    async with backend.transactional() as tx:
        await journal.compact(tx)
        assert not await journal.accept_event(tx, "peer", "Doc", sequence=43, remote_updated=None, withdrawn=False)
        assert not await journal.accept_event(tx, "peer", "doc", sequence=44, remote_updated=None, withdrawn=False)
    assert {row[0] for row in await _sql(pool, "SELECT memory_id FROM federation_changes")} == {"Doc", "doc"}


@pytest.mark.asyncio
async def test_unordered_publication_keeps_pending_withdrawal(collation_db: Any) -> None:
    from mnemos.persistence import federation_journal as journal

    backend, pool, _engine = collation_db
    await _sql(pool, "INSERT INTO federation_receive_state VALUES ('peer','Doc',NULL,NULL,1)")
    async with pool.acquire() as conn, conn.cursor() as cursor:
        await journal.preserve_mysql_receive_state(cursor)
    async with backend.transactional() as tx:
        for mid in ("Doc", "doc"):
            assert not await journal.accept_event(
                tx, "peer", mid, sequence=None, remote_updated="2020-01-01T00:00:00Z", withdrawn=False
            )
        ids = ["fed:peer:Doc", "fed:peer:doc"]
        assert set(await backend.memories.fetch_deleted_memory_ids(tx, ids)) == set(ids)


@pytest.mark.asyncio
async def test_upgrade_orders_withdrawals_around_checkpoint_confirmation(collation_db):
    from mnemos.domain.federation import _apply_withdrawal, _store_memories
    from mnemos.persistence import federation_journal as journal

    backend, pool, _engine = collation_db
    current = {"id": "Doc", "content": "latest", "federation_sequence": 10}
    async with backend.transactional() as tx:
        assert await _store_memories(backend.federation, tx, "peer", [current]) == (1, 0)
    async with pool.acquire() as conn, conn.cursor() as cursor:
        await journal.preserve_mysql_receive_state(cursor)
    async with backend.transactional() as tx:
        for position in (None, 5):
            assert await _apply_withdrawal(
                backend.federation, tx, "peer", {"id": "Doc", "federation_sequence": position}
            ) == 0
        assert await backend.federation.confirm_replica_withdrawal(tx, "peer", "Doc") == 1
        assert not await journal.accept_event(tx, "peer", "Doc", sequence=5, remote_updated=None, withdrawn=True)
    await backend.open()
    async with backend.transactional() as tx:
        assert await _store_memories(backend.federation, tx, "peer", [current]) == (0, 0)
        assert not await journal.has_pending_receive_groups(tx, "peer")
        assert await journal.is_withdrawn(tx, "peer", "Doc")
        assert (await journal.receive_revision(tx, "peer", "Doc"))["last_sequence"] == 10
        later = {**current, "federation_sequence": 11}
        assert await _store_memories(backend.federation, tx, "peer", [later]) == (1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("archived", [False, True])
async def test_upgrade_reconciles_mixed_spelling_replica_with_source_publications(collation_db: Any, archived: bool) -> None:
    from mnemos.domain.federation import _apply_withdrawal, _store_memories

    backend, pool, _engine = collation_db
    await _sql(
        pool, "ALTER TABLE federation_receive_state MODIFY remote_id VARCHAR(255) COLLATE utf8mb4_unicode_ci NOT NULL"
    )
    await _sql(pool, "INSERT INTO federation_receive_state VALUES ('peer','Doc',10,NULL,0)")
    await _sql(pool, "UPDATE federation_receive_state SET last_sequence=20 WHERE remote_id='doc'")
    await _sql(
        pool,
        "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace, permission_mode, "
        "federation_source, metadata) VALUES ('fed:peer:Doc', 'lowercase replica', SHA2('lowercase replica', 256), "
        "'facts', 'peer', 'work', 644, 'peer', JSON_OBJECT('federation_remote_id', 'doc'))",
    )
    async with backend.transactional() as tx:
        await backend.memories.upsert_memory_embedding(tx, "fed:peer:Doc", [0.1, 0.2, 0.3])
    if archived:
        await _sql(
            pool, "INSERT INTO memory_archive (id, compressed_content, original_size_bytes, compressed_size_bytes) "
            "VALUES ('fed:peer:Doc', 'archive', 7, 7)"
        )
        await _sql(pool, "UPDATE memories SET archived_at=CURRENT_TIMESTAMP WHERE id='fed:peer:Doc'")

    await backend.open()
    assert await _sql(pool, "SELECT id FROM memories WHERE federation_source = 'peer'") == [("fed:peer:Doc",)]
    async with backend.transactional() as tx:
        replica = {"id": "doc", "content": "lowercase replica", "federation_sequence": 20}
        original = {"id": "Doc", "content": "uppercase", "federation_sequence": 10}
        assert await _store_memories(backend.federation, tx, "peer", [original]) == (0, 0)
        assert await _store_memories(backend.federation, tx, "peer", [replica]) == (1, 0)
        assert await _store_memories(backend.federation, tx, "peer", [original]) == (0, 1)
        assert await _apply_withdrawal(
            backend.federation, tx, "peer", {"id": "doc", "federation_sequence": 21}
        ) == 1
    assert await _sql(pool, "SELECT id, content FROM memories") == [("fed:peer:Doc", "uppercase")]
    assert await _sql(pool, "SELECT id FROM memory_archive") == []


@pytest.mark.asyncio
@pytest.mark.parametrize("withdrawal_first", [False, True])
async def test_upgrade_reconciles_original_id_and_checkpoint_across_restarts(
    collation_db: Any, withdrawal_first: bool
) -> None:
    from mnemos.domain.federation import _store_memories
    from mnemos.persistence.federation_journal import accept_event

    backend, pool, _engine = collation_db
    await _sql(
        pool, "ALTER TABLE federation_receive_state MODIFY remote_id VARCHAR(255) COLLATE utf8mb4_unicode_ci NOT NULL"
    )
    await _sql(pool, "INSERT INTO federation_receive_state VALUES ('peer','Doc',15,NULL,1)")
    await _sql(pool, "UPDATE federation_receive_state SET last_sequence=20, withdrawn=0 WHERE remote_id='doc'")
    await backend.open()
    ids = ["fed:peer:Doc", "fed:peer:doc"]
    async with backend.transactional() as tx:
        assert set(await backend.memories.fetch_deleted_memory_ids(tx, ids, current=True)) == set(ids)
        with pytest.raises(RuntimeError, match="pending federation receive groups"):
            await backend.memories.fetch_withdrawn_replica_ids(tx, current=True)

    batches = [
        {"type": "withdrawal", "id": "Doc", "federation_sequence": 15},
        {"id": "doc", "content": "lowercase", "federation_sequence": 20},
    ]
    if not withdrawal_first:
        batches.reverse()
    for event in batches:
        async with backend.transactional() as tx:
            await _store_memories(backend.federation, tx, "peer", [event])
            assert "fed:peer:Doc" in await backend.memories.fetch_deleted_memory_ids(tx, ids, current=True)
        await backend.open()

    assert await _sql(
        pool, "SELECT remote_id, last_sequence, withdrawn FROM federation_receive_state "
        "WHERE peer_name='peer' ORDER BY remote_id",
    ) == [("Doc", 15, 1), ("doc", 20, 0)]
    assert not await _sql(
        pool, "SELECT remote_id FROM federation_receive_legacy WHERE peer_name='peer'",
    )
    async with backend.transactional() as tx:
        assert await backend.memories.fetch_deleted_memory_ids(tx, ids, current=True) == ids[:1]
        assert await backend.memories.fetch_withdrawn_replica_ids(tx, current=True) == ids[:1]
        assert not await accept_event(tx, "peer", "doc", sequence=19, remote_updated=None, withdrawn=False)


@pytest.mark.asyncio
async def test_completed_key_conversion_recovers_tagged_checkpoint_copies(collation_db: Any) -> None:
    from mnemos.persistence.federation_journal import accept_event

    backend, pool, _engine = collation_db
    await _sql(
        pool,
        "INSERT INTO federation_receive_state VALUES "
        "('!pre-binary!peer','Doc',20,NULL,4), ('peer','other',90,NULL,0), "
        "('!pre-binary!peer','ordinary',88,NULL,1)",
    )
    await backend.open()
    async with backend.transactional() as tx:
        assert await accept_event(tx, "peer", "Doc", sequence=15, remote_updated=None, withdrawn=True)
        assert await accept_event(tx, "peer", "doc", sequence=20, remote_updated=None, withdrawn=False)
        assert not await accept_event(tx, "peer", "other", sequence=89, remote_updated=None, withdrawn=False)
        assert set(await backend.memories.fetch_withdrawn_replica_ids(tx, current=True)) == {
            "fed:peer:Doc", "fed:!pre-binary!peer:ordinary",
        }


@pytest.mark.asyncio
async def test_tagged_checkpoint_recovery_preserves_ambiguous_peer_names(collation_db: Any) -> None:
    from mnemos.persistence.federation_journal import recover_mysql_staged_receive_state

    _backend, pool, _engine = collation_db
    await _sql(pool, "INSERT INTO federation_receive_state VALUES ('!pre-binary!peer','Doc',20,NULL,5)")
    async with pool.acquire() as conn, conn.cursor() as cursor:
        with pytest.raises(RuntimeError, match="matching peer names"):
            await recover_mysql_staged_receive_state(cursor, ["!pre-binary!peer"])
        await conn.rollback()
    assert await _sql(pool, "SELECT peer_name, withdrawn FROM federation_receive_state") == [("!pre-binary!peer", 5)]
    assert not await _sql(pool, "SELECT peer_name FROM federation_receive_legacy")


@pytest.mark.asyncio
async def test_peer_removal_clears_its_pending_comparison_groups(collation_db: Any) -> None:
    backend, pool, _engine = collation_db
    await _sql(pool, "INSERT INTO federation_peers (id, name) VALUES ('p', 'peer')")
    await _sql(
        pool,
        "INSERT INTO federation_receive_state (peer_name,remote_id,last_sequence,withdrawn) "
        "VALUES ('peer','Doc',42,1), ('!pre-binary!peer','Doc',7,1)",
    )
    await _sql(
        pool,
        "INSERT INTO federation_receive_legacy (peer_name,remote_id,last_sequence,withdrawn) "
        "VALUES ('peer','Doc',42,1), ('!pre-binary!peer','Doc',7,1)",
    )
    async with backend.transactional() as tx:
        assert await backend.federation.delete_peer(tx, "p")
    assert await _sql(pool, "SELECT peer_name FROM federation_receive_state") == [("!pre-binary!peer",)]
    assert await _sql(pool, "SELECT peer_name FROM federation_receive_legacy") == [("!pre-binary!peer",)]


@pytest.mark.asyncio
async def test_fenced_replica_scan_matches_legacy_and_exact_receive_ids(collation_db: Any) -> None:
    backend, pool, engine = collation_db
    if engine == "mariadb":
        collations = {(table, column): collation for table, column, collation in await _text_column_collations(pool)}
        assert collations["memories", "id"] == "ascii_bin"
    await _sql(
        pool,
        "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace, federation_source, deleted_at) "
        "VALUES ('fed:peer:Legacy','legacy','legacy','facts','peer','work','peer',CURRENT_TIMESTAMP), "
        "('fed:peer:Exact','exact','exact','facts','peer','work','peer',CURRENT_TIMESTAMP), "
        "('fed:peer:Other','other','other','facts','peer','work','peer',CURRENT_TIMESTAMP)",
    )
    await _sql(
        pool,
        "INSERT INTO federation_receive_legacy (peer_name, remote_id, last_sequence, withdrawn) "
        "VALUES ('peer','legacy',10,0), ('peer','exact',10,0)",
    )
    await _sql(
        pool,
        "INSERT INTO federation_receive_state (peer_name, remote_id, last_sequence, withdrawn) "
        "VALUES ('peer','Exact',11,0), ('peer','other',11,0)",
    )
    async with backend.transactional() as tx:
        rows = await backend.federation.fetch_fenced_damaged_replicas(tx, peer_name="peer")
    assert [(r["local_id"], r["remote_id"], r["withdrawn"]) for r in rows] == [
        ("fed:peer:Exact", "Exact", 0),
        ("fed:peer:Legacy", "Legacy", 1),
        ("fed:peer:Other", "Other", None),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(("checkpoint_id", "remote_ids"), [("Other", ()), ("doc", ("Other",))])
async def test_verified_receive_inventory_is_limited_to_one_group(collation_db, checkpoint_id, remote_ids):
    backend, pool, _engine = collation_db
    await _sql(
        pool,
        "INSERT INTO federation_receive_legacy (peer_name, remote_id, last_sequence, withdrawn) "
        "VALUES ('peer','Doc',10,0), ('peer','Other',50,0)",
    )
    await _sql(
        pool,
        "INSERT INTO federation_receive_state (peer_name, remote_id, last_sequence, withdrawn) "
        "VALUES ('peer','Doc',10,0), ('peer','doc',11,0), ('peer','Other',50,0)",
    )
    with pytest.raises(ValueError, match="Other is outside this receive group"):
        async with backend.transactional() as tx:
            await backend.federation.reconcile_legacy_receive_group(
                tx, "peer", "Doc", checkpoint_id, remote_ids=remote_ids,
            )

    query = "SELECT remote_id, last_sequence FROM federation_receive_legacy ORDER BY remote_id"
    assert await _sql(pool, query) == [("Doc", 10), ("Other", 50)]
    async with backend.transactional() as tx:
        assert await backend.federation.reconcile_legacy_receive_group(tx, "peer", "Doc", "doc")
    assert await _sql(pool, query) == [("Other", 50)]


@pytest.mark.asyncio
@pytest.mark.parametrize("saved_sequence", [None, 10])
async def test_verified_receive_inventory_resolves_saved_checkpoint(collation_db, saved_sequence, tmp_path):
    from mnemos.domain.federation import _store_memories
    from mnemos.persistence import federation_journal as journal
    from mnemos.portability import charon
    from mnemos.portability.mif import concept_urn
    from tests.test_portability_fixes_r2_cross_backend import _envelope, _import, _record

    backend, pool, _engine = collation_db
    await _sql(
        pool, "ALTER TABLE federation_receive_state MODIFY remote_id VARCHAR(255) COLLATE utf8mb4_unicode_ci NOT NULL"
    )
    await _sql(
        pool,
        "INSERT INTO federation_receive_state VALUES "
        "('peer','Report',%s,'2026-01-01',0), ('!pre-binary!peer','Report',9,NULL,1), "
        "('peer','Retired',10,NULL,1)",
        (saved_sequence,),
    )
    await backend.open()
    assert dict(await _sql(
        pool, "SELECT peer_name, last_sequence FROM federation_receive_legacy WHERE remote_id='Report'"
    )) == {"!pre-binary!peer": 9, "peer": saved_sequence}

    # The latest publication can be the only event left in the source inventory.
    async with backend.transactional() as tx:
        assert await _store_memories(
            backend.federation, tx, "peer", [{"id": "Report", "content": "latest", "federation_sequence": 11}],
        ) == (1, 0)
        assert await journal.has_pending_receive_groups(tx, "peer")
        with pytest.raises(ValueError, match="receive the current revision"):
            await backend.federation.reconcile_legacy_receive_group(tx, "peer", "Report", "report")

    with pytest.raises(RuntimeError, match="pending federation receive groups"):
        await _import(backend, _envelope([_record(concept_urn("fed:peer:report"))]))
    assert (await _import(backend, _envelope([_record("ordinary-mpf", "local MPF text")]))).imported == 1
    bundle = tmp_path / "unrelated"
    charon.export_bundle([{"id": "ordinary-mif", "category": "facts", "content": "local MIF text"}], bundle, mode="full")
    restored = await charon.import_bundle_to_backend(backend, bundle, owner_id="bob", namespace="work")
    assert restored["memories_inserted"] == 1

    async with backend.transactional() as tx:
        assert await backend.federation.reconcile_legacy_receive_group(tx, "peer", "Report", "Report")
        assert await backend.federation.confirm_replica_withdrawal(tx, "peer", "Retired") == 0
        assert await backend.federation.reconcile_legacy_receive_group(tx, "peer", "Retired", "Retired")
        assert not await journal.has_pending_receive_groups(tx, "peer")
        assert not await journal.accept_event(
            tx, "peer", "Retired", sequence=10, remote_updated=None, withdrawn=False,
        )
        assert await journal.has_pending_receive_groups(tx, "!pre-binary!peer")
    await backend.open()
    async with backend.transactional() as tx:
        assert not await journal.has_pending_receive_groups(tx, "peer")
        assert await backend.memories.fetch_deleted_memory_ids(tx, ["fed:peer:Retired"]) == ["fed:peer:Retired"]


@pytest.mark.asyncio
async def test_logical_memory_keys_follow_the_parent_during_upgrade(collation_db: Any) -> None:
    backend, pool, _engine = collation_db
    references = (
        ("pinakes_record_sources", "namespace, slug, source_memory_id", "'work', 'one', %s"),
        ("consultation_memory_refs", "consultation_id, memory_id", "'one', %s"),
        ("morpheus_extract_run_memories", "run_id, memory_id", "'run', %s"),
        ("morpheus_extract_failures", "last_error, memory_id", "'pending', %s"),
    )
    for table, columns, values in references:
        column = columns.split(", ")[-1]
        width = 128 if column == "source_memory_id" else 64
        await _sql(
            pool, f"ALTER TABLE {table} MODIFY {column} VARCHAR({width}) COLLATE utf8mb4_unicode_ci NOT NULL"
        )
        await _sql(pool, f"INSERT INTO {table} ({columns}) VALUES ({values})", ("Doc",))
    await backend.open()
    for table, columns, values in references:
        await _sql(pool, f"INSERT INTO {table} ({columns}) VALUES ({values})", ("doc",))
        assert len(await _sql(pool, f"SELECT * FROM {table}")) == 2
    await _sql(pool, "DELETE FROM morpheus_extract_failures WHERE memory_id = 'doc'")
    assert await _sql(pool, "SELECT memory_id FROM morpheus_extract_failures") == [("Doc",)]
    await backend.open()


@pytest.mark.asyncio
async def test_identifier_postflight_is_repeated_on_restart(collation_db: Any, monkeypatch) -> None:
    from mnemos.persistence import mysql

    backend, pool, _engine = collation_db
    await _sql(pool, "ALTER TABLE memories MODIFY namespace VARCHAR(256) COLLATE utf8mb4_unicode_ci NOT NULL")
    calls = []

    async def postflight(cursor, *, converted=False):
        calls.append(converted)
        if converted:
            raise RuntimeError("postflight pending")

    with monkeypatch.context() as patch:
        patch.setattr(mysql, "_refuse_open_case_variant_deletions", postflight)
        for _ in range(2):
            with pytest.raises(RuntimeError, match="postflight pending"):
                await backend.open()
    assert calls == [False, True, True]
    await backend.open()
    assert not await _sql(pool, "SHOW TABLES LIKE 'mnemos_pending_foreign_keys'")


@pytest.mark.asyncio
async def test_identifier_columns_of_an_earlier_schema_are_converted(collation_db: Any) -> None:
    """Only the listed columns change, and each keeps the rest of its definition."""
    from mnemos.persistence.mysql import _ensure_mysql_identifier_collation

    _backend, pool, engine = collation_db
    insensitive = "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
    await _sql(
        pool,
        f"ALTER TABLE state MODIFY COLUMN owner_id VARCHAR(80) {insensitive} NOT NULL DEFAULT 'it''s' "
        "COMMENT 'who; ''owns'' it' INVISIBLE",
    )
    await _sql(pool, f"ALTER TABLE deletion_requests MODIFY COLUMN target_user_id VARCHAR(255) {insensitive} NOT NULL")
    await _sql(
        pool,
        f"CREATE TABLE unrelated (owner_id VARCHAR(64) {insensitive} NOT NULL, namespace VARCHAR(64) {insensitive}, "
        "UNIQUE KEY (namespace)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
    )

    async def definition(table: str) -> str:
        return str((await _sql(pool, f"SHOW CREATE TABLE {table}"))[0][1])

    before = {table: await definition(table) for table in ("state", "deletion_requests", "unrelated")}
    for _ in range(2):
        async with pool.acquire() as conn:
            await _ensure_mysql_identifier_collation(conn, directory_name=f"migrations_{engine}")
            await conn.commit()
    after = {table: await definition(table) for table in before}
    assert after["unrelated"] == before["unrelated"]
    for table, column in (("state", "owner_id"), ("deletion_requests", "target_user_id")):
        old = next(line for line in before[table].splitlines() if f"`{column}` varchar" in line)
        new = next(line for line in after[table].splitlines() if f"`{column}` varchar" in line)
        collation = re.compile(r" CHARACTER SET \w+| COLLATE \w+")
        assert "utf8mb4_bin" in new and "utf8mb4_bin" not in old
        assert collation.sub("", new) == collation.sub("", old)
        assert before[table].replace(old, "") == after[table].replace(new, "")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "row_namespace", "swept_with_it", "refused"),
    [
        ("soft_deleted", "work", True, True),
        ("sweep_verifying", "work", True, True),
        ("soft_deleted", "Work", True, False),  # the target itself
        ("soft_deleted", "work", False, True),  # deleted on another occasion
        ("confirmed", "work", False, True),
        ("requested", "work", False, True),
        ("hard_deleting", "work", True, True),
        ("restored", "work", True, False),
        ("cancelled", "work", False, False),
    ],
)
async def test_open_deletions_of_case_variants_stop_the_conversion(
    collation_db: Any, status: str, row_namespace: str, swept_with_it: bool, refused: bool
) -> None:
    from mnemos.persistence.mysql import _ensure_mysql_identifier_collation

    _backend, pool, engine = collation_db
    insensitive = "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
    await _sql(
        pool,
        f"ALTER TABLE memories MODIFY COLUMN owner_id VARCHAR(256) {insensitive} NOT NULL, "
        f"MODIFY COLUMN namespace VARCHAR(256) {insensitive} NOT NULL",
    )
    await _sql(
        pool,
        f"ALTER TABLE deletion_requests MODIFY COLUMN target_user_id VARCHAR(256) {insensitive} NOT NULL, "
        f"MODIFY COLUMN target_namespace VARCHAR(256) {insensitive} NULL",
    )
    await _sql(
        pool,
        "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace, deleted_at) "
        "VALUES ('m1', 'text', SHA2('text', 256), 'facts', 'alice', %s, %s)",
        (row_namespace, "2026-12-01 00:00:00" if swept_with_it else "2026-11-01 00:00:00"),
    )
    await _sql(
        pool,
        "INSERT INTO deletion_requests (id, target_user_id, target_namespace, requested_by, status, soft_deleted_at) "
        "VALUES ('r1', 'alice', 'Work', 'root', %s, %s)",
        (status, None if status == "sweep_verifying" else "2026-12-01 00:00:00"),
    )

    async def convert() -> None:
        async with pool.acquire() as conn:
            await _ensure_mysql_identifier_collation(conn, directory_name=f"migrations_{engine}")
            await conn.commit()

    async def insensitive_columns() -> int:
        rows = await _sql(
            pool,
            "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() "
            "AND TABLE_NAME IN ('memories', 'deletion_requests') AND COLLATION_NAME = 'utf8mb4_unicode_ci' "
            "AND COLUMN_NAME IN ('owner_id', 'namespace', 'target_user_id', 'target_namespace')",
        )
        return int(rows[0][0])

    if refused:
        with pytest.raises(RuntimeError, match="r1.*No collation was changed"):
            await convert()
        assert await insensitive_columns() == 4
        await _sql(pool, "UPDATE deletion_requests SET status = 'restored'")
    await convert()
    assert await insensitive_columns() == 0

    # A conversion that stopped after the first table is completed at the next start.
    await _sql(pool, f"ALTER TABLE deletion_requests MODIFY COLUMN target_user_id VARCHAR(256) {insensitive} NOT NULL")
    await convert()
    assert await insensitive_columns() == 0


@pytest.mark.asyncio
async def test_joins_across_migrated_tables(collation_db: Any) -> None:
    """Joins across migrated tables run instead of raising collation errors."""
    _, pool, engine = collation_db
    await _apply_all_migrations(pool, engine)
    await _reset(pool, engine)
    try:
        await _seed_join_rows(pool, engine)
        mid = _id("join-mem")
        rows = await _sql(
            pool,
            "SELECT m.id, t.tag, f.memory_id FROM memories m "
            "JOIN memory_tags t ON t.memory_id = m.id "
            "JOIN federation_changes f ON f.memory_id = m.id "
            "WHERE m.id = %s",
            (mid,),
        )
        assert rows, "expected the cross-table join to return the seeded row"
        rows = await _sql(
            pool,
            "SELECT m.id, d.request_kind FROM memories m JOIN deletion_log d ON d.memory_id = m.id WHERE m.id = %s",
            (mid,),
        )
        assert rows, "expected the deletion-log join to return the seeded row"
        if engine == "mysql":
            rows = await _sql(
                pool,
                "SELECT m.id, a.id FROM memories m JOIN memory_archive a ON a.id = m.id WHERE m.id = %s",
                (mid,),
            )
            assert rows, "expected the archive join to return the seeded row"
    finally:
        await _reset(pool, engine)


# ── fake-based unit tests (run everywhere, no server) ────────────────────────


def _strip_sql_comments(sql: str) -> str:
    """Remove ``--`` line comments and ``/* */`` blocks for DDL scanning."""
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    kept = []
    for line in sql.splitlines():
        out: list[str] = []
        i = 0
        instr: str | None = None
        while i < len(line):
            ch = line[i]
            if instr is not None:
                out.append(ch)
                if ch == "\\" and i + 1 < len(line):
                    # Backslash-escaped quote inside a string literal
                    # (e.g. 'It\'s') must not end the string.
                    out.append(line[i + 1])
                    i += 1
                elif ch == instr:
                    # Doubled-quote escape ('' inside a '...' literal).
                    if instr == "'" and line[i + 1 : i + 2] == "'":
                        out.append("'")
                        i += 1
                    else:
                        instr = None
            elif ch in ("'", '"', "`"):
                instr = ch
                out.append(ch)
            elif ch == "-" and line[i + 1 : i + 2] == "-":
                break
            else:
                out.append(ch)
            i += 1
        kept.append("".join(out))
    return "\n".join(kept)


def _iter_create_tables(sql: str) -> list[tuple[str, str]]:
    """Yield ``(table, table-options-tail)`` for each CREATE TABLE."""
    sql = _strip_sql_comments(sql)
    out = []
    for match in re.finditer(r"CREATE TABLE\s+(?:IF NOT EXISTS\s+)?`?(\w+)", sql, re.I):
        start = match.start()
        end = sql.find(";", match.end())
        stmt = sql[start : end if end > 0 else len(sql)]
        depth = 0
        close = -1
        instr = None
        body = stmt[stmt.find("(") :]
        for i, ch in enumerate(body):
            if instr:
                if ch == instr:
                    instr = None
            elif ch in ("'", '"', "`"):
                instr = ch
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    close = i
                    break
        tail = body[close:] if close > 0 else ""
        out.append((match.group(1), tail))
    return out


def _migration_sql_files() -> list[Path]:
    return sorted(_MIGRATION_ROOT.glob("migrations_mysql/*.sql")) + sorted(
        _MIGRATION_ROOT.glob("migrations_mariadb/*.sql")
    )


def test_every_migration_create_table_is_collation_explicit() -> None:
    """No migration CREATE TABLE may rely on the database default."""
    offenders = []
    for path in _migration_sql_files():
        for table, tail in _iter_create_tables(path.read_text(encoding="utf-8")):
            if not re.search(r"CHARSET|COLLATE", tail, re.I):
                offenders.append(f"{path.name}::{table}")
    assert not offenders, "CREATE TABLE without table-level collation: " + ", ".join(offenders)


def test_every_migration_text_add_column_is_collation_explicit() -> None:
    """No migration ADD COLUMN of a text type may rely on the database default."""
    pattern = re.compile(
        r"ADD\s+(?:COLUMN\s+)?(?:IF NOT EXISTS\s+)?`?\w+`?\s+"
        r"((?:VARCHAR\s*\(\s*\d+\s*\)|CHAR\s*\(\s*\d+\s*\)"
        r"|(?:LONG|MEDIUM|TINY)?TEXT)[^,;\n]*)",
        re.I,
    )
    offenders = []
    for path in _migration_sql_files():
        for match in pattern.finditer(path.read_text(encoding="utf-8")):
            decl = match.group(1)
            if not re.search(r"COLLATE|CHARACTER SET", decl, re.I):
                offenders.append(f"{path.name}::{decl.strip()[:70]}")
    assert not offenders, "ADD COLUMN without explicit collation: " + ", ".join(offenders)


def test_inline_ddl_tables_are_collation_explicit() -> None:
    """The runtime inline DDL must stay collation-explicit too."""
    from mnemos.persistence import mariadb as mariadb_mod
    from mnemos.persistence import mysql as mysql_mod

    offenders = []
    for mod in (mysql_mod, mariadb_mod):
        for name in dir(mod):
            if not name.startswith("_DDL_"):
                continue
            value = getattr(mod, name)
            if not isinstance(value, str) or "CREATE TABLE" not in value:
                continue
            for table, tail in _iter_create_tables(value):
                if not re.search(r"CHARSET|COLLATE", tail, re.I):
                    offenders.append(f"{mod.__name__}.{name}::{table}")
    assert not offenders, "inline DDL without table-level collation: " + ", ".join(offenders)


@pytest.mark.parametrize("directory", ["migrations_mysql", "migrations_mariadb"])
def test_identifier_collation_migration_covers_the_contract(directory: str) -> None:
    """0099 changes exactly the identifier columns this contract lists."""
    sql = (_MIGRATION_ROOT / directory / "0099_identifier_collation.sql").read_text(encoding="utf-8")
    changed = set()
    for statement in sql.split(";"):
        table = re.search(r"ALTER TABLE (\w+)", statement)
        for column in re.findall(
            r"MODIFY COLUMN (\w+) VARCHAR\(\d+\) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin", statement
        ):
            changed.add((table.group(1), column))
    earlier = {"agent_identities", "agent_identity_key_history"}
    identifiers = {
        "owner_id", "namespace", "group_id", "principal", "user_id", "target_user_id", "target_namespace", "memory_id"
    }
    assert changed == {
        (table, column)
        for table, column in _EXPLICIT_COLUMN_COLLATIONS
        if column in identifiers and table not in earlier and not table.startswith(("pinakes_re",))
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("serializer", ["models", "fast"])
async def test_upgrade_replays_a_checkpoint_after_the_source_advances(collation_db, serializer, tmp_path):
    from mnemos.api.routes.federation import _feed_item_from_row
    from mnemos.domain.federation import _apply_withdrawal, _store_memories
    from mnemos.domain.federation.native_bridge import serialize_feed_response
    from mnemos.persistence import federation_journal as journal
    from mnemos.portability import charon
    from tests.test_portability_fixes_r2_cross_backend import _envelope, _import, _record

    backend, pool, _engine = collation_db

    async def feed():
        async with backend.transactional() as tx:
            return await backend.federation.feed_query(
                tx, since_updated=None, since_id=None, namespaces=["work"], categories=[],
                limit=50, prefer_compressed=False,
            )

    await _sql(
        pool,
        "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace, permission_mode) "
        "VALUES ('Report', 'original text', SHA2('original text', 256), 'facts', 'alice', 'work', 644), "
        "('retired', 'prior text', SHA2('prior text', 256), 'facts', 'alice', 'work', 644)",
    )
    original = next(row for row in await feed() if row["id"] == "Report")
    await _sql(pool, "DELETE FROM memories WHERE id = 'retired'")
    retired = next(row for row in await feed() if row["id"] == "retired")
    async with backend.transactional() as tx:
        assert await _store_memories(backend.federation, tx, "peer", [_feed_item_from_row(original).model_dump()]) == (1, 0)
        assert await _apply_withdrawal(backend.federation, tx, "peer", _feed_item_from_row(retired).model_dump()) == 0
        assert await journal.is_withdrawn(tx, "peer", "retired")
    await _sql(
        pool,
        "ALTER TABLE federation_receive_state MODIFY remote_id VARCHAR(255) COLLATE utf8mb4_unicode_ci NOT NULL",
    )
    await _sql(pool, "UPDATE memories SET content = 'revised text' WHERE id = 'Report'")
    await backend.open()

    rows = await feed()
    if serializer == "models":
        batch = [_feed_item_from_row(row).model_dump() for row in rows]
    else:
        batch = json.loads(serialize_feed_response(rows, next_cursor=None, has_more=False))["memories"]
    updates = [item for item in batch if item["id"] == "Report"]
    old_position = original["federation_sequence"]
    current_position = updates[-1]["federation_event_sequence"]
    assert current_position > old_position
    assert [item["federation_event_sequence"] for item in updates] == [old_position, current_position]
    assert {item["federation_sequence"] for item in updates} == {current_position}

    async with backend.transactional() as tx:
        assert await _store_memories(backend.federation, tx, "peer", batch) == (0, 1)
        assert not await journal.has_pending_receive_groups(tx, "peer")
        assert await backend.memories.fetch_withdrawn_replica_ids(tx) == ["fed:peer:retired"]

    assert (await _import(backend, _envelope([_record("ordinary-mpf", "local MPF text")]))).imported == 1
    bundle = tmp_path / "unrelated"
    charon.export_bundle([{"id": "ordinary-mif", "category": "facts", "content": "local MIF text"}], bundle, mode="full")
    restored = await charon.import_bundle_to_backend(backend, bundle, owner_id="bob", namespace="work")
    assert restored["memories_inserted"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("local_state", ["removed", "soft_deleted", "advanced", "compacted", "unsequenced"])
async def test_receive_upgrade_preserves_local_deletions_and_saved_positions(collation_db, local_state):
    from mnemos.domain.federation import _store_memories
    from mnemos.persistence import federation_journal as journal

    backend, pool, _engine = collation_db
    mid = "fed:peer:Doc"
    event = {"id": "Doc", "content": "original", "federation_sequence": 10}
    async with backend.transactional() as tx:
        assert await _store_memories(backend.federation, tx, "peer", [event]) == (1, 0)
    await _sql(
        pool,
        "INSERT INTO deletion_log (id, memory_id, content_hash, requested_by, requested_at, request_kind) "
        "VALUES (%s, %s, 'original', 'owner', %s, 'admin_purge')",
        (_id("local-removal"), mid, _naive_utc()),
    )
    if local_state in {"removed", "unsequenced"}:
        await _sql(pool, "DELETE FROM memories WHERE id = %s", (mid,))
    else:
        await _sql(pool, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = %s", (mid,))
    await _sql(
        pool, "ALTER TABLE federation_receive_state MODIFY remote_id VARCHAR(255) COLLATE utf8mb4_unicode_ci NOT NULL",
    )
    if local_state == "unsequenced":
        await _sql(pool, "UPDATE federation_receive_state SET last_sequence = NULL, remote_updated = '2026-01-01'")
        event.pop("federation_sequence")
        event["updated"] = "2026-01-01T00:00:00Z"
    await backend.open()
    if local_state in {"advanced", "compacted"}:
        event.update(
            content="revised", federation_sequence=11,
            federation_event_sequence=10 if local_state == "advanced" else 11,
        )
    for attempt in range(2):
        async with backend.transactional() as tx:
            assert await _store_memories(backend.federation, tx, "peer", [event]) == (0, 0)
            if local_state in {"compacted", "unsequenced"} and not attempt:
                assert await journal.has_pending_receive_groups(tx, "peer")
                assert await backend.federation.reconcile_legacy_receive_group(tx, "peer", "Doc", "Doc")
            assert not await journal.has_pending_receive_groups(tx, "peer")
        await backend.open()
        position = None if local_state == "unsequenced" else 10
        assert await _sql(pool, "SELECT remote_id, last_sequence FROM federation_receive_state") == [("Doc", position)]
        assert not await _sql(pool, "SELECT id FROM memories WHERE deleted_at IS NULL")
    if local_state == "advanced":
        await _sql(pool, "UPDATE memories SET deleted_at = NULL WHERE id = %s", (mid,))
        async with backend.transactional() as tx:
            assert await _store_memories(backend.federation, tx, "peer", [event]) == (0, 1)


@pytest.mark.asyncio
async def test_verified_inventory_keeps_the_saved_position_on_its_own_spelling(collation_db):
    from mnemos.domain.federation import _store_memories

    backend, pool, _engine = collation_db
    async with backend.transactional() as tx:
        assert await _store_memories(
            backend.federation, tx, "peer", [{"id": "Doc", "content": "earlier", "federation_sequence": 5}],
        ) == (1, 0)
    await _sql(pool, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = 'fed:peer:Doc'")
    await _sql(
        pool, "ALTER TABLE federation_receive_state MODIFY remote_id VARCHAR(255) COLLATE utf8mb4_unicode_ci NOT NULL",
    )
    await _sql(pool, "UPDATE federation_receive_state SET last_sequence = 10 WHERE remote_id = 'doc'")
    await backend.open()
    async with backend.transactional() as tx:
        assert await _store_memories(
            backend.federation, tx, "peer", [{"id": "doc", "content": "later", "federation_sequence": 10}],
        ) == (1, 0)
        assert await backend.federation.reconcile_legacy_receive_group(tx, "peer", "Doc", "doc")
    assert await _sql(
        pool, "SELECT remote_id, last_sequence FROM federation_receive_state ORDER BY remote_id",
    ) == [("Doc", None), ("doc", 10)]
    assert await _sql(pool, "SELECT id FROM memories WHERE deleted_at IS NOT NULL") == [("fed:peer:Doc",)]


@pytest.mark.asyncio
async def test_startup_keeps_exact_replicas_and_their_history(collation_db):
    from mnemos.domain.federation import _store_memories

    backend, pool, _engine = collation_db
    event = {"id": "Report", "content": "current copy", "federation_sequence": 14}
    async with backend.transactional() as tx:
        assert await _store_memories(backend.federation, tx, "peer", [event]) == (1, 0)
    await _sql(
        pool,
        "UPDATE memories SET metadata = JSON_OBJECT('federation_remote_id', 'report') WHERE id = 'fed:peer:Report'",
    )
    history = await _sql(pool, "SELECT id FROM memory_versions WHERE memory_id = 'fed:peer:Report' ORDER BY id")
    for _ in range(2):
        await backend.open()
        assert await _sql(pool, "SELECT id, content FROM memories") == [("fed:peer:Report", "current copy")]
        assert await _sql(pool, "SELECT id FROM memory_versions WHERE memory_id = 'fed:peer:Report' ORDER BY id") == history

    await _sql(pool, "DELETE FROM memories WHERE id = 'fed:peer:Report'")
    async with backend.transactional() as tx:
        assert await _store_memories(backend.federation, tx, "peer", [event]) == (1, 0)
        assert await _store_memories(backend.federation, tx, "peer", [event]) == (0, 0)
