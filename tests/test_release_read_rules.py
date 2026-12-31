"""Rules for what is read, sent and recorded, one test per rule."""

from __future__ import annotations

import inspect
import sqlite3
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from mnemos.core.secret_detection import SECRET_CLASSIFIER_VERSION, VAULT_NAMESPACE, VAULTED_METADATA_KEY


def test_audit_script_knows_the_current_classifier():
    from scripts.audit_secret_metadata_markers import MAX_CLASSIFIER_VERSION

    assert MAX_CLASSIFIER_VERSION == SECRET_CLASSIFIER_VERSION


def test_metadata_is_classified_on_read_besides_the_recorded_paths():
    from mnemos.domain.models import redact_metadata_with_stored

    token = "ghp_" + "a1B2c3D4e5" * 4
    stored = {"note": token, "other": "plain", "secret_redact_metadata": [["other"]]}
    masked = redact_metadata_with_stored(dict(stored))
    assert token not in str(masked)
    assert masked["other"] != "plain"


def test_snapshots_of_the_vault_are_outside_every_non_root_version_read():
    from mnemos.core.visibility import version_visibility_predicate

    predicate, _ = version_visibility_predicate("alice", [], 1)
    assert f"namespace IS DISTINCT FROM '{VAULT_NAMESPACE}'" in predicate


def _feed_row(**overrides):
    row = {
        "id": "m1",
        "type": None,
        "namespace": "default",
        "metadata": {VAULTED_METADATA_KEY: True},
        "content": "kept here",
        "updated": datetime.now(timezone.utc),
        "federation_sequence": 3,
        "permission_mode": 644,
    }
    row.update(overrides)
    return row


def test_a_memory_marked_as_vault_data_leaves_the_feed_as_a_withdrawal():
    from mnemos.api.routes.federation import _feed_item_from_row
    from mnemos.domain.federation import native_bridge
    from mnemos.persistence.federation_journal import _authorized

    item = _feed_item_from_row(_feed_row())
    assert item.type == "withdrawal" and item.id == "m1"
    assert "kept here" not in item.model_dump_json()
    assert native_bridge._is_vault_row(_feed_row())
    assert not _authorized(_feed_row(), [], [])


@pytest.mark.parametrize(("value", "seconds"), [(None, 120), ("900", 900), ("0", 120), ("soon", 120)])
def test_migration_timeout_setting(monkeypatch, value, seconds):
    from mnemos.installer.db import _migration_timeout_seconds

    if value is None:
        monkeypatch.delenv("MNEMOS_MIGRATION_TIMEOUT_SECONDS", raising=False)
    else:
        monkeypatch.setenv("MNEMOS_MIGRATION_TIMEOUT_SECONDS", value)
    assert _migration_timeout_seconds() == seconds


def test_branch_row_ids_of_the_two_forms_stay_apart():
    from mnemos.persistence.version_snapshot import branch_row_id

    digest = branch_row_id("x" * 200, "main")
    assert digest.startswith("branch:")
    assert branch_row_id("branch", digest.split(":", 1)[1]) != digest


async def _sqlite_backend(path):
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(path, SimpleNamespace(database=SimpleNamespace(embedding_dim=8)))
    await backend.open()
    return backend


async def _add(backend, memory_id):
    now = datetime.now(timezone.utc)
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content="first",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace="default",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=None,
            created=now,
            updated=now,
        )


async def _change(backend, memory_id, text):
    from mnemos.persistence.visibility import VisibilityFilter

    async with backend.transactional() as tx:
        return await backend.memories.update_memory(
            tx, memory_id, visibility=VisibilityFilter.for_system(include_vault=True), fields={"content": text}
        )


def _rows(path, sql):
    with sqlite3.connect(path) as conn:
        return conn.execute(sql).fetchall()


@pytest.mark.asyncio
async def test_a_new_version_follows_the_head_not_the_highest_number(tmp_path):
    path = tmp_path / "head.db"
    backend = await _sqlite_backend(path)
    try:
        await _add(backend, "m1")
        await _change(backend, "m1", "second")
        first = _rows(path, "SELECT id FROM memory_versions WHERE version_num = 1")[0][0]
        with sqlite3.connect(path) as conn:
            conn.execute("UPDATE memory_branches SET head_version_id = ? WHERE memory_id = 'm1'", (first,))
        await _change(backend, "m1", "third")
    finally:
        await backend.close()
    assert _rows(path, "SELECT parent_version_id FROM memory_versions WHERE version_num = 3") == [(first,)]


@pytest.mark.asyncio
async def test_a_soft_deleted_memory_takes_no_new_version(tmp_path):
    path = tmp_path / "gone.db"
    backend = await _sqlite_backend(path)
    try:
        await _add(backend, "m1")
        with sqlite3.connect(path) as conn:
            conn.execute("UPDATE memories SET deleted_at = '2026-12-01T00:00:00Z' WHERE id = 'm1'")
        assert await _change(backend, "m1", "after") is None
    finally:
        await backend.close()
    assert _rows(path, "SELECT content FROM memories WHERE id = 'm1'") == [("first",)]
    assert _rows(path, "SELECT COUNT(*) FROM memory_versions") == [(1,)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "incomplete",
    [
        "DELETE FROM schema_marker WHERE name = '0101_memory_version_groups_cleared.sql'",
        "DROP TABLE embedding_store_claim",
        "ALTER TABLE embedding_store_claim RENAME COLUMN vector_space TO earlier_space",
        "DELETE FROM schema_marker WHERE name LIKE 'complete:%'",
    ],
)
async def test_a_backup_does_not_upgrade_its_source(tmp_path, incomplete):
    from mnemos.tools.styx.config import StyxConfig
    from mnemos.tools.styx.errors import StyxError
    from mnemos.tools.styx.source import produce_bundle

    path = tmp_path / "old.db"
    backend = await _sqlite_backend(path)
    await _add(backend, "m1")
    await backend.close()
    with sqlite3.connect(path) as conn:
        conn.execute(incomplete)
    before = path.read_bytes()
    config = StyxConfig(gdrive_folder_id="f", age_recipient="age1" + "q" * 58, sqlite_path=path, work_dir=tmp_path)
    with pytest.raises(StyxError, match="has not been upgraded"):
        result = produce_bundle(config, tmp_path / "bundle")
        if inspect.isawaitable(result):
            await result
    assert path.read_bytes() == before
