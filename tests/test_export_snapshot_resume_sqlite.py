"""Disconnected-resume export snapshot on a real SQLite backend (CROSS-T29).

The domain suite (``tests/test_export_snapshot_resume.py``) drives the v0.3
snapshot code with a fake backend; the contract suite
(``tests/persistence/test_export_snapshot_contract.py``) covers the stored
snapshot repository. This file closes the remaining gap: an end-to-end walk
of a v0.3 snapshot against a real ``SqliteBackend`` in ``tmp_path`` where the
database is mutated BETWEEN disconnected page requests.

Acceptance proved here:

* after an edit, an export with previously delivered history requires a
  restart. A records-only export still emits each surviving member once.
* an expired snapshot is rejected (410) and a cursor minted for a different
  snapshot is rejected (400); a foreign user is rejected (403);
* the existing single-stream ``stream_export`` behaviour is unchanged.

SQLite only: no live server is contacted.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio
from fastapi import HTTPException

from mnemos.api.dependencies import UserContext
from mnemos.domain.portability import snapshots as snap
from mnemos.domain.portability.stream import stream_export

OWNER = "snap-e2e-owner"
NAMESPACE = "snap-e2e-ns"
OTHER_OWNER = "snap-e2e-other"
OTHER_NAMESPACE = "snap-e2e-other-ns"

_BASE_CREATED = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


def _user(user_id: str = OWNER, namespace: str = NAMESPACE, role: str = "user") -> UserContext:
    return UserContext(
        user_id=user_id,
        group_ids=[],
        role=role,
        namespace=namespace,
        authenticated=True,
    )


def _memory_kwargs(memory_id: str, *, content: str, minute: int) -> dict[str, Any]:
    created = _BASE_CREATED + timedelta(minutes=minute)
    return dict(
        memory_id=memory_id,
        content=content,
        category="facts",
        subcategory=None,
        metadata_json=json.dumps({"src": "snap-e2e"}),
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
        created=created,
        updated=created,
    )


@pytest_asyncio.fixture
async def backend(tmp_path: Any) -> Any:
    from mnemos.persistence.sqlite import SqliteBackend

    b = SqliteBackend(
        tmp_path / "export-snapshot-e2e.db",
        SimpleNamespace(database=SimpleNamespace(embedding_dim=8)),
    )
    await b.open()
    try:
        yield b
    finally:
        await b.close()


async def _insert(backend: Any, memory_id: str, *, content: str, minute: int) -> None:
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(tx, **_memory_kwargs(memory_id, content=content, minute=minute))


async def _seed(backend: Any, ids: list[str]) -> None:
    for index, memory_id in enumerate(ids):
        await _insert(backend, memory_id, content=f"content-{memory_id}", minute=index)


async def _insert_tombstone(backend: Any, memory_id: str) -> None:
    """Write one deletion_log row for ``memory_id`` straight into SQLite."""
    async with backend.transactional() as tx:
        conn = tx.conn
        await conn.execute(
            "INSERT INTO deletion_log (id, memory_id, content_hash, owner_id, namespace, "
            "requested_by, requested_at, executed_at, request_kind, reason, source) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                f"tomb-{memory_id}",
                memory_id,
                "0" * 64,
                OWNER,
                NAMESPACE,
                "root",
                "2026-01-01T00:05:00+00:00",
                "2026-01-01T00:05:00+00:00",
                "admin_purge",
                "snapshot e2e tombstone",
                "[]",
            ),
        )
        await conn.commit()


def _record_ids(page: dict[str, Any]) -> list[str]:
    return [record["id"] for record in page["records"]]


def _root_visibility() -> Any:
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    return VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace=None,
    )


async def _mutate_between_pages(backend: Any) -> None:
    """Mutate the live store: add a row, hard-delete a member, edit a member.

    Called between disconnected page requests so the resumed snapshot is
    proved to serve its frozen membership rather than the live store.
    """
    await _insert(backend, "snap-e2e-new", content="added after open", minute=99)
    async with backend.transactional() as tx:
        await backend.memories.delete_memory(tx, "snap-e2e-c", visibility=_root_visibility())
        await backend.memories.update_memory(
            tx,
            "snap-e2e-d",
            visibility=_root_visibility(),
            fields={"content": "edited after open"},
        )


@pytest.mark.asyncio
async def test_disconnected_resume_survives_mutation_on_sqlite(backend: Any) -> None:
    """Check both resume contracts against the same changes to the store."""
    ids = ["snap-e2e-a", "snap-e2e-b", "snap-e2e-c", "snap-e2e-d", "snap-e2e-e"]
    await _seed(backend, ids)
    await _insert_tombstone(backend, "snap-e2e-tombstoned")

    user = _user()
    opened = await snap.open_export_snapshot(
        backend,
        user=user,
        limit=10,
        include_sidecars=True,
        mpf_version="0.3",
    )
    snapshot_id = opened["snapshot_id"]
    assert opened["record_count"] == len(ids)
    assert opened["tombstone_count"] == 1
    cursor: str | None = opened["cursor"]

    # Page 0: two records, sidecars + tombstone count present.
    page0 = await snap.fetch_snapshot_page(backend, snapshot_id, cursor, user=user, limit=2)
    assert _record_ids(page0) == ids[:2]
    assert page0["deletion_log"] is not None
    assert page0["tombstone_count"] == 1
    cursor = page0["next_cursor"]
    assert cursor is not None
    assert any(row["record_id"] == "snap-e2e-d" for row in page0["memory_versions"])
    before_edit = await snap.fetch_snapshot_page(backend, snapshot_id, cursor, user=user, limit=2)
    assert "deletion_log" not in before_edit and "tombstone_count" not in before_edit
    assert "memory_versions" not in before_edit

    records = await snap.open_export_snapshot(backend, user=user, limit=10, include_sidecars=False, mpf_version="0.3")
    first = await snap.fetch_snapshot_page(backend, records["snapshot_id"], records["cursor"], user=user, limit=2)
    assert _record_ids(first) == _record_ids(page0)

    # Mutate the live store BETWEEN disconnected requests: add a row past the
    # frozen membership, hard-delete one member, edit another member's content.
    await _mutate_between_pages(backend)

    with pytest.raises(HTTPException) as stale:
        await snap.fetch_snapshot_page(backend, snapshot_id, cursor, user=user, limit=2)
    assert stale.value.status_code == 409
    assert "Memory history changed" in stale.value.detail

    snapshot_id = records["snapshot_id"]
    cursor = first["next_cursor"]
    assert cursor is not None
    seen = _record_ids(first)
    page = page1 = None
    while cursor is not None:
        page = await snap.fetch_snapshot_page(backend, snapshot_id, cursor, user=user, limit=2)
        if page1 is None:
            page1 = page
        seen.extend(_record_ids(page))
        cursor = page["next_cursor"]

    # Everything added after the snapshot opened is invisible to the snapshot.
    assert "snap-e2e-new" not in seen
    # The frozen membership is preserved: the hard-deleted member drops out
    # (no content to re-read) and every surviving member is emitted once.
    assert "snap-e2e-c" not in seen
    assert sorted(seen) == sorted(["snap-e2e-a", "snap-e2e-b", "snap-e2e-d", "snap-e2e-e"])
    assert len(seen) == len(set(seen))
    # The unedited members keep their content; the edited member shows the
    # fresh content (documented membership-frozen / content-re-read semantics).
    by_id = {}
    for p in (first, page1, page):
        if p is not None:
            for record in p["records"]:
                by_id[record["id"]] = record
    assert by_id["snap-e2e-d"]["payload"]["content"] == "edited after open"
    # Later pages carry records only, never the frozen page-0 sidecars.
    assert "deletion_log" not in page1
    assert "tombstone_count" not in page1


@pytest.mark.asyncio
async def test_expired_and_foreign_cursors_rejected_on_sqlite(backend: Any, monkeypatch: Any) -> None:
    await _seed(backend, ["snap-e2e-x", "snap-e2e-y"])
    user = _user()
    opened = await snap.open_export_snapshot(backend, user=user, limit=10, mpf_version="0.3")
    snapshot_id = opened["snapshot_id"]

    # A foreign user (different owner/namespace) cannot read the snapshot.
    with pytest.raises(HTTPException) as foreign_exc:
        await snap.fetch_snapshot_page(backend, snapshot_id, None, user=_user(OTHER_OWNER, OTHER_NAMESPACE))
    assert foreign_exc.value.status_code == 403

    # A cursor minted for a different snapshot is rejected.
    other = await snap.open_export_snapshot(backend, user=user, limit=10, mpf_version="0.3")
    with pytest.raises(HTTPException) as cursor_exc:
        await snap.fetch_snapshot_page(
            backend,
            other["snapshot_id"],
            opened["cursor"],
            user=user,
        )
    assert cursor_exc.value.status_code == 400

    # Force the snapshot past its expiry: the page read rejects it (410).
    monkeypatch.setattr(snap, "_utcnow_iso", lambda: "2999-01-01T00:00:00+00:00")
    with pytest.raises(HTTPException) as expired_exc:
        await snap.fetch_snapshot_page(backend, snapshot_id, None, user=user)
    assert expired_exc.value.status_code == 410


@pytest.mark.asyncio
async def test_single_stream_export_unchanged_on_sqlite(backend: Any) -> None:
    """The existing one-transaction streaming path still emits its records."""
    await _seed(backend, ["snap-e2e-s1", "snap-e2e-s2"])
    user = _user()
    records: list[str] = []
    completion = None
    async for line in stream_export(
        backend,
        user=user,
        category=None,
        limit=10,
        offset=0,
        owner_id=None,
        namespace=None,
        include_sidecars=False,
        include_unattached_kg=False,
        include_secrets=False,
        mpf_version="0.3",
        deletion_log_from=None,
        deletion_log_to=None,
        deletion_log_cursor=None,
    ):
        event = json.loads(line)
        for record in event.get("records") or []:
            records.append(record["id"])
        if event.get("export_complete"):
            completion = event
    assert sorted(records) == ["snap-e2e-s1", "snap-e2e-s2"]
    assert completion is not None
