"""Disconnected-resume export snapshot tests (CROSS-T29, fake backend).

Runs everywhere with no database: a fake backend + fake repositories drive
the v0.3 domain directly and prove the acceptance criterion — mutate the
store between disconnected page requests; the resumed export still emits
each snapshot record once with consistent sidecars, and expired/foreign
cursors are rejected while existing single-stream behaviour is untouched.
"""

from __future__ import annotations

import asyncio
import base64
import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

import mnemos.core.lifecycle as _lc
import mnemos.domain.portability.snapshots as snap_mod
from fastapi import FastAPI

from mnemos.api.dependencies import get_current_user
from mnemos.api.routes.portability import router as portability_router
from mnemos.core.auth_context import UserContext
from mnemos.domain.portability import snapshots as snap
from mnemos.domain.portability.export import _resolve_export_version
from mnemos.domain.portability.stream import stream_export

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


class _FakeSnapshotRepo:
    def __init__(self) -> None:
        self.rows: dict[str, str] = {}

    async def store_snapshot(self, tx: Any, *, snapshot_id: str, document: str) -> None:
        self.rows[snapshot_id] = document

    async def load_snapshot(self, tx: Any, *, snapshot_id: str) -> Any | None:
        if snapshot_id not in self.rows:
            return None
        return {"key": snapshot_id, "value": self.rows[snapshot_id]}

    async def delete_snapshot(self, tx: Any, *, snapshot_id: str) -> bool:
        return self.rows.pop(snapshot_id, None) is not None

    async def purge_expired(self, tx: Any, *, now_iso: str, keep_newest: int) -> int:
        expired = [k for k, v in self.rows.items() if json.loads(v).get("expires_at", "") <= now_iso]
        for key in expired:
            del self.rows[key]
        live = sorted(set(self.rows) - set(expired))
        keep = max(0, int(keep_newest))
        overflow = live[: max(0, len(live) - keep)]
        for key in overflow:
            del self.rows[key]
        return len(expired) + len(overflow)


class _FakeMemories:
    def __init__(self, rows: list[dict[str, Any]], deletion_rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = rows
        self.deletion_rows = deletion_rows if deletion_rows is not None else []

    async def fetch_memory_export(self, tx: Any, **kwargs: Any) -> list[dict[str, Any]]:
        category = kwargs.get("category")
        rows = [dict(row) for row in self.rows if not category or row["category"] == category]
        cursor = kwargs.get("record_cursor")
        if cursor is not None:
            created, last_id = cursor
            rows = [r for r in rows if (r["created"], r["id"]) > (created, last_id)]
        offset = kwargs.get("offset") or 0
        limit = kwargs.get("limit") or len(rows)
        return rows[offset : offset + limit]

    async def fetch_memory_by_id(self, tx: Any, memory_id: str) -> Any | None:
        for row in self.rows:
            if row["id"] == memory_id:
                return {"archived_at": None, **row}
        return None

    async def fetch_visible_export_memory_ids(self, tx: Any, **kwargs: Any) -> set[str]:
        # Mirrors the real predicate shape: only ids that exist in the
        # caller's own scope are visible. The fake has no owner filtering,
        # so every existing id counts as visible.
        requested = kwargs.get("memory_ids") or []
        category = kwargs.get("category")
        return {row["id"] for row in self.rows if row["id"] in requested and (not category or row["category"] == category)}

    async def fetch_deletion_log_ids(self, tx, *, owner_id, current=False):
        return [
            row["memory_id"] for row in self.deletion_rows
            if owner_id is None or row.get("owner_id") in (owner_id, None)
        ]

    async def fetch_deletion_log_for_export(self, tx: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return [dict(r) for r in self.deletion_rows]


class _FakeRepo:
    async def fetch_kg_triples_for_export(self, tx: Any, **kwargs: Any) -> list[Any]:
        return []

    async def fetch_memory_versions_for_export(self, tx: Any, **kwargs: Any) -> list[Any]:
        return []

    async def fetch_compressed_variants_for_export(self, tx: Any, **kwargs: Any) -> list[Any]:
        return []


class FakeBackend:
    _supports_export_snapshot_persistence = True

    def __init__(
        self,
        rows: list[dict[str, Any]] | None = None,
        deletion_rows: list[dict[str, Any]] | None = None,
    ) -> None:
        self.memories = _FakeMemories(rows if rows is not None else _seed_rows(), deletion_rows)
        self.kg_triples = _FakeRepo()
        self.memory_versions = _FakeRepo()
        self.compression = _FakeRepo()
        self.export_snapshots = _FakeSnapshotRepo()
        self.deletion_fence = SimpleNamespace(active_for_scope=AsyncMock(return_value=None))
        self.capabilities = {"core", "state", "export_snapshot"}

    @asynccontextmanager
    async def transactional(self, **kwargs: Any):
        yield SimpleNamespace(conn=SimpleNamespace(), _fake_tx=True)

    async def fetch_server_now(self, tx: Any) -> datetime:
        return datetime.now(timezone.utc)


def _deletion_rows(n: int = 3) -> list[dict[str, Any]]:
    return [
        {
            "id": f"dl{i}",
            "memory_id": f"gone{i}",
            "content_hash": f"hash{i}",
            "owner_id": "alice",
            "namespace": "alice-ns",
            "requested_by": "alice",
            "requested_at": T0 + timedelta(minutes=i),
            "executed_at": T0 + timedelta(minutes=i, seconds=30),
            "request_kind": "delete",
            "reason": "cleanup",
            "source": [],
        }
        for i in range(n)
    ]


def _seed_rows(n: int = 5) -> list[dict[str, Any]]:
    return [
        {
            "id": f"m{i}",
            "content": f"content {i}",
            "category": "facts",
            "created": T0 + timedelta(minutes=i),
            "updated": T0 + timedelta(minutes=i),
            "owner_id": "alice",
            "namespace": "alice-ns",
            "metadata": "{}",
        }
        for i in range(n)
    ]


def _alice() -> SimpleNamespace:
    return SimpleNamespace(user_id="alice", namespace="alice-ns", role="user")


def _bob() -> SimpleNamespace:
    return SimpleNamespace(user_id="bob", namespace="bob-ns", role="user")


def _root() -> SimpleNamespace:
    return SimpleNamespace(user_id="root", namespace="root-ns", role="root")


def _row_dict(record_id: str, idx: int) -> dict[str, Any]:
    return {
        "id": record_id,
        "content": f"content {idx}",
        "category": "facts",
        "created": T0 + timedelta(minutes=idx),
        "updated": T0 + timedelta(minutes=idx),
        "owner_id": "alice",
        "namespace": "alice-ns",
        "metadata": "{}",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(("version", "surface"), [
    (3, "compression_manifest"), (3, "kg_triples"), (3, "deletion_log"), (4, "memory_versions"),
])
async def test_legacy_snapshot_with_frozen_sidecars_requires_reopening(version, surface) -> None:
    backend = FakeBackend()
    opened = await snap_mod.open_export_snapshot(backend, user=_alice(), mpf_version="0.3")
    snapshot_id = opened["snapshot_id"]
    document = json.loads(backend.export_snapshots.rows[snapshot_id])
    document["v"] = version
    document["sidecars"][surface] = [{"record_id": "m0", "content": "retained body"}]
    backend.export_snapshots.rows[snapshot_id] = json.dumps(document)
    with pytest.raises(HTTPException) as exc:
        await snap_mod.fetch_snapshot_page(backend, snapshot_id, opened["cursor"], user=_alice())
    assert exc.value.status_code == 409
    assert "Reopen" in exc.value.detail


@pytest.mark.asyncio
async def test_snapshot_membership_checks_archive_metadata_before_collecting_sidecars() -> None:
    rows = _seed_rows(2)
    rows[0]["archived_at"] = T0
    backend = FakeBackend(rows)
    backend.memories.fetch_memory_archives = AsyncMock(return_value={
        "m0": {"memory": {"content": "archived", "metadata": {"secret_vaulted": True}}},
    })
    history = backend.memory_versions.fetch_memory_versions_for_export = AsyncMock(return_value=[])
    opened = await snap.open_export_snapshot(backend, user=_alice(), include_sidecars=True, mpf_version="0.3")
    assert opened["record_count"] == 1
    assert history.await_args.kwargs["memory_ids"] == ["m1"]
    assert json.loads(backend.export_snapshots.rows[opened["snapshot_id"]])["memory_ids"] == ["m1"]
    full = await snap.open_export_snapshot(backend, user=_root(), include_secrets=True, mpf_version="0.3")
    assert full["record_count"] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["user_id", "namespace"])
async def test_snapshot_resume_and_close_require_complete_user_scope(field) -> None:
    backend = FakeBackend()
    user = _alice()
    setattr(user, field, "")
    opened = await snap.open_export_snapshot(
        backend, user=_root(), owner_id=user.user_id, namespace=user.namespace, mpf_version="0.3",
    )
    with pytest.raises(HTTPException) as read:
        await snap.fetch_snapshot_page(backend, opened["snapshot_id"], None, user=user)
    with pytest.raises(HTTPException) as close:
        await snap.close_export_snapshot(backend, opened["snapshot_id"], user=user)
    assert read.value.status_code == close.value.status_code == 403


@pytest.mark.asyncio
@pytest.mark.parametrize("category", ["facts", None])
@pytest.mark.parametrize("full", [False, True])
async def test_snapshot_consolidation_uses_the_frozen_membership(category, full) -> None:
    rows = _seed_rows(3)
    if category:
        rows[2]["category"] = "notes"
    else:
        rows.pop()
    backend = FakeBackend(rows)
    user = _root() if full else _alice()
    opened = await snap_mod.open_export_snapshot(
        backend, user=user, category=category, include_secrets=full, mpf_version="0.3",
    )
    if category:
        rows[2]["category"] = "facts"
    else:
        rows.append(_row_dict("m2", 2))
    rows[0]["restore_state"] = {"consolidated_into": "m2"}
    rows[1]["restore_state"] = {"consolidated_into": "m0"}

    first = await snap_mod.fetch_snapshot_page(
        backend, opened["snapshot_id"], opened["cursor"], user=user, limit=1,
    )
    assert [row["id"] for row in first["records"]] == ["m0"]
    assert first["records"][0]["payload"]["consolidation_omitted"] is True
    second = await snap_mod.fetch_snapshot_page(
        backend, opened["snapshot_id"], first["next_cursor"], user=user, limit=1,
    )
    assert [row["id"] for row in second["records"]] == ["m1"]
    assert second["records"][0]["payload"]["consolidated_into"] == "m0"


@pytest.mark.asyncio
async def test_resume_emits_each_record_once_after_mutation() -> None:
    backend = FakeBackend()
    opened = await snap.open_export_snapshot(backend, user=_alice(), limit=2, mpf_version="0.3")
    assert opened["record_count"] == 5
    page0 = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], None, user=_alice(), limit=2)
    assert [r["id"] for r in page0["records"]] == ["m0", "m1"]
    assert page0["next_cursor"]
    # Mutate between disconnected requests: add rows, delete one, edit one.
    backend.memories.rows.append(_row_dict("m-new", 99))
    backend.memories.rows = [r for r in backend.memories.rows if r["id"] != "m3"]
    for row in backend.memories.rows:
        if row["id"] == "m2":
            row["content"] = "edited after snapshot"
    # After m3 was deleted, the frozen 5-member snapshot serves m2 alone
    # on page 1 (m3 skipped in place) and m4 alone on page 2.
    page1 = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], page0["next_cursor"], user=_alice(), limit=2)
    assert [r["id"] for r in page1["records"]] == ["m2"]
    page2 = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], page1["next_cursor"], user=_alice(), limit=2)
    assert [r["id"] for r in page2["records"]] == ["m4"]
    # Full walk: every snapshot member exactly once (m3 skipped as deleted,
    # m-new never part of the snapshot).
    seen: list[str] = []
    cursor = None
    while True:
        page = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], cursor, user=_alice(), limit=2)
        seen.extend(r["id"] for r in page["records"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert sorted(seen) == ["m0", "m1", "m2", "m4"]
    assert page.get("mpf_version", "0.3.0").startswith("0.3")


@pytest.mark.asyncio
async def test_limit_change_between_pages_is_exactly_once() -> None:
    """Review finding: the old cursor encoded only a page index, so changing
    `limit` (or omitting it, defaulting to 1000) between requests silently
    skipped or duplicated records. The offset is now bound in the cursor:
    every record is emitted exactly once across a mixed-size walk."""
    backend = FakeBackend(_seed_rows(10))
    opened = await snap.open_export_snapshot(backend, user=_alice(), limit=4, mpf_version="0.3")
    assert opened["record_count"] == 10
    # Page 0 with limit=4, then a SMALLER limit, then the default 1000.
    page0 = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], opened["cursor"], user=_alice(), limit=4)
    assert [r["id"] for r in page0["records"]] == ["m0", "m1", "m2", "m3"]
    page1 = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], page0["next_cursor"], user=_alice(), limit=2)
    assert [r["id"] for r in page1["records"]] == ["m4", "m5"]
    page2 = await snap.fetch_snapshot_page(
        backend, opened["snapshot_id"], page1["next_cursor"], user=_alice()
    )  # no limit -> default 1000
    assert [r["id"] for r in page2["records"]] == ["m6", "m7", "m8", "m9"]
    assert page2["next_cursor"] is None
    # A walk started from the OPEN cursor (not a re-fetched page 0) with a
    # different limit still covers the whole membership exactly once.
    seen: list[str] = []
    cursor = opened["cursor"]
    while True:
        page = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], cursor, user=_alice(), limit=3)
        seen.extend(r["id"] for r in page["records"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert sorted(seen) == [f"m{i}" for i in range(10)]


@pytest.mark.asyncio
async def test_open_offset_is_bound_into_page0_cursor() -> None:
    """The opening `offset` skips the first rows of the membership walk; the
    page-0 cursor binds that offset so the walk continues from the frozen
    tail exactly once even when `limit` changes between requests. The
    snapshot freezes the FULL membership (offset never applied to the walk);
    the cursor's bound offset is applied exactly once by the page read."""
    backend = FakeBackend(_seed_rows(6))
    opened = await snap.open_export_snapshot(backend, user=_alice(), limit=2, offset=2, mpf_version="0.3")
    doc = json.loads(backend.export_snapshots.rows[opened["snapshot_id"]])
    # The snapshot freezes the FULL membership: m0..m5 (offset is NOT applied
    # to the walk; it is bound into the cursor and applied once by the page
    # read against the frozen list).
    assert doc["memory_ids"] == ["m0", "m1", "m2", "m3", "m4", "m5"]
    # The open cursor binds offset=2; page0 with limit=2 starts at index 2
    # of the FROZEN membership (m2), then m3 — every frozen member exactly
    # once from the bound offset onward.
    page0 = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], opened["cursor"], user=_alice(), limit=2)
    assert [r["id"] for r in page0["records"]] == ["m2", "m3"]
    assert page0["next_cursor"]
    # A fresh request with the SAME bound cursor but a larger limit still
    # starts at the bound offset and covers the frozen tail in one page.
    rest = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], opened["cursor"], user=_alice(), limit=100)
    assert [r["id"] for r in rest["records"]] == ["m2", "m3", "m4", "m5"]
    assert rest["next_cursor"] is None
    # An offset beyond the membership yields an empty tail, not an error.
    far = await snap.open_export_snapshot(backend, user=_alice(), limit=2, offset=99, mpf_version="0.3")
    assert far["record_count"] == 6  # full membership still frozen
    far_page = await snap.fetch_snapshot_page(backend, far["snapshot_id"], far["cursor"], user=_alice(), limit=2)
    assert far_page["records"] == []
    assert far_page["next_cursor"] is None


@pytest.mark.asyncio
async def test_decode_cursor_normalises_missing_offset() -> None:
    """The decoder guarantees a validated integer `offset` key on the
    returned payload: a cursor minted before the offset bind existed (no
    `offset` key at all) decodes with offset 0 instead of KeyError, and a
    malformed offset still raises 400."""
    scope = {"owner": "alice", "namespace": "default"}
    legacy = (
        base64.urlsafe_b64encode(
            json.dumps({"v": 3, "sid": "snap-1", "page": 1, "scope": snap._scope_hash(scope)}).encode()
        )
        .decode()
        .rstrip("=")
    )
    data = snap._decode_snapshot_cursor(legacy)
    assert data["offset"] == 0
    # A v0.3 cursor with a bound offset round-trips unchanged.
    modern = snap._encode_snapshot_cursor("snap-1", 2, scope, 7)
    assert snap._decode_snapshot_cursor(modern)["offset"] == 7
    # A non-integer or negative offset is rejected, not silently coerced.
    for bad in (-1, "3", 1.5):
        token = (
            base64.urlsafe_b64encode(
                json.dumps(
                    {"v": 3, "sid": "snap-1", "page": 1, "offset": bad, "scope": snap._scope_hash(scope)}
                ).encode()
            )
            .decode()
            .rstrip("=")
        )
        with pytest.raises(HTTPException) as excinfo:
            snap._decode_snapshot_cursor(token)
        assert excinfo.value.status_code == 400


@pytest.mark.asyncio
async def test_membership_walk_never_replays_the_opening_window() -> None:
    """Regression for the review finding: the membership keyset walk once
    reset the page offset to 0 after the first full page WITHOUT a keyset
    cursor, so an opening offset > 0 re-read the opening window and
    duplicated membership rows. The walk now freezes the FULL membership
    (offset=0 throughout); the opening offset is bound into the page-0
    cursor and applied exactly once by the page read."""
    backend = FakeBackend(_seed_rows(12))
    opened = await snap.open_export_snapshot(backend, user=_alice(), limit=5, offset=3, mpf_version="0.3")
    doc = json.loads(backend.export_snapshots.rows[opened["snapshot_id"]])
    # The snapshot freezes the FULL membership m0..m11 — no offset applied
    # to the walk, so no duplicates (the old bug replayed the m3..m7 window)
    # and no skips.
    assert doc["memory_ids"] == [f"m{i}" for i in range(12)]
    assert len(doc["memory_ids"]) == len(set(doc["memory_ids"]))
    # Walking from the OPEN cursor (bound offset=3) applies offset=3 once
    # against the frozen membership: the first page read starts at index 3
    # (m3) and the walk covers the rest exactly once. A fresh page-0 read
    # with cursor=None and offset=3 applies the SAME opening offset to the
    # frozen membership, so it starts at m3 too — the bound offset is the
    # single start row, applied once, never twice.
    seen: list[str] = []
    cursor = opened["cursor"]
    while True:
        page = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], cursor, user=_alice(), limit=4)
        seen.extend(r["id"] for r in page["records"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert seen == [f"m{i}" for i in range(3, 12)]
    fresh = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], None, user=_alice(), limit=4, offset=3)
    assert [r["id"] for r in fresh["records"]] == ["m3", "m4", "m5", "m6"]


@pytest.mark.asyncio
async def test_nonroot_cannot_read_include_secrets_snapshot() -> None:
    """Review finding: a snapshot opened with include_secrets (root-only at
    open time) must not become readable by a non-root caller who obtains the
    snapshot_id — _authorize_snapshot re-checks the gate on every read."""
    backend = FakeBackend()
    opened = await snap.open_export_snapshot(backend, user=_root(), limit=2, include_secrets=True, mpf_version="0.3")
    # The owner non-root user matching the scope still cannot read it.
    with pytest.raises(HTTPException) as excinfo:
        await snap.fetch_snapshot_page(backend, opened["snapshot_id"], None, user=_alice(), limit=2)
    assert excinfo.value.status_code == 403
    # Root can, of course.
    page = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], None, user=_root(), limit=2)
    assert [r["id"] for r in page["records"]] == ["m0", "m1"]
    # And close is gated the same way.
    with pytest.raises(HTTPException) as excinfo:
        await snap.close_export_snapshot(backend, opened["snapshot_id"], user=_alice())
    assert excinfo.value.status_code == 403
    assert await snap.close_export_snapshot(backend, opened["snapshot_id"], user=_root()) is True


@pytest.mark.asyncio
async def test_tombstone_count_survives_capped_sidecar() -> None:
    """The snapshot drains EVERY tombstone at open time; page 0 reports the
    full frozen count even when the envelope sidecar is capped."""
    backend = FakeBackend(_seed_rows(3), deletion_rows=_deletion_rows(4))
    opened = await snap.open_export_snapshot(backend, user=_alice(), limit=2, include_sidecars=True, mpf_version="0.3")
    assert opened["tombstone_count"] == 4
    page0 = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], None, user=_alice(), limit=2)
    assert page0["tombstone_count"] == 4
    assert page0["deletion_log"] is not None
    # Later pages carry records only (sidecars are page-0 only).
    page1 = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], page0["next_cursor"], user=_alice(), limit=2)
    assert "deletion_log" not in page1


@pytest.mark.asyncio
async def test_page0_sidecars_present_on_both_read_shapes() -> None:
    """Review finding: the page-0 sidecar contract must be explicitly
    guaranteed for BOTH shapes of a page-0 read — the cursor-less form
    (``cursor=None``) AND the page-0 cursor form (the cursor minted by
    ``open_export_snapshot``). Both must carry the frozen sidecars and the
    full tombstone count; only page >= 1 (cursor-carried) drops them. This
    is the domain-level guard for the ``is_page_zero`` gate: a regression
    that dropped sidecars from EITHER page-0 shape fails here."""
    backend = FakeBackend(_seed_rows(4), deletion_rows=_deletion_rows(2))
    opened = await snap.open_export_snapshot(backend, user=_alice(), limit=2, include_sidecars=True, mpf_version="0.3")
    assert opened["tombstone_count"] == 2

    # Shape A: cursor-less page-0 read (start at per-request offset=0).
    page0_no_cursor = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], None, user=_alice(), limit=2)
    assert page0_no_cursor["page"] == 0
    assert [r["id"] for r in page0_no_cursor["records"]] == ["m0", "m1"]
    assert page0_no_cursor["tombstone_count"] == 2
    assert page0_no_cursor["deletion_log"] is not None
    assert page0_no_cursor["export_as_of"] and page0_no_cursor["expires_at"]

    # Shape B: page-0 cursor read (the cursor returned by open_export_snapshot,
    # which binds page==0). This is the exact regression the review flagged:
    # the OLD `cursor is None` gate silently dropped sidecars here.
    page0_with_cursor = await snap.fetch_snapshot_page(
        backend, opened["snapshot_id"], opened["cursor"], user=_alice(), limit=2
    )
    assert page0_with_cursor["page"] == 0
    assert [r["id"] for r in page0_with_cursor["records"]] == ["m0", "m1"]
    assert page0_with_cursor["tombstone_count"] == 2
    assert page0_with_cursor["deletion_log"] is not None
    assert page0_with_cursor["export_as_of"] and page0_with_cursor["expires_at"]

    # Both page-0 shapes carry the SAME sidecar payload (frozen at open).
    for key in ("kg_triples", "memory_versions", "compression_manifest", "deletion_log"):
        assert page0_no_cursor[key] == page0_with_cursor[key]

    # A page-1 cursor read (page >= 1) carries records only — no sidecars.
    page1 = await snap.fetch_snapshot_page(
        backend, opened["snapshot_id"], page0_with_cursor["next_cursor"], user=_alice(), limit=2
    )
    assert page1["page"] == 1
    assert "deletion_log" not in page1
    assert "tombstone_count" not in page1


@pytest.mark.asyncio
async def test_page_reads_scope_provenance_like_live_export() -> None:
    """v0.3 page reads run _scope_record_provenance: a wasInfluencedBy target
    outside the caller's visible scope is dropped, matching _iter_page_records."""
    rows = _seed_rows(3)
    # m2 was distilled from m1 and from a row outside alice's scope.
    rows[2]["prov_kind"] = "morpheus_local"
    rows[2]["morpheus_run_id"] = "run-1"
    rows[2]["source_memory_ids"] = json.dumps(["m1", "m-outside"])
    backend = FakeBackend(rows)
    opened = await snap.open_export_snapshot(backend, user=_alice(), limit=3, mpf_version="0.3")
    page0 = await snap.fetch_snapshot_page(backend, opened["snapshot_id"], None, user=_alice(), limit=3)
    rec = next(r for r in page0["records"] if r["id"] == "m2")
    influenced = [infl["id"] for infl in rec["provenance"]["wasInfluencedBy"]]
    assert influenced == ["m1"]


@pytest.mark.asyncio
async def test_foreign_cursor_rejected_and_expiry_enforced() -> None:
    """Status codes are asserted exactly (400/403/404/410), not just
    'raises something'."""
    backend = FakeBackend()
    opened = await snap.open_export_snapshot(backend, user=_alice(), limit=2, mpf_version="0.3")
    other = await snap.open_export_snapshot(backend, user=_alice(), limit=2, mpf_version="0.3")
    other_page0 = await snap.fetch_snapshot_page(backend, other["snapshot_id"], None, user=_alice(), limit=2)
    # A cursor minted for a DIFFERENT snapshot is rejected 400.
    with pytest.raises(HTTPException) as excinfo:
        await snap.fetch_snapshot_page(
            backend, opened["snapshot_id"], other_page0["next_cursor"], user=_alice(), limit=2
        )
    assert excinfo.value.status_code == 400
    # Cross-user read of alice's snapshot is forbidden (403).
    with pytest.raises(HTTPException) as excinfo:
        await snap.fetch_snapshot_page(backend, opened["snapshot_id"], None, user=_bob(), limit=2)
    assert excinfo.value.status_code == 403
    # Unknown snapshot ids 404.
    with pytest.raises(HTTPException) as excinfo:
        await snap.fetch_snapshot_page(backend, "no-such-snapshot", None, user=_alice(), limit=2)
    assert excinfo.value.status_code == 404
    # Expired snapshots 410 — on a FRESH backend so the expired row can
    # never mask a later assertion (review finding: mutating the shared
    # fixture's expiry left a failure path where the malformed-cursor arm
    # was answered 410 instead of 400).
    expired_backend = FakeBackend(_seed_rows(5))
    expired_opened = await snap.open_export_snapshot(expired_backend, user=_alice(), limit=2, mpf_version="0.3")
    document = json.loads(expired_backend.export_snapshots.rows[expired_opened["snapshot_id"]])
    document["expires_at"] = "2000-01-01T00:00:00+00:00"
    expired_backend.export_snapshots.rows[expired_opened["snapshot_id"]] = json.dumps(document)
    with pytest.raises(HTTPException) as excinfo:
        await snap.fetch_snapshot_page(expired_backend, expired_opened["snapshot_id"], None, user=_alice(), limit=2)
    assert excinfo.value.status_code == 410
    # A malformed cursor is 400 — asserted against a pristine backend whose
    # snapshot is unambiguously live, so the status code cannot be masked.
    with pytest.raises(HTTPException) as excinfo:
        await snap.fetch_snapshot_page(backend, opened["snapshot_id"], "not-a-cursor!!", user=_alice(), limit=2)
    assert excinfo.value.status_code == 400


@pytest.mark.asyncio
async def test_snapshot_requires_v0_3_and_single_stream_untouched() -> None:
    backend = FakeBackend()
    with pytest.raises(HTTPException) as excinfo:
        await snap.open_export_snapshot(backend, user=_alice(), limit=2, mpf_version="0.2")
    assert excinfo.value.status_code == 400
    assert _resolve_export_version("0.3") == "0.3.0"
    # Existing single-stream path still works on the same backend shape.
    seen: list[str] = []
    async for line in stream_export(
        backend,
        user=_alice(),
        category=None,
        limit=2,
        offset=0,
        owner_id=None,
        namespace=None,
        include_sidecars=False,
        include_unattached_kg=False,
        include_secrets=False,
        mpf_version=None,
        deletion_log_from=None,
        deletion_log_to=None,
        deletion_log_cursor=None,
    ):
        page = json.loads(line)
        seen.extend(r["id"] for r in page.get("records", []))
        if page.get("export_complete"):
            assert page["record_count"] == len(seen) == 5
            break


# ── HTTP route coverage (FastAPI TestClient + fake backend) ────────────────
#
# The review noted the resume suite only exercised domain helpers against an
# in-memory fake with include_sidecars=False and broad Exception catches. The
# arms below drive the THREE /v1/export/snapshots routes end to end: status
# codes, sidecar freezing, include_secrets redaction, close, and the expired
# sweeper — all without a database.


def _user_context(user_id: str, namespace: str, role: str = "user") -> UserContext:
    return UserContext(
        user_id=user_id,
        group_ids=[],
        role=role,
        namespace=namespace,
        authenticated=True,
    )


def _route_client(monkeypatch, backend, user_id: str, namespace: str, role: str = "user") -> TestClient:
    """Build a TestClient over the portability router with the fake backend
    installed and get_current_user overridden to the given identity."""
    monkeypatch.setattr(_lc, "_persistence_backend", backend, raising=False)
    app = FastAPI()
    app.include_router(portability_router)
    app.dependency_overrides[get_current_user] = lambda: _user_context(user_id, namespace, role)
    return TestClient(app)


_SECRET_ROW = "api key sk-" + "A1b2C3d4E5f6G7h8I9j0" * 2 + " end"


def test_route_open_and_page_walk_with_sidecars(monkeypatch) -> None:
    """POST opens a snapshot (201) with the frozen sidecars; GET pages walk
    the frozen membership exactly once and page 0 carries the sidecars. Both
    page-0 shapes (cursor=None and the open cursor) carry sidecars."""
    backend = FakeBackend(_seed_rows(4), deletion_rows=_deletion_rows(2))
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    r = client.post(
        "/v1/export/snapshots",
        params={"mpf_version": "0.3", "limit": 2, "include_sidecars": "true"},
    )
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["record_count"] == 4
    assert body["tombstone_count"] == 2
    assert body["snapshot_id"] and body["cursor"] and body["expires_at"]
    # Page 0 via the OPEN cursor (the cursor returned from POST): carries
    # the frozen sidecars and the full tombstone count. Review finding: the
    # old code gated sidecars on `cursor is None` and silently dropped them
    # from the page-0 cursor response.
    r_open = client.get(
        f"/v1/export/snapshots/{body['snapshot_id']}/records",
        params={"cursor": body["cursor"], "limit": 2},
    )
    assert r_open.status_code == 200, r_open.text
    page_open = r_open.json()
    assert [rec["id"] for rec in page_open["records"]] == ["m0", "m1"]
    assert page_open["tombstone_count"] == 2
    assert page_open["deletion_log"] is not None
    assert page_open["export_as_of"] and page_open["expires_at"]
    # Page 0 via cursor=None (a fresh request, same page-0 semantics):
    # carries the same sidecars and tombstone count.
    r0 = client.get(
        f"/v1/export/snapshots/{body['snapshot_id']}/records",
        params={"limit": 2},
    )
    assert r0.status_code == 200, r0.text
    page0 = r0.json()
    assert [rec["id"] for rec in page0["records"]] == ["m0", "m1"]
    assert page0["tombstone_count"] == 2
    assert page0["deletion_log"] is not None
    assert page0["export_as_of"] and page0["expires_at"]
    # Page 1 via the next cursor: records only, no sidecars.
    r1 = client.get(
        f"/v1/export/snapshots/{body['snapshot_id']}/records",
        params={"cursor": page0["next_cursor"], "limit": 2},
    )
    assert r1.status_code == 200, r1.text
    page1 = r1.json()
    assert [rec["id"] for rec in page1["records"]] == ["m2", "m3"]
    assert "deletion_log" not in page1
    assert page1["next_cursor"] is None
    # Unknown snapshot id -> 404 through the route.
    r404 = client.get("/v1/export/snapshots/nope/records")
    assert r404.status_code == 404, r404.text


def test_route_include_secrets_redaction_and_root_gate(monkeypatch) -> None:
    """include_secrets is root-only at open (403 otherwise); a root
    snapshot's records stay unredacted for root and are refused (403) for
    the scope-matching non-root caller even with the snapshot id."""
    rows = _seed_rows(2)
    rows[0]["content"] = _SECRET_ROW
    backend = FakeBackend(rows)
    # Non-root cannot open with include_secrets.
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    r = client.post(
        "/v1/export/snapshots",
        params={"mpf_version": "0.3", "include_secrets": "true"},
    )
    assert r.status_code == 403, r.text
    # Root opens the secret-inclusive snapshot; records stay unredacted.
    root_client = _route_client(monkeypatch, backend, "root", "root-ns", role="root")
    r_open = root_client.post(
        "/v1/export/snapshots",
        params={"mpf_version": "0.3", "include_secrets": "true"},
    )
    assert r_open.status_code == 201, r_open.text
    snap_id = r_open.json()["snapshot_id"]
    r_root_page = root_client.get(
        f"/v1/export/snapshots/{snap_id}/records",
        params={"limit": 2},
    )
    assert r_root_page.status_code == 200, r_root_page.text
    root_records = r_root_page.json()["records"]
    assert any(_SECRET_ROW[:20] in rec["payload"]["content"] for rec in root_records)
    # The scope-matching non-root caller is refused on read (403).
    alice_client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    r_alice = alice_client.get(f"/v1/export/snapshots/{snap_id}/records")
    assert r_alice.status_code == 403, r_alice.text
    # A non-secret snapshot redacts for the normal reader.
    plain = FakeBackend(_seed_rows(2))
    plain.memories.rows[0]["content"] = _SECRET_ROW
    plain_client = _route_client(monkeypatch, plain, "alice", "alice-ns")
    r_plain_open = plain_client.post("/v1/export/snapshots", params={"mpf_version": "0.3"})
    assert r_plain_open.status_code == 201, r_plain_open.text
    r_plain_page = plain_client.get(
        f"/v1/export/snapshots/{r_plain_open.json()['snapshot_id']}/records",
        params={"limit": 2},
    )
    assert r_plain_page.status_code == 200, r_plain_page.text
    plain_records = r_plain_page.json()["records"]
    secret_rec = next(rec for rec in plain_records if rec["id"] == "m0")
    assert "[REDACTED]" in secret_rec["payload"]["content"]
    assert _SECRET_ROW[:20] not in secret_rec["payload"]["content"]
    clean_rec = next(rec for rec in plain_records if rec["id"] == "m1")
    assert clean_rec["payload"]["content"] == "content 1"


def test_route_close_and_sweep(monkeypatch) -> None:
    """DELETE closes a snapshot early (scope-authorized); the expired sweeper
    removes expired snapshots and keeps live ones."""
    backend = FakeBackend(_seed_rows(3))
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    r_open = client.post("/v1/export/snapshots", params={"mpf_version": "0.3"})
    assert r_open.status_code == 201, r_open.text
    snap_id = r_open.json()["snapshot_id"]
    # Cross-user close is refused (403).
    bob_client = _route_client(monkeypatch, backend, "bob", "bob-ns")
    r_bob = bob_client.delete(f"/v1/export/snapshots/{snap_id}")
    assert r_bob.status_code == 403, r_bob.text
    # Owner close succeeds.
    r_close = client.delete(f"/v1/export/snapshots/{snap_id}")
    assert r_close.status_code == 200, r_close.text
    assert r_close.json() == {"snapshot_id": snap_id, "deleted": True}
    # Reading a closed snapshot is 404.
    r_gone = client.get(f"/v1/export/snapshots/{snap_id}/records")
    assert r_gone.status_code == 404, r_gone.text

    # Sweeper: one live snapshot and one expired; the sweep removes only
    # the expired one. (The expired snapshot is opened LAST so it is the
    # newest by key order and the keep-newest retention bound cannot keep
    # it alive.)
    live = client.post("/v1/export/snapshots", params={"mpf_version": "0.3"}).json()["snapshot_id"]
    expired = client.post("/v1/export/snapshots", params={"mpf_version": "0.3"}).json()["snapshot_id"]
    doc = json.loads(backend.export_snapshots.rows[expired])
    doc["expires_at"] = "2000-01-01T00:00:00+00:00"
    backend.export_snapshots.rows[expired] = json.dumps(doc)

    removed = asyncio.run(snap_mod.sweep_expired_export_snapshots(backend))
    assert removed == 1
    assert expired not in backend.export_snapshots.rows
    assert live in backend.export_snapshots.rows


@pytest.mark.asyncio
async def test_open_snapshot_checks_state_scope_in_store_transaction(monkeypatch):
    backend = FakeBackend()
    probe_tx = None
    active = True

    async def active_for_scope(tx, *, target_user_id, target_namespace):
        nonlocal probe_tx
        assert (target_user_id, target_namespace) == ("export", "snapshots")
        probe_tx = tx
        return {"status": "soft_deleted"} if active else None

    backend.deletion_fence = SimpleNamespace(active_for_scope=active_for_scope)
    store_snapshot = backend.export_snapshots.store_snapshot

    async def check_store_transaction(tx, **kwargs):
        assert tx is probe_tx
        await store_snapshot(tx, **kwargs)

    monkeypatch.setattr(backend.export_snapshots, "store_snapshot", check_store_transaction)
    with pytest.raises(HTTPException) as exc:
        await snap.open_export_snapshot(backend, user=_alice(), mpf_version="0.3")
    assert exc.value.status_code == 409
    assert not backend.export_snapshots.rows

    active = False
    opened = await snap.open_export_snapshot(backend, user=_alice(), mpf_version="0.3")
    assert opened["snapshot_id"] in backend.export_snapshots.rows
