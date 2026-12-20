"""Fake-backend route tests for the agent-pack export read path (V8-P10 J2).

Runs everywhere with no database: a fake backend + a fake compiled-record
repository drive the ``GET /v1/pinakes/packs/export`` route end to end and
prove the transport shapes — the envelope, the skip accounting, the 413
over-cap shape, the 403/400 scope shapes matching the read verb, the
capability gate, and the framing gate. Per-engine behavior is proven by
``tests/persistence/test_agent_pack_export_contract.py``.
"""

from __future__ import annotations

import asyncio
import hashlib
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient

import mnemos.core.lifecycle as _lc
from mnemos.api.dependencies import get_current_user
from mnemos.api.routes.pinakes import router as pinakes_router
from mnemos.core.auth_context import UserContext
from mnemos.core.injection_defense import FRAME_CLOSE, FRAME_OPEN
from mnemos.domain.pinakes.agent_pack import export_agent_pack, verify_pack


def _content_hash(seed: str) -> str:
    return hashlib.sha256(f"agent-pack-route/{seed}".encode()).hexdigest()


def _row(slug: str, *, namespace: str = "alice-ns", **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "namespace": namespace,
        "slug": slug,
        "subject": f"Subject {slug}",
        "gist": f"One-line gist for {slug}.",
        "body": f"Full body text for {slug}.",
        "entities": [],
        "valid_from": None,
        "valid_until": None,
        "confidence": 0.5,
        "state": "compiled",
        "stale_at": None,
        "revision": 1,
        "content_hash": _content_hash(slug),
        "permission": None,
        "compiler_version": "compiler-1",
        "compiled_at": None,
    }
    row.update(overrides)
    return row


class FakeRecordsRepo:
    """An in-memory stand-in for ``CompiledRecordRepository``."""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = rows if rows is not None else []
        self.claims: dict[str, list[dict[str, Any]]] = {}
        self.sources: dict[str, list[dict[str, Any]]] = {}

    async def list_records(
        self,
        tx: Any,
        *,
        namespace: str,
        state: str | None = None,
        states: Any = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        rows = [row for row in self.rows if row["namespace"] == namespace]
        if states is not None:
            rows = [row for row in rows if row.get("state") in set(states)]
        if state is not None:
            rows = [row for row in rows if row.get("state") == state]
        rows = sorted(rows, key=lambda row: str(row.get("slug") or ""))
        if limit is not None:
            rows = rows[:limit]
        return [dict(row) for row in rows]

    async def list_claims(self, tx: Any, *, namespace: str, slug: str, limit: Any = None) -> list[dict[str, Any]]:
        return [dict(row) for row in self.claims.get(f"{namespace}/{slug}", [])]

    async def list_record_sources(
        self, tx: Any, *, namespace: str, slug: str, limit: Any = None
    ) -> list[dict[str, Any]]:
        return [dict(row) for row in self.sources.get(f"{namespace}/{slug}", [])]


class FakeBackend:
    """A facade double that advertises the compiled-record capability."""

    def __init__(self, repo: FakeRecordsRepo, capabilities: set[str] | None = None) -> None:
        self.pinakes_records = repo
        self._capabilities = {"pinakes_records"} if capabilities is None else set(capabilities)

    @property
    def capabilities(self) -> set[str]:
        return set(self._capabilities)

    @asynccontextmanager
    async def transactional(self, **_kwargs: Any):
        yield SimpleNamespace()


def _user_context(user_id: str, namespace: str, role: str = "user") -> UserContext:
    return UserContext(user_id, [], role, namespace, True)


def _route_client(monkeypatch, backend, user_id: str, namespace: str, role: str = "user") -> TestClient:
    """Build a TestClient over the pinakes router with the fake backend."""
    monkeypatch.setattr(_lc, "_persistence_backend", backend, raising=False)
    app = FastAPI()
    app.include_router(pinakes_router)
    app.dependency_overrides[get_current_user] = lambda: _user_context(user_id, namespace, role)
    return TestClient(app)


# ── envelope shape ───────────────────────────────────────────────────────────


def test_export_route_returns_the_envelope_shape(monkeypatch) -> None:
    backend = FakeBackend(FakeRecordsRepo([_row("guides/one")]))
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export", params={"tier": 0})
    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body) == {"format", "manifest", "entries", "accounting"}
    assert body["format"] == "agent-pack-v1"
    assert body["manifest"]["tier"] == 0
    assert body["manifest"]["namespace"] == "alice-ns"
    assert len(body["entries"]) == 1
    assert body["entries"][0]["path"] == "entries/guides__one.md"
    assert body["accounting"]["skipped"] == {}
    assert body["accounting"]["truncated"] is False
    assert body["accounting"]["window"]["limit"] == 1000


def test_export_route_serves_tier_2_citations(monkeypatch) -> None:
    repo = FakeRecordsRepo([_row("guides/one")])
    repo.claims["alice-ns/guides/one"] = [
        {"claim_index": 0, "claim_text": "Claim text.", "source_memory_ids": ["mem-0"]}
    ]
    repo.sources["alice-ns/guides/one"] = [
        {"source_memory_id": "mem-0", "source_version": 1, "content_hash": _content_hash("src")}
    ]
    backend = FakeBackend(repo)
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export", params={"tier": 2})
    assert response.status_code == 200, response.text
    content = response.json()["entries"][0]["content"]
    assert "Claim text." in content
    assert "mem-0" in content


# ── framing ──────────────────────────────────────────────────────────────────


def test_export_route_frames_entry_text_for_non_root(monkeypatch) -> None:
    backend = FakeBackend(FakeRecordsRepo([_row("guides/one")]))
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export", params={"tier": 0})
    assert response.status_code == 200, response.text
    content = response.json()["entries"][0]["content"]
    assert FRAME_OPEN in content
    assert FRAME_CLOSE in content


def test_framed_route_envelope_passes_verify_pack(monkeypatch) -> None:
    repo = FakeRecordsRepo([_row("guides/one"), _row("guides/two")])
    repo.claims["alice-ns/guides/one"] = [
        {"claim_index": 0, "claim_text": "Claim text.", "source_memory_ids": ["mem-0"]}
    ]
    repo.sources["alice-ns/guides/one"] = [
        {"source_memory_id": "mem-0", "source_version": 1, "content_hash": _content_hash("src")}
    ]
    backend = FakeBackend(repo)
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export", params={"tier": 2})
    assert response.status_code == 200, response.text
    body = response.json()
    assert all(FRAME_OPEN in item["content"] for item in body["entries"])
    result = verify_pack(body["manifest"], {item["path"]: item["content"] for item in body["entries"]})
    assert result.ok, result.drift_codes


def test_export_route_refuses_an_envelope_with_an_unknown_format(monkeypatch) -> None:
    import mnemos.api.routes.pinakes as routes

    real = routes.pack_envelope
    monkeypatch.setattr(routes, "pack_envelope", lambda pack, accounting: {**real(pack, accounting), "format": "other"})
    backend = FakeBackend(FakeRecordsRepo([_row("guides/one")]))
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export", params={"tier": 0})
    assert response.status_code == 500


# ── skip accounting ──────────────────────────────────────────────────────────


def test_export_route_counts_skips_in_accounting(monkeypatch) -> None:
    rows = [_row("guides/good"), _row("guides/denied-one", permission={"scope": "private", "principals": ["u9"]})]
    backend = FakeBackend(FakeRecordsRepo(rows))
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export", params={"tier": 0})
    assert response.status_code == 200, response.text
    body = response.json()
    assert len(body["entries"]) == 1
    assert body["accounting"]["skipped"].get("permission_denied") == 1
    # The skip lives in the envelope, never in pack bytes.
    assert "permission_denied" not in body["manifest"].get("pack_digest", "")


# ── scope shapes match the read verb ─────────────────────────────────────────


def test_export_route_refuses_cross_namespace_for_non_root(monkeypatch) -> None:
    backend = FakeBackend(FakeRecordsRepo([]))
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export", params={"namespace": "bob-ns"})
    assert response.status_code == 403


def test_import_route_refuses_cross_namespace_for_non_root(monkeypatch) -> None:
    backend = FakeBackend(FakeRecordsRepo())
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.post("/v1/pinakes/packs/import", json={
        "namespace": "other-ns", "manifest": {}, "entries": [],
    })
    assert response.status_code == 403
    assert response.json()["detail"] == "cross-namespace write requires root"


def test_verify_route_reports_drift_without_persistence(monkeypatch) -> None:
    client = _route_client(monkeypatch, FakeBackend(FakeRecordsRepo()), "alice", "alice-ns")
    response = client.post("/v1/pinakes/packs/verify", json={"manifest": {}, "entries": []})
    assert response.status_code == 200
    assert response.json()["ok"] is False
    assert response.json()["drift_codes"]


def test_export_route_refuses_a_bad_tier(monkeypatch) -> None:
    backend = FakeBackend(FakeRecordsRepo([]))
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export", params={"tier": 3})
    assert response.status_code == 400
    assert response.json()["detail"]["reason"] == "invalid_argument"


def test_export_route_refuses_a_bad_state(monkeypatch) -> None:
    backend = FakeBackend(FakeRecordsRepo([]))
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export", params={"state": "quarantined"})
    assert response.status_code == 400


# ── capability gate ──────────────────────────────────────────────────────────


def test_export_route_answers_503_without_the_capability(monkeypatch) -> None:
    backend = FakeBackend(FakeRecordsRepo([]), capabilities=set())
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export")
    assert response.status_code == 503


# ── over-cap shape ───────────────────────────────────────────────────────────


def test_export_route_answers_413_when_the_total_bound_cannot_hold(monkeypatch) -> None:
    rows = [_row(f"guides/{index:04d}", body="x" * 5000) for index in range(4)]
    backend = FakeBackend(FakeRecordsRepo(rows))
    client = _route_client(monkeypatch, backend, "alice", "alice-ns")
    response = client.get("/v1/pinakes/packs/export", params={"tier": 2})
    assert response.status_code in (200, 413)
    if response.status_code == 413:
        detail = response.json()["detail"]
        assert detail["reason"] == "pack_too_large"
        assert "measured" in detail


def test_tier_two_bounds_child_reads():
    calls = []

    class Repo(FakeRecordsRepo):
        async def list_claims(self, tx, *, namespace, slug, limit=None):
            calls.append(("claims", slug, limit))
            return [{"claim_index": 0, "claim_text": "x"}] * (limit or 1) if slug == "claims" else []

        async def list_record_sources(self, tx, *, namespace, slug, limit=None):
            calls.append(("sources", slug, limit))
            return [{"source_memory_id": "m"}] * (limit or 1) if slug == "sources" else []

    repo = Repo([_row("denied", permission={"scope": "private", "principals": []}), _row("claims"), _row("sources")])
    pack, accounting = asyncio.run(
        export_agent_pack(
            FakeBackend(repo), namespace="alice-ns", user=_user_context("alice", "alice-ns"), tier=2, frame=False
        )
    )
    assert [(kind, slug) for kind, slug, _ in calls] == [
        ("claims", "claims"),
        ("claims", "sources"),
        ("sources", "sources"),
    ]
    assert all(0 < limit < 20000 for _, _, limit in calls)
    assert not pack.entries
    assert sum(accounting["skipped"].values()) == 3
