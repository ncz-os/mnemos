"""Lineage verification surfaces (MNEMOS 8, V8-O06) — route, MCP tool and CLI.

The report itself (chain, Merkle, origin, versions, and every kind of
damage) is proven per engine in
``tests/persistence/test_memory_lineage_contract.py``. This file pins the
three surfaces around it on SQLite and the pure helpers.
"""

from __future__ import annotations

import base64
import hashlib
import json
from types import SimpleNamespace

import pytest
import pytest_asyncio
from fastapi import HTTPException

from mnemos.audit import lineage
from mnemos.audit.route_helper import fetch_audit_snapshot, write_audit_entry

MATERIAL = hashlib.sha256(b"lineage-unit-writer").digest()
ROOT_SEED = hashlib.sha256(b"lineage-unit-root").digest()
MEMORY_ID = "mem_lineage_unit"


class _User:
    user_id = "alice"
    namespace = "default"
    role = "user"
    group_ids: list[str] = []
    authenticated = True
    api_key_id = None


class _Other(_User):
    user_id = "bob"


@pytest_asyncio.fixture
async def backend(tmp_path, monkeypatch):
    import mnemos.core.lifecycle as lifecycle
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    opened = SqliteBackend(tmp_path / "lineage.db", provisioned_settings())
    await opened.open()
    monkeypatch.setattr(lifecycle, "_persistence_backend", opened)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(ROOT_SEED).decode())
    metadata = {"origin": {"kind": "manual", "ref": "unit"}}
    async with opened.transactional() as tx:
        await opened.memories.insert_memory(
            tx,
            memory_id=MEMORY_ID,
            content="lineage unit content",
            category="facts",
            subcategory=None,
            metadata_json=json.dumps(metadata),
            quality_rating=75,
            owner_id="alice",
            namespace="default",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=None,
            created=None,
            updated=None,
        )
        await write_audit_entry(
            opened,
            tx,
            op="create",
            memory_id_str=MEMORY_ID,
            content="lineage unit content",
            category="facts",
            subcategory=None,
            metadata=metadata,
            embedding=None,
            writer_id="unit",
            session_secret=MATERIAL,
            required=True,
        )
    try:
        yield opened
    finally:
        await opened.close()


@pytest.mark.asyncio
async def test_route_returns_the_report(backend) -> None:
    from mnemos.api.routes.audit import audit_lineage

    report = await audit_lineage(memory_id_str=MEMORY_ID, entries=True, user=_User())
    assert report["verified"] is True
    assert report["warnings"] == ["entries_not_yet_sealed"]
    assert report["chain"]["length"] == 1 and report["chain"]["entries"][0]["op"] == "create"
    assert report["chain"]["entries"][0]["writer_trusted"] is None, "no session secret in this unit test"
    assert report["trust"]["writers"] == [
        {"writer_id": "unit", "entry_id": report["chain"]["head_entry_id"], "trusted": None, "checked": False}
    ]
    assert report["merkle"]["status"] == "pending"
    assert report["origin"]["status"] == "ok" and report["origin"]["signed"] is True
    assert report["versions"]["status"] in {"absent", "ok"}
    json.dumps(report)  # the report is plain JSON

    summary = await audit_lineage(memory_id_str=MEMORY_ID, entries=False, user=_User())
    assert "entries" not in summary["chain"]


@pytest.mark.asyncio
async def test_route_hides_memories_the_caller_cannot_read(backend) -> None:
    from mnemos.api.routes.audit import audit_lineage

    with pytest.raises(HTTPException) as hidden:
        await audit_lineage(memory_id_str=MEMORY_ID, entries=True, user=_Other())
    assert hidden.value.status_code == 404
    with pytest.raises(HTTPException) as missing:
        await audit_lineage(memory_id_str="mem_does_not_exist", entries=True, user=_User())
    assert missing.value.status_code == 404


@pytest.mark.asyncio
async def test_snapshot_the_caller_cannot_read_is_not_reported_as_a_gap(backend) -> None:
    """Version numbers are counted without the per-snapshot tenancy filter."""
    import uuid
    from datetime import datetime, timezone

    from mnemos.api.routes.audit import audit_lineage
    from mnemos.persistence.visibility import VisibilityFilter

    async with backend.transactional() as tx:
        for number, owner, namespace in ((1, "alice", "default"), (2, "carol", "elsewhere"), (3, "alice", "default")):
            await backend.memory_versions.insert_memory_version(
                tx,
                version_id=str(uuid.uuid4()),
                memory_id=MEMORY_ID,
                version_num=number,
                content=f"snapshot {number}",
                category="facts",
                subcategory=None,
                metadata_json="{}",
                verbatim_content=None,
                owner_id=owner,
                namespace=namespace,
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                snapshot_at=datetime.now(tz=timezone.utc),
                snapshot_by=owner,
                change_type="update",
                commit_hash=hashlib.sha256(f"unit/{number}".encode()).hexdigest(),
                parent_version_id=None,
                branch="main",
                merge_parents=None,
            )
        readable = await backend.memory_versions.list_memory_versions(
            tx, MEMORY_ID, "main", VisibilityFilter.for_read(_User(), namespace="default")
        )
    assert [int(dict(row)["version_num"]) for row in readable] == [1, 3], "the caller cannot read snapshot 2"

    report = await audit_lineage(memory_id_str=MEMORY_ID, entries=False, user=_User())
    assert report["versions"] == {
        "status": "ok",
        "branch": "main",
        "count": 3,
        "first": 1,
        "last": 3,
        "gaps": [],
        "duplicates": [],
    }
    assert report["verified"] is True


@pytest.mark.asyncio
async def test_route_is_503_when_the_chain_is_off(backend, monkeypatch) -> None:
    from mnemos.api.routes.audit import audit_lineage

    monkeypatch.delenv("MNEMOS_AUDIT_CHAIN", raising=False)
    with pytest.raises(HTTPException) as caught:
        await audit_lineage(memory_id_str=MEMORY_ID, entries=True, user=_User())
    assert caught.value.status_code == 503


@pytest.mark.asyncio
async def test_memory_without_a_chain_reports_chain_absent(backend) -> None:
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(
            tx,
            memory_id="mem_lineage_nochain",
            content="written while the chain was off",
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
            created=None,
            updated=None,
        )
    from mnemos.api.routes.audit import audit_lineage

    report = await audit_lineage(memory_id_str="mem_lineage_nochain", entries=True, user=_User())
    assert report["verified"] is False
    assert report["failures"] == ["chain_absent"]
    assert report["chain"]["status"] == "absent" and report["merkle"]["status"] == "not_applicable"
    assert report["current_state"]["status"] == "not_checked"


@pytest.mark.asyncio
async def test_verification_is_read_only(backend) -> None:
    """The report writes nothing: every table it reads is byte-identical afterwards."""
    from mnemos.api.routes.audit import audit_lineage

    async def _dump() -> list:
        async with backend.transactional() as tx:
            rows = []
            for table in ("memories", "memory_audit_chain", "memory_audit_roots", "memory_versions"):
                cursor = await tx.conn.execute(f"SELECT * FROM {table} ORDER BY 1")  # noqa: S608 - fixed names
                rows.append([tuple(row) for row in await cursor.fetchall()])
            return rows

    before = await _dump()
    await audit_lineage(memory_id_str=MEMORY_ID, entries=True, user=_User())
    assert await _dump() == before


@pytest.mark.asyncio
async def test_unlocked_snapshot_read_returns_the_signed_fields(backend) -> None:
    async with backend.transactional() as tx:
        locked = await fetch_audit_snapshot(tx, MEMORY_ID)
        plain = await fetch_audit_snapshot(tx, MEMORY_ID, lock=False)
    assert dict(locked) == dict(plain)
    assert plain["owner_id"] == "alice" and int(plain["permission_mode"]) == 600


def test_row_match_tries_with_and_without_the_vector() -> None:
    from mnemos.audit.crypto import canonical_payload_hash
    from mnemos.audit.route_helper import normalize_embedding

    values = {
        "content": "c",
        "category": "facts",
        "subcategory": None,
        "metadata": {"a": 1},
        "embedding": [0.5, 0.25],
        "owner_id": "alice",
        "namespace": "default",
        "permission_mode": 600,
    }
    common = dict(memory_id="m", content="c", category="facts", subcategory=None, metadata={"a": 1})
    access = dict(owner_id="alice", namespace="default", permission_mode=600)
    with_vector = canonical_payload_hash(
        **common, embedding=normalize_embedding([0.5, 0.25]), payload_version=2, **access
    )
    without = canonical_payload_hash(**common, embedding=None, payload_version=2, **access)
    version_one = canonical_payload_hash(**common, embedding=None)
    assert lineage._row_matches_payload("m", values, 2, with_vector)
    assert lineage._row_matches_payload("m", values, 2, without)
    assert lineage._row_matches_payload("m", values, 1, version_one)
    assert not lineage._row_matches_payload("m", values, 1, without), "a version 2 hash is not a version 1 match"
    assert not lineage._row_matches_payload("m", {**values, "permission_mode": 644}, 2, without)
    assert not lineage._row_matches_payload("m", {**values, "metadata": "not a mapping"}, 2, without)


# ---------- MCP and CLI ----------


def test_trust_section_names_each_key() -> None:
    """The trust section is informational and never fails on its own."""
    from mnemos.audit.lineage import _trust_section

    rows = [
        {"entry_id": b"\x01" * 16, "writer_id": "alice", "_writer_trusted": True, "_writer_checked": True},
        {"entry_id": b"\x02" * 16, "writer_id": "mallory", "_writer_trusted": False, "_writer_checked": True},
    ]
    section = _trust_section(
        rows,
        {"windows": [{"global_root": "ab", "signer_pubkey": "xx", "signer_is_current_root_key": True}]},
    )
    assert section["status"] == "failed"
    assert section["writers"][1] == {
        "writer_id": "mallory",
        "entry_id": "02" * 16,
        "trusted": False,
        "checked": True,
    }
    pending = _trust_section([], {"windows": []})
    assert pending["status"] in {"absent", "pending"}


@pytest.mark.asyncio
async def test_unknown_writer_against_an_explicit_map_fails(backend) -> None:
    """An allowlist that does not name the writer is a failure, not pending."""
    from mnemos.audit.crypto import derive_writer_keypair
    from mnemos.audit.lineage import verify_memory_lineage
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    _, other_pub = derive_writer_keypair(hashlib.sha256(b"other-writer").digest(), "someone-else")
    visibility = VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None)
    async with backend.transactional() as tx:
        report = await verify_memory_lineage(
            backend,
            tx,
            memory_id=MEMORY_ID,
            visibility=visibility,
            trusted_writer_pubkeys={"someone-else": bytes(other_pub)},
        )
    assert report["verified"] is False
    assert "entry_writer_untrusted" in report["failures"]
    assert report["trust"]["status"] == "failed"


@pytest.mark.asyncio
async def test_throwing_key_function_fails_closed(backend) -> None:
    """A key function that raises marks the writer untrusted, never unchecked."""
    from mnemos.audit.lineage import verify_memory_lineage
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    def _boom(_writer_id: str) -> bytes | None:
        raise ValueError("misconfigured secret")

    visibility = VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None)
    async with backend.transactional() as tx:
        report = await verify_memory_lineage(
            backend,
            tx,
            memory_id=MEMORY_ID,
            visibility=visibility,
            trusted_writer_key_fn=_boom,
        )
    assert report["verified"] is False
    assert "entry_writer_untrusted" in report["failures"]
    assert report["trust"]["status"] == "failed"


@pytest.mark.asyncio
async def test_route_fails_closed_when_the_secret_cannot_derive(backend, monkeypatch) -> None:
    """The route's key closure returns None (never raises) on a derivation
    failure, so the chain walk reports the writer checked-and-untrusted
    instead of surfacing an unhandled 500."""
    import mnemos.audit.crypto as audit_crypto
    from mnemos.audit.crypto import derive_writer_keypair
    from mnemos.api.routes.audit import audit_lineage
    from mnemos.core.config import get_settings

    class _BadHKDF:
        def __init__(self, *args, **kwargs) -> None:
            pass

        def derive(self, _secret):
            raise ValueError("corrupt secret")

    monkeypatch.setattr(audit_crypto, "HKDF", _BadHKDF)
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", "route-secret-x")
    secret = (getattr(get_settings().server, "session_secret", "") or "").encode("utf-8") or None
    assert secret is not None, "the test must actually exercise the secret path"
    with pytest.raises(ValueError):
        derive_writer_keypair(secret, "unit")

    report = await audit_lineage(memory_id_str=MEMORY_ID, entries=True, user=_User())
    assert report["verified"] is False
    assert "entry_writer_untrusted" in report["failures"]
    assert report["chain"]["entries"][0]["writer_trusted"] is False
    assert report["trust"]["writers"] == [
        {"writer_id": "unit", "entry_id": report["chain"]["head_entry_id"], "trusted": False, "checked": True}
    ]


@pytest.mark.asyncio
async def test_mcp_tool_is_registered_and_read_only() -> None:
    import mnemos.mcp.tools as tools

    assert "verify_memory_lineage" in tools._TOOL_ORDER
    assert "verify_memory_lineage" not in tools._WRITE_TOOLS
    assert tools._DOMAIN_TOOLS["verify_memory_lineage"]["required"] == ["memory_id"]


@pytest.mark.asyncio
async def test_mcp_tool_uses_rest_without_a_principal(monkeypatch) -> None:
    import mnemos.mcp.tools.dag as dag

    seen: list[dict] = []

    async def _fake_get(path, params=None):
        seen.append({"path": path, "params": params})
        return {"memory_id": "mem_x", "verified": True, "failures": []}

    monkeypatch.setattr(dag, "_rest_get", _fake_get)
    result = await dag.tool_verify_memory_lineage("mem_x")
    assert result == {"success": True, "memory_id": "mem_x", "verified": True, "failures": []}
    assert seen == [{"path": "/v1/audit/lineage", "params": {"memory_id_str": "mem_x", "entries": "false"}}]
    await dag.tool_verify_memory_lineage("mem_x", entries=True)
    assert seen[1]["params"]["entries"] == "true"


@pytest.mark.asyncio
async def test_mcp_tool_with_a_principal_reports_and_hides(backend) -> None:
    import mnemos.mcp.tools.dag as dag
    from mnemos.core.auth_context import UserContext

    def _context(user_id: str) -> UserContext:
        return UserContext(user_id=user_id, group_ids=[], role="user", namespace="default", authenticated=True)

    result = await dag.tool_verify_memory_lineage(MEMORY_ID, user=_context("alice"))
    assert result["success"] is True and result["verified"] is True
    assert "entries" not in result["chain"]
    hidden = await dag.tool_verify_memory_lineage(MEMORY_ID, user=_context("bob"))
    assert hidden["success"] is False and hidden["status"] == 404


def test_cli_verify_lineage_exit_code_follows_the_verdict(monkeypatch) -> None:
    from typer.testing import CliRunner

    import mnemos.cli.main as cli

    calls: list[dict] = []
    verdicts = iter([True, False])

    def _fake_get(url, headers=None, params=None, timeout=None):
        calls.append({"url": url, "params": params})
        verified = next(verdicts)
        return SimpleNamespace(
            status_code=200,
            text="",
            raise_for_status=lambda: None,
            json=lambda: {"verified": verified, "failures": [] if verified else ["chain_link_broken"]},
        )

    monkeypatch.setattr(cli, "_api_env", lambda require_key: ("http://mnemos.test", {}))
    monkeypatch.setattr(cli.httpx, "get", _fake_get)
    good = CliRunner().invoke(cli.app, ["audit", "verify-lineage", "mem_x"])
    assert good.exit_code == 0, good.output
    assert calls[0] == {
        "url": "http://mnemos.test/v1/audit/lineage",
        "params": {"memory_id_str": "mem_x", "entries": "true"},
    }
    bad = CliRunner().invoke(cli.app, ["audit", "verify-lineage", "mem_x", "--no-entries"])
    assert bad.exit_code == 1
    assert "chain_link_broken" in bad.output
    assert calls[1]["params"]["entries"] == "false"


# ---------- a head signed under an actor still matches its row ----------


@pytest.mark.asyncio
@pytest.mark.parametrize("actor", ["", "agent-x"])
async def test_lineage_matches_a_head_signed_with_an_actor(tmp_path, monkeypatch, actor) -> None:
    """The memory row carries no actor; the head entry's own signed actor rebuilds the hash."""
    import mnemos.core.lifecycle as lifecycle
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    opened = SqliteBackend(tmp_path / "lineage-actor.db", provisioned_settings())
    await opened.open()
    monkeypatch.setattr(lifecycle, "_persistence_backend", opened)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(ROOT_SEED).decode())
    memory_id = "mem_lineage_actor"
    metadata = {"origin": {"kind": "manual", "ref": "unit"}}
    try:
        async with opened.transactional() as tx:
            await opened.memories.insert_memory(
                tx,
                memory_id=memory_id,
                content="lineage actor content",
                category="facts",
                subcategory=None,
                metadata_json=json.dumps(metadata),
                quality_rating=75,
                owner_id="alice",
                namespace="default",
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=None,
                created=None,
                updated=None,
            )
            await write_audit_entry(
                opened,
                tx,
                op="create",
                memory_id_str=memory_id,
                content="lineage actor content",
                category="facts",
                subcategory=None,
                metadata=metadata,
                embedding=None,
                writer_id="unit",
                session_secret=MATERIAL,
                required=True,
                actor=actor,
            )
        from mnemos.api.routes.audit import audit_lineage

        report = await audit_lineage(memory_id_str=memory_id, entries=False, user=_User())
        assert report["current_state"]["status"] == "matches_head", report
        assert lineage.FAIL_STATE_DIFFERS not in report["failures"]
        assert lineage.FAIL_ORIGIN_UNSIGNED not in report["failures"]
        assert report["verified"] is True
    finally:
        await opened.close()


def test_row_match_rebuilds_a_version_three_hash_with_the_signed_actor() -> None:
    from mnemos.audit.crypto import canonical_payload_hash

    values = {
        "content": "c",
        "category": "facts",
        "subcategory": None,
        "metadata": {"a": 1},
        "embedding": None,
        "owner_id": "alice",
        "namespace": "default",
        "permission_mode": 600,
    }
    common = dict(memory_id="m", content="c", category="facts", subcategory=None, metadata={"a": 1}, embedding=None)
    access = dict(owner_id="alice", namespace="default", permission_mode=600)
    for actor in ("", "agent-x"):
        expected = canonical_payload_hash(**common, payload_version=3, actor=actor, **access)
        assert lineage._row_matches_payload("m", values, 3, expected, actor=actor)
        other = "agent-y" if actor else "agent-x"
        assert not lineage._row_matches_payload("m", values, 3, expected, actor=other)
    # A column on the memory row can never stand in for the signed actor.
    expected = canonical_payload_hash(**common, payload_version=3, actor="agent-x", **access)
    assert not lineage._row_matches_payload("m", {**values, "actor": "agent-x"}, 3, expected)
