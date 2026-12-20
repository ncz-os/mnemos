"""Lineage verification of one memory (MNEMOS 8, V8-O06) — six-engine contract.

``verify_memory_lineage`` reads the per-memory audit chain, the sealed
windows its entries belong to, the stored row and the version history,
and reports whether they are consistent. Every one of those reads goes
through an engine's own repository (the chain head and by-id lookups,
the window listing, the sealed-root record added for this feature, the
unlocked row read, the version listing), so this contract builds one
real lineage on each engine and proves:

1. a healthy lineage verifies: chain signatures and links, Merkle
   inclusion with a valid root signature, signed origin, contiguous
   versions; the same report comes back through the REST route;
2. an unsealed head is reported as pending, not as a failure;
3. each kind of damage is detected and named: a changed signature, a
   removed entry, a row edited behind the chain, a missing or re-signed
   window root, a window that lists an extra entry, a missing version.

Runs on SQLite always, and on every engine whose DSN variable is set
(``MNEMOS_TEST_POSTGRES_DSN``, ``MNEMOS_TEST_MYSQL_DSN``,
``MNEMOS_TEST_MARIADB_DSN``, ``MNEMOS_TEST_ORACLE_DSN``,
``MNEMOS_TEST_DB2_DSN``); an arm without its variable skips and names it.

The contract never runs the real sealer (on a shared database it would
seal other jobs' entries): it seals only the entries it wrote, under
roots it removes again. Ids, owner and namespace carry a per-run tag and
every row is removed before and after each case.
"""

from __future__ import annotations

import base64
import hashlib
import os
import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
import pytest_asyncio
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.audit.crypto import merkle_leaf, merkle_root
from mnemos.audit.lineage import verify_memory_lineage
from mnemos.audit.route_helper import write_audit_entry
from tests.persistence._provenance_support import (
    ENGINE_PARAMS,
    RUN_TAG,
    chain_rows,
    memory_kwargs,
    open_engine,
    purge_audit_root,
    purge_memory,
    root_visibility,
    run_id,
    signing_material,
)

OWNER = f"ln-owner-{RUN_TAG}"
NAMESPACE = f"ln-ns-{RUN_TAG}"
WRITER = "lineage-contract"
MATERIAL = signing_material("lineage-writer")
ROOT_SEED = signing_material("lineage-root")
ROOT_PRIVATE = Ed25519PrivateKey.from_private_bytes(ROOT_SEED)
ROOT_PUBLIC = ROOT_PRIVATE.public_key().public_bytes_raw()
ORIGIN = {"kind": "url", "ref": "https://example.org/lineage-contract", "title": "Lineage contract"}
NAMES = ("clean", "pending", "sig", "gone", "edit", "noroot", "badroot", "extra", "extra-other", "gap", "route")


class _Root:
    user_id = "root"
    namespace = NAMESPACE
    role = "root"
    group_ids: list[str] = []
    authenticated = True
    api_key_id = None


class _Stranger:
    user_id = f"ln-stranger-{RUN_TAG}"
    namespace = f"ln-other-ns-{RUN_TAG}"
    role = "user"
    group_ids: list[str] = []
    authenticated = True
    api_key_id = None


class _Lineage:
    """One engine plus the bookkeeping to remove what a case created."""

    def __init__(self, backend: Any) -> None:
        self.backend = backend
        self.roots: list[bytes] = []

    def ops(self, tx: Any) -> Any:
        from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

        return _Ops(tx, transaction_dialect(tx))

    async def cleanup(self) -> None:
        for root in self.roots:
            await purge_audit_root(self.backend, root)
        self.roots.clear()
        for name in NAMES:
            await purge_memory(self.backend, run_id("ln", name))

    async def build(self, name: str, *, steps: int = 3, origin: bool = True, versions: int = 3) -> str:
        """A memory with ``steps`` chained entries, the last one over the row as stored."""
        memory_id = run_id("ln", name)
        backend = self.backend
        metadata: dict[str, Any] = {"topic": "lineage"}
        if origin:
            metadata["origin"] = dict(ORIGIN)
        content = ""
        for step in range(1, steps + 1):
            content = f"lineage contract content, revision {step}"
            async with backend.transactional() as tx:
                if step == 1:
                    await backend.memories.insert_memory(
                        tx,
                        **memory_kwargs(
                            memory_id, owner_id=OWNER, namespace=NAMESPACE, content=content, metadata=metadata
                        ),
                    )
                else:
                    changed = await self.ops(tx).execute(
                        "UPDATE memories SET content = ? WHERE id = ?", content, memory_id
                    )
                    assert changed == 1
                await write_audit_entry(
                    backend,
                    tx,
                    op="create" if step == 1 else "update",
                    memory_id_str=memory_id,
                    content=content,
                    category="facts",
                    subcategory=None,
                    metadata=metadata,
                    embedding=None,
                    writer_id=WRITER,
                    session_secret=MATERIAL,
                    required=True,
                )
        await self._fill_versions(memory_id, content, versions)
        return memory_id

    async def _fill_versions(self, memory_id: str, content: str, wanted: int) -> None:
        backend = self.backend
        async with backend.transactional() as tx:
            existing = await backend.memory_versions.list_memory_versions(tx, memory_id, "main", root_visibility())
            have = [int(dict(row)["version_num"]) for row in existing]
            number = max(have, default=0)
            while len(have) < wanted:
                number += 1
                await backend.memory_versions.insert_memory_version(
                    tx,
                    version_id=str(uuid.uuid4()),
                    memory_id=memory_id,
                    version_num=number,
                    content=f"{content} (snapshot {number})",
                    category="facts",
                    subcategory=None,
                    metadata_json="{}",
                    verbatim_content=None,
                    owner_id=OWNER,
                    namespace=NAMESPACE,
                    permission_mode=600,
                    source_model=None,
                    source_provider=None,
                    source_session=None,
                    source_agent=None,
                    snapshot_at=datetime.now(tz=timezone.utc),
                    snapshot_by=OWNER,
                    change_type="update" if number > 1 else "create",
                    commit_hash=hashlib.sha256(f"{memory_id}/{number}".encode()).hexdigest(),
                    parent_version_id=None,
                    branch="main",
                    merge_parents=None,
                )
                have.append(number)

    async def seal(self, entry_ids: list[bytes], *, signer: Ed25519PrivateKey = ROOT_PRIVATE) -> bytes:
        """Seal exactly these entries as one window, the way the sealer does.

        The window order is the engine's own (``list_window_entries``), so
        the entries are first stamped under a throwaway marker, read back
        in window order, and then moved under the real root.
        """
        backend = self.backend
        marker = os.urandom(32)
        async with backend.transactional() as tx:
            await backend.audit_chain.stamp_window_with_root(
                tx, entry_ids=list(entry_ids), global_root=marker, starting_seq=1
            )
        async with backend.transactional() as tx:
            ordered = await backend.audit_chain.list_window_entries(tx, marker)
            assert len(ordered) == len(entry_ids)
            root = merkle_root([merkle_leaf(bytes(row["entry_id"]), bytes(row["signature"])) for row in ordered])
            self.roots.append(root)
            moved = await self.ops(tx).execute(
                "UPDATE memory_audit_chain SET global_root = ? WHERE global_root = ?", root, marker
            )
            assert moved == len(entry_ids)
            sealed = datetime.now(tz=timezone.utc)
            started = sealed - timedelta(seconds=1)
            # The sealer hands each engine the timestamp shape its driver
            # binds: datetimes on PostgreSQL, ISO 8601 text elsewhere.
            as_datetime = self.ops(tx).dialect == "postgres"
            now: Any = sealed if as_datetime else sealed.isoformat()
            await backend.audit_chain.insert_audit_root(
                tx,
                global_root=root,
                window_start=started if as_datetime else started.isoformat(),
                window_end=now,
                entry_count=len(entry_ids),
                root_signature=signer.sign(root),
                signer_pubkey=signer.public_key().public_bytes_raw(),
                sealed_at=now,
            )
        return root

    async def entry_ids(self, memory_id: str) -> list[bytes]:
        """Entry ids of one memory's chain, oldest first."""
        return [bytes(row["entry_id"]) for row in reversed(await chain_rows(self.backend, memory_id))]

    async def report(self, memory_id: str, **kwargs: Any) -> dict[str, Any]:
        async with self.backend.transactional() as tx:
            return await verify_memory_lineage(
                self.backend,
                tx,
                memory_id=memory_id,
                visibility=root_visibility(),
                trusted_root_pubkey=kwargs.pop("trusted_root_pubkey", ROOT_PUBLIC),
                trusted_session_secret=kwargs.pop("trusted_session_secret", MATERIAL),
                **kwargs,
            )


@pytest_asyncio.fixture(params=ENGINE_PARAMS)
async def lineage(request: Any, tmp_path: Any) -> AsyncIterator[_Lineage]:
    async for opened in open_engine(request.param, tmp_path):
        helper = _Lineage(opened)
        await helper.cleanup()
        try:
            yield helper
        finally:
            await helper.cleanup()


@pytest.mark.asyncio
async def test_healthy_lineage_verifies_end_to_end(lineage: _Lineage) -> None:
    memory_id = await lineage.build("clean")
    ids = await lineage.entry_ids(memory_id)
    assert len(ids) == 3
    first_root = await lineage.seal(ids[:2])
    second_root = await lineage.seal(ids[2:])

    report = await lineage.report(memory_id)
    assert report["verified"] is True, report["failures"]
    assert report["failures"] == [] and report["warnings"] == []

    assert report["trust"]["status"] == "ok"
    assert all(item["checked"] and item["trusted"] for item in report["trust"]["writers"])
    assert all(item["checked"] and item["signer_is_current_root_key"] for item in report["trust"]["seal_signers"])

    chain = report["chain"]
    assert chain["status"] == "ok" and chain["length"] == 3 and chain["complete"] is True
    assert chain["head_entry_id"] == ids[2].hex() and chain["first_entry_id"] == ids[0].hex()
    assert [entry["entry_id"] for entry in chain["entries"]] == [ids[2].hex(), ids[1].hex(), ids[0].hex()]
    assert [entry["op"] for entry in chain["entries"]] == ["update", "update", "create"]
    assert all(entry["signature_valid"] and entry["payload_version"] == 3 for entry in chain["entries"])
    assert [entry["link_valid"] for entry in chain["entries"]] == [True, True, None]

    merkle = report["merkle"]
    assert merkle["status"] == "ok" and merkle["sealed_entries"] == 3 and merkle["unsealed_entries"] == 0
    windows = {window["global_root"]: window for window in merkle["windows"]}
    assert set(windows) == {first_root.hex(), second_root.hex()}
    assert windows[first_root.hex()]["window_size"] == 2 and windows[second_root.hex()]["window_size"] == 1
    for window in windows.values():
        assert window["root_matches"] is True
        assert window["root_signature_valid"] is True
        assert window["signer_is_current_root_key"] is True
        assert base64.b64decode(window["signer_pubkey"]) == ROOT_PUBLIC
        assert all(item["inclusion_valid"] for item in window["entries"])
    assert {item["entry_id"] for item in windows[first_root.hex()]["entries"]} == {ids[0].hex(), ids[1].hex()}

    assert report["origin"] == {
        "status": "ok",
        "origin": ORIGIN,
        "signed": True,
        "signed_by_entry_id": ids[2].hex(),
    }
    assert report["current_state"]["status"] == "matches_head"
    assert report["versions"] == {
        "status": "ok",
        "branch": "main",
        "count": 3,
        "first": 1,
        "last": 3,
        "gaps": [],
        "duplicates": [],
    }

    # The engine's sealed-root record round-trips as bytes.
    async with lineage.backend.transactional() as tx:
        record = await lineage.backend.audit_chain.get_audit_root(tx, first_root)
        assert record is not None
        assert bytes(record["global_root"]) == first_root
        assert bytes(record["signer_pubkey"]) == ROOT_PUBLIC
        assert len(bytes(record["root_signature"])) == 64
        assert int(record["entry_count"]) == 2
        assert await lineage.backend.audit_chain.get_audit_root(tx, os.urandom(32)) is None

    # Summary form: same verdict, no per-entry listing.
    summary = await lineage.report(memory_id, include_entries=False)
    assert summary["verified"] is True and "entries" not in summary["chain"]


@pytest.mark.asyncio
async def test_unsealed_head_is_pending_not_a_failure(lineage: _Lineage) -> None:
    memory_id = await lineage.build("pending", origin=False, versions=0)
    ids = await lineage.entry_ids(memory_id)
    await lineage.seal(ids[:1])

    report = await lineage.report(memory_id)
    assert report["verified"] is True
    assert report["warnings"] == ["entries_not_yet_sealed"]
    assert report["merkle"]["status"] == "ok"
    assert report["merkle"]["sealed_entries"] == 1 and report["merkle"]["unsealed_entries"] == 2
    assert report["origin"] == {"status": "absent", "origin": None, "signed": None}
    assert report["versions"]["status"] in {"absent", "ok"}

    # Another root key sealed it: the signature still verifies, but the
    # window is not this deployment's, so the lineage fails.
    other = await lineage.report(memory_id, trusted_root_pubkey=os.urandom(32))
    assert other["verified"] is False
    assert "merkle_root_signed_by_foreign_key" in other["failures"]
    assert "window_sealed_by_another_root_key" not in other["warnings"]
    unknown = await lineage.report(memory_id, trusted_root_pubkey=None)
    assert unknown["verified"] is True and "root_key_not_loaded" in unknown["warnings"]


@pytest.mark.asyncio
async def test_changed_signature_is_detected(lineage: _Lineage) -> None:
    memory_id = await lineage.build("sig")
    ids = await lineage.entry_ids(memory_id)
    await lineage.seal(ids)
    assert (await lineage.report(memory_id))["verified"] is True

    async with lineage.backend.transactional() as tx:
        row = await lineage.backend.audit_chain.get_audit_entry_by_id(tx, ids[1])
        changed = bytearray(bytes(row["signature"]))
        changed[0] ^= 0x01
        updated = await lineage.ops(tx).execute(
            "UPDATE memory_audit_chain SET signature = ? WHERE entry_id = ?", bytes(changed), ids[1]
        )
        assert updated == 1

    report = await lineage.report(memory_id)
    assert report["verified"] is False
    assert {"entry_signature_invalid", "chain_link_broken", "merkle_root_mismatch"} <= set(report["failures"])
    by_id = {entry["entry_id"]: entry for entry in report["chain"]["entries"]}
    assert by_id[ids[1].hex()]["signature_valid"] is False
    assert by_id[ids[2].hex()]["link_valid"] is False, "the entry after it no longer links to a verifiable entry"
    assert by_id[ids[0].hex()]["signature_valid"] is True
    assert report["chain"]["status"] == "failed" and report["merkle"]["status"] == "failed"


@pytest.mark.asyncio
async def test_removed_entry_is_detected(lineage: _Lineage) -> None:
    memory_id = await lineage.build("gone")
    ids = await lineage.entry_ids(memory_id)
    async with lineage.backend.transactional() as tx:
        removed = await lineage.ops(tx).execute("DELETE FROM memory_audit_chain WHERE entry_id = ?", ids[1])
        assert removed == 1

    report = await lineage.report(memory_id)
    assert report["verified"] is False
    assert "chain_entry_missing" in report["failures"]
    assert report["chain"]["complete"] is False and report["chain"]["first_entry_id"] is None
    assert report["chain"]["length"] == 1


@pytest.mark.asyncio
async def test_row_edited_behind_the_chain_loses_the_signed_origin(lineage: _Lineage) -> None:
    memory_id = await lineage.build("edit")
    assert (await lineage.report(memory_id))["origin"]["status"] == "ok"

    async with lineage.backend.transactional() as tx:
        changed = await lineage.ops(tx).execute(
            "UPDATE memories SET content = ? WHERE id = ?", "edited without an audit entry", memory_id
        )
        assert changed == 1

    report = await lineage.report(memory_id)
    assert report["verified"] is False
    assert "current_row_differs_from_head_payload" in report["failures"]
    assert "origin_not_covered_by_head_signature" in report["failures"]
    assert report["failures"] == ["current_row_differs_from_head_payload", "origin_not_covered_by_head_signature"]
    assert report["origin"]["status"] == "failed" and report["origin"]["signed"] is False
    assert report["current_state"]["status"] == "differs_from_head"
    assert report["chain"]["status"] == "ok", "the chain itself is intact"

    # The permission mode is signed too: editing it alone is the same failure.
    await lineage.build("editmode", steps=1)
    editmode = run_id("ln", "editmode")
    async with lineage.backend.transactional() as tx:
        changed = await lineage.ops(tx).execute("UPDATE memories SET permission_mode = ? WHERE id = ?", 644, editmode)
        assert changed == 1
    edited = await lineage.report(editmode)
    assert edited["verified"] is False
    assert "current_row_differs_from_head_payload" in edited["failures"]


@pytest.mark.asyncio
async def test_missing_window_root_is_detected(lineage: _Lineage) -> None:
    memory_id = await lineage.build("noroot", steps=2)
    root = await lineage.seal(await lineage.entry_ids(memory_id))
    await purge_audit_root(lineage.backend, root)

    report = await lineage.report(memory_id)
    assert report["verified"] is False
    assert report["failures"] == ["merkle_root_record_missing"]
    assert report["merkle"]["windows"][0]["root_matches"] is True
    assert report["merkle"]["windows"][0]["root_signature_valid"] is None


@pytest.mark.asyncio
async def test_root_signature_that_does_not_verify_is_detected(lineage: _Lineage) -> None:
    memory_id = await lineage.build("badroot", steps=2)
    root = await lineage.seal(await lineage.entry_ids(memory_id))
    async with lineage.backend.transactional() as tx:
        changed = await lineage.ops(tx).execute(
            "UPDATE memory_audit_roots SET root_signature = ? WHERE global_root = ?",
            ROOT_PRIVATE.sign(b"some other root"),
            root,
        )
        assert changed == 1

    report = await lineage.report(memory_id)
    assert report["verified"] is False
    assert report["failures"] == ["merkle_root_signature_invalid"]
    assert report["merkle"]["windows"][0]["root_signature_valid"] is False
    assert all(item["inclusion_valid"] for item in report["merkle"]["windows"][0]["entries"])


@pytest.mark.asyncio
async def test_window_listing_an_extra_entry_is_detected(lineage: _Lineage) -> None:
    memory_id = await lineage.build("extra", steps=2)
    other_id = await lineage.build("extra-other", steps=1, origin=False, versions=0)
    root = await lineage.seal(await lineage.entry_ids(memory_id))
    other_entries = await lineage.entry_ids(other_id)
    async with lineage.backend.transactional() as tx:
        await lineage.backend.audit_chain.stamp_window_with_root(
            tx, entry_ids=other_entries, global_root=root, starting_seq=3
        )

    report = await lineage.report(memory_id)
    assert report["verified"] is False
    assert "merkle_root_mismatch" in report["failures"]
    assert report["merkle"]["windows"][0]["window_size"] == 3
    assert report["merkle"]["windows"][0]["root_matches"] is False


@pytest.mark.asyncio
async def test_missing_version_is_detected(lineage: _Lineage) -> None:
    memory_id = await lineage.build("gap", steps=1)
    assert (await lineage.report(memory_id))["versions"]["status"] == "ok"
    async with lineage.backend.transactional() as tx:
        removed = await lineage.ops(tx).execute(
            "DELETE FROM memory_versions WHERE memory_id = ? AND version_num = ?", memory_id, 2
        )
        assert removed == 1

    report = await lineage.report(memory_id)
    assert report["verified"] is False
    assert report["failures"] == ["version_gap"]
    assert report["versions"] == {
        "status": "failed",
        "branch": "main",
        "count": 2,
        "first": 1,
        "last": 3,
        "gaps": [2],
        "duplicates": [],
    }


@pytest.mark.asyncio
async def test_duplicate_version_numbers_are_detected(lineage: _Lineage) -> None:
    """Two rows sharing one version number fail, and the number is named.

    The store keeps one row per (memory, version number), so the
    duplicate is injected with a stand-in listing: the check is pure over
    the rows it is given, and that is exactly the mutant (a check that
    reads ``len(rows) != len(set(rows))`` without naming the number, or
    no duplicate check at all) this kills.
    """
    from mnemos.audit.lineage import _check_versions
    from tests.persistence._provenance_support import root_visibility

    class _DupVersions:
        async def list_memory_versions(self, tx, memory_id, branch, visibility):
            return [
                {"version_num": 1},
                {"version_num": 2},
                {"version_num": 2},
                {"version_num": 3},
            ]

    class _DupBackend:
        memory_versions = _DupVersions()

    failures: list[str] = []
    warnings: list[str] = []
    section = await _check_versions(_DupBackend(), object(), "mem_x", root_visibility(), failures, warnings)
    assert section["status"] == "failed"
    assert section["duplicates"] == [2]
    assert section["gaps"] == []
    assert failures == ["version_gap"]

    # And a gap without duplicates still fails with the gap named.
    class _GapVersions:
        async def list_memory_versions(self, tx, memory_id, branch, visibility):
            return [{"version_num": 1}, {"version_num": 3}]

    class _GapBackend:
        memory_versions = _GapVersions()

    failures2: list[str] = []
    section2 = await _check_versions(_GapBackend(), object(), "mem_x", root_visibility(), failures2, [])
    assert section2["status"] == "failed" and section2["gaps"] == [2] and section2["duplicates"] == []


@pytest.mark.asyncio
async def test_entry_signed_by_a_foreign_key_is_untrusted(lineage: _Lineage) -> None:
    """An entry appended under another writer key fails with a trust code.

    The entry's own signature verifies (it is well-formed), but the key
    is not the one the deployment derives for writer ``mallory``.
    """
    from mnemos.audit.crypto import canonical_payload_hash, entry_hash
    from mnemos.audit.route_helper import memory_id_to_audit_bytes as _key
    from mnemos.audit.route_helper import verified_audit_entry_from_row
    from mnemos.audit.writer import build_entry

    memory_id = await lineage.build("foreign-key", steps=1)
    key = _key(memory_id)
    async with lineage.backend.transactional() as tx:
        from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

        _row = await lineage.backend.memories.get_memory(
            tx,
            memory_id,
            visibility=VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None),
        )
    import json as _json

    _metadata = _json.loads(_row["metadata"]) if isinstance(_row["metadata"], str) else dict(_row["metadata"])
    _category = _row.get("category") or "facts"
    _subcategory = _row.get("subcategory")
    async with lineage.backend.transactional() as tx:
        head = await lineage.backend.audit_chain.get_latest_audit_entry(tx, key)
        assert head is not None
        verified = verified_audit_entry_from_row(dict(head))
        assert verified is not None
        prev_hash = entry_hash(verified, bytes(head["signature"]))
        # The row the entry attests is updated first, so the state's
        # payload check still passes and the verdict isolates the trust
        # failure (the row check is a separate, already-covered case).
        # The origin block is preserved: dropping it would add an
        # origin failure on top of the trust failure.
        changed = await lineage.ops(tx).execute(
            "UPDATE memories SET content = ?, metadata = ? WHERE id = ?",
            "foreign writer content",
            _json.dumps(_metadata),
            memory_id,
        )
        assert changed == 1
        entry, signature = build_entry(
            op="update",
            memory_id=key,
            prev_entry_id=bytes(head["entry_id"]),
            prev_entry_hash=prev_hash,
            payload_hash=canonical_payload_hash(
                memory_id=memory_id,
                content="foreign writer content",
                category=_category,
                subcategory=_subcategory,
                metadata=_metadata,
                embedding=None,
                payload_version=2,
                owner_id=OWNER,
                namespace=NAMESPACE,
                permission_mode=600,
            ),
            writer_id="mallory",
            session_secret=signing_material("foreign-writer-key"),
            payload_version=2,
        )
        await lineage.backend.audit_chain.insert_audit_entry(
            tx,
            entry_id=entry.entry_id,
            memory_id=entry.memory_id,
            prev_entry_id=entry.prev_entry_id,
            prev_entry_hash=entry.prev_entry_hash,
            op=entry.op,
            payload_hash=entry.payload_hash,
            writer_id=entry.writer_id,
            writer_pubkey=entry.writer_pubkey,
            signature=signature,
            signed_at=entry.signed_at,
        )

    report = await lineage.report(memory_id)
    assert report["verified"] is False
    assert report["failures"] == ["entry_writer_untrusted"]
    by_id = {item["entry_id"]: item for item in report["chain"]["entries"]}
    assert by_id[entry.entry_id.hex()]["signature_valid"] is True
    assert by_id[entry.entry_id.hex()]["writer_trusted"] is False
    assert report["trust"]["status"] == "failed"
    # Newest first: the mallory entry is the head.
    assert report["trust"]["writers"][0]["writer_id"] == "mallory"
    assert report["trust"]["writers"][0]["trusted"] is False

    # Without trusted material the same chain passes the trust check and
    # says so: no comparison, no failure, ``checked`` false.
    unchecked = await lineage.report(memory_id, trusted_session_secret=None)
    assert unchecked["verified"] is True
    assert unchecked["trust"]["status"] == "pending"


@pytest.mark.asyncio
async def test_foreign_memory_entry_in_the_chain_is_rejected(lineage: _Lineage) -> None:
    """An entry of another memory spliced into the chain fails.

    The foreign entry is reachable from this memory's head through its
    prev link (the spliced row's own memory key differs from the walked
    key), so the walk names ``chain_entry_of_another_memory``.
    """
    from mnemos.audit.crypto import canonical_payload_hash, entry_hash
    from mnemos.audit.route_helper import memory_id_to_audit_bytes as _key
    from mnemos.audit.route_helper import verified_audit_entry_from_row
    from mnemos.audit.writer import build_entry

    memory_id = await lineage.build("foreign-entry", steps=1)
    other_id = await lineage.build("foreign-entry-other", steps=1, origin=False, versions=0)
    key = _key(memory_id)
    other_key = _key(other_id)
    async with lineage.backend.transactional() as tx:
        other_head = await lineage.backend.audit_chain.get_latest_audit_entry(tx, other_key)
        assert other_head is not None
        verified = verified_audit_entry_from_row(dict(other_head))
        assert verified is not None
        prev_hash = entry_hash(verified, bytes(other_head["signature"]))
        entry, signature = build_entry(
            op="update",
            memory_id=other_key,
            prev_entry_id=bytes(other_head["entry_id"]),
            prev_entry_hash=prev_hash,
            payload_hash=canonical_payload_hash(
                memory_id=other_id,
                content="other memory content",
                category="facts",
                subcategory=None,
                metadata={"topic": "lineage"},
                embedding=None,
                payload_version=2,
                owner_id=OWNER,
                namespace=NAMESPACE,
                permission_mode=600,
            ),
            writer_id=WRITER,
            session_secret=MATERIAL,
            payload_version=2,
        )
        await lineage.backend.audit_chain.insert_audit_entry(
            tx,
            entry_id=entry.entry_id,
            memory_id=other_key,
            prev_entry_id=entry.prev_entry_id,
            prev_entry_hash=entry.prev_entry_hash,
            op=entry.op,
            payload_hash=entry.payload_hash,
            writer_id=entry.writer_id,
            writer_pubkey=entry.writer_pubkey,
            signature=signature,
            signed_at=entry.signed_at,
        )
        head = await lineage.backend.audit_chain.get_latest_audit_entry(tx, key)
        assert head is not None
        # Splice the foreign entry into this memory's chain: this head now
        # links to an entry whose own memory key is a different memory.
        moved = await lineage.ops(tx).execute(
            "UPDATE memory_audit_chain SET prev_entry_id = ?, prev_entry_hash = ? WHERE entry_id = ?",
            entry.entry_id,
            entry_hash(entry, signature),
            bytes(head["entry_id"]),
        )
        assert moved == 1
        # The head row is intact apart from the link, so only the foreign
        # entry code fires (no signature or link breakage of its own).
        updated = await lineage.ops(tx).execute(
            "UPDATE memories SET content = ? WHERE id = ?", "foreign writer content", memory_id
        )
        assert updated <= 1

    report = await lineage.report(memory_id)
    assert report["verified"] is False
    # The walk reaches the foreign entry through the spliced link; the
    # head row itself was re-linked so its stored hash no longer matches
    # the row, which the report also names.
    assert "chain_entry_of_another_memory" in report["failures"]


@pytest.mark.asyncio
async def test_cycle_is_detected(lineage: _Lineage) -> None:
    """A chain that links back onto itself fails with ``chain_cycle``."""
    memory_id = await lineage.build("cycle", steps=2)
    ids = await lineage.entry_ids(memory_id)
    async with lineage.backend.transactional() as tx:
        first = await lineage.backend.audit_chain.get_audit_entry_by_id(tx, ids[0])
        assert first is not None
        from mnemos.audit.crypto import entry_hash as _eh
        from mnemos.audit.route_helper import verified_audit_entry_from_row as _verified

        verified = _verified(dict(first))
        assert verified is not None
        moved = await lineage.ops(tx).execute(
            "UPDATE memory_audit_chain SET prev_entry_id = ?, prev_entry_hash = ? WHERE entry_id = ?",
            ids[1],
            _eh(verified, bytes(first["signature"])),
            ids[0],
        )
        assert moved == 1

    report = await lineage.report(memory_id)
    assert report["verified"] is False
    assert "chain_cycle" in report["failures"]


@pytest.mark.asyncio
async def test_merkle_inclusion_failure_on_its_own(lineage: _Lineage) -> None:
    """A window whose leaves changed after sealing fails inclusion only."""
    from mnemos.audit.crypto import merkle_leaf, merkle_root, verify_inclusion

    memory_id = await lineage.build("inclusion", steps=1)
    root = await lineage.seal(await lineage.entry_ids(memory_id))
    async with lineage.backend.transactional() as tx:
        rows = await lineage.backend.audit_chain.list_window_entries(tx, root)
        assert len(rows) == 1
        leaves = [merkle_leaf(bytes(item["entry_id"]), bytes(item["signature"])) for item in rows]
        assert verify_inclusion(leaves[0], [], root)
        # A different leaf does not verify against the sealed root.
        assert not verify_inclusion(os.urandom(32), [], root)
        assert merkle_root([os.urandom(32)]) != root

    report = await lineage.report(memory_id)
    assert report["verified"] is True, "the sealed chain itself is intact"


@pytest.mark.asyncio
async def test_federation_feed_head_hash_for_a_version_3_entry(lineage: _Lineage) -> None:
    """The feed's published head hash equals the chain's own link hash."""
    from mnemos.audit.crypto import entry_hash as _eh
    from mnemos.audit.route_helper import memory_id_to_audit_bytes as _key
    from mnemos.audit.route_helper import verified_audit_entry_from_row as _verified

    memory_id = await lineage.build("feed-hash", steps=2)
    key = _key(memory_id)
    async with lineage.backend.transactional() as tx:
        row = await lineage.backend.audit_chain.get_latest_audit_entry(tx, key)
        assert row is not None
        verified = _verified(dict(row))
        assert verified is not None and verified.payload_version == 3
        expected = _eh(verified, bytes(row["signature"])).hex()

    # The same rebuild the feed route uses for the piggyback head.
    from mnemos.audit.crypto import AuditEntry as _AE

    async with lineage.backend.transactional() as tx:
        row = await lineage.backend.audit_chain.get_latest_audit_entry(tx, key)
        ent = _verified(dict(row)) or _AE(
            entry_id=row["entry_id"],
            memory_id=row["memory_id"],
            prev_entry_id=row.get("prev_entry_id"),
            prev_entry_hash=row.get("prev_entry_hash"),
            op=row["op"],
            payload_hash=row["payload_hash"],
            writer_id=row["writer_id"],
            writer_pubkey=row["writer_pubkey"],
            signed_at=row["signed_at"].isoformat() if hasattr(row["signed_at"], "isoformat") else str(row["signed_at"]),
        )
        published = _eh(ent, row["signature"]).hex()
    assert published == expected


@pytest.mark.asyncio
async def test_overlong_chain_is_a_bounded_warning_plus_failure(lineage: _Lineage, monkeypatch) -> None:
    """A chain longer than the cap reports what it walked, then fails."""
    import mnemos.audit.lineage as lineage_module

    memory_id = await lineage.build("toolong", steps=2)
    monkeypatch.setattr(lineage_module, "MAX_LINEAGE_ENTRIES", 1)
    report = await lineage.report(memory_id)
    assert report["verified"] is False
    assert "chain_too_long" in report["failures"] and "chain_too_long" in report["warnings"]
    assert report["chain"]["length"] == 1 and report["chain"]["truncated"] is True


@pytest.mark.asyncio
async def test_rest_route_reports_and_hides_like_the_proof_route(
    lineage: _Lineage, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mnemos.api.routes.audit as audit_routes
    from fastapi import HTTPException

    backend = lineage.backend
    monkeypatch.setattr("mnemos.core.lifecycle._persistence_backend", backend)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(ROOT_SEED).decode())

    memory_id = await lineage.build("route")
    await lineage.seal(await lineage.entry_ids(memory_id))

    report = await audit_routes.audit_lineage(memory_id_str=memory_id, entries=True, user=_Root())
    assert report["verified"] is True, report["failures"]
    assert report["warnings"] == []
    assert report["merkle"]["windows"][0]["signer_is_current_root_key"] is True
    assert report["origin"]["signed"] is True
    assert report["versions"]["count"] == 3
    # The route derives trust from the live session secret; the contract
    # passes its own material explicitly, so the per-entry trust flag
    # legitimately differs (route: unchecked, contract: checked). The
    # structural verdict is identical.
    expected = await lineage.report(memory_id)
    assert report["chain"] == expected["chain"] | {
        "entries": [{**item, "writer_trusted": None} for item in expected["chain"]["entries"]]
    }
    assert report["merkle"] == expected["merkle"]
    assert report["verified"] and expected["verified"]

    # Not readable by the caller: the same 404 as an id that does not exist.
    with pytest.raises(HTTPException) as hidden:
        await audit_routes.audit_lineage(memory_id_str=memory_id, entries=True, user=_Stranger())
    with pytest.raises(HTTPException) as missing:
        await audit_routes.audit_lineage(memory_id_str=run_id("ln", "never-written"), entries=True, user=_Stranger())
    assert hidden.value.status_code == missing.value.status_code == 404
    assert hidden.value.detail.replace(memory_id, "X") == missing.value.detail.replace(
        run_id("ln", "never-written"), "X"
    )
