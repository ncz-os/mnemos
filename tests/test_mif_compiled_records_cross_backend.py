"""Compiled records in a complete bundle: export, and a verified restore.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set (see ``tests/test_api_key_creation_cross_backend``).
``test_portability_oracle_db2_live.py`` runs the same checks on Oracle and Db2.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import uuid
from dataclasses import replace
from datetime import datetime, timezone

import pytest

from mnemos.core.pinakes_rules import Citation, CompiledClaim, record_content_hash
from mnemos.persistence.base import memory_id_audit_key
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from mnemos.portability import charon, compiled_state
from mnemos.portability.container import pack_container
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
SLUG = "guides/onboarding"


@pytest.fixture
def signing(monkeypatch):
    """Chain signing on, with a switch between two deployments' signing values."""
    from mnemos.core import config

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "required")
    monkeypatch.setenv("MNEMOS_PINAKES_LIFECYCLE_ENABLED", "true")
    monkeypatch.setenv("MNEMOS_PINAKES_COMPILED_AUDIT_ENABLED", "true")
    values = {name: uuid.uuid4().hex for name in ("a", "b")}

    def use(deployment: str) -> None:
        monkeypatch.setenv("MNEMOS_SESSION_SECRET", values[deployment])
        monkeypatch.setattr(config, "_settings", None)

    use("a")
    yield use
    monkeypatch.undo()
    config._settings = None


async def _add(store, memory_id: str, namespace: str) -> None:
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content="the sky is blue at noon",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace=namespace,
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content="the sky is blue at noon",
            created=None,
            updated=None,
        )


def _record(namespace: str, source: str, *, version: str, expected_revision=None) -> dict:
    """One compiled record; ``version`` varies the body, and the content hash
    is the compiler's own hash of the fields."""
    fields = {
        "subject": "Onboarding guide",
        "gist": "One line for routing.",
        "body": f"Compact body for answering, version {version}.",
        "entities": ["onboarding", "guide"],
        "valid_from": None,
        "valid_until": None,
        "confidence": 0.75,
        "permission": {"scope": "private", "principals": ["u1"]},
    }
    citation = Citation(
        source_memory_ids=(source,),
        quote="the sky is blue at noon",
        source_span="0-23",
        quote_hash="q" * 64,
        source_hashes=("c" * 64,),
    )
    claim = CompiledClaim(order=0, text="the sky is blue", citation=citation)
    return {
        "namespace": namespace,
        "slug": SLUG,
        **fields,
        "content_hash": record_content_hash(claims=[claim], **fields),
        "compiler_version": "compiler-1",
        "claims": [
            {
                "claim_text": "the sky is blue",
                "source_memory_ids": [source],
                "quote": "the sky is blue at noon",
                "source_span": "0-23",
                "quote_hash": "q" * 64,
                "source_hashes": ["c" * 64],
            }
        ],
        "sources": [{"source_memory_id": source, "source_version": 1, "content_hash": "c" * 64, "vault_state": "open"}],
        "expected_revision": expected_revision,
    }


def _hash(namespace: str, source: str, version: str) -> str:
    return _record(namespace, source, version=version)["content_hash"]


async def _seed(store, tmp_path, name: str = "bundle"):
    tag = uuid.uuid4().hex[:10]
    namespace, source = f"compiled-{tag}", f"src-{tag}"
    await _add(store, source, namespace)
    async with store.transactional() as tx:
        await store.pinakes_records.replace_record(tx, **_record(namespace, source, version="a"))
        await store.pinakes_records.replace_record(tx, **_record(namespace, source, version="b", expected_revision=1))
    manifest = await charon.export_bundle_from_backend(store, tmp_path / name, namespace=namespace, mode="full")
    return namespace, source, manifest


def _lines(root, name: str) -> list[dict]:
    path = root / "_sidecars" / name
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _rewrite(root, name: str, change) -> None:
    rows = _lines(root, name)
    for row in rows:
        change(row)
    (root / "_sidecars" / name).write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


async def _drop_record(store, namespace: str) -> None:
    async with store.transactional() as tx:
        await store.pinakes_records.delete_record(tx, namespace=namespace, slug=SLUG)


async def _stored(store, namespace: str):
    async with store.transactional() as tx:
        repo = store.pinakes_records
        record = await repo.get_record(tx, namespace=namespace, slug=SLUG)
        if record is None:
            return None, [], []
        claims = await repo.list_claims(tx, namespace=namespace, slug=SLUG)
        sources = await repo.list_record_sources(tx, namespace=namespace, slug=SLUG)
        return record, claims, sources


async def _restore(store, bundle, **options):
    return await charon.import_bundle_to_backend(store, bundle, preserve_owner=True, restore_compiled=True, **options)


@pytest.mark.asyncio
async def test_full_export_carries_compiled_records_and_their_history(backend, tmp_path, signing):  # noqa: F811
    arm, store = backend
    namespace, source, manifest = await _seed(store, tmp_path)
    assert manifest["sidecars"]["compiled_records"]["count"] == 1, arm
    assert manifest["sidecars"]["compiled_audit"]["count"] == 1
    (line,) = _lines(tmp_path / "bundle", compiled_state.RECORDS_SIDECAR)
    assert line["record"]["slug"] == SLUG and line["record"]["content_hash"] == _hash(namespace, source, "b")
    assert line["record"]["revision"] == 2
    assert line["claims"][0]["source_memory_ids"] == [source]
    assert line["sources"][0]["source_memory_id"] == source
    (chain,) = _lines(tmp_path / "bundle", compiled_state.AUDIT_SIDECAR)
    assert chain["key"] == f"pinakes/{namespace}/{SLUG}"
    assert [entry["op"] for entry in chain["entries"]] == ["create", "update"]
    ok, signer, newest = compiled_state.verify_chain(chain["entries"], chain["key"])
    assert ok and signer == compiled_state.local_signer() and newest["content_hash"] == _hash(namespace, source, "b")

    shareable = await charon.export_bundle_from_backend(store, tmp_path / "share", namespace=namespace)
    assert not list((tmp_path / "share").rglob("compiled_*"))
    assert "compiled_records" not in (shareable.get("sidecars") or {})
    owner = await charon.export_bundle_from_backend(
        store, tmp_path / "owner", owner_id="alice", namespace=namespace, mode="full"
    )
    assert "compiled_records" not in owner["sidecars"], "an owner-scoped export carries no namespace-level records"


@pytest.mark.asyncio
async def test_verified_restore_writes_the_record_and_its_own_history(backend, tmp_path, signing):  # noqa: F811
    arm, store = backend
    namespace, source, _manifest = await _seed(store, tmp_path)
    before = await _stored(store, namespace)

    plain = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    assert plain["compiled_records_not_restored"] == 1, arm
    with pytest.raises(ValueError, match="preserve_owner"):
        await charon.import_bundle_to_backend(store, tmp_path / "bundle", restore_compiled=True)

    assert (await _restore(store, tmp_path / "bundle"))["compiled_records_existing"] == 1
    await _drop_record(store, namespace)
    report = await _restore(store, tmp_path / "bundle")
    assert report["compiled_records_restored"] == 1 and report["compiled_audit_chains_verified"] == 1, arm

    record, claims, sources = await _stored(store, namespace)
    for field in ("subject", "gist", "body", "entities", "confidence", "content_hash", "permission"):
        assert record[field] == before[0][field], field
    # The hash it was compiled from is not the live memory's.
    assert record["state"] == compiled_state.STALE_STATE
    assert [claim["claim_text"] for claim in claims] == [claim["claim_text"] for claim in before[1]]
    assert [list(claim["source_memory_ids"]) for claim in claims] == [[source]]
    assert [row["source_memory_id"] for row in sources] == [source]

    # The target's own history records the restore; the bundle's is not copied in.
    async with store.transactional() as tx:
        latest = await store.audit_chain.get_latest_audit_entry(tx, memory_id_audit_key(f"pinakes/{namespace}/{SLUG}"))
        payload = json.loads(await store.pinakes_records.fetch_audit_payload(tx, bytes(latest["entry_id"]).hex()))
    assert payload["reason"] == "restored" and payload["content_hash"] == _hash(namespace, source, "b")

    # The packed single-file form restores the same way.
    await _drop_record(store, namespace)
    pack_container(tmp_path / "bundle", tmp_path / "backup.corpus.json")
    packed = await _restore(store, tmp_path / "backup.corpus.json")
    assert packed["compiled_records_restored"] == 1, arm


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", [None, "invalid", {"entry_id": 12}])
async def test_malformed_entry_counts_as_a_failed_chain(backend, tmp_path, signing, entry):  # noqa: F811
    arm, store = backend
    namespace, _, _ = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    bundle = tmp_path / "bundle"
    _rewrite(bundle, compiled_state.AUDIT_SIDECAR, lambda row: row.update(entries=[entry]))
    report = await _restore(store, bundle, accept_unattested_compiled=True)
    assert report["compiled_audit_chains_failed"] == report["compiled_records_unverified"] == 1, arm
    assert "compiled_records_restored" not in report and (await _stored(store, namespace))[0] is None


@pytest.mark.asyncio
async def test_restore_refuses_records_it_cannot_verify(backend, tmp_path, signing):  # noqa: F811
    arm, store = backend
    namespace, source, _manifest = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    bundle = tmp_path / "bundle"

    # The record no longer matches what its history signed.
    shutil.copytree(bundle, tmp_path / "edited")
    _rewrite(
        tmp_path / "edited", compiled_state.RECORDS_SIDECAR, lambda row: row["record"].update(content_hash="e" * 64)
    )
    report = await _restore(store, tmp_path / "edited", accept_unattested_compiled=True)
    assert report["compiled_records_unverified"] == 1 and "compiled_records_restored" not in report, arm

    # The record's text was changed; its content hash and history were not.
    shutil.copytree(bundle, tmp_path / "text")
    _rewrite(tmp_path / "text", compiled_state.RECORDS_SIDECAR, lambda row: row["record"].update(body="other text"))
    report = await _restore(store, tmp_path / "text")
    assert report["compiled_records_content_unmatched"] == 1 and "compiled_records_restored" not in report, arm
    shutil.copytree(bundle, tmp_path / "claim")
    _rewrite(
        tmp_path / "claim", compiled_state.RECORDS_SIDECAR, lambda row: row["claims"][0].update(claim_text="other")
    )
    report = await _restore(store, tmp_path / "claim")
    assert report["compiled_records_content_unmatched"] == 1 and "compiled_records_restored" not in report, arm

    # A stored payload was altered.
    shutil.copytree(bundle, tmp_path / "payload")
    _rewrite(
        tmp_path / "payload",
        compiled_state.AUDIT_SIDECAR,
        lambda row: row["entries"][-1].update(payload=row["entries"][-1]["payload"].replace("compiled", "adjusted")),
    )
    report = await _restore(store, tmp_path / "payload", accept_unattested_compiled=True)
    assert report["compiled_audit_chains_failed"] == 1 and "compiled_records_restored" not in report

    # An entry was removed from the middle of the history.
    shutil.copytree(bundle, tmp_path / "gap")
    _rewrite(
        tmp_path / "gap",
        compiled_state.AUDIT_SIDECAR,
        lambda row: row["entries"].append(dict(row["entries"][0])),
    )
    report = await _restore(store, tmp_path / "gap", accept_unattested_compiled=True)
    assert report["compiled_audit_chains_failed"] == 1 and "compiled_records_restored" not in report

    # History signed under another deployment's key.
    signing("b")
    report = await _restore(store, bundle)
    assert report["compiled_records_unattested"] == 1 and "compiled_records_restored" not in report
    # No history at all.
    shutil.copytree(bundle, tmp_path / "bare")
    (tmp_path / "bare" / "_sidecars" / compiled_state.AUDIT_SIDECAR).unlink()
    manifest_path = tmp_path / "bare" / "mif-manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    del manifest["sidecars"]["compiled_audit"]
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    signing("a")
    report = await _restore(store, tmp_path / "bare")
    assert report["compiled_records_unattested"] == 1 and "compiled_records_restored" not in report
    assert (await _stored(store, namespace))[0] is None

    # The operator may accept an unattested record explicitly.
    signing("b")
    report = await _restore(store, bundle, accept_unattested_compiled=True)
    assert report["compiled_records_restored"] == 1, arm


@pytest.mark.asyncio
async def test_restore_needs_every_cited_memory_to_be_live(backend, tmp_path, signing):  # noqa: F811
    arm, store = backend
    namespace, source, _manifest = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    async with store.transactional() as tx:
        await store.memories.delete_memory(tx, source, visibility=ROOT, requested_by="root")
    report = await _restore(store, tmp_path / "bundle")
    assert report["compiled_records_sources_missing"] == 1 and "compiled_records_restored" not in report, arm
    assert (await _stored(store, namespace))[0] is None


@pytest.mark.asyncio
async def test_exported_history_stops_at_the_exported_record(backend, tmp_path, signing, monkeypatch):  # noqa: F811
    """A record rewritten while the export runs: the bundle keeps the record
    it read and the history up to that state, and the pair still verifies."""
    arm, store = backend
    namespace, source, _manifest = await _seed(store, tmp_path, "first")
    real = compiled_state.export_compiled_audit

    async def rewrite_then_export(backend_, sidecar_dir):
        async with store.transactional() as tx:
            await store.pinakes_records.replace_record(
                tx, **_record(namespace, source, version="d", expected_revision=2)
            )
        return await real(backend_, sidecar_dir)

    monkeypatch.setattr(compiled_state, "export_compiled_audit", rewrite_then_export)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", namespace=namespace, mode="full")
    (line,) = _lines(tmp_path / "bundle", compiled_state.RECORDS_SIDECAR)
    (chain,) = _lines(tmp_path / "bundle", compiled_state.AUDIT_SIDECAR)
    assert line["record"]["content_hash"] == _hash(namespace, source, "b") and line["record"]["revision"] == 2, arm
    assert [entry["op"] for entry in chain["entries"]] == ["create", "update"]
    ok, _signer, newest = compiled_state.verify_chain(chain["entries"], chain["key"])
    assert ok and newest["content_hash"] == _hash(namespace, source, "b")


def _edit_manifest(bundle, change) -> None:
    path = bundle / "mif-manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    change(manifest)
    path.write_text(json.dumps(manifest), encoding="utf-8")


@pytest.mark.asyncio
async def test_history_applies_to_its_own_record_only(backend, tmp_path, signing):  # noqa: F811
    """The signed payload names the namespace, slug and revision it is about."""
    arm, store = backend
    namespace, _source, _manifest = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    head, tail = SLUG.split("/")

    def moved(row):
        row["record"].update(namespace=f"{namespace}/{head}", slug=tail)

    shutil.copytree(tmp_path / "bundle", tmp_path / "moved")
    _rewrite(tmp_path / "moved", compiled_state.RECORDS_SIDECAR, moved)
    report = await _restore(store, tmp_path / "moved")
    assert "compiled_records_restored" not in report, (arm, report)
    async with store.transactional() as tx:
        assert await store.pinakes_records.get_record(tx, namespace=f"{namespace}/{head}", slug=tail) is None

    shutil.copytree(tmp_path / "bundle", tmp_path / "revision")
    _rewrite(tmp_path / "revision", compiled_state.RECORDS_SIDECAR, lambda row: row["record"].update(revision=1))
    report = await _restore(store, tmp_path / "revision")
    assert report["compiled_records_unverified"] == 1 and "compiled_records_restored" not in report, arm


def test_history_keys_keep_namespace_and_slug_apart():
    key = compiled_state.chain_key
    assert key("team", "guides/onboarding") != key("team/guides", "onboarding")
    assert key("team%2Fguides", "onboarding") != key("team/guides", "onboarding")
    assert key("team", "plain") == "pinakes/team/plain"


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["removed", "duplicated", "hash", "version"])
async def test_restore_needs_the_recorded_sources(backend, tmp_path, signing, change):  # noqa: F811
    arm, store = backend
    namespace, _source, _manifest = await _seed(store, tmp_path)
    await _drop_record(store, namespace)

    def edit(row):
        if change == "removed":
            row["sources"] = []
        elif change == "duplicated":
            row["sources"].append(dict(row["sources"][0]))
        elif change == "hash":
            row["sources"][0]["content_hash"] = "d" * 64
        else:
            row["sources"][0]["source_version"] = 7

    _rewrite(tmp_path / "bundle", compiled_state.RECORDS_SIDECAR, edit)
    report = await _restore(store, tmp_path / "bundle")
    assert "compiled_records_restored" not in report, (arm, report)
    assert (await _stored(store, namespace))[0] is None


@pytest.mark.asyncio
async def test_restore_does_not_serve_a_state_the_history_does_not_state(backend, tmp_path, signing):  # noqa: F811
    arm, store = backend
    namespace, _source, _manifest = await _seed(store, tmp_path)
    (line,) = _lines(tmp_path / "bundle", compiled_state.RECORDS_SIDECAR)
    signed = line["record"]["state"]
    await _drop_record(store, namespace)
    other = "quarantined" if signed != "quarantined" else "published"
    _rewrite(tmp_path / "bundle", compiled_state.RECORDS_SIDECAR, lambda row: row["record"].update(state=other))
    report = await _restore(store, tmp_path / "bundle")
    assert report["compiled_records_restored_unserved"] == 1, (arm, report)
    record, _claims, _sources = await _stored(store, namespace)
    assert record["state"] == compiled_state.UNSERVED_STATE


@pytest.mark.asyncio
async def test_restored_record_stays_stale(backend, tmp_path, signing):  # noqa: F811
    """A record that was stale, or whose source changed, is stale after a restore."""
    arm, store = backend
    namespace, source, _manifest = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    report = await _restore(store, tmp_path / "bundle")
    # The recorded source hash is not the live memory's, so it is not fresh.
    assert report["compiled_records_restored_stale"] == 1, (arm, report)
    record, _claims, sources = await _stored(store, namespace)
    assert record["stale_at"] is not None or record["state"] == "stale"
    async with store.transactional() as tx:
        row = await store.memories.fetch_memory_by_id(tx, source)
    assert sources[0]["source_version"] == row["pinakes_version"]


@pytest.mark.asyncio
@pytest.mark.parametrize("span", ["0-23", ""])
async def test_restore_keeps_claims_in_their_verified_order(backend, tmp_path, signing, span):  # noqa: F811
    arm, store = backend
    tag = uuid.uuid4().hex[:10]
    namespace, source = f"compiled-{tag}", f"src-{tag}"
    await _add(store, source, namespace)
    fields = _record(namespace, source, version="a")
    second = {**fields["claims"][0], "claim_text": "noon is bright", "source_span": span}
    fields["claims"].append(second)
    citation = Citation(
        source_memory_ids=(source,),
        quote="the sky is blue at noon",
        source_span="0-23",
        quote_hash="q" * 64,
        source_hashes=("c" * 64,),
    )
    names = ("subject", "gist", "body", "entities", "valid_from", "valid_until", "confidence", "permission")
    fields["content_hash"] = record_content_hash(
        claims=[
            CompiledClaim(order=0, text="the sky is blue", citation=citation),
            CompiledClaim(order=1, text="noon is bright", citation=replace(citation, source_span=span)),
        ],
        **{name: fields[name] for name in names},
    )
    async with store.transactional() as tx:
        await store.pinakes_records.replace_record(tx, **fields)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", namespace=namespace, mode="full")
    await _drop_record(store, namespace)
    _rewrite(tmp_path / "bundle", compiled_state.RECORDS_SIDECAR, lambda row: row["claims"].reverse())
    assert (await _restore(store, tmp_path / "bundle"))["compiled_records_restored"] == 1, arm
    _record_row, claims, _sources = await _stored(store, namespace)
    assert [claim["claim_text"] for claim in claims] == ["the sky is blue", "noon is bright"]
    assert [claim["source_span"] or "" for claim in claims] == ["0-23", span]

    await _drop_record(store, namespace)
    _rewrite(tmp_path / "bundle", compiled_state.RECORDS_SIDECAR, lambda row: row["claims"][0].update(claim_index=0))
    assert (await _restore(store, tmp_path / "bundle"))["compiled_records_malformed"] == 1, arm


@pytest.mark.asyncio
@pytest.mark.parametrize("mark", ["recorded", "namespace", "metadata"])
async def test_records_compiled_from_vault_memories_follow_the_vault_flags(
    backend,  # noqa: F811
    tmp_path,
    signing,
    mark,
):
    arm, store = backend
    namespace, source, _manifest = await _seed(store, tmp_path)
    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        if mark == "recorded":
            await ops.execute(
                "UPDATE pinakes_record_sources SET vault_state = ? WHERE source_memory_id = ?", "sealed", source
            )
        elif mark == "namespace":
            await ops.execute("UPDATE memories SET namespace = ? WHERE id = ?", "vault", source)
        else:
            await ops.execute("UPDATE memories SET metadata = ? WHERE id = ?", '{"secret_vaulted": true}', source)
    manifest = await charon.export_bundle_from_backend(store, tmp_path / "plain", namespace=namespace, mode="full")
    assert _lines(tmp_path / "plain", compiled_state.RECORDS_SIDECAR) == [], arm
    assert not (tmp_path / "plain" / "_sidecars" / compiled_state.AUDIT_SIDECAR).exists()
    if "compiled_records" in manifest["sidecars"]:
        assert manifest["sidecars"]["compiled_records"]["protected_omitted"] == 1
    await charon.export_bundle_from_backend(
        store, tmp_path / "open", namespace=namespace, mode="full", include_vault=True, redact_vault=False
    )
    assert len(_lines(tmp_path / "open", compiled_state.RECORDS_SIDECAR)) == 1, arm


@pytest.mark.asyncio
async def test_compiled_sidecars_are_private_files(backend, tmp_path, signing):  # noqa: F811
    _arm, store = backend
    old = os.umask(0o022)
    try:
        namespace, _source, _manifest = await _seed(store, tmp_path)
    finally:
        os.umask(old)
    for name in (compiled_state.RECORDS_SIDECAR, compiled_state.AUDIT_SIDECAR):
        assert (tmp_path / "bundle" / "_sidecars" / name).stat().st_mode & 0o077 == 0, name
    linked = tmp_path / "linked"
    linked.mkdir()
    (linked / "elsewhere").mkdir()
    (linked / "_sidecars").symlink_to(linked / "elsewhere", target_is_directory=True)
    with pytest.raises(ValueError, match="link"):
        await compiled_state.export_compiled_records(store, [namespace], linked / "_sidecars")


@pytest.mark.parametrize("tier", ["gist", "body"])
def test_an_empty_text_tier_matches_its_stored_form(tier):
    row = _record("ns", "src", version="a")
    row[tier] = ""
    citation = Citation(("src",), "the sky is blue at noon", "0-23", "q" * 64, ("c" * 64,))
    names = ("subject", "gist", "body", "entities", "valid_from", "valid_until", "confidence", "permission")
    row["content_hash"] = record_content_hash(
        claims=[CompiledClaim(order=0, text="the sky is blue", citation=citation)],
        **{name: row[name] for name in names},
    )
    claims = [{**claim, "claim_index": index} for index, claim in enumerate(row["claims"])]
    line = {"record": {**row, tier: None}, "claims": claims, "sources": row["sources"]}
    assert compiled_state.content_matches(line)
    line["record"][tier] = "other"
    assert not compiled_state.content_matches(line)


@pytest.mark.asyncio
async def test_a_history_without_its_first_entry_is_not_complete(backend, tmp_path, signing):  # noqa: F811
    arm, store = backend
    namespace, _source, _manifest = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    _rewrite(tmp_path / "bundle", compiled_state.AUDIT_SIDECAR, lambda row: row["entries"].pop(0))
    report = await _restore(store, tmp_path / "bundle")
    assert report["compiled_audit_chains_failed"] == 1 and "compiled_records_restored" not in report, (arm, report)

    # The manifest cannot say it for one history of several.
    _edit_manifest(tmp_path / "bundle", lambda manifest: manifest["sidecars"]["compiled_audit"].update(truncated=True))
    report = await _restore(store, tmp_path / "bundle")
    assert report["compiled_audit_chains_failed"] == 1 and "compiled_records_restored" not in report, (arm, report)

    # Declared cut on its own line, it vouches for no more than an absent one.
    _rewrite(tmp_path / "bundle", compiled_state.AUDIT_SIDECAR, lambda row: row.update(truncated=True))
    report = await _restore(store, tmp_path / "bundle")
    assert report["compiled_audit_chains_partial"] == 1 and report["compiled_records_unattested"] == 1, (arm, report)
    assert "compiled_records_restored" not in report and "compiled_audit_chains_verified" not in report
    report = await _restore(store, tmp_path / "bundle", accept_unattested_compiled=True)
    assert report["compiled_records_restored"] == 1 and report["compiled_records_restored_unserved"] == 1, (arm, report)
    assert (await _stored(store, namespace))[0]["state"] == compiled_state.UNSERVED_STATE


class _Histories:
    """An audit chain and its payloads, as the export reads them."""

    def __init__(self, histories: dict[str, list[dict]]) -> None:
        self.audit_chain = self
        self._rows: dict[bytes, dict] = {}
        self._newest: dict[bytes, dict] = {}
        for number, (key, payloads) in enumerate(histories.items()):
            previous = None
            for position, payload in enumerate(payloads):
                row = {"entry_id": bytes([number, position]), "prev_entry_id": previous, "payload": json.dumps(payload)}
                previous = row["entry_id"]
                self._rows[previous] = self._newest[memory_id_audit_key(key)] = row

    @contextlib.asynccontextmanager
    async def transactional(self):
        yield None

    async def get_latest_audit_entry(self, _tx, key):
        return self._newest.get(key)

    async def get_audit_entry_by_id(self, _tx, entry_id):
        return self._rows.get(entry_id)

    async def fetch_audit_payload(self, _tx, entry_id):
        return self._rows[bytes.fromhex(entry_id)]["payload"]


@pytest.mark.asyncio
@pytest.mark.parametrize("position", [0, 1])
async def test_a_shared_history_is_not_exported_with_either_record(position):
    """The older key form can hold two records; no entry of the other one travels."""

    def payload(namespace, slug, revision):
        return {
            "event": next(iter(compiled_state._WRITE_EVENTS)),
            "namespace": namespace,
            "slug": slug,
            "revision": revision,
            "content_hash": "a" * 64,
        }

    own, other = payload("team", "guides/start", 2), payload("team/guides", "start", 1)
    entries = [payload("team", "guides/start", 1), own]
    record = {name: own[name] for name in ("namespace", "slug", "revision", "content_hash")}
    key = "pinakes/team/guides/start"
    whole = _Histories({key: entries})
    exported, _cut = await compiled_state._chain_entries(whole, whole, key, record)
    assert len(exported) == 2
    entries[position:position] = [other]
    mixed = _Histories({key: entries})
    exported, _cut = await compiled_state._chain_entries(mixed, mixed, key, record)
    assert exported == []


@pytest.mark.asyncio
async def test_unmatched_content_takes_nothing_from_its_history(backend, tmp_path, signing):  # noqa: F811
    arm, store = backend
    namespace, _source, _manifest = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    (line,) = _lines(tmp_path / "bundle", compiled_state.RECORDS_SIDECAR)
    _rewrite(tmp_path / "bundle", compiled_state.RECORDS_SIDECAR, lambda row: row["record"].update(body="other text"))
    report = await _restore(store, tmp_path / "bundle", accept_unattested_compiled=True)
    assert report["compiled_records_restored_unserved"] == 1, (arm, report)
    record, _claims, _sources = await _stored(store, namespace)
    assert record["state"] == compiled_state.UNSERVED_STATE and record["body"] == "other text"
    assert record["content_hash"] != line["record"]["content_hash"]


@pytest.mark.asyncio
async def test_a_restored_stale_record_is_not_served(backend, tmp_path, signing):  # noqa: F811
    from mnemos.domain.pinakes.tiered_read import SERVABLE_STATES

    arm, store = backend
    namespace, _source, _manifest = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    report = await _restore(store, tmp_path / "bundle")
    assert report["compiled_records_restored_stale"] == 1, (arm, report)
    assert (await _stored(store, namespace))[0]["state"] not in SERVABLE_STATES


@pytest.mark.asyncio
@pytest.mark.parametrize("snapshot", ["fresh", "legacy", "absent", "cleared", "invalid"])
async def test_restore_checks_freshness_with_unchanged_sources(backend, tmp_path, signing, snapshot):  # noqa: F811
    from mnemos.persistence.pinakes_source_impact import source_snapshot

    arm, store = backend
    tag = uuid.uuid4().hex[:10]
    namespace, source = f"compiled-{tag}", f"src-{tag}"
    await _add(store, source, namespace)
    async with store.transactional() as tx:
        version, digest, permission, vault_state = source_snapshot(await store.memories.fetch_memory_by_id(tx, source))
    fields = _record(namespace, source, version="a")
    stated = {name: fields[name] for name in ("subject", "gist", "body", "entities", "confidence", "permission")}
    claim = fields["claims"][0]
    claim["source_hashes"] = [digest]
    citation = Citation((source,), claim["quote"], claim["source_span"], claim["quote_hash"], (digest,))
    fields["content_hash"] = record_content_hash(
        claims=[CompiledClaim(order=0, text=claim["claim_text"], citation=citation)],
        valid_from=None,
        valid_until=None,
        **stated,
    )
    fields["sources"] = [
        {
            "source_memory_id": source,
            "source_version": version,
            "content_hash": digest,
            "permission": permission,
            "vault_state": vault_state,
        }
    ]
    async with store.transactional() as tx:
        await store.pinakes_records.replace_record(tx, **fields, state="published")
        if snapshot in ("absent", "cleared"):
            await store.pinakes_records.mark_records_stale_for_sources(tx, source_memory_ids=[source])
    root = tmp_path / "bundle"
    await charon.export_bundle_from_backend(store, root, namespace=namespace, mode="full")
    await _drop_record(store, namespace)
    if snapshot == "absent":
        _rewrite(root, compiled_state.RECORDS_SIDECAR, lambda line: line["record"].pop("stale_at"))
    elif snapshot == "cleared":
        _rewrite(root, compiled_state.RECORDS_SIDECAR, lambda line: line["record"].update(stale_at=None))
    elif snapshot == "legacy":
        _rewrite(root, compiled_state.RECORDS_SIDECAR, lambda line: line.pop("freshness_signature"))
    elif snapshot == "invalid":
        _rewrite(root, compiled_state.RECORDS_SIDECAR, lambda line: line.update(freshness_signature="0" * 128))
    packed = tmp_path / "snapshot.corpus.json"
    pack_container(root, packed)
    report = await _restore(store, packed)
    assert report["compiled_records_restored"] == 1, (arm, report)
    assert report.get("compiled_records_restored_stale", 0) == int(snapshot != "fresh"), (arm, report)
    assert (await _stored(store, namespace))[0]["state"] == ("published" if snapshot == "fresh" else "stale")
    if snapshot == "fresh":
        from mnemos.domain.pinakes.tiered_read import read_compiled_records

        assert (await read_compiled_records(store, namespace=namespace))["items"]
        async with store.transactional() as tx:
            assert await store.memories.delete_memory(tx, source, visibility=ROOT)
        assert not (await read_compiled_records(store, namespace=namespace))["items"]


async def _sql(store, sql: str, *args) -> None:
    async with store.transactional() as tx:
        await _Ops(tx, transaction_dialect(tx)).execute(sql, *args)


@pytest.mark.asyncio
@pytest.mark.parametrize("marking", ["namespace", "metadata"])
async def test_records_over_vault_memories_travel_with_the_vault_only(backend, tmp_path, signing, marking):  # noqa: F811
    arm, store = backend
    namespace, source, _manifest = await _seed(store, tmp_path)
    if marking == "namespace":
        await _sql(store, "UPDATE memories SET namespace = 'vault' WHERE id = ?", source)
    else:
        await _sql(store, "UPDATE memories SET metadata = ? WHERE id = ?", '{"secret_vaulted": true}', source)
    # Another memory keeps the namespace among the exported ones.
    await _add(store, f"{source}-open", namespace)
    manifest = await charon.export_bundle_from_backend(store, tmp_path / "open", mode="full")
    assert SLUG not in "".join(
        path.read_text(encoding="utf-8") for path in (tmp_path / "open" / "_sidecars").glob("compiled_*")
    ), arm
    assert manifest["sidecars"]["compiled_records"]["protected_omitted"] == 1

    complete = {"include_vault": True, "redact_vault": False}
    await charon.export_bundle_from_backend(store, tmp_path / "whole", mode="full", **complete)
    await _drop_record(store, namespace)
    report = await _restore(store, tmp_path / "whole")
    assert "compiled_records_restored" not in report, (arm, report)
    # With the vault asked for, records that cite it are restored too.
    # A target that never held the source: rows gone, and no deletion record.
    for table, column in (
        ("memory_branches", "memory_id"),
        ("memory_versions", "memory_id"),
        ("memories", "id"),
        ("memory_versions", "memory_id"),
        ("deletion_log", "memory_id"),
    ):
        await _sql(store, f"DELETE FROM {table} WHERE {column} = ?", source)
    report = await _restore(store, tmp_path / "whole", redact_vault=False)
    assert report.get("compiled_records_restored") == 1, (arm, report)
    _record_row, _claims, sources = await _stored(store, namespace)
    assert compiled_state._served(sources[0]["vault_state"]) is False


@pytest.mark.asyncio
async def test_a_vault_marker_wins_over_an_open_state_field(backend, tmp_path, signing):  # noqa: F811
    from mnemos.domain.pinakes.tiered_read import SERVABLE_STATES

    arm, store = backend
    namespace, source, _manifest = await _seed(store, tmp_path)
    both = json.dumps({"secret_vaulted": True, "vault_state": "open"})
    await _sql(store, "UPDATE memories SET metadata = ? WHERE id = ?", both, source)
    complete = {"include_vault": True, "redact_vault": False}
    await charon.export_bundle_from_backend(store, tmp_path / "whole", mode="full", **complete)
    await _drop_record(store, namespace)
    report = await _restore(store, tmp_path / "whole", redact_vault=False)
    assert (report["compiled_records_restored"], report["compiled_records_restored_stale"]) == (1, 1), (arm, report)
    record, _claims, sources = await _stored(store, namespace)
    assert sources[0]["vault_state"] == "sealed" and record["state"] not in SERVABLE_STATES, arm


@pytest.mark.asyncio
async def test_restore_needs_the_signed_compiler_version(backend, tmp_path, signing):  # noqa: F811
    arm, store = backend
    namespace, _source, _manifest = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    _rewrite(
        tmp_path / "bundle", compiled_state.RECORDS_SIDECAR, lambda row: row["record"].update(compiler_version="other")
    )
    report = await _restore(store, tmp_path / "bundle", accept_unattested_compiled=True)
    assert report["compiled_records_unverified"] == 1 and "compiled_records_restored" not in report, arm


@pytest.mark.asyncio
@pytest.mark.parametrize("vault_state", ["sealed", ""])
async def test_a_source_recorded_as_sealed_stays_sealed(backend, tmp_path, signing, vault_state):  # noqa: F811
    arm, store = backend
    tag = uuid.uuid4().hex[:10]
    namespace, source = f"compiled-{tag}", f"src-{tag}"
    await _add(store, source, namespace)
    fields = _record(namespace, source, version="a")
    fields["sources"][0]["vault_state"] = vault_state
    async with store.transactional() as tx:
        await store.pinakes_records.replace_record(tx, **fields)
    assert (await _stored(store, namespace))[2][0]["vault_state"] == "sealed"
    assert fields["sources"][0]["vault_state"] == vault_state
    complete = {"include_vault": True, "redact_vault": False}
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full", **complete)
    await _drop_record(store, namespace)
    report = await _restore(store, tmp_path / "bundle")
    assert report["compiled_records_sources_protected"] == 1 and "compiled_records_restored" not in report, (
        arm,
        report,
    )
    report = await _restore(store, tmp_path / "bundle", redact_vault=False)
    assert report["compiled_records_restored"] == 1, (arm, report)
    assert (await _stored(store, namespace))[2][0]["vault_state"] == "sealed"


@pytest.mark.parametrize("original, stored", [("", None), (None, "")])
def test_mixed_citation_locations_keep_the_populated_span(original, stored):
    fields = _record("team", "source", version="a")
    claims = fields.pop("claims")
    claims[0]["claim_index"] = 0
    claims.append({**claims[0], "claim_index": 1, "claim_text": "noon is bright", "source_span": original})
    line = {"record": fields, "claims": claims}
    fields["content_hash"] = compiled_state.content_digest(line)
    claims[1]["source_span"] = stored
    assert compiled_state.content_matches(line)
    claims[0]["source_span"] = "1-23"
    assert not compiled_state.content_matches(line)


@pytest.mark.asyncio
@pytest.mark.parametrize("span", [False, 0, []])
async def test_a_citation_span_is_text_or_absent(backend, tmp_path, signing, span):  # noqa: F811
    arm, store = backend
    tag = uuid.uuid4().hex[:10]
    namespace, source = f"compiled-{tag}", f"src-{tag}"
    await _add(store, source, namespace)
    fields = _record(namespace, source, version="a")
    stated = {name: fields[name] for name in ("subject", "gist", "body", "entities", "confidence", "permission")}
    claim = fields["claims"][0]
    claim["source_span"] = None
    citation = Citation((source,), claim["quote"], None, claim["quote_hash"], tuple(claim["source_hashes"]))
    fields["content_hash"] = record_content_hash(
        claims=[CompiledClaim(order=0, text=claim["claim_text"], citation=citation)],
        valid_from=None,
        valid_until=None,
        **stated,
    )
    async with store.transactional() as tx:
        await store.pinakes_records.replace_record(tx, **fields)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", namespace=namespace, mode="full")
    await _drop_record(store, namespace)
    shutil.copytree(tmp_path / "bundle", tmp_path / "changed")
    _rewrite(
        tmp_path / "changed",
        compiled_state.RECORDS_SIDECAR,
        lambda row: row["claims"][0].update(source_span=span),
    )
    report = await _restore(store, tmp_path / "changed", accept_unattested_compiled=True)
    assert report["compiled_records_malformed"] == 1 and "compiled_records_restored" not in report, (arm, report)
    report = await _restore(store, tmp_path / "bundle")
    assert report["compiled_records_restored"] == 1, (arm, report)


@pytest.mark.asyncio
@pytest.mark.parametrize("hashed", ["2026-01-01T00:00:00+00:00", "2026-01-01T00:00:00"])
async def test_a_validity_time_is_verified_as_one_instant(backend, tmp_path, signing, hashed):  # noqa: F811
    arm, store = backend
    tag = uuid.uuid4().hex[:10]
    namespace, source = f"compiled-{tag}", f"src-{tag}"
    await _add(store, source, namespace)
    fields = _record(namespace, source, version="a")
    moment = datetime(2026, 1, 1, tzinfo=timezone.utc)
    stated = {name: fields[name] for name in ("subject", "gist", "body", "entities", "confidence", "permission")}
    claim = fields["claims"][0]
    citation = Citation(
        (source,), claim["quote"], claim["source_span"], claim["quote_hash"], tuple(claim["source_hashes"])
    )
    fields.update(
        valid_from=moment,
        content_hash=record_content_hash(
            claims=[CompiledClaim(order=0, text=claim["claim_text"], citation=citation)],
            valid_from=hashed,
            valid_until=None,
            **stated,
        ),
    )
    async with store.transactional() as tx:
        await store.pinakes_records.replace_record(tx, **fields)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", namespace=namespace, mode="full")
    await _drop_record(store, namespace)
    shutil.copytree(tmp_path / "bundle", tmp_path / "moved")
    _rewrite(
        tmp_path / "moved",
        compiled_state.RECORDS_SIDECAR,
        lambda row: row["record"].update(valid_from="2026-01-01T00:00:00+05:00"),
    )
    report = await _restore(store, tmp_path / "moved")
    assert report["compiled_records_content_unmatched"] == 1 and "compiled_records_restored" not in report, (
        arm,
        report,
    )
    report = await _restore(store, tmp_path / "bundle")
    assert report["compiled_records_restored"] == 1, (arm, report)


@pytest.mark.asyncio
@pytest.mark.parametrize("revision", [None, 1])
async def test_db2_signs_the_state_it_writes(monkeypatch, revision):
    """Db2 has no live arm here; the write itself is replaced, not its payload."""
    from mnemos.persistence.db2_pinakes_records import Db2CompiledRecordRepository

    signed = {}
    repo = Db2CompiledRecordRepository()

    async def nothing(*_args, **_options):
        return True

    async def stored(*_args, **_options):
        return revision

    async def row(*_args, **_options):
        return {"content_hash": "0" * 64, "stale_at": None}

    async def sign(_tx, **options):
        signed.update(options)

    for name in ("_insert_first_record", "_update_record", "_delete_children", "_insert_claims", "_insert_sources"):
        monkeypatch.setattr(repo, name, nothing)
    monkeypatch.setattr(repo, "get_revision", stored)
    monkeypatch.setattr(repo, "get_record", row)
    monkeypatch.setattr(repo, "_append_mutation_audit", sign)
    fields = _record("team", "mem_a", version="a", expected_revision=revision)
    await repo.replace_record(None, **fields, state="quarantined")
    assert signed["state"] == "quarantined"


@pytest.mark.asyncio
@pytest.mark.parametrize("statement", ["protected", "removed", "changed", "undeclared"])
async def test_export_time_vault_state_follows_a_compiled_only_source(
    backend, tmp_path, signing, statement  # noqa: F811
):
    _, store = backend
    namespace, source, _ = await _seed(store, tmp_path)
    await _sql(store, "UPDATE memories SET namespace = 'vault' WHERE id = ?", source)
    root = tmp_path / "mixed"
    await charon.export_bundle_from_backend(
        store, root, mode="full", namespace=namespace, include_vault=True, redact_vault=False
    )
    assert not _lines(root, charon.MEMORIES_SIDECAR)
    (line,) = _lines(root, compiled_state.RECORDS_SIDECAR)
    assert line["protected_source_ids"] == [source]
    if statement in ("removed", "undeclared"):
        _rewrite(root, compiled_state.RECORDS_SIDECAR, lambda row: row.pop("protected_source_ids"))
        if statement == "undeclared":
            _edit_manifest(root, lambda manifest: manifest.update(vault_included=False, vault_redacted=True))
    elif statement == "changed":
        _rewrite(root, compiled_state.RECORDS_SIDECAR, lambda row: row.update(protected_source_ids=[]))
    await _drop_record(store, namespace)
    await _sql(store, "UPDATE memories SET namespace = ? WHERE id = ?", namespace, source)
    report = await _restore(store, root)
    assert report["compiled_records_sources_protected"] == 1
    assert (await _stored(store, namespace))[0] is None
    if statement == "protected":
        assert (await _restore(store, root, redact_vault=False))["compiled_records_restored"] == 1
        assert (await _stored(store, namespace))[2][0]["vault_state"] == "sealed"


@pytest.mark.asyncio
async def test_restore_verifies_the_stored_compiled_fields(backend, tmp_path, signing, monkeypatch):  # noqa: F811
    _, store = backend
    namespace, _, _ = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    replace_record = store.pinakes_records.replace_record

    async def narrower_column(tx, **fields):
        fields["subject"] = fields["subject"][:5]
        return await replace_record(tx, **fields)

    monkeypatch.setattr(store.pinakes_records, "replace_record", narrower_column)
    with pytest.raises(charon.BundleImportConflict, match="preserve the verified compiled record"):
        await _restore(store, tmp_path / "bundle")
    assert (await _stored(store, namespace))[0] is None


@pytest.mark.parametrize(
    "section, field, value",
    [
        ("record", "confidence", 10**400),
        ("record", "confidence", 2),
        ("record", "compiler_version", []),
        ("claims", "claim_text", ""),
        ("claims", "source_hashes", [False]),
        ("sources", "source_memory_id", ""),
        ("sources", "source_version", 1.5),
        ("sources", "vault_state", {}),
        ("sources", "content_hash", []),
    ],
)
def test_compiled_restore_requires_storable_fields(section, field, value):
    fields = _record("team", "src", version="a")
    line = {"claims": fields.pop("claims"), "sources": fields.pop("sources"), "record": fields}
    line["claims"][0]["claim_index"] = 0
    line["record"]["state"] = "published"
    assert compiled_state.bundle_source_ids([line]) == {"src"}
    target = line[section] if section == "record" else line[section][0]
    target[field] = value
    assert compiled_state.bundle_source_ids([line]) == set()


@pytest.mark.asyncio
async def test_a_record_has_one_history(backend, tmp_path, signing):  # noqa: F811
    _, store = backend
    namespace, _, _ = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    root = tmp_path / "bundle"
    path = root / charon.SIDECAR_DIR / compiled_state.AUDIT_SIDECAR
    path.write_text(path.read_text() * 2)
    _edit_manifest(root, lambda manifest: manifest["sidecars"]["compiled_audit"].update(count=2))
    report = await _restore(store, root, accept_unattested_compiled=True)
    assert report["compiled_audit_chains_failed"] == 1
    assert (await _stored(store, namespace))[0] is None


@pytest.mark.asyncio
async def test_history_walk_counts_entries_after_the_snapshot(monkeypatch):
    key = compiled_state.chain_key("team", "guide")
    record = {"namespace": "team", "slug": "guide", "revision": 1, "content_hash": "a" * 64}
    payload = {**record, "event": next(iter(compiled_state._WRITE_EVENTS))}
    history = _Histories({key: [payload, {**payload, "revision": 2}, {**payload, "revision": 3}]})
    monkeypatch.setattr(compiled_state, "MAX_CHAIN_ENTRIES", 2)
    assert await compiled_state._chain_entries(history, history, key, record) == ([], True)


def test_verified_history_keeps_one_namespace_and_slug(monkeypatch):
    """Only the payload names vary in these linked entries."""
    import hashlib

    from mnemos.audit import route_helper, writer

    key = compiled_state.chain_key("team", "reports/guide")
    monkeypatch.setattr(route_helper, "verified_audit_entry_from_row", lambda row: row)
    monkeypatch.setattr(writer, "latest_hash", lambda row, signature: b"link")

    def entry(namespace, slug, number):
        payload = json.dumps({"namespace": namespace, "slug": slug})
        return {
            "op": "create" if number == 1 else "update",
            "writer_id": "writer",
            "signed_at": "2026-01-01T00:00:00Z",
            "memory_id": memory_id_audit_key(key).hex(),
            "entry_id": f"{number:02x}",
            "prev_entry_id": None if number == 1 else "01",
            "prev_entry_hash": None if number == 1 else b"link".hex(),
            "payload": payload,
            "payload_hash": hashlib.sha256(payload.encode()).hexdigest(),
            "writer_pubkey": "01",
            "signature": "02",
        }

    current = entry("team", "reports/guide", 2)
    assert compiled_state.verify_chain([entry("team", "reports/guide", 1), current], key)[0]
    assert not compiled_state.verify_chain([entry("team/reports", "guide", 1), current], key)[0]
