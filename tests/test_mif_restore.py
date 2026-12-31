"""What a full bundle carries from one store to another."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
import pytest_asyncio

from mnemos.persistence.sqlite import SqliteBackend
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.portability import charon, mif

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)


@pytest_asyncio.fixture
async def stores(tmp_path):
    opened = []
    for name in ("source.db", "target.db"):
        store = SqliteBackend(tmp_path / name, SimpleNamespace())
        await store.open()
        opened.append(store)
    yield opened
    for store in opened:
        await store.close()


async def _add(store, memory_id: str, content: str) -> None:
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=content,
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace="work",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=content,
            created=None,
            updated=None,
        )


async def _get(store, memory_id: str):
    async with store.transactional() as tx:
        return await store.memories.get_memory(tx, memory_id, visibility=ROOT, include_archived=True)


def _concepts(root):
    return {path.name: path.read_text(encoding="utf-8") for path in root.rglob("*.md") if path.parent != root}


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["shareable", "full"])
async def test_replacement_survives_as_a_relationship(stores, tmp_path, mode):
    source, target = stores
    await _add(source, "mem_old", "old policy")
    await _add(source, "mem_new", "new policy")
    async with source.transactional() as tx:
        await source.memories.supersede_memory(tx, "mem_old", "mem_new", "revised", "root", visibility=ROOT)

    out = tmp_path / "bundle"
    await charon.export_bundle_from_backend(source, out, mode=mode)
    text = "".join(_concepts(out).values())
    assert "supersedes" in text and "## Relationships" in text
    assert ("alice" in text) == (mode == "full")

    await charon.import_bundle_to_backend(target, out, preserve_owner=mode == "full", owner_id="bob")
    async with target.transactional() as tx:
        rows = await target.memories.fetch_memory_export(
            tx,
            effective_owner=None,
            effective_ns=None,
            category=None,
            limit=10,
            offset=0,
            include_secrets=True,
        )
    by_content = {row["content"].strip().split("\n")[0]: row for row in rows}
    assert by_content["old policy"]["consolidated_into"] == by_content["new policy"]["id"]


@pytest.mark.asyncio
async def test_history_tags_and_deletions_restore(stores, tmp_path):
    source, target = stores
    await _add(source, "mem_keep", "first wording")
    await _add(source, "mem_gone", "removed later")
    async with source.transactional() as tx:
        await source.memories.update_memory(tx, "mem_keep", visibility=ROOT, fields={"content": "second wording"})
        await source.memories.replace_memory_tags(tx, "mem_keep", ["gateway", "policy"])
    async with source.transactional() as tx:
        await source.memories.delete_memory(tx, "mem_gone", visibility=ROOT, requested_by="root")

    out = tmp_path / "bundle"
    await charon.export_bundle_from_backend(source, out, mode="full", include_history=True)
    report = await charon.import_bundle_to_backend(target, out, preserve_owner=True)
    assert report["memory_versions_inserted"] == 2
    await charon.export_bundle_from_backend(target, tmp_path / "again", mode="full", include_history=True)

    assert _concepts(out) == _concepts(tmp_path / "again")
    for name in ("memory_versions.jsonl", "memory_branches.jsonl", "tombstones.jsonl"):
        first = next(out.rglob(name)).read_text(encoding="utf-8")
        assert first
        assert first == next((tmp_path / "again").rglob(name)).read_text(encoding="utf-8"), name
    assert "removed later" not in "".join(p.read_text(encoding="utf-8") for p in out.rglob("*") if p.is_file())
    assert await _get(target, "mem_gone") is None

    repeat = await charon.import_bundle_to_backend(target, out, preserve_owner=True)
    assert repeat["memories_inserted"] == 0 and repeat["memory_versions_inserted"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("verbatim", [None, ""])
async def test_full_restore_keeps_the_verbatim_value_on_main(stores, tmp_path, verbatim):
    source, target = stores
    await _add(source, "mem_keep", "wording")
    async with source.transactional() as tx:
        await tx.conn.execute("UPDATE memories SET verbatim_content = ?", (verbatim,))
        await tx.conn.execute(
            "UPDATE memory_versions SET verbatim_content = ?, metadata = ?",
            (verbatim, '{"commit_message":"initial"}'),
        )
    out = tmp_path / "bundle"
    await charon.export_bundle_from_backend(source, out, mode="full", include_history=True)
    await charon.import_bundle_to_backend(target, out, preserve_owner=True)
    async with target.transactional() as tx:
        head = await target.memory_branches.lock_memory_branch_head(tx, memory_id="mem_keep", name="main")
        assert await charon._head_matches_memory(target, tx, "mem_keep", head)
        assert (await target.memories.fetch_memory_by_id(tx, "mem_keep"))["verbatim_content"] == verbatim
        await tx.conn.execute("UPDATE memory_versions SET verbatim_content = 'wording'")
    repeat = await charon.import_bundle_to_backend(target, out, preserve_owner=True)
    assert repeat["memory_versions_conflicting"] == 1


@pytest.mark.asyncio
async def test_full_restore_checks_the_stored_main_before_accepting_it(stores, tmp_path):
    from tests.test_portability_fixes_r3_cross_backend import _rewrite

    source, target = stores
    await _add(source, "mem_keep", "wording")
    out = tmp_path / "bundle"
    await charon.export_bundle_from_backend(source, out, mode="full", include_history=True)
    # Change the head in the artifact after export, so the mismatch has no declared cut.
    _rewrite(out, charon.MEMORY_VERSIONS_SIDECAR, lambda row: row.update(verbatim_content=None))
    with pytest.raises(charon.BundleImportConflict, match="main head"):
        await charon.import_bundle_to_backend(target, out, preserve_owner=True)
    assert await _get(target, "mem_keep") is None


@pytest.mark.asyncio
async def test_unnumbered_head_keeps_earlier_history_and_the_live_row(stores, tmp_path):
    from tests.test_portability_fixes_r3_cross_backend import _rewrite

    source, target = stores
    await _add(source, "mem_keep", "earlier")
    async with source.transactional() as tx:
        await source.memories.update_memory(tx, "mem_keep", visibility=ROOT, fields={"content": "current"})
    out = tmp_path / "bundle"
    await charon.export_bundle_from_backend(source, out, mode="full", include_history=True)

    def without_number(row):
        if row["version_num"] == 2:
            row["version_num"] = ""

    _rewrite(out, charon.MEMORY_VERSIONS_SIDECAR, without_number)
    report = await charon.import_bundle_to_backend(target, out, preserve_owner=True)
    assert report["unnumbered_versions_skipped"] == 1
    async with target.transactional() as tx:
        head = await target.memory_branches.lock_memory_branch_head(tx, memory_id="mem_keep", name="main")
        assert await charon._head_matches_memory(target, tx, "mem_keep", head)
        rows = await tx.conn.execute("SELECT content FROM memory_versions ORDER BY version_num")
        assert [row["content"] for row in await rows.fetchall()] == ["earlier", "current"]


@pytest.mark.asyncio
async def test_history_is_written_only_on_request(stores, tmp_path):
    source, target = stores
    await _add(source, "mem_keep", "first wording")
    out = tmp_path / "bundle"
    await charon.export_bundle_from_backend(source, out, mode="full")
    assert not list(out.rglob("memory_versions.jsonl"))
    await charon.import_bundle_to_backend(target, out, preserve_owner=True)
    async with target.transactional() as tx:
        sql = "SELECT COUNT(*) AS n FROM memory_versions WHERE memory_id = ?"
        cursor = await tx.conn.execute(sql, ("mem_keep",))
        assert (await cursor.fetchone())["n"] == 1


@pytest.mark.asyncio
async def test_edited_body_drops_data_derived_from_old_text(stores, tmp_path):
    source, target = stores
    await _add(source, "mem_keep", "first wording")
    out = tmp_path / "bundle"
    await charon.export_bundle_from_backend(source, out, mode="full", include_history=True)
    concept = next(path for path in out.rglob("*.md") if path.parent != out)
    concept.write_text(concept.read_text(encoding="utf-8").replace("first wording", "edited"), encoding="utf-8")
    await charon.import_bundle_to_backend(target, out, preserve_owner=True)
    row = await _get(target, "mem_keep")
    assert row["content"].strip() == "edited"
    assert row["verbatim_content"].strip() == "edited"
    async with target.transactional() as tx:
        head = await target.memory_branches.lock_memory_branch_head(tx, memory_id="mem_keep", name="main")
        assert await charon._head_matches_memory(target, tx, "mem_keep", head)
        rows = await tx.conn.execute("SELECT content FROM memory_versions ORDER BY version_num")
        assert [entry["content"].strip() for entry in await rows.fetchall()] == ["first wording", "edited"]


async def _only_id(store) -> str:
    async with store.transactional() as tx:
        cursor = await tx.conn.execute("SELECT id FROM memories")
        rows = await cursor.fetchall()
    assert len(rows) == 1
    return rows[0]["id"]


_AUTHORED = """---
id: 0f9d2c31-8b7a-4c5d-9e1f-2a3b4c5d6e7f
type: semantic
created: 2026-01-15T10:30:00Z
namespace: notes
title: Dark Mode
tags: [ui]
aliases: [night mode]
summary: Prefers dark mode.
compressedAt: 2026-01-17T00:00:00Z
temporal: {'@type': TemporalMetadata, validFrom: 2026-01-15T00:00:00Z, validUntil: 2027-01-15T00:00:00Z}
provenance: {'@type': Provenance, sourceType: user_explicit, confidence: 0.855, trustLevel: verified}
citations:
- {'@type': Citation, citationType: article, citationRole: supports, title: Study, url: 'https://example.com/a'}
properties: {contrast: 7}
extensions: {provider: {nested: [1, 2]}}
---

User prefers dark mode.
"""


def _frontmatter(path):
    fm, body = mif._split_frontmatter(path.read_text(encoding="utf-8"))
    return mif._stringify(fm), body.strip()


@pytest.mark.asyncio
@pytest.mark.parametrize("edit", ["body", "frontmatter", "both"])
async def test_full_restore_keeps_authored_fields_after_a_hand_edit(stores, tmp_path, edit):
    """A complete backup whose concept file was edited by hand restores the
    edit and every authored field the store has no column for."""
    source, target = stores
    origin = tmp_path / "in" / "semantic"
    origin.mkdir(parents=True)
    (origin / "dark-mode.md").write_text(_AUTHORED, encoding="utf-8")
    await charon.import_bundle_to_backend(source, tmp_path / "in", preserve_owner=True)
    backup = tmp_path / "backup"
    await charon.export_bundle_from_backend(source, backup, mode="full")
    concept = backup / "semantic" / "dark-mode.md"
    text = concept.read_text(encoding="utf-8")
    assert "trustLevel: verified" in text
    if edit in ("body", "both"):
        text = text.replace("User prefers dark mode.", "User prefers light mode.")
    if edit in ("frontmatter", "both"):
        text = text.replace("trustLevel: verified", "trustLevel: user_stated").replace(
            "title: Dark Mode", "title: Display Mode"
        )
    concept.write_text(text, encoding="utf-8")

    report = await charon.import_bundle_to_backend(target, backup, preserve_owner=True)
    assert report["memories_inserted"] == 1
    restored = tmp_path / "restored"
    await charon.export_bundle_from_backend(target, restored, mode="full")
    fm, body = _frontmatter(restored / "semantic" / "dark-mode.md")

    assert body.startswith("User prefers light mode." if edit in ("body", "both") else "User prefers dark mode.")
    assert fm["title"] == ("Display Mode" if edit in ("frontmatter", "both") else "Dark Mode")
    assert fm["provenance"]["trustLevel"] == ("user_stated" if edit in ("frontmatter", "both") else "verified")
    assert fm["provenance"]["confidence"] == 0.855
    assert fm["temporal"]["validFrom"] == "2026-01-15T00:00:00Z"
    assert fm["temporal"]["validUntil"] == "2027-01-15T00:00:00Z"
    assert fm["aliases"] == ["night mode"]
    assert fm["citations"][0]["url"] == "https://example.com/a"
    assert fm["properties"]["contrast"] == 7
    assert fm["extensions"]["provider"] == {"nested": [1, 2]}
    assert fm["id"] == "0f9d2c31-8b7a-4c5d-9e1f-2a3b4c5d6e7f"
    # The edited file is the authority for everything written in it, so the
    # summary its editor left in place is restored as written.
    assert fm["summary"] == "Prefers dark mode."
    row = await _get(target, await _only_id(target))
    if edit in ("body", "both"):
        # Row data derived from the old wording is not carried forward.
        assert row["content"].strip().startswith("User prefers light mode.")
        assert (row["verbatim_content"] or "").strip().startswith("User prefers light mode.")
