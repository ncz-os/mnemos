"""The move to another vector width in docs/EMBEDDING_MODEL.md, run as it is written."""

from __future__ import annotations

import re
import textwrap
from pathlib import Path


from mnemos.core import config, lifecycle
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from tests.test_embedding_model_choice import plain  # noqa: F401
from tests.test_vector_space_cross_backend import _vector

_DOC = Path(__file__).resolve().parents[1] / "docs" / "EMBEDDING_MODEL.md"


def test_same_width_move_prepares_the_pinned_model_before_reembedding():
    from mnemos.core.embedding_presets import PRESETS

    guide = _DOC.read_text()
    offline = guide.split("### Offline", 1)[1].split("## Using an endpoint", 1)[0]
    for preset in PRESETS:
        assert all(value in offline for value in (preset.filename, preset.url, preset.sha256))
    move = guide.split("**Same width.**", 1)[1].split("**Another width**", 1)[0]
    preparation, commands = move.split("Stop the server", 1)
    assert all(term in preparation for term in ("[Offline](#offline)", "SHA-256", "MNEMOS_EMBED_MODEL_DIR"))
    assert "mnemos db reembed --model NAME --apply" in commands


_ROWS = (
    "SELECT id, content, owner_id, namespace, group_id, permission_mode FROM memories ORDER BY id",
    "SELECT memory_id, tag FROM memory_tags ORDER BY memory_id, tag",
    "SELECT memory_id, version_num, content, owner_id FROM memory_versions ORDER BY memory_id, version_num",
)


async def _add(backend, memory_id, owner, namespace):
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=f"text of {memory_id}",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id=owner,
            namespace=namespace,
            permission_mode=640,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=f"text of {memory_id}",
            embedding=_vector(768),
            created=None,
            updated=None,
        )
        await backend.memories.replace_memory_tags(tx, memory_id, [f"tag-{owner}"])


def test_export_reports_memory_and_archive_counts_separately(capsys):
    block = re.findall(r"^ *```python\n(.*?)^ *```", _DOC.read_text(), re.S | re.M)[0]
    counts = textwrap.dedent(block).split("manifest = asyncio.run(main())", 1)[1]
    manifest = {
        "sidecars": {"memories": {"count": 3}},
        "count": 2,
        "sidecar_only": ["m3"],
        "archives_missing": 1,
        "archives_without_entry": 2,
    }
    exec(compile(counts, "counts", "exec"), {"manifest": manifest})  # noqa: S102
    assert capsys.readouterr().out.splitlines()[:5] == [
        "memories 3",
        "concepts 2",
        "sidecar_only 1",
        "archives_missing 1",
        "archives_without_entry 2",
    ]


async def _contents():
    _, backend = await lifecycle.open_existing_persistence_backend()
    try:
        async with backend.transactional() as tx:
            found = []
            for sql in _ROWS:
                rows = await (await tx.conn.execute(sql)).fetchall()
                found.append([tuple(row.values()) for row in rows])
            return found
    finally:
        await backend.close()


def test_the_documented_move_keeps_owners_history_and_tags(plain, tmp_path):  # noqa: F811
    import asyncio

    steps = [
        textwrap.dedent(block) for block in re.findall(r"^ *```python\n(.*?)^ *```", _DOC.read_text(), re.S | re.M)
    ]
    assert len(steps) == 2

    async def _old_store():
        _, backend = await lifecycle.build_configured_persistence_backend()
        for memory_id, owner, namespace in (("m1", "alice", "work"), ("m2", "bob", "home"), ("m3", "bob", "vault")):
            await _add(backend, memory_id, owner, namespace)
        async with backend.transactional() as tx:
            root = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
            assert await backend.memories.update_memory(tx, "m1", visibility=root, fields={"content": "changed"})
        await backend.close()

    plain.setenv("MNEMOS_EMBED_MODEL", "nomic-embed-text-v1.5")
    asyncio.run(_old_store())
    plain.chdir(tmp_path)
    exec(compile(steps[0], "export", "exec"), {"__name__": "export"})  # noqa: S102
    before = asyncio.run(_contents())
    assert all(before) and [row[1] for row in before[2] if row[0] == "m1"] == [1, 2]

    plain.setenv("MNEMOS_DATABASE_DSN", f"sqlite:///{tmp_path}/new.db")
    plain.setenv("MNEMOS_EMBED_MODEL", "bge-m3")
    config.reload_settings()
    done = {"__name__": "import"}
    exec(compile(steps[1], "import", "exec"), done)  # noqa: S102
    assert (done["report"]["memories_inserted"], done["report"]["embeddings_left_out"]) == (3, 3)
    assert asyncio.run(_contents()) == before
