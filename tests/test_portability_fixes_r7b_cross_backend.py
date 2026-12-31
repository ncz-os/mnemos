"""Record identity, bundle deletion records, concept and row correspondence, and direct deletes.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set (see ``tests/test_api_key_creation_cross_backend``).
``test_portability_oracle_db2_live.py`` runs the same checks on Oracle and Db2.
"""

from __future__ import annotations

import json
import uuid
from types import SimpleNamespace

import pytest

from mnemos.domain.portability import concept_ids
from mnemos.persistence.memory_references import VAULT_DELETION_SOURCE
from mnemos.portability import charon, mif
from mnemos.portability.container import pack_container, unpack_container
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_portability_fixes_r2_cross_backend import (
    ALICE,
    ROOT,
    _add,
    _all,
    _envelope,
    _import,
    _mid,
    _record,
    _run,
)
from tests.test_portability_fixes_r3_cross_backend import _delete, _full_bundle, _memory, _wipe

RESTORE = {"preserve_owner": True, "redact_vault": False}
ORDINARY = {"owner_id": "alice", "namespace": "work"}
MARK = {"secret_vaulted": True}


def _urn() -> str:
    return f"urn:mif:{uuid.uuid4()}"


def _foreign(urn: str) -> dict:
    return {"mif": {"v": 1, "id": urn, "foreign": True}}


async def _live(store) -> list[str]:
    return [str(row["id"]) for row in await _all(store, "SELECT id FROM memories WHERE deleted_at IS NULL")]


def _bundle_of(root, record_id: str, content: str, urn: str | None = None):
    """A complete bundle of one memory with the id ``record_id``; ``urn`` restates its concept."""
    row = {"id": record_id, "content": content, "category": "facts", "created": "2026-01-01T00:00:00Z"}
    charon.export_bundle([row], root, mode="full", redact_vault=False)
    if urn is not None:
        old, new = mif.concept_urn(record_id).rpartition(":")[2], urn.rpartition(":")[2]
        for path in sorted(root.rglob("*")):
            if path.is_file():
                text = path.read_text(encoding="utf-8")
                if old in text:
                    path.write_text(text.replace(old, new), encoding="utf-8")
            if path.is_file() and old in path.name:
                path.rename(path.with_name(path.name.replace(old, new)))
    return root


# ── a record keeps its identity across its text and its concept ──────────────


def test_a_recorded_id_carries_a_key_of_its_source_id_only():
    urn, other = _urn(), _urn()
    first = concept_ids.recorded_memory_id("alice", "work", urn, "native-1", "first text")
    second = concept_ids.recorded_memory_id("alice", "work", other, "native-1", "second text")
    assert first != second
    assert max(len(first), len(second)) <= 64
    key = concept_ids.source_key("alice", "native-1")
    assert key in first and key in second
    assert concept_ids.source_key("bob", "native-1") != key != concept_ids.source_key("alice", "native-2")
    # A later file with another text and another concept finds either copy.
    later = _urn()
    index = concept_ids.ConceptIndex(
        {later: "alice"}, dict.fromkeys(concept_ids.record_keys("alice", "native-1", "x"), later)
    )
    assert index.named_by(first) == index.named_by(second) == {later}
    fresh = concept_ids.fresh_concept_memory_id("alice", urn, ("native-1", "third text"))
    assert index.named_by(fresh) == {later}
    assert (
        concept_ids.ConceptIndex({later: "bob"}, {concept_ids.source_key("bob", "native-1"): later}).named_by(first)
        == set()
    )


def test_an_id_of_the_earlier_form_is_still_read():
    urn = _urn()
    earlier = concept_ids.earlier_recorded_memory_id("alice", "work", urn, "native-1", "text")
    assert earlier in concept_ids.record_aliases("alice", "work", urn, "native-1", "text")
    other = _urn()
    index = concept_ids.ConceptIndex(
        {other: "alice"}, dict.fromkeys(concept_ids.record_keys("alice", "native-1", "text"), other)
    )
    assert index.named_by(earlier) == {other}


@pytest.mark.asyncio
@pytest.mark.parametrize("later", ["mpf", "mif"])
@pytest.mark.parametrize("first", ["mpf", "mif"])
async def test_a_deleted_record_stays_deleted_when_its_text_and_concept_both_change(
    backend,  # noqa: F811
    tmp_path,
    first,
    later,
):
    arm, store = backend
    record_id, content, urn = _mid(), f"text {uuid.uuid4().hex}", _urn()
    if first == "mpf":
        stats = await _import(store, _envelope([_record(record_id, content, metadata=_foreign(urn))]), user=ALICE)
        assert stats.imported == 1, stats.errors
    else:
        report = await charon.import_bundle_to_backend(
            store, _bundle_of(tmp_path / "first", record_id, content, urn), **ORDINARY
        )
        assert report["memories_inserted"] == 1, arm
    (stored,) = await _live(store)
    assert concept_ids.source_key("alice", record_id) in stored
    await _delete(store, stored)

    revised = f"revised {uuid.uuid4().hex}"
    if later == "mpf":
        stats = await _import(store, _envelope([_record(record_id, revised)]), user=ALICE)
        assert (stats.imported, stats.deleted_skipped) == (0, 1), arm
    else:
        report = await charon.import_bundle_to_backend(
            store, _bundle_of(tmp_path / "later", record_id, revised), **ORDINARY
        )
        assert (report["memories_inserted"], report.get("memories_deleted_skipped")) == (0, 1), arm
    assert await _live(store) == []


@pytest.mark.asyncio
async def test_another_owners_record_of_the_same_id_is_not_held_back(backend):  # noqa: F811
    _arm, store = backend
    record_id, urn = _mid(), _urn()
    await _import(store, _envelope([_record(record_id, "first text", metadata=_foreign(urn))]), user=ALICE)
    (stored,) = await _live(store)
    await _delete(store, stored)
    stats = await _import(store, _envelope([_record(record_id, "second text")]))
    assert stats.imported == 1, stats.errors


@pytest.mark.asyncio
async def test_a_record_stored_under_the_earlier_form_is_found_again(backend):  # noqa: F811
    _arm, store = backend
    record_id, content = _mid(), f"text {uuid.uuid4().hex}"
    earlier = concept_ids.earlier_recorded_memory_id(
        "alice", "work", concept_ids.described_concept(record_id, None), record_id, content
    )
    await _add(store, earlier, content=content)
    stats = await _import(store, _envelope([_record(record_id, content)]), user=ALICE)
    assert stats.imported == 0, stats.errors
    assert await _live(store) == [earlier]
    await _delete(store, earlier)
    stats = await _import(store, _envelope([_record(record_id, content)]), user=ALICE)
    assert (stats.imported, stats.deleted_skipped) == (0, 1)


# ── deletion records a bundle brings for copies of its memories ──────────────


def _copy_id(kind: str, source: str) -> str:
    urn = mif.concept_urn(source)
    if kind == "concept":
        return concept_ids.concept_memory_id("alice", urn)
    if kind == "fresh":
        return concept_ids.fresh_concept_memory_id("alice", urn)
    if kind == "fresh record":
        return concept_ids.fresh_concept_memory_id("alice", _urn(), (source, "other text"))
    return concept_ids.recorded_memory_id("alice", "work", _urn(), source, "other text")


COPIES = ["concept", "fresh", "fresh record", "record"]


async def _bundle_with_a_removed_copy(store, root, kind: str) -> str:
    source = _mid()
    await _add(store, source)
    copy = _copy_id(kind, source)
    await _add(store, copy)
    await _delete(store, copy)
    await _full_bundle(store, root)
    assert [row["mnemos:id"] for row in _tombstones(root)] == [copy]
    await _wipe(store, source, copy)
    return source


def _tombstones(root) -> list[dict]:
    text = (root / "_sidecars" / charon.TOMBSTONES_SIDECAR).read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", COPIES)
async def test_an_ordinary_import_follows_a_bundle_deletion_of_a_copy(backend, tmp_path, kind):  # noqa: F811
    arm, store = backend
    await _bundle_with_a_removed_copy(store, tmp_path / "full", kind)
    for preserve_ids in (True, False):
        report = await charon.import_bundle_to_backend(store, tmp_path / "full", preserve_ids=preserve_ids, **ORDINARY)
        assert (report["memories_inserted"], report.get("memories_deleted_skipped")) == (0, 1), (arm, preserve_ids)
    assert await _live(store) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", COPIES)
async def test_a_restore_under_new_ids_follows_a_bundle_deletion_of_a_copy(backend, tmp_path, kind):  # noqa: F811
    arm, store = backend
    await _bundle_with_a_removed_copy(store, tmp_path / "full", kind)
    report = await charon.import_bundle_to_backend(store, tmp_path / "full", preserve_ids=False, **RESTORE)
    assert (report["memories_inserted"], report.get("memories_deleted_skipped")) == (0, 1), arm
    assert await _live(store) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", COPIES)
async def test_a_restore_puts_back_a_memory_whose_copy_was_removed(backend, tmp_path, kind):  # noqa: F811
    """The bundle holds the memory's own row: the store it came from held it after the removal."""
    arm, store = backend
    source = await _bundle_with_a_removed_copy(store, tmp_path / "full", kind)
    report = await charon.import_bundle_to_backend(store, tmp_path / "full", **RESTORE)
    assert report["memories_inserted"] == 1, arm
    assert await _live(store) == [source]
    report = await charon.import_bundle_to_backend(store, tmp_path / "full", **RESTORE)
    assert (report["memories_skipped"], report.get("memories_deleted_skipped", 0)) == (1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", COPIES)
async def test_a_bundle_deletion_of_the_memory_itself_keeps_it_out_of_a_restore(backend, tmp_path, kind):  # noqa: F811
    """A deletion record under the memory's own id is not a removed copy, whatever else the bundle holds."""
    arm, store = backend
    source = await _bundle_with_a_removed_copy(store, tmp_path / "full", kind)
    path = tmp_path / "full" / "_sidecars" / charon.TOMBSTONES_SIDECAR
    (row,) = _tombstones(tmp_path / "full")
    own = {**row, "mnemos:id": source, "concept": mif.concept_urn(source)}
    path.write_text(json.dumps(row) + "\n" + json.dumps(own) + "\n", encoding="utf-8")
    manifest = json.loads((tmp_path / "full" / charon.MANIFEST_NAME).read_text(encoding="utf-8"))
    manifest["sidecars"]["tombstones"]["count"] = 2
    (tmp_path / "full" / charon.MANIFEST_NAME).write_text(json.dumps(manifest), encoding="utf-8")
    report = await charon.import_bundle_to_backend(store, tmp_path / "full", **RESTORE)
    assert (report["memories_inserted"], report.get("memories_deleted_skipped")) == (0, 1), arm
    assert await _live(store) == []


# ── a concept file and the memory row its bundle keeps for it ────────────────


async def _designated_bundle(store, root) -> str:
    """A complete, unredacted bundle of one memory that its metadata designates as vault data."""
    memory_id = _mid()
    await _add(store, memory_id, content="kept apart")
    async with store.transactional() as tx:
        assert await store.memories.update_memory(
            tx, memory_id, visibility=ROOT, fields={"metadata": json.dumps(MARK)}
        )
    await _full_bundle(store, root)
    await _wipe(store, memory_id)
    return memory_id


def _concept_file(root):
    (path,) = [p for p in root.rglob("*.md") if p.name not in mif.RESERVED_FILENAMES]
    return path


def _drop_native_properties(root) -> None:
    """Leave the concept its ``@id`` and body, and take away what names the memory."""
    path = _concept_file(root)
    concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
    concept.pop("properties", None)
    path.write_text(mif.concept_to_markdown(concept), encoding="utf-8")
    assert mif.concept_to_memory(mif.markdown_to_concept(path.read_text(encoding="utf-8"))).get("id") is None


def _forget_manifest_ids(root) -> None:
    path = root / charon.MANIFEST_NAME
    manifest = json.loads(path.read_text(encoding="utf-8"))
    for entry in manifest["concepts"]:
        entry.pop("mnemos_id", None)
    path.write_text(json.dumps(manifest), encoding="utf-8")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "options", [ORDINARY, {"preserve_owner": True}, RESTORE], ids=["ordinary", "restore", "consent"]
)
@pytest.mark.parametrize("manifest_ids", [True, False])
async def test_a_concept_that_no_longer_states_its_memory_is_not_imported(
    backend,  # noqa: F811
    tmp_path,
    options,
    manifest_ids,
):
    arm, store = backend
    await _designated_bundle(store, tmp_path / "full")
    _drop_native_properties(tmp_path / "full")
    if not manifest_ids:
        _forget_manifest_ids(tmp_path / "full")
    with pytest.raises(ValueError, match="mnemos:id"):
        await charon.import_bundle_to_backend(store, tmp_path / "full", **options)
    assert await _live(store) == [], arm


@pytest.mark.asyncio
async def test_a_concept_follows_the_designation_of_its_row_by_its_own_id(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    memory_id = await _designated_bundle(store, tmp_path / "full")
    _drop_native_properties(tmp_path / "full")
    _forget_manifest_ids(tmp_path / "full")
    loaded, rows, _manifest = charon.read_bundle(tmp_path / "full")
    row_ids, concepts = charon.vault_designations(loaded, rows)
    assert memory_id in row_ids
    assert concepts == {mif.concept_urn(memory_id)}
    with pytest.raises(ValueError, match="mnemos:id"):
        charon.check_native_mapping(loaded, rows)


@pytest.mark.asyncio
async def test_an_untouched_designated_bundle_still_restores_with_consent(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = await _designated_bundle(store, tmp_path / "full")
    report = await charon.import_bundle_to_backend(store, tmp_path / "full", **ORDINARY)
    assert report["memories_inserted"] == 0, arm
    pack_container(tmp_path / "full", tmp_path / "full.corpus.json")
    report = await charon.import_bundle_to_backend(store, tmp_path / "full.corpus.json", **RESTORE)
    assert report["memories_inserted"] == 1, arm
    assert (await _memory(store, memory_id))["content"] == "kept apart"


@pytest.mark.asyncio
async def test_a_container_keeps_the_memory_id_of_each_record(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = await _designated_bundle(store, tmp_path / "full")
    container = tmp_path / "full.corpus.json"
    pack_container(tmp_path / "full", container)
    unpack_container(container, tmp_path / "again")
    manifest = json.loads((tmp_path / "again" / charon.MANIFEST_NAME).read_text(encoding="utf-8"))
    assert [entry["mnemos_id"] for entry in manifest["concepts"]] == [memory_id]

    # A record that no longer states its memory is noticed after the round trip.
    data = json.loads(container.read_text(encoding="utf-8"))
    (record,) = [item for item in data["records"] if item["kind"] == "memory"]
    record["payload"].pop("properties")
    container.write_text(json.dumps(data), encoding="utf-8")
    for options in (ORDINARY, RESTORE):
        with pytest.raises(ValueError, match="mnemos:id"):
            await charon.import_bundle_to_backend(store, container, **options)
    assert await _live(store) == [], arm


def test_a_container_refuses_memory_ids_for_records_it_does_not_hold(tmp_path):
    charon.export_bundle(
        [{"id": "mem_one", "content": "text", "category": "facts", "created": "2026-01-01T00:00:00Z"}],
        tmp_path / "bundle",
        mode="full",
    )
    container = tmp_path / "bundle.corpus.json"
    pack_container(tmp_path / "bundle", container)
    data = json.loads(container.read_text(encoding="utf-8"))
    (key,) = [name for name, value in data["extensions"].items() if isinstance(value, dict) and "native_ids" in value]
    assert data["extensions"][key]["native_ids"] == {mif.concept_urn("mem_one"): "mem_one"}
    data["extensions"][key]["native_ids"] = {_urn(): "mem_other"}
    container.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ValueError, match="memory ids"):
        unpack_container(container, tmp_path / "again")


@pytest.mark.parametrize("mapping", ["matching", "missing", "different"])
def test_container_checks_native_identity_during_expansion(tmp_path, mapping):
    bundle = tmp_path / "bundle"
    charon.export_bundle(
        [{"id": mid, "content": mid, "category": "facts"} for mid in ("mem_one", "mem_two")],
        bundle, mode="full",
    )
    container = tmp_path / "bundle.corpus.json"
    pack_container(bundle, container)
    data = json.loads(container.read_text(encoding="utf-8"))
    extension = next(value for value in data["extensions"].values() if "native_ids" in value)
    first, second = [entry["payload"] for entry in data["records"]]
    first_id = first["properties"]["mnemos:id"]
    second["properties"]["mnemos:id"] = first_id
    if mapping == "matching":
        extension["native_ids"][second["@id"]] = first_id
    elif mapping == "missing":
        del extension["native_ids"]
    container.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ValueError, match="mnemos:id" if mapping == "different" else "same memory id"):
        unpack_container(container, tmp_path / "again")
    assert not (tmp_path / "again").exists()


def test_container_checks_native_identity_during_packing(tmp_path):
    bundle = tmp_path / "bundle"
    charon.export_bundle(
        [{"id": mid, "content": mid, "category": "facts"} for mid in ("mem_one", "mem_two")],
        bundle, mode="full",
    )
    manifest_path = bundle / charon.MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    first, second = manifest["concepts"]
    path = bundle / second["path"]
    concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
    concept["properties"]["mnemos:id"] = second["mnemos_id"] = first["mnemos_id"]
    path.write_text(mif.concept_to_markdown(concept), encoding="utf-8")
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    target = tmp_path / "bundle.corpus.json"
    with pytest.raises(ValueError, match="same memory id"):
        pack_container(bundle, target)
    assert not target.exists()


# ── a direct delete records the row it removes ───────────────────────────────


@pytest.mark.asyncio
async def test_a_direct_delete_records_the_designation_committed_before_it(backend):  # noqa: F811
    """A designation that commits after the delete's transaction began is in the deletion record."""
    arm, store = backend
    if arm == "sqlite":
        pytest.skip("SQLite has one writer; no change can commit inside another transaction")
    memory_id = _mid()
    await _add(store, memory_id)
    try:
        async with store.transactional() as tx:
            # The transaction has read before the other one commits.
            assert await store.memories.get_memory(tx, memory_id, visibility=ROOT) is not None
            await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps(MARK), memory_id)
            assert await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="root")
    except Exception as exc:
        # MariaDB with snapshot isolation refuses the transaction instead
        # (error 1020): nothing is deleted and nothing is recorded.
        if arm != "mariadb" or 1020 not in getattr(exc, "args", ()):
            raise
        assert await _all(store, "SELECT source FROM deletion_log WHERE memory_id = ?", memory_id) == []
        assert await _live(store) == [memory_id]
        return
    (row,) = await _all(store, "SELECT source FROM deletion_log WHERE memory_id = ?", memory_id)
    assert VAULT_DELETION_SOURCE in str(row["source"]), arm


class _Recorded(Exception):
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "module, name",
    [
        ("mysql", "MysqlMemoryRepository"),
        ("mariadb", "MariadbMemoryRepository"),
        ("oracle", "OracleMemoryRepository"),
        ("db2", "Db2MemoryRepository"),
    ],
)
async def test_a_direct_delete_reads_its_row_under_the_row_lock(monkeypatch, module, name):
    import importlib

    owner = importlib.import_module(f"mnemos.persistence.{module}")
    repository = object.__new__(getattr(owner, name))
    seen: dict = {}

    async def no_lock(tx, ids):
        seen["locked"] = list(ids)

    async def get_memory(tx, memory_id, **options):
        seen.update(options)
        return {"id": memory_id, "namespace": "work", "metadata": json.dumps(MARK)}

    async def prepare(tx, memory_id, **options):
        seen["image"] = options.get("image")
        raise _Recorded

    if module == "db2":

        async def require_times(tx):
            seen["times_checked"] = True

        monkeypatch.setattr(owner, "require_deletion_log_times", require_times)

    for holder in {owner, importlib.import_module(type(repository).delete_memory.__module__)}:
        if hasattr(holder, "lock_memory_identities"):
            monkeypatch.setattr(holder, "lock_memory_identities", no_lock)
        if hasattr(holder, "prepare_direct_removal"):
            monkeypatch.setattr(holder, "prepare_direct_removal", prepare)
    monkeypatch.setattr(repository, "get_memory", get_memory, raising=False)
    with pytest.raises(_Recorded):
        await repository.delete_memory(None, "mem_1", visibility=ROOT)
    if module == "db2":
        assert seen["times_checked"]
    assert seen["locked"] == ["mem_1"]
    assert seen["for_update"] is True and seen["include_archived"] is True
    assert seen["image"]["metadata"] == json.dumps(MARK)


class _Ops:
    def __init__(self, dialect: str) -> None:
        self.dialect = "mysql" if dialect == "mariadb" else dialect
        version = "11.7-MariaDB" if dialect == "mariadb" else "8.4"
        self.tx = SimpleNamespace(conn=SimpleNamespace(server_version=version))
        self.sql: list[str] = []

    async def fetchall(self, sql, *args):
        self.sql.append(sql)
        return []

    async def fetchone(self, sql, *args):
        self.sql.append(sql)
        return None

    async def execute(self, sql, *args):
        self.sql.append(sql)
        return 0


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ["mysql", "mariadb", "oracle", "db2", "postgres", "sqlite"])
async def test_the_designation_of_a_direct_delete_comes_from_the_locked_image(monkeypatch, dialect):
    from mnemos.persistence import memory_references

    ops = _Ops(dialect)
    monkeypatch.setattr(memory_references, "_ops", lambda tx: ops)
    image = {"id": "mem_1", "namespace": "work", "metadata": json.dumps(MARK), "content": "text"}
    source = await memory_references.prepare_direct_removal(
        None, "mem_1", removes_row=False, source=["api"], image=image
    )
    assert source == ["api", VAULT_DELETION_SOURCE]
    if dialect in {"mysql", "mariadb"}:
        (referrers,) = [sql for sql in ops.sql if "WHERE consolidated_into" in sql]
        assert "TO_BASE64(" in referrers
        assert ("FROM memory_embeddings" in referrers) is (dialect == "mariadb")
    assert not [sql for sql in ops.sql if "namespace, metadata FROM memories" in sql]

    # Without the designation in the image, the archive entry is read as committed now.
    ops.sql.clear()
    plain = {**image, "metadata": "{}"}
    assert await memory_references.prepare_direct_removal(None, "mem_1", removes_row=False, image=plain) is None
    (archive_read,) = [sql for sql in ops.sql if "memory_archive" in sql]
    assert archive_read.endswith("LOCK IN SHARE MODE") is (ops.dialect == "mysql")

    # A caller without an image reads the row itself, as before.
    ops.sql.clear()
    await memory_references.prepare_direct_removal(None, "mem_1", removes_row=False)
    assert [sql for sql in ops.sql if "namespace, metadata FROM memories" in sql]
