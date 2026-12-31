"""Knowledge graph route tenancy and lifecycle on each backend."""

from datetime import datetime
from uuid import uuid4

import pytest
from fastapi import HTTPException

from mnemos.api.routes import kg
from mnemos.core import lifecycle
from mnemos.core.auth_context import UserContext
from mnemos.domain.models import KGTripleCreate, KGTripleUpdate
from mnemos.persistence.worker_lifecycle import _Ops, backend_dialect, transaction_dialect
from tests.persistence.test_deletion_fence_contract import _delete_seeded_request, _seed_active_request
from tests.persistence.test_memory_origin_contract import _sql, live_backend as live_backend
from tests.persistence.test_version_read_visibility_contract import NS, OWNER, _insert, _memory_id, _purge

pytestmark = pytest.mark.asyncio


def _user(owner, namespace, role="user"):
    return UserContext(user_id=owner, namespace=namespace, role=role, group_ids=[], authenticated=True)


async def _list(user, subject, *, limit=50, offset=0, obj=None):
    return await kg.list_triples(
        subject=subject, predicate=None, object=obj, subject_type=None, object_type=None,
        limit=limit, offset=offset, user=user,
    )


async def test_create_stamps_caller_scope_and_checks_the_attached_memory(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    subject = uuid4().hex
    mid = _memory_id(f"kg-{subject}")
    owner = _user(OWNER, NS)
    root = _user("root", "admin", "root")
    req = KGTripleCreate(subject=subject, predicate="p", object="o", memory_id=mid)
    try:
        await _insert(live_backend, mid, permission_mode=644)
        for caller in (_user("other", NS), _user(OWNER, NS + " ")):
            with pytest.raises(HTTPException) as refused:
                await kg.create_triple(req, caller)
            assert refused.value.status_code == 404
        with pytest.raises(HTTPException) as refused:
            await kg.create_triple(req.model_copy(update={"memory_id": mid + "-missing"}), owner)
        assert refused.value.status_code == 404
        assert (await _list(root, subject)).count == 0
        mine = await kg.create_triple(req, owner)
        admin = await kg.create_triple(req, root)
        assert mine.memory_id == admin.memory_id == mid
        assert [row.id for row in (await _list(owner, subject)).triples] == [mine.id]
        assert {row.id for row in (await _list(root, subject)).triples} == {mine.id, admin.id}
        async with live_backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            for triple, caller in ((mine, owner), (admin, root)):
                stored = await ops.fetchone("SELECT owner_id, namespace FROM kg_triples WHERE id = ?", triple.id)
                assert stored == {"owner_id": caller.user_id, "namespace": caller.namespace}
        await _sql(live_backend, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", (mid,))
        with pytest.raises(HTTPException) as refused:
            await kg.create_triple(req, root)
        assert refused.value.status_code == 404
    finally:
        await _sql(live_backend, "DELETE FROM kg_triples WHERE subject = ?", (subject,))
        await _purge(live_backend, mid)


async def test_list_and_timeline_filter_exact_scope_and_live_rows(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    owner_id, subject = uuid4().hex, uuid4().hex
    owner = _user(owner_id, "Work")
    root = _user("root", "admin", "root")

    async def add(user, start):
        return await kg.create_triple(KGTripleCreate(subject=subject, predicate="p", object="o", valid_from=start), user)

    try:
        later = await add(owner, "2026-01-02T00:00:00+00:00")
        earlier = await add(owner, "2026-01-01T01:00:00+01:00")
        foreign = await add(_user("other", "Work"), "2026-01-01T00:00:00Z")
        other_ns = await add(_user(owner_id, "Work "), "2026-01-01T00:00:00Z")
        deleted = await add(owner, "2026-01-01T00:00:00Z")
        await _sql(live_backend, "UPDATE kg_triples SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", (deleted.id,))

        page = await _list(owner, subject, limit=1, offset=1, obj="o")
        assert page.count == 2 and len(page.triples) == 1
        assert {row.id for row in (await _list(owner, subject)).triples} == {earlier.id, later.id}
        assert {row.id for row in (await _list(root, subject)).triples} == {earlier.id, later.id, foreign.id, other_ns.id}
        assert (await _list(_user(owner_id, "work"), subject)).count == 0
        assert (await _list(_user(owner_id, None), subject)).count == 0
        assert (await kg.get_timeline(subject, limit=10, user=_user(owner_id, None))).count == 0
        timeline = await kg.get_timeline(subject, limit=10, user=owner)
        assert [row.id for row in timeline.triples] == [earlier.id, later.id]
        root_timeline = await kg.get_timeline(subject, limit=10, user=root)
        assert {row.id for row in root_timeline.triples} == {earlier.id, later.id, foreign.id, other_ns.id}
        assert datetime.fromisoformat(earlier.valid_from).hour == 0
        async with live_backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            nullable = ops.dialect == "mysql"
            if nullable:
                await ops.execute("UPDATE kg_triples SET namespace = NULL WHERE id = ?", other_ns.id)
        if nullable:
            assert (await _list(_user(owner_id, None), subject)).count == 0
            assert (await kg.get_timeline(subject, limit=10, user=_user(owner_id, None))).count == 0
            assert (await _list(root, subject)).count == 4
    finally:
        await _sql(live_backend, "DELETE FROM kg_triples WHERE subject = ?", (subject,))


async def test_object_patch_and_page_filters_preserve_full_text(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    subject = uuid4().hex
    owner = _user(f"kg-{uuid4().hex}", "work")
    dialect = backend_dialect(live_backend)
    prefix = "x" * {"oracle": 33000, "db2": 5000}.get(dialect, 7)
    original = prefix + "original"
    updated = prefix + "updated"
    try:
        triple = await kg.create_triple(KGTripleCreate(subject=subject, predicate="p", object=original), owner)
        changed = await kg.update_triple(
            triple.id, KGTripleUpdate(object=updated, object_type="text", confidence=0.5), owner,
        )
        assert (changed.object, changed.object_type, changed.confidence) == (updated, "text", 0.5)
        page = await _list(owner, subject, obj=updated)
        assert page.count == 1 and [row.id for row in page.triples] == [triple.id]
        assert (await _list(owner, subject, obj=original)).count == 0

        async with live_backend.transactional() as tx:
            rows, total = await live_backend.kg_triples.fetch_kg_triples_for_page(
                tx, subject=subject, obj=updated, predicates=(), namespace=owner.namespace,
                owner_id=owner.user_id, limit=1, offset=0,
            )
        assert total == 1 and [row["id"] for row in rows] == [triple.id]
    finally:
        await _sql(live_backend, "DELETE FROM kg_triples WHERE subject = ?", (subject,))


async def test_patch_and_delete_scope_and_deletion_fence(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    owner_id, subject = f"fence-{uuid4().hex[:8]}", uuid4().hex
    new_subject = f"{subject}-edited"
    owner = _user(owner_id, "work")
    root = _user("root", "admin", "root")
    req = KGTripleCreate(subject=subject, predicate="p", object="o")
    patch = KGTripleUpdate(
        subject=new_subject, object="edited", confidence=0.25, valid_until="2026-01-02T03:00:00.123456+01:00",
    )
    repo = live_backend.kg_triples
    try:
        triple = await kg.create_triple(req, owner)
        for caller in (_user("other", "work"), _user(owner_id, "other"), _user(owner_id, None)):
            with pytest.raises(HTTPException) as refused:
                await kg.update_triple(triple.id, patch, caller)
            assert refused.value.status_code == 404
            with pytest.raises(HTTPException) as refused:
                await kg.delete_triple(triple.id, caller)
            assert refused.value.status_code == 404
        async with live_backend.transactional() as tx:
            row = await repo.fetch_kg_triple_by_id(tx, triple.id)
            assert (row["subject"], row["object"], row["confidence"]) == (subject, "o", 1.0)
        changed = await kg.update_triple(triple.id, patch, owner)
        assert (changed.subject, changed.object, changed.confidence) == (new_subject, "edited", 0.25)
        assert datetime.fromisoformat(changed.valid_until).hour == 2
        assert (await kg.update_triple(triple.id, KGTripleUpdate(confidence=0.5), root)).confidence == 0.5
        async with live_backend.transactional() as tx:
            row = await repo.fetch_kg_triple_by_id(tx, triple.id)
            assert (row["subject"], row["object"], row["confidence"]) == (new_subject, "edited", 0.5)

        await _seed_active_request(live_backend, owner_id, "work")
        for caller in (owner, root):
            with pytest.raises(HTTPException) as refused:
                await kg.update_triple(triple.id, patch, caller)
            assert refused.value.status_code == 409
        with pytest.raises(HTTPException) as refused:
            await kg.create_triple(req, owner)
        assert refused.value.status_code == 409
        sibling = _user(owner_id, "other")
        allowed = await kg.create_triple(req, sibling)
        assert [row.id for row in (await _list(sibling, subject)).triples] == [allowed.id]

        assert await kg.delete_triple(triple.id, owner) is None
        async with live_backend.transactional() as tx:
            assert await repo.fetch_kg_triple_by_id(tx, triple.id) is None
        for missing_id in (triple.id, f"kg_{uuid4().hex}"):
            with pytest.raises(HTTPException) as refused:
                await kg.update_triple(missing_id, patch, owner)
            assert refused.value.status_code == 404
            with pytest.raises(HTTPException) as refused:
                await kg.delete_triple(missing_id, owner)
            assert refused.value.status_code == 404
    finally:
        await _sql(live_backend, "DELETE FROM kg_triples WHERE subject IN (?, ?)", (subject, new_subject))
        await _delete_seeded_request(live_backend, owner_id, "work")


async def test_kg_filters_and_pages_round_trip(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    subject = uuid4().hex
    owner = _user(uuid4().hex, "work")
    try:
        later = await kg.create_triple(
            KGTripleCreate(
                subject=subject, predicate="guides", object="traveler", subject_type="person",
                object_type="person", confidence=0.75, valid_from="2026-01-02T00:00:00Z",
            ),
            owner,
        )
        earlier = await kg.create_triple(
            KGTripleCreate(
                subject=subject, predicate="visits", object="island", subject_type="person",
                object_type="place", valid_from="2026-01-01T00:00:00Z",
            ),
            owner,
        )
        assert later.id.startswith("kg_")
        assert (later.subject, later.predicate, later.object) == (subject, "guides", "traveler")
        assert (later.subject_type, later.object_type, later.confidence) == ("person", "person", 0.75)
        assert datetime.fromisoformat(later.valid_from).date().isoformat() == "2026-01-02"

        for predicate, obj, subject_type, object_type, ids in (
            ("guides", None, None, None, {later.id}),
            (None, "island", None, None, {earlier.id}),
            (None, None, "person", None, {earlier.id, later.id}),
            (None, None, None, "place", {earlier.id}),
        ):
            page = await kg.list_triples(
                subject=subject, predicate=predicate, object=obj, subject_type=subject_type, object_type=object_type,
                limit=50, offset=0, user=owner,
            )
            assert page.count == len(ids)
            assert {row.id for row in page.triples} == ids

        first_page = await _list(owner, subject, limit=1)
        second_page = await _list(owner, subject, limit=1, offset=1)
        assert first_page.count == second_page.count == 2
        first, = first_page.triples
        second, = second_page.triples
        assert {first.id, second.id} == {earlier.id, later.id}
        timeline = await kg.get_timeline(subject, limit=1, user=owner)
        assert timeline.count == 1
        assert [row.id for row in timeline.triples] == [earlier.id]
    finally:
        await _sql(live_backend, "DELETE FROM kg_triples WHERE subject = ?", (subject,))
