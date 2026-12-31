"""CROSS-T02: live-backend contract cases for the revision-fenced embedding mutations.

The SQLite route interleavings live in ``tests/test_patch_reembed.py``. This
module exercises the *same* conditional-mutation contract directly against the
repository ABC on every backend the repo ships:

  * ``fetch_memory_content_revision`` returns the committed ``content_hash``
    (the single source of truth the fence guards), and ``None`` once the row
    is soft-deleted / absent.
  * ``set_memory_embedding_if_revision`` applies only on a matching revision
    (``True``) and is fenced out on a mismatch (``False``).
  * ``clear_memory_embedding_if_revision`` clears only on a matching revision
    and is fenced out on a mismatch.
  * A content change moves the revision: an older revision's write is fenced
    out afterwards (delete/recreate protection).

SQLite always runs. The Postgres / MySQL / MariaDB / Oracle / Db2 arms require a
configured disposable database service (``MNEMOS_TEST_<ENGINE>_DSN``) whose
schema matches ``MNEMOS_EMBEDDING_DIM``; they skip cleanly when it is absent.
Db2 additionally needs an amd64 host (the ``ibm_db`` driver has no arm64 Linux
wheel); the arm skips when the driver cannot be imported.
"""

from __future__ import annotations

import os
import uuid
from types import SimpleNamespace

import pytest
import pytest_asyncio

from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

_ROOT = VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None)

# DSN env var per engine. SQLite is built from a tmp file and always runs.
_DSN_ENV = {
    "postgres": ("MNEMOS_TEST_POSTGRES_DSN", "MNEMOS_TEST_DB"),
    "mysql": ("MNEMOS_TEST_MYSQL_DSN",),
    "mariadb": ("MNEMOS_TEST_MARIADB_DSN",),
    "oracle": ("MNEMOS_TEST_ORACLE_DSN", "ORACLE_DSN"),
    "db2": ("MNEMOS_TEST_DB2_DSN",),
}


def _dsn_for(engine: str) -> str | None:
    for var in _DSN_ENV.get(engine, ()):
        value = os.environ.get(var)
        if value:
            return value
    return None


def _backend_params() -> list[str]:
    # Always enumerate all six engines so absent live services surface as
    # explicit skips (honest reporting) rather than silently vanishing.
    return ["sqlite", *_DSN_ENV]


def _vec(dim: int, seed: int) -> list[float]:
    return [float((seed + i) % 97) / 97.0 for i in range(dim)]


@pytest_asyncio.fixture(params=_backend_params())
async def backend_case(request, tmp_path, monkeypatch):
    """Yield (engine, backend, embedding_dim) for one backend arm."""
    engine = request.param
    dim = 8

    if engine == "sqlite":
        monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", str(dim))
        from mnemos.persistence.sqlite import SqliteBackend

        be = SqliteBackend(
            str(tmp_path / f"cond-mut-{uuid.uuid4().hex[:8]}.sqlite3"),
            SimpleNamespace(database=SimpleNamespace(embedding_dim=dim)),
        )
        await be.open()
        try:
            yield (engine, be, dim)
        finally:
            await be.close()
        return

    dsn = _dsn_for(engine)
    if not dsn:
        pytest.skip(f"{engine}: requires a configured disposable database service")

    if engine == "db2":
        try:
            import ibm_db  # noqa: F401
        except Exception:
            pytest.skip("db2: ibm_db driver unavailable on this host/arch")

    # Build through the canonical factory so schema ensure + pool setup match
    # production. The database is shared with the other live suites, so the
    # width is the one its vector column already has, or the configured
    # default when this suite is the first to create it. No width is set in
    # the environment before the build: an engine retypes an empty column to
    # the configured width, which would change the shared database.
    from tests.persistence._embedding_dim import build_live_backend, provisioned_embedding_width

    monkeypatch.delenv("MNEMOS_EMBEDDING_DIM", raising=False)
    be = await build_live_backend(engine, dsn)
    dim = await provisioned_embedding_width(be) or dim
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", str(dim))
    try:
        yield (engine, be, dim)
    finally:
        await be.close()


async def _insert(be, mid: str, content: str, dim: int) -> None:
    async with be.transactional() as tx:
        await be.memories.insert_memory(
            tx,
            memory_id=mid,
            content=content,
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace="alice-ns",
            permission_mode=0,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=content,
            embedding=None,
            created=None,
            updated=None,
        )


async def _remove_test_memory(be, mid: str) -> None:
    # A soft-deleted vector still participates in the next startup check.
    async with be.transactional() as tx:
        await be.memories.clear_memory_embedding(tx, mid)
        await be.memories.delete_memory(tx, mid, visibility=_ROOT, request_kind="admin_purge")


async def _fetch_stored_hash(be, mid: str, engine: str) -> str | None:
    """Read the ``content_hash`` column straight from the backend (all six).

    The live contract must prove the fence revision is the stored value —
    not a different digest or an in-memory recompute — so this bypasses
    ``get_memory`` (which does not project the column) and reads it
    directly through the backend's native connection.
    """
    async with be.transactional() as tx:
        if engine == "sqlite":
            cur = await tx.conn.execute("SELECT content_hash FROM memories WHERE id = ? AND deleted_at IS NULL", (mid,))
            row = await cur.fetchone()
            if row is None:
                return None
            return row["content_hash"] if isinstance(row, dict) else row[0]
        if engine == "postgres":
            row = await tx.conn.fetchrow("SELECT content_hash FROM memories WHERE id = $1 AND deleted_at IS NULL", mid)
            return row["content_hash"] if row is not None else None
        # mysql / mariadb / oracle / db2 all expose a cursor on tx.conn.
        placeholder = {"oracle": ":1", "db2": "?"}.get(engine, "%s")
        sql = f"SELECT content_hash FROM memories WHERE id = {placeholder} AND deleted_at IS NULL"
        if engine == "db2":
            # The Db2 adapter's cursor is a plain async wrapper, not an async
            # context manager: close it explicitly.
            cursor = tx.conn.cursor()
            try:
                await cursor.execute(sql, (mid,))
                row = await cursor.fetchone()
            finally:
                await cursor.close()
        else:
            async with tx.conn.cursor() as cursor:
                await cursor.execute(sql, (mid,))
                row = await cursor.fetchone()
        if not row:
            return None
        return row.get("content_hash") if isinstance(row, dict) else row[0]


@pytest.mark.asyncio
async def test_conditional_set_clear_fence_contract(backend_case):
    """Matching revision applies; mismatching revision is fenced out."""
    engine, be, dim = backend_case
    mid = f"cm_{engine}_{uuid.uuid4().hex[:10]}"
    wrong = "0" * 64
    try:
        await _insert(be, mid, "alpha revision text", dim)

        async with be.transactional() as tx:
            rev = await be.memories.fetch_memory_content_revision(tx, mid)
        # The ABC pins the revision to the stored ``content_hash`` column:
        # every backend computes it as CRLF-normalized sha256 hexdigest, so
        # the shape is exactly 64 hex characters. Assert the shape here,
        # then read the column straight from the backend to prove the
        # revision IS that stored value — not a different digest or a
        # prefix-mangled copy.
        assert isinstance(rev, str) and len(rev) == 64 and all(c in "0123456789abcdef" for c in rev), (
            f"[{engine}] revision must be the stored sha256 content_hash (64 lowercase hex chars); got {rev!r}"
        )
        stored_hash = await _fetch_stored_hash(be, mid, engine)
        assert stored_hash is not None and rev == stored_hash, (
            f"[{engine}] revision must equal the stored content_hash column "
            f"(got revision {rev!r} vs column {stored_hash!r})"
        )

        # Matching revision applies the vector.
        async with be.transactional() as tx:
            applied = await be.memories.set_memory_embedding_if_revision(tx, mid, _vec(dim, 1), expected_revision=rev)
        assert applied is True, f"[{engine}] matching revision must apply the vector"

        # A mismatching revision is fenced out (no write).
        async with be.transactional() as tx:
            applied = await be.memories.set_memory_embedding_if_revision(tx, mid, _vec(dim, 2), expected_revision=wrong)
        assert applied is False, f"[{engine}] mismatching revision must fence the write out"

        # Mismatching clear is fenced out; matching clear applies.
        async with be.transactional() as tx:
            cleared = await be.memories.clear_memory_embedding_if_revision(tx, mid, expected_revision=wrong)
        assert cleared is False, f"[{engine}] mismatching revision must fence the clear out"
        async with be.transactional() as tx:
            cleared = await be.memories.clear_memory_embedding_if_revision(tx, mid, expected_revision=rev)
        assert cleared is True, f"[{engine}] matching revision must clear the vector"

        # The row is still live, so the same revision can re-apply a vector.
        async with be.transactional() as tx:
            applied = await be.memories.set_memory_embedding_if_revision(tx, mid, _vec(dim, 3), expected_revision=rev)
        assert applied is True, f"[{engine}] re-apply on the live revision must succeed"
    finally:
        await _remove_test_memory(be, mid)


@pytest.mark.asyncio
async def test_content_change_fences_older_revision(backend_case):
    """A newer content revision fences out an older revision's vector write."""
    engine, be, dim = backend_case
    mid = f"cm_{engine}_{uuid.uuid4().hex[:10]}"
    try:
        await _insert(be, mid, "alpha revision text", dim)
        async with be.transactional() as tx:
            rev_alpha = await be.memories.fetch_memory_content_revision(tx, mid)

        # Commit a newer content revision through the ABC update path.
        async with be.transactional() as tx:
            row = await be.memories.update_memory(tx, mid, visibility=_ROOT, fields={"content": "bravo revision text"})
        assert row is not None, f"[{engine}] content update must return the row"
        # CROSS-T02 (review round 2): the returned row is the POST-WRITE
        # image. On SQLite/MySQL/MariaDB/Oracle/Db2 the stored hash is
        # maintained in application code inside update_memory, so the
        # returned ``content_hash`` must already be the NEW revision —
        # if it still carried the old alpha hash, route-level capture of
        # the revision from this row would fence every content PATCH out.
        assert row.get("content_hash") is not None, (
            f"[{engine}] update_memory must project content_hash on the post-write row image"
        )
        async with be.transactional() as tx:
            rev_bravo = await be.memories.fetch_memory_content_revision(tx, mid)
        assert rev_bravo != rev_alpha, f"[{engine}] content change must move the revision"
        assert row["content_hash"] == rev_bravo, (
            f"[{engine}] the update_memory return row must carry the NEW "
            f"content revision ({row['content_hash']!r} != {rev_bravo!r}) — "
            f"not the pre-update hash — so route-level capture fences on "
            f"the committed value"
        )

        # The older revision can no longer write; the newer one can.
        async with be.transactional() as tx:
            older = await be.memories.set_memory_embedding_if_revision(
                tx, mid, _vec(dim, 4), expected_revision=rev_alpha
            )
        assert older is False, f"[{engine}] older revision must be fenced out after a content change"
        async with be.transactional() as tx:
            newer = await be.memories.set_memory_embedding_if_revision(
                tx, mid, _vec(dim, 5), expected_revision=rev_bravo
            )
        assert newer is True, f"[{engine}] newer revision must apply its vector"

        # An older revision's failure-path clear must not clear the newer vector.
        async with be.transactional() as tx:
            older_clear = await be.memories.clear_memory_embedding_if_revision(tx, mid, expected_revision=rev_alpha)
        assert older_clear is False, f"[{engine}] older failure must not clear the newer revision's vector"
    finally:
        await _remove_test_memory(be, mid)


@pytest.mark.asyncio
async def test_delete_recreate_fences_old_revision(backend_case):
    """Delete/recreate during embedding must not receive the old vector."""
    engine, be, dim = backend_case
    mid = f"cm_{engine}_{uuid.uuid4().hex[:10]}"
    try:
        await _insert(be, mid, "alpha revision text", dim)
        async with be.transactional() as tx:
            rev_alpha = await be.memories.fetch_memory_content_revision(tx, mid)
        async with be.transactional() as tx:
            await be.memories.set_memory_embedding_if_revision(tx, mid, _vec(dim, 6), expected_revision=rev_alpha)

        # Delete the row. A deleted row exposes no live revision, and the
        # old revision's write is fenced out (deleted_at IS NOT NULL or the
        # row is gone).
        async with be.transactional() as tx:
            await be.memories.delete_memory(tx, mid, visibility=_ROOT, request_kind="admin_purge")
        async with be.transactional() as tx:
            gone = await be.memories.fetch_memory_content_revision(tx, mid)
        assert gone is None, f"[{engine}] deleted row must expose no revision"
        async with be.transactional() as tx:
            stale = await be.memories.set_memory_embedding_if_revision(
                tx, mid, _vec(dim, 7), expected_revision=rev_alpha
            )
        assert stale is False, f"[{engine}] delete must fence out the old revision's vector"

        # Recreate under the same id with new content. Whether the backend
        # hard-deleted (fresh row, new revision) or soft-deleted (the insert
        # conflicts and the row stays deleted), the OLD revision must remain
        # fenced out — it can never land on the recreated/deleted row.
        await _insert(be, mid, "charlie recreated text", dim)
        async with be.transactional() as tx:
            stale_again = await be.memories.set_memory_embedding_if_revision(
                tx, mid, _vec(dim, 7), expected_revision=rev_alpha
            )
        assert stale_again is False, f"[{engine}] delete/recreate must fence out the old revision's vector"
        async with be.transactional() as tx:
            current = await be.memories.fetch_memory_content_revision(tx, mid)
        if current is not None and current != rev_alpha:
            # A genuinely recreated live row accepts its own new revision.
            async with be.transactional() as tx:
                fresh = await be.memories.set_memory_embedding_if_revision(
                    tx, mid, _vec(dim, 8), expected_revision=current
                )
            assert fresh is True, f"[{engine}] recreated row must accept its own revision's vector"
    finally:
        await _remove_test_memory(be, mid)


@pytest.mark.asyncio
async def test_upsert_absent_memory_writes_no_side_table_row(backend_case):
    """An unconditional upsert for an absent memory id is a clean no-op.

    The existence guard (mirror UPDATE rowcount on SQLite, the gated
    INSERT ... SELECT on MariaDB) ensures no ``memory_embeddings`` join
    row is created for a memory that does not exist. The other four
    engines store the vector inline on ``memories`` itself, so an
    absent-row UPDATE is naturally a no-op with no side table to guard.
    """
    engine, be, dim = backend_case
    if engine not in ("sqlite", "mariadb"):
        pytest.skip(f"{engine}: inline vector storage has no separate side table")
    absent = f"cm_absent_{uuid.uuid4().hex[:10]}"
    async with be.transactional() as tx:
        await be.memories.upsert_memory_embedding(tx, absent, _vec(dim, 9))
    async with be.transactional() as tx:
        if engine == "sqlite":
            cur = await tx.conn.execute("SELECT id FROM memories WHERE id = ?", (absent,))
            assert await cur.fetchone() is None, "upsert must not fabricate a memories row"
            cur = await tx.conn.execute("SELECT memory_id FROM memory_embeddings WHERE memory_id = ?", (absent,))
            assert await cur.fetchone() is None, "upsert for an absent memory must not leave a dangling join row"
        else:
            async with tx.conn.cursor() as cursor:
                await cursor.execute("SELECT id FROM memories WHERE id = %s", (absent,))
                assert await cursor.fetchone() is None, "upsert must not fabricate a memories row"
                await cursor.execute("SELECT memory_id FROM memory_embeddings WHERE memory_id = %s", (absent,))
                assert await cursor.fetchone() is None, "upsert for an absent memory must not leave a dangling join row"


@pytest.mark.asyncio
async def test_fenced_set_mirror_and_side_tables_roll_back_together(backend_case):
    """Mirror + side-table writes are atomic on the caller's transaction.

    A fenced set applied inside a transaction that later rolls back must
    leave BOTH the ``memories.embedding`` mirror and the join row
    untouched; a committed set must leave both present. SQLite-specific
    raw side-table inspection.
    """
    engine, be, dim = backend_case
    if engine != "sqlite":
        pytest.skip(f"{engine}: raw side-table inspection is SQLite-specific")
    mid = f"cm_atomic_{uuid.uuid4().hex[:10]}"
    try:
        await _insert(be, mid, "atomicity probe text", dim)
        async with be.transactional() as tx:
            rev = await be.memories.fetch_memory_content_revision(tx, mid)

        # Apply inside a transaction that fails before commit.
        with pytest.raises(RuntimeError, match="rollback probe"):
            async with be.transactional() as tx:
                applied = await be.memories.set_memory_embedding_if_revision(
                    tx, mid, _vec(dim, 10), expected_revision=rev
                )
                assert applied is True
                raise RuntimeError("rollback probe")

        async with be.transactional() as tx:
            cur = await tx.conn.execute("SELECT embedding FROM memories WHERE id = ?", (mid,))
            row = await cur.fetchone()
            assert row is not None and row["embedding"] is None, "rollback must undo the mirror write"
            cur = await tx.conn.execute("SELECT memory_id FROM memory_embeddings WHERE memory_id = ?", (mid,))
            assert await cur.fetchone() is None, "rollback must undo the join-row write"

        # A committed set leaves mirror and join row present together.
        async with be.transactional() as tx:
            applied = await be.memories.set_memory_embedding_if_revision(tx, mid, _vec(dim, 11), expected_revision=rev)
        assert applied is True
        async with be.transactional() as tx:
            cur = await tx.conn.execute("SELECT embedding FROM memories WHERE id = ?", (mid,))
            row = await cur.fetchone()
            assert row is not None and row["embedding"] is not None, "commit must persist the mirror"
            cur = await tx.conn.execute("SELECT memory_id FROM memory_embeddings WHERE memory_id = ?", (mid,))
            assert await cur.fetchone() is not None, "commit must persist the join row"
    finally:
        await _remove_test_memory(be, mid)


@pytest.mark.asyncio
async def test_fenced_mutation_idempotent_on_matching_revision(backend_case):
    """Re-apply / re-clear on the still-matching revision reports the fence match.

    The ABC contract says ``True`` means the fence matched (the vector was
    applied, or was already current) and ``False`` means the fence did not
    match. A backend that derives its boolean from the write's changed-rows
    count (``ON DUPLICATE KEY UPDATE`` / ``DELETE`` rowcount) reports
    ``False`` on an identical re-apply or an already-cleared row — this
    pins the match-semantics contract on every live engine.
    """
    engine, be, dim = backend_case
    mid = f"cm_idem_{engine}_{uuid.uuid4().hex[:10]}"
    try:
        await _insert(be, mid, "idempotency probe text", dim)
        async with be.transactional() as tx:
            rev = await be.memories.fetch_memory_content_revision(tx, mid)

        # Apply twice with the same revision: both writes match the fence.
        async with be.transactional() as tx:
            first = await be.memories.set_memory_embedding_if_revision(tx, mid, _vec(dim, 12), expected_revision=rev)
        assert first is True, f"[{engine}] first apply must match the fence"
        async with be.transactional() as tx:
            second = await be.memories.set_memory_embedding_if_revision(tx, mid, _vec(dim, 12), expected_revision=rev)
        assert second is True, (
            f"[{engine}] identical re-apply on the matching revision must still report True "
            f"(the fence matched; it is not a changed-rows signal)"
        )

        # Clear twice: the second clear is fenced-out only by revision
        # mismatch, not by the join row being absent.
        async with be.transactional() as tx:
            clear_one = await be.memories.clear_memory_embedding_if_revision(tx, mid, expected_revision=rev)
        assert clear_one is True, f"[{engine}] first clear must match the fence"
        async with be.transactional() as tx:
            clear_two = await be.memories.clear_memory_embedding_if_revision(tx, mid, expected_revision=rev)
        assert clear_two is True, f"[{engine}] matching-revision clear of an already-cleared row must still report True"
    finally:
        await _remove_test_memory(be, mid)


def test_postgres_content_hash_is_stored_generated_column():
    """Pin the schema premise the Postgres fence relies on.

    The Postgres conditional mutations fence on ``memories.content_hash``.
    That column must be a STORED generated column over CRLF-normalized
    content so the persisted hash is maintained by the database itself
    (single source of truth) for every writer, not only the API path.
    Static migration check — no live database required.
    """
    from pathlib import Path

    migration = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations" / "migrations_v5_0_2_artemis_dedup.sql"
    sql = migration.read_text(encoding="utf-8")
    assert "content_hash TEXT GENERATED ALWAYS AS" in sql, "Postgres content_hash must be a generated column"
    assert ") STORED;" in sql, "Postgres content_hash must be STORED, not virtual"
    # The generated expression normalizes CRLF/CR before hashing, matching
    # the revision the API commits and the fence compares against.
    assert "replace(replace(content, E'\\r\\n', E'\\n'), E'\\r', E'\\n')" in sql
    assert "'sha256'" in sql
