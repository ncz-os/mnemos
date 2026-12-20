"""First-creation binding per dialect, exercised through the adapter.

The insert itself is rendered per dialect (see
``test_pinakes_review_conflict_insert``); this file runs the adapter's
``_insert_first_row`` against a recording driver so the bound parameters that
ship alongside each rendered shape are pinned too: the key is bound once on
the dialect that lets a duplicate be a no-op, and twice on the dialect that
guards the insert with ``NOT EXISTS`` on the row key.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
import pytest

from mnemos.persistence.pinakes_review import PinakesReviewAdapter
from mnemos.persistence.base import StaleContentHash
from mnemos.persistence.worker_lifecycle import _Ops
from mnemos.persistence.sqlite import SqliteBackend

NS = "corpus"
SLUG = "guides/onboarding"

ROW = {
    "namespace": "corpus",
    "slug": "guides/onboarding",
    "state": "draft",
    "content_hash": "h1",
    "confidence": None,
    "author": None,
    "invalidate": False,
    # The source trust column is written by the first-creation insert too; on a
    # fresh letter there is no source metadata yet, so it binds NULL.
    "source_metadata": None,
}


def _run(dialect: str) -> tuple[str, tuple[object, ...]]:
    calls: list[tuple[str, list[object]]] = []

    class _Cursor:
        rowcount = 1
        description = None

        async def execute(self, sql, params):
            calls.append((" ".join(str(sql).split()), list(params)))
            return _Cursor()

        async def fetchone(self):
            return None

        async def fetchall(self):
            return []

        async def close(self):
            return None

    class _Connection:
        async def execute(self, sql, *params):  # the SQLite connection path
            bound = params[0] if len(params) == 1 and isinstance(params[0], (tuple, list)) else params
            calls.append((" ".join(str(sql).split()), list(bound)))
            if str(sql).lstrip().upper().startswith("INSERT"):
                return "INSERT 0 1"
            return None  # the read after the insert finds nothing

        def cursor(self):
            return _Cursor()

    class _Transaction:
        pass

    _Transaction.__name__ = dialect.capitalize() + "Transaction"
    tx = _Transaction()
    tx.conn = _Connection()

    try:
        asyncio.run(
            PinakesReviewAdapter()._insert_first_row(  # noqa: SLF001 - the unit under test
                tx,
                _Ops(tx, dialect),
                **ROW,
            )
        )
    except (RuntimeError, AttributeError, TypeError, StaleContentHash):
        # The read after the insert finds nothing in this double; the insert
        # itself has already been recorded, which is all this test asserts.
        pass
    statement, bound = calls[0]
    return statement, tuple(bound)


@pytest.mark.parametrize("dialect", ["postgres", "sqlite"])
def test_standard_dialects_bind_the_row_key_once(dialect):
    statement, params = _run(dialect)
    assert statement.endswith("ON CONFLICT (namespace, slug) DO NOTHING")
    # namespace, slug, state, hash, confidence, author, source_metadata,
    # invalidated_at, updated_at -- the source trust column was added to the
    # first-creation insert, so the bound count is one wider than before.
    assert len(params) == 9


@pytest.mark.parametrize("dialect", ["oracle", "db2"])
def test_guarded_dialects_bind_the_row_key_twice(dialect):
    statement, params = _run(dialect)
    assert "WHERE NOT EXISTS" in statement
    # The row key is bound first for the SELECT list, again for the guard, so
    # the guard's values are the last two parameters. The SELECT list is one
    # column wider now that it carries source_metadata.
    assert len(params) == 9 + 2
    assert params[-2:] == ("corpus", "guides/onboarding")


def test_mysql_binds_the_row_key_once_and_ignores_a_duplicate():
    statement, params = _run("mysql")
    assert statement.startswith("INSERT IGNORE INTO pinakes_review ")
    assert len(params) == 9


async def _create_letter(backend, content_hash):
    async with backend.transactional() as tx:
        return await backend.pinakes_review.record_content_write(
            tx,
            namespace=NS,
            slug=SLUG,
            content_hash=content_hash,
            expected_content_hash=None,
            create_only=True,
        )


def test_the_rendered_insert_carries_the_literal_revision_one(tmp_path):
    """The revision column is the literal 1, so it takes no bound value."""

    async def body(backend):
        await _create_letter(backend, "h1")
        async with backend.transactional() as tx:
            row = await backend.pinakes_review.get(tx, namespace=NS, slug=SLUG)
        assert row["revision"] == 1

    _run_backend(tmp_path, body)


def test_post_insert_read_runs_on_the_callers_transaction(tmp_path):
    """The read-back after the insert uses the same transaction as the write.

    ``_insert_first_row`` is handed an ``_Ops`` wrapper; the read-back must go
    through the adapter's own ``get``/``_ops`` path on the caller's
    transaction rather than reaching for ``ops.tx`` or another connection, so
    the insert and the row it returns are on one handle.
    """

    async def body(backend):
        repo = backend.pinakes_review
        seen: list[object] = []
        real_get = type(repo).get

        async def recording_get(self, tx, **kwargs):
            seen.append(tx)
            return await real_get(self, tx, **kwargs)

        type(repo).get = recording_get
        try:
            async with backend.transactional() as tx:
                row = await repo.record_content_write(
                    tx,
                    namespace=NS,
                    slug=SLUG,
                    content_hash="h1",
                    expected_content_hash=None,
                    create_only=True,
                )
                assert seen and all(handle is tx for handle in seen)
        finally:
            type(repo).get = real_get
        assert row["content_hash"] == "h1"
        assert row["revision"] == 1

    _run_backend(tmp_path, body)


# ── behaviour on the SQLite engine ─────────────────────────────────────────
#
# The shapes above are rendered without a server. These run the same code
# against SQLite so the rendered clause is executed, not only string-matched.


async def _with_backend(tmp_path, body):
    backend = SqliteBackend(tmp_path / "pinakes-review-adapter.db", SimpleNamespace())
    await backend.open()
    try:
        return await body(backend)
    finally:
        await backend.close()


def _run_backend(tmp_path, body):
    return asyncio.run(_with_backend(tmp_path, body))


def test_first_creation_inserts_a_row_through_the_rendered_statement(tmp_path):
    async def body(backend):
        async with backend.transactional() as tx:
            row = await backend.pinakes_review.record_content_write(
                tx,
                namespace=NS,
                slug=SLUG,
                content_hash="h1",
                expected_content_hash=None,
                confidence=0.8,
                create_only=True,
            )
        return row

    row = _run_backend(tmp_path, body)
    assert row["namespace"] == NS
    assert row["slug"] == SLUG
    assert row["content_hash"] == "h1"
    assert row["state"] == "draft"
    assert float(row["confidence"]) == pytest.approx(0.8)
    assert row["revision"] == 1


def test_a_unique_violation_outside_the_row_key_is_not_made_a_no_op(tmp_path):
    """The named conflict target does not swallow other unique violations.

    A targetless ``ON CONFLICT DO NOTHING`` turns *any* failed unique
    constraint into a silent no-op. Naming ``(namespace, slug)`` keeps a
    second unique index failing loudly, so a real constraint bug is not
    mistaken for the first-creation race.
    """

    async def body(backend):
        async with backend.transactional() as tx:
            await tx.conn.execute("CREATE UNIQUE INDEX ux_pinakes_review_hash ON pinakes_review(content_hash)")
            await backend.pinakes_review.record_content_write(
                tx,
                namespace=NS,
                slug=SLUG,
                content_hash="shared",
                expected_content_hash=None,
                create_only=True,
            )
        with pytest.raises(Exception) as caught:
            async with backend.transactional() as tx:
                await backend.pinakes_review.record_content_write(
                    tx,
                    namespace=NS,
                    slug="guides/other",
                    content_hash="shared",
                    expected_content_hash=None,
                    create_only=True,
                )
        # Not the lost-claim signal: the row key is free, so this is a
        # genuine constraint violation that must surface.
        assert not isinstance(caught.value, StaleContentHash)

    _run_backend(tmp_path, body)


def test_first_creation_against_an_existing_row_is_a_lost_claim(tmp_path):
    async def body(backend):
        async with backend.transactional() as tx:
            await backend.pinakes_review.record_content_write(
                tx,
                namespace=NS,
                slug=SLUG,
                content_hash="winner",
                expected_content_hash=None,
                create_only=True,
            )
        with pytest.raises(StaleContentHash):
            async with backend.transactional() as tx:
                await backend.pinakes_review.record_content_write(
                    tx,
                    namespace=NS,
                    slug=SLUG,
                    content_hash="loser",
                    expected_content_hash=None,
                    create_only=True,
                )
        async with backend.transactional() as tx:
            row = await backend.pinakes_review.get(tx, namespace=NS, slug=SLUG)
        assert row["content_hash"] == "winner"
        assert row["revision"] == 1

    _run_backend(tmp_path, body)
