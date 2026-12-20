"""The first-creation insert is conflict-safe per dialect.

A concurrent first compile must not be resolved by catching a database error
and running another query: on Postgres a failed statement aborts the whole
transaction, so the follow-up query cannot run, and a broad integrity-error
catch cannot tell a duplicate key from any other constraint violation. The
insert itself is therefore rendered so a duplicate is a no-op, and only the
zero-rows-inserted result is treated as the lost claim.

The rendered SQL is asserted per dialect here; behaviour is exercised against
the SQLite engine in ``test_pinakes_review_lifecycle``.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from mnemos.persistence.pinakes_review import _Ops, _conflict_safe_insert

#: The first-creation insert now carries ``source_metadata`` between the
#: reviewer and the invalidation stamp, so the source trust record is written
#: with the same conflict-safe statement that creates the row. That column is
#: NULL on first creation; the count below reflects the wider column list.
INSERT = (
    "INSERT INTO pinakes_review "
    "(namespace, slug, state, content_hash, confidence, revision, "
    "reviewer, source_metadata, invalidated_at, updated_at) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)

#: Bound values for ``INSERT``: the row key, the state, the hash, the score,
#: the revision, the author, the source metadata, the invalidation stamp and
#: the update stamp.
ROW_PARAMS = ("corpus", "guides/onboarding", "draft", "h1", 0.5, 1, None, None, None, None)


def _render(dialect: str) -> str:
    return " ".join(_conflict_safe_insert(_Ops(SimpleNamespace(conn=None), dialect), INSERT).split())


@pytest.mark.parametrize("dialect", ["postgres", "sqlite"])
def test_standard_dialects_name_the_conflict_target(dialect):
    """Both engines accept a targetless clause; the row key is named anyway.

    PostgreSQL and SQLite both permit ``ON CONFLICT DO NOTHING`` without a
    conflict target. The target is named so the no-op is scoped to the row-key
    race this insert resolves instead of laundering any other unique
    violation into a silent zero-row insert.
    """

    rendered = _render(dialect)
    assert rendered.endswith("ON CONFLICT (namespace, slug) DO NOTHING")
    assert " ON CONFLICT DO NOTHING" not in rendered
    assert rendered.count("VALUES") == 1
    assert rendered.count("?") == len(ROW_PARAMS)


def test_mysql_family_uses_insert_ignore():
    rendered = _render("mysql")
    assert rendered.startswith("INSERT IGNORE INTO pinakes_review ")
    assert "ON CONFLICT" not in rendered
    assert rendered.count("?") == len(ROW_PARAMS)


@pytest.mark.parametrize("dialect", ["oracle", "db2"])
def test_oracle_and_db2_guard_the_insert_with_not_exists(dialect):
    """The guarded shape is written out, not spliced from the ``VALUES`` text."""

    rendered = _render(dialect)
    assert rendered.startswith(
        "INSERT INTO pinakes_review "
        "(namespace, slug, state, content_hash, confidence, revision, "
        "reviewer, source_metadata, invalidated_at, updated_at) SELECT "
    )
    assert " FROM dual " in rendered
    assert "VALUES" not in rendered
    assert rendered.endswith("WHERE NOT EXISTS (SELECT 1 FROM pinakes_review WHERE namespace = ? AND slug = ?)")
    # One placeholder per column in the SELECT list, in column order.
    select_list = rendered.split(" SELECT ", 1)[1].split(" FROM dual", 1)[0]
    assert [part.strip() for part in select_list.split(",")] == [
        "?",
        "?",
        "?",
        "?",
        "?",
        "?",
        "?",
        "?",
        "?",
        "?",
    ]
    # The guarded shape binds the row key a second time.
    assert rendered.count("?") == len(ROW_PARAMS) + 2


def test_oracle_mapping_is_by_position_across_the_full_column_list():
    """Each bound value lands on its named column, ``revision`` included."""
    rendered = _render("oracle")
    columns = rendered.split("(", 2)[1].split(")")[0]
    select_list = rendered.split(" SELECT ", 1)[1].split(" FROM dual", 1)[0]
    assert [c.strip() for c in columns.split(",")] == [
        "namespace",
        "slug",
        "state",
        "content_hash",
        "confidence",
        "revision",
        "reviewer",
        "source_metadata",
        "invalidated_at",
        "updated_at",
    ]
    assert len(select_list.split(",")) == len(columns.split(","))


def test_guarded_render_rejects_a_value_column_mismatch():
    """A mismatched template is refused instead of becoming shifted SQL."""
    from mnemos.persistence.pinakes_review import _guarded_insert_sql

    with pytest.raises(ValueError):
        _guarded_insert_sql(
            "INSERT INTO pinakes_review "
            "(namespace, slug, state, content_hash, confidence, revision, "
            "reviewer, source_metadata, invalidated_at, updated_at) "
            "VALUES (?, ?, ?)"
        )


def test_conflict_insert_never_raises_then_queries():
    """No dialect's first-creation statement depends on an error handler."""

    for dialect in ("postgres", "sqlite", "mysql", "oracle", "db2"):
        rendered = _render(dialect).lower()
        for forbidden in ("savepoint", "rollback", "begin"):
            assert forbidden not in rendered, (dialect, forbidden)


def test_unknown_dialect_is_refused():
    with pytest.raises(ValueError):
        _render("clickhouse")


def test_adapter_has_no_integrity_error_race_handler():
    """The raise-then-query race handler is gone from the adapter module."""
    import mnemos.persistence.pinakes_review as adapter

    assert not hasattr(adapter, "_integrity_error_classes")
    assert not hasattr(adapter, "_INTEGRITY_ERRORS")
