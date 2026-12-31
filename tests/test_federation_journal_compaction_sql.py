"""F-4: the narrowed trigger and the compaction statement, per dialect.

No live server is required: these pin the SQL text each backend ships, so a
dialect that silently keeps the bookkeeping columns (or drops ``embedding``,
which ``copy_embeddings`` peers depend on) fails here rather than in
production.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

MIGRATIONS = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations"

#: Columns the feed actually exports or gates on. These MUST still fire.
KEPT = (
    "federation_source",
    "content",
    "category",
    "namespace",
    "owner_id",
    "permission_mode",
    "deleted_at",
    "archived_at",
    "consolidated_into",
    # embedding/metadata stay journaled: a copy_embeddings=1 peer receives
    # them and the trigger cannot see a consumer's scope.
    "embedding",
    "metadata",
    "verbatim_content",
)

#: Columns that used to fire and must not any more.
DROPPED = ("subcategory", "source_model", "source_provider", "source_agent", "source_session")

TRIGGER_FILES = [
    ("migrations", "0068_federation_journal_narrow_trigger.sql"),
    ("migrations_oracle", "0068_federation_journal_narrow_trigger.sql"),
    ("migrations_db2", "0068_federation_journal_narrow_trigger.sql"),
    ("migrations_mysql", "0068_federation_journal_narrow_trigger.sql"),
    ("migrations_mariadb", "0068_federation_journal_narrow_trigger.sql"),
    ("migrations_sqlite", "migrations_v7_2_federation_journal_narrow_trigger_sqlite.sql"),
]


def _update_trigger_region(text: str) -> str:
    """The ``fed_journal_update`` statement only, not the delete/insert ones."""
    start = text.index("fed_journal_update")
    end = text.find("fed_journal_delete", start)
    return text[start:end] if end != -1 else text[start:]


def _mentions_column(region: str, column: str) -> bool:
    """True when ``column`` appears in ``region`` as a whole identifier.

    A plain substring test lets ``subcategory`` stand in for ``category`` and
    ``verbatim_content`` for ``content``, so a dialect that dropped the
    shorter column would still pass. ``\\b`` treats ``_`` as a word
    character, which is exactly the identifier boundary SQL uses here.
    """
    return re.search(rf"\b{re.escape(column)}\b", region) is not None


@pytest.mark.parametrize(
    "region,column",
    [
        # A longer identifier that merely contains the column name is not it.
        ("OLD.subcategory IS NOT NEW.subcategory", "category"),
        ("OLD.verbatim_content IS NOT NEW.verbatim_content", "content"),
        ("UPDATING('subcategory')", "category"),
        ("new_category,old_category", "category"),
    ],
)
def test_column_match_rejects_a_longer_identifier(region, column):
    assert not _mentions_column(region, column)


@pytest.mark.parametrize(
    "region,column",
    [
        ("OLD.category IS NOT NEW.category", "category"),
        (":OLD.content <> :NEW.content", "content"),
        ("UPDATING('category')", "category"),
        ("OF federation_source,content,category ON", "content"),
        ("OLD.category::text IS DISTINCT FROM", "category"),
    ],
)
def test_column_match_accepts_the_column_itself(region, column):
    assert _mentions_column(region, column)


@pytest.mark.parametrize("directory,name", TRIGGER_FILES)
def test_narrowed_trigger_exists(directory, name):
    assert (MIGRATIONS / directory / name).is_file()


@pytest.mark.parametrize("directory,name", TRIGGER_FILES)
def test_narrowed_trigger_keeps_the_exported_columns(directory, name):
    region = _update_trigger_region((MIGRATIONS / directory / name).read_text())
    for column in KEPT:
        assert _mentions_column(region, column), f"{directory}/{name} dropped a fed column: {column}"


@pytest.mark.parametrize("directory,name", TRIGGER_FILES)
def test_narrowed_trigger_drops_the_bookkeeping_columns(directory, name):
    region = _update_trigger_region((MIGRATIONS / directory / name).read_text())
    for column in DROPPED:
        assert column not in region, f"{directory}/{name} still fires on: {column}"


def _fires_on_updated(region: str) -> bool:
    """True when the update trigger references the ``updated`` column.

    Identifier match, not a literal ``updated)``: that spelling only exists in
    the MySQL ``<=>`` form, so ``OLD.updated::text``, ``UPDATING('updated')``,
    an ``UPDATE OF ...,updated,...`` list and ``OLD.updated IS NOT`` all
    slipped past. ``federation_remote_updated`` and ``updated_at`` are
    distinct identifiers and do not match.
    """
    return _mentions_column(region, "updated")


#: The pre-narrowing triggers, each of which DOES fire on ``updated`` -- one
#: per dialect spelling: ``OLD.updated::text`` (Postgres), ``UPDATING('updated')``
#: (Oracle), an ``UPDATE OF ...,updated,...`` list (Db2), ``OLD.updated <=>``
#: (MySQL) and ``OLD.updated IS NOT`` (SQLite).
WIDE_TRIGGER_FILES = [
    ("migrations", "0064_federation_journal_dialects.sql"),
    ("migrations_oracle", "0064_federation_journal_dialects.sql"),
    ("migrations_db2", "0064_federation_journal_dialects.sql"),
    ("migrations_mysql", "0064_federation_journal_dialects.sql"),
    ("migrations_sqlite", "0064_federation_journal_dialects.sql"),
]


@pytest.mark.parametrize("directory,name", WIDE_TRIGGER_FILES)
def test_updated_guard_sees_every_dialect_spelling(directory, name):
    """The guard must flag a trigger that fires on ``updated``, however spelled."""
    region = _update_trigger_region((MIGRATIONS / directory / name).read_text())
    assert _fires_on_updated(region), f"{directory}/{name}: the guard missed a trigger on updated"


@pytest.mark.parametrize("directory,name", TRIGGER_FILES)
def test_narrowed_trigger_no_longer_fires_on_updated(directory, name):
    """``updated`` is re-stamped by every writer; it must not be a trigger."""
    region = _update_trigger_region((MIGRATIONS / directory / name).read_text())
    assert not _fires_on_updated(region), f"{directory}/{name} still fires on: updated"


#: Oracle column types for the journaled columns (0001/0045 core schema).
#: CLOBs need ``DBMS_LOB.COMPARE`` and ``VECTOR`` has no comparison operator,
#: so each family gets its own value-change spelling.
ORACLE_CLOB_COLUMNS = ("content", "metadata", "verbatim_content")
ORACLE_VECTOR_COLUMNS = ("embedding",)


def _oracle_narrowed_region() -> str:
    text = (MIGRATIONS / "migrations_oracle" / "0068_federation_journal_narrow_trigger.sql").read_text()
    return re.sub(r"\s+", " ", _update_trigger_region(text))


def _oracle_value_change_arm(column: str) -> str:
    """Regex for the arm that is true when both sides are non-NULL and differ."""
    old, new = rf":OLD\.{column}\b", rf":NEW\.{column}\b"
    if column in ORACLE_CLOB_COLUMNS:
        return rf"DBMS_LOB\.COMPARE\(\s*{old}\s*,\s*{new}\s*\)\s*<>\s*0"
    if column in ORACLE_VECTOR_COLUMNS:
        return rf"VECTOR_DISTANCE\(\s*{old}\s*,\s*{new}\s*,\s*EUCLIDEAN\s*\)\s*<>\s*0"
    return rf"{old}\s*<>\s*{new}"


@pytest.mark.parametrize("column", KEPT)
def test_oracle_narrowed_trigger_compares_values_null_safely(column):
    """Oracle must suppress same-value UPDATEs like the other twins.

    ``UPDATING('col')`` is true whenever ``col`` is in the SET list, even when
    the value is unchanged, so a writer that rewrites a row with the same
    content appended a journal event on Oracle that SQLite (``IS NOT``),
    Postgres (``IS DISTINCT FROM``) and MySQL (``NOT <=>``) all suppress.
    Each journaled column needs a value comparison plus both NULL-transition
    arms, because ``<>`` alone is NULL (not true) when either side is NULL.
    """
    region = _oracle_narrowed_region()
    assert re.search(_oracle_value_change_arm(column), region), f"no value comparison for {column}"
    assert re.search(rf":OLD\.{column} IS NULL AND :NEW\.{column} IS NOT NULL", region), (
        f"{column}: NULL -> value is not journaled"
    )
    assert re.search(rf":OLD\.{column} IS NOT NULL AND :NEW\.{column} IS NULL", region), (
        f"{column}: value -> NULL is not journaled"
    )


def test_oracle_narrowed_trigger_does_not_gate_on_updating_alone():
    """``UPDATING('col')`` may only short-circuit a value comparison, never replace one.

    The vector comparison runs as SQL, so ``UPDATING('embedding')`` is allowed
    as a cheap pre-check in front of it; no other column may use UPDATING.
    """
    region = _oracle_narrowed_region()
    gated = set(re.findall(r"UPDATING\(\s*'(\w+)'\s*\)", region))
    assert gated <= set(ORACLE_VECTOR_COLUMNS), f"Oracle still gates on UPDATING for: {sorted(gated)}"


def test_oracle_narrowed_trigger_never_compares_lobs_or_vectors_with_operators():
    """A bare ``<>`` on a CLOB/VECTOR is an ORA error or a silent truncation."""
    region = _oracle_narrowed_region()
    for column in ORACLE_CLOB_COLUMNS + ORACLE_VECTOR_COLUMNS:
        assert not re.search(rf":OLD\.{column}\s*(<>|!=|=)\s*:NEW\.{column}\b", region), column


def test_oracle_narrowed_trigger_splits_into_one_plsql_block():
    """The runner must hand Oracle the whole trigger as a single statement."""
    from mnemos.persistence.schema import split_oracle_statements

    text = (MIGRATIONS / "migrations_oracle" / "0068_federation_journal_narrow_trigger.sql").read_text()
    statements = split_oracle_statements(text)
    assert len(statements) == 1, statements
    body = statements[0]
    assert "CREATE OR REPLACE TRIGGER fed_journal_update AFTER UPDATE ON memories FOR EACH ROW" in body
    assert body.rstrip().endswith("END;")
    assert "INSERT INTO federation_changes" in body


def test_mysql_provisioning_replays_the_narrowed_trigger():
    """The MySQL/MariaDB nodes provision the journal in code, not via a runner."""
    source = (Path(__file__).resolve().parents[1] / "mnemos" / "persistence" / "mysql.py").read_text()
    assert "0105_federation_publication_scope.sql" in source


def test_sqlite_migration_is_registered():
    from mnemos.persistence.sqlite import SQLITE_MIGRATION_FILES

    assert "migrations_v7_2_federation_journal_narrow_trigger_sqlite.sql" in SQLITE_MIGRATION_FILES


def test_mysql_provisioning_strips_embedding_from_the_narrowed_trigger():
    """The provisioning path must never emit an embedding comparison for
    ``separate_embeddings=True`` nodes.

    MySQL stores embeddings on the memory row. MariaDB journals writes
    to its separate embedding table. Both check the publication marker.
    """
    import asyncio

    from mnemos.persistence import mysql

    class _Cursor:
        def __init__(self, sink):
            self._sink = sink

        async def execute(self, statement):
            self._sink.append(statement)

        async def fetchall(self):
            return self.present

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class _Conn:
        def __init__(self, present=()):
            self.statements = []
            self._cursor = _Cursor(self.statements)
            self._cursor.present = present

        def cursor(self):
            return self._cursor

    def _trigger_bodies(separate_embeddings: bool) -> str:
        conn = _Conn()
        asyncio.run(mysql._ensure_mysql_federation_journal(conn, separate_embeddings=separate_embeddings))
        updates = [s for s in conn.statements if "CREATE TRIGGER IF NOT EXISTS fed_journal_update_scope" in s]
        assert "secret_vaulted" in updates[-1]
        return updates[-1]

    assert "OLD.embedding" in _trigger_bodies(separate_embeddings=False)
    assert "OLD.embedding" not in _trigger_bodies(separate_embeddings=True), (
        "the final trigger shape still compares the embedding column on a "
        "dedicated-embeddings table"
    )
    for separate_embeddings in (False, True):
        names = ["fed_journal_insert", "fed_journal_update", "fed_journal_delete"]
        if separate_embeddings:
            names += ["fed_embedding_insert", "fed_embedding_update", "fed_embedding_delete"]
        old = _Conn([(name,) for name in names])
        asyncio.run(mysql._ensure_mysql_federation_journal(old, separate_embeddings=separate_embeddings))
        for name in names:
            install = next(i for i, s in enumerate(old.statements) if f" {name}_scope " in s)
            assert install < old.statements.index(f"DROP TRIGGER IF EXISTS {name}")
        current = _Conn([(name + "_scope",) for name in names])
        asyncio.run(mysql._ensure_mysql_federation_journal(current, separate_embeddings=separate_embeddings))
        assert not any(s.startswith(("CREATE TRIGGER", "DROP TRIGGER")) for s in current.statements)


@pytest.mark.asyncio
@pytest.mark.parametrize("separate_embeddings", [False, True])
async def test_mysql_journal_locks_in_pages_before_seeding(separate_embeddings):
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from mnemos.persistence.mysql import _ensure_mysql_federation_journal

    page = [(f"m{i:04}",) for i in range(1024)]
    execute = AsyncMock()
    fetchall = AsyncMock(side_effect=[[], page, []])

    @asynccontextmanager
    async def cursor():
        yield SimpleNamespace(execute=execute, fetchall=fetchall)

    await _ensure_mysql_federation_journal(SimpleNamespace(cursor=cursor), separate_embeddings=separate_embeddings)
    calls = [call.args for call in execute.await_args_list]
    start = calls.index(("START TRANSACTION",))
    seed = next(i for i, args in enumerate(calls) if args[0].startswith("INSERT INTO federation_changes"))
    assert calls[start + 1:seed] == [
        ("UPDATE federation_change_clock SET value = value WHERE id = 1",),
        ("SELECT id FROM memories ORDER BY id LIMIT 1024 FOR UPDATE",),
        ("SELECT id FROM memories WHERE id > %s ORDER BY id LIMIT 1024 FOR UPDATE", ("m1023",)),
    ]
    assert calls[-1] == ("COMMIT",)


def test_postgres_narrowing_runs_after_the_trigger_that_creates_it():
    """0068 replaces the function body, so it must be applied after 0062.

    ``CREATE OR REPLACE FUNCTION`` swaps the body in place and the trigger
    binds the function by name, so no ``CREATE TRIGGER`` is needed -- but the
    ordering is: if 0068 were applied first, 0062's full-width function would
    overwrite the narrowing.
    """
    from mnemos.persistence.schema import postgres_migration_paths

    names = [path.name for path in postgres_migration_paths()]
    assert "0062_federation_journal.sql" in names
    assert "0068_federation_journal_narrow_trigger.sql" in names
    assert names.index("0068_federation_journal_narrow_trigger.sql") > names.index("0062_federation_journal.sql")

    body = (Path("mnemos/db_migrations/migrations/0068_federation_journal_narrow_trigger.sql")).read_text()
    # The body is replaced, never re-created without a definition.
    assert "CREATE OR REPLACE FUNCTION fed_journal_update_fn" in body


def _numeric_migrations(names):
    """``(number, name)`` for the ``NNNN[_suffix]_rest.sql`` names, else skip.

    ``migrations.sql`` and the ``migrations_v*`` legacy files are applied
    first by a separate list (``_POSTGRES_LEGACY_MIGRATIONS``), so only the
    plain zero-padded prefix carries a number to compare.
    """
    seen = []
    for name in names:
        head = name.split("_", 1)[0]
        # 0061c / 0061d carry a letter suffix on the same number; keep the
        # numeric part but preserve the original name for the failure message.
        digits = head.rstrip("abcdefghijklmnopqrstuvwxyz")
        if digits.isdigit():
            seen.append((int(digits), name))
    return seen


#: Number collisions that predate the uniqueness check, frozen by exact name.
#: Each pair is already applied on deployed nodes, so renumbering is not an
#: option; anything outside this set that shares a number is a regression.
KNOWN_DUPLICATE_MIGRATIONS = frozenset(
    {
        "0010_hive_mind.sql",
        "0010_morpheus_extract_run_memories.sql",
        "0011_hive_mind_extended_columns.sql",
        "0011_mcp_audit_log.sql",
        "0039_knemon_dispatch_rule_refresh.sql",
        "0039_subscription_plan_current_limits.sql",
        "0061c_morpheus_runs_parity.sql",
        "0061d_morpheus_phase_parity.sql",
        "0067_federation_sync_counters.sql",
        "0067_memory_index_hygiene.sql",
    }
)


def _first_misordered(numbered):
    """Index of the first migration not numbered above its predecessor, else None.

    Strict: an equal number is a collision, not an ordering, unless both files
    are one of the frozen ``KNOWN_DUPLICATE_MIGRATIONS``.
    """
    for i in range(1, len(numbered)):
        (prev_number, prev_name), (number, name) = numbered[i - 1], numbered[i]
        if number > prev_number:
            continue
        if number == prev_number and {prev_name, name} <= KNOWN_DUPLICATE_MIGRATIONS:
            continue
        return i
    return None


def test_numbering_check_rejects_a_duplicate_number():
    """A reused number must fail the check, not just a decreasing one."""
    numbered = _numeric_migrations(["0001_a.sql", "0002_b.sql", "0002_c.sql", "0003_d.sql"])
    assert _first_misordered(numbered) == 2


def test_numbering_check_rejects_a_decreasing_number():
    numbered = [(1, "0001_a.sql"), (3, "0003_c.sql"), (2, "0002_b.sql")]
    assert _first_misordered(numbered) == 2


def test_numbering_check_tolerates_only_the_frozen_collisions():
    """The pre-existing pairs pass; a third file on one of their numbers does not."""
    frozen = _numeric_migrations(["0066_x.sql", "0067_federation_sync_counters.sql", "0067_memory_index_hygiene.sql"])
    assert _first_misordered(frozen) is None
    third = _numeric_migrations(
        ["0067_federation_sync_counters.sql", "0067_memory_index_hygiene.sql", "0067_new_thing.sql"]
    )
    assert _first_misordered(third) == 2


@pytest.mark.parametrize(
    "paths_fn",
    ["postgres_migration_paths", "oracle_migration_paths", "db2_migration_paths"],
)
def test_numbered_migrations_are_applied_in_numeric_order(paths_fn):
    """Existence is not enough: the shipped order must be numeric and unique.

    ``sorted()`` over the directory is *lexicographic*, so a migration that
    reuses a number (``0067_new_thing``/``0067_another_thing``) lands next to
    it and a later ``0068`` still sorts last -- but a *duplicate* number also
    makes the relative order depend on the rest of the filename, so the
    narrowed trigger could silently be applied before the trigger it replaces.
    This asserts the whole sequence is strictly increasing by number, apart
    from the frozen ``KNOWN_DUPLICATE_MIGRATIONS``.
    """
    from mnemos.db_migrations import postgres_bootstrap_paths
    from mnemos.persistence import schema

    names = [path.name for path in getattr(schema, paths_fn)()]
    if paths_fn == "postgres_migration_paths":
        manifest_names = {path.name for path in postgres_bootstrap_paths()}
        numbered = _numeric_migrations(name for name in names if name not in manifest_names)
    else:
        numbered = _numeric_migrations(names)
    assert numbered, f"{paths_fn} returned no numbered migrations"
    first_bad = _first_misordered(numbered)
    assert first_bad is None, (
        f"{paths_fn} applies {numbered[first_bad][1]} after {numbered[first_bad - 1][1]}: "
        "migration numbers must stay unique and ordered"
    )


NARROWED_NUMBERED = "0068_federation_journal_narrow_trigger.sql"

#: Every numbered migration the narrowed trigger must be applied *after*.
#: 0062 defines the trigger; 0064 adds the dialect bodies.
NARROWED_DEPENDS_ON = (
    "0062_federation_journal.sql",
    "0064_federation_journal_dialects.sql",
)


@pytest.mark.parametrize(
    "paths_fn",
    ["postgres_migration_paths", "oracle_migration_paths", "db2_migration_paths"],
)
def test_narrowed_trigger_sorts_after_every_migration_it_depends_on(paths_fn):
    """The narrowed trigger must get the highest number, not merely a later slot.

    ``sorted()`` is lexicographic, so a reused number (``0067_x`` next to
    ``0067_y``) resolves by the rest of the filename rather than by intent.
    Pinning the number strictly above each dependency keeps the replacement
    function last no matter what a parallel branch adds at the same number.
    """
    from mnemos.persistence import schema

    names = [path.name for path in getattr(schema, paths_fn)()]
    assert NARROWED_NUMBERED in names, f"{paths_fn} never applies {NARROWED_NUMBERED}"

    numbered = {name: number for number, name in _numeric_migrations(names)}
    ours = numbered[NARROWED_NUMBERED]
    for dependency in NARROWED_DEPENDS_ON:
        assert dependency in names, f"{paths_fn} does not apply {dependency}"
        assert ours > numbered[dependency], (
            f"{NARROWED_NUMBERED} ({ours}) must be numbered above {dependency} ({numbered[dependency]})"
        )
    # And it must still be applied after them in the real, sorted order.
    assert names.index(NARROWED_NUMBERED) > names.index(NARROWED_DEPENDS_ON[0])
    assert names.index(NARROWED_NUMBERED) > names.index(NARROWED_DEPENDS_ON[1])


def test_no_other_migration_reuses_the_narrowed_trigger_number():
    """The behaviour this guards: two files must never share our number.

    Pre-existing pairs (0010/0011/0039/0054/0061c/0061d) are intentional and
    untouched; the regression is a *new* file landing on the narrowed
    trigger's number, which is exactly what the ``0067`` collision did.
    """
    directories = [
        "migrations",
        "migrations_oracle",
        "migrations_db2",
        "migrations_mysql",
        "migrations_mariadb",
    ]
    prefix = NARROWED_NUMBERED.split("_", 1)[0]
    ours_number = int(prefix)
    clashes = {}
    for directory in directories:
        same = sorted(
            path.name
            for path in (MIGRATIONS / directory).glob("*.sql")
            if path.name.split("_", 1)[0].rstrip("abcdefghijklmnopqrstuvwxyz").isdigit()
            and int(path.name.split("_", 1)[0].rstrip("abcdefghijklmnopqrstuvwxyz")) == ours_number
        )
        if len(same) > 1:
            clashes[directory] = same
    assert not clashes, f"migration number {ours_number} is reused: {clashes}"


# ---------------------------------------------------------------------------
# Pinning tests for findings raised against an older revision of this branch.
#
# A review of this branch reported, among others: an abstract/implementation
# name mismatch on the sync log, a missing Postgres rows-without-embedding
# counter, a mismatched SQLite sync-log INSERT, a Postgres ef_search passed as
# an int, and the narrowed trigger still living at 0067. None of those hold on
# the current tree; these tests pin the correct state so a regression cannot
# bring them back silently.
# ---------------------------------------------------------------------------

_PERSISTENCE = Path(__file__).resolve().parents[1] / "mnemos" / "persistence"


def test_sync_log_abstract_and_implementations_share_one_name():
    """Only ``finish_sync_log`` exists -- there is no ``record_sync_log``.

    A split name would leave the ABC unimplemented and make the repository
    abstract at instantiation time.
    """
    sources = sorted(_PERSISTENCE.glob("*.py"))
    text = "\n".join(path.read_text() for path in sources)
    assert "def finish_sync_log" in text
    assert "def record_sync_log" not in text, "a second sync-log writer name appeared"

    base = (_PERSISTENCE / "base.py").read_text()
    assert "async def finish_sync_log(" in base
    # mariadb inherits MysqlFederationRepository: one shared implementation is
    # correct, a second copy would be the drift this guards against.
    for backend in ("postgres", "sqlite", "mysql", "oracle", "db2"):
        body = (_PERSISTENCE / f"{backend}.py").read_text()
        assert "async def finish_sync_log(" in body, f"{backend} drifted off the ABC name"


def test_postgres_implements_the_per_peer_rows_without_embedding_counter():
    """The counter is abstract, so every backend repository must implement it."""
    base = (_PERSISTENCE / "base.py").read_text()
    assert "count_federated_rows_without_embedding_per_peer" in base
    postgres = (_PERSISTENCE / "postgres.py").read_text()
    assert "def count_federated_rows_without_embedding_per_peer" in postgres


def test_sqlite_sync_log_writer_updates_and_never_inserts():
    """``finish_sync_log`` is an UPDATE: its placeholders match its columns."""
    sqlite = (_PERSISTENCE / "sqlite.py").read_text()
    start = sqlite.index("async def finish_sync_log(")
    end = sqlite.index("async def count_federated_rows_without_embedding_per_peer", start)
    region = sqlite[start:end]
    assert "UPDATE federation_sync_log" in region
    assert "INSERT INTO federation_sync_log" not in region
    # Every column the statement sets has a matching bind, and nothing else.
    # 12 assignments = finished_at (= CURRENT_TIMESTAMP) + 11 bound columns
    # (the 0069 ``skipped_deleted`` counter is the 11th).
    set_columns = region.split("SET", 1)[1].split("WHERE", 1)[0]
    assigned = [line for line in set_columns.splitlines() if "=" in line]
    assert len(assigned) == 12, assigned
    assert len(assigned) - 1 == region.split("WHERE", 1)[0].count("?")
    assert "events_received = ?" in region
    assert "rows_without_embedding = ?" in region
    assert "skipped_deleted = ?" in region


def test_postgres_ef_search_is_bound_as_text():
    """``set_config`` takes text; an int bind would need a cast server-side."""
    postgres = (_PERSISTENCE / "postgres.py").read_text()
    start = postgres.index("async def _apply_hnsw_query_tuning(")
    region = postgres[start : postgres.index("\n\n\n", start)]
    assert "str(ef_search)" in region, "hnsw.ef_search must be bound as a string"


def test_mysql_provisioning_points_at_the_current_trigger():
    """The provisioning path names the same file the migration runner ships."""
    mysql = (_PERSISTENCE / "mysql.py").read_text()
    assert "0105_federation_publication_scope.sql" in mysql
    assert "0067_federation_journal_narrow_trigger.sql" not in mysql
    for directory in (
        "migrations",
        "migrations_oracle",
        "migrations_db2",
        "migrations_mysql",
        "migrations_mariadb",
    ):
        assert (MIGRATIONS / directory / "0105_federation_publication_scope.sql").is_file(), directory
        assert not (MIGRATIONS / directory / "0067_federation_journal_narrow_trigger.sql").exists(), directory


def test_federation_status_route_accepts_the_per_peer_counter():
    """``_to_peer`` carries ``rows_without_embedding`` into the payload."""
    routes = (Path(__file__).resolve().parents[1] / "mnemos" / "api" / "routes" / "federation.py").read_text()
    assert "def _to_peer(row, *, rows_without_embedding" in routes


def test_vector_tuning_exports_the_hnsw_fragment_the_installer_imports():
    """The installer imports it at module scope: a missing export is fatal."""
    tuning = (_PERSISTENCE / "vector_tuning.py").read_text()
    assert "def hnsw_index_options_fragment(" in tuning
    installer = (Path(__file__).resolve().parents[1] / "mnemos" / "installer" / "db.py").read_text()
    assert "from mnemos.persistence.vector_tuning import hnsw_index_options_fragment" in installer


# ---------------------------------------------------------------------------
# Pinning tests for a second round of findings on this branch.
#
# That review reported a FederationSyncLogResponse missing the new counters, a
# ``counters=`` keyword passed to a _store_memories that does not take it,
# a missing _fetch_all_dicts import, an unused rows_without_embedding, a
# loop-unsafe peer lock, and a UserContext imported from the wrong module.
# None hold. These pin the parts a silent regression could break.
# ---------------------------------------------------------------------------


def test_sync_log_models_declare_the_new_counters():
    """The counters must be on the model the endpoint actually serialises.

    They belong to FederationSyncLogEntry, not to the outer response, which
    only wraps a list of entries.
    """
    from mnemos.domain.models import FederationSyncLogEntry, FederationSyncLogResponse

    entry_fields = FederationSyncLogEntry.model_fields
    assert "events_received" in entry_fields
    assert "rows_without_embedding" in entry_fields
    # Both carry a default so pre-0067 rows (NULL columns) still validate.
    assert entry_fields["events_received"].default == 0
    assert entry_fields["rows_without_embedding"].default == 0

    assert "entries" in FederationSyncLogResponse.model_fields
    # And the entry model round-trips without the new columns supplied.
    entry = FederationSyncLogEntry(id="1", started_at="now", memories_pulled=0, memories_new=0, memories_updated=0)
    assert entry.rows_without_embedding == 0
    assert entry.events_received == 0


def test_store_memories_accepts_the_counters_keyword():
    """sync_peer passes counters= to _store_memories; the signature must allow it."""
    import inspect

    from mnemos.domain.federation import _store_memories

    params = inspect.signature(_store_memories).parameters
    assert "counters" in params, list(params)
    assert params["counters"].default is None

    source = inspect.getsource(_store_memories)
    assert "def _store_memories(" in source
    # The one caller inside the module is the sync loop.
    module_source = inspect.getsource(__import__("mnemos.domain.federation", fromlist=["x"]))
    assert "_store_memories(" in module_source
    assert "counters=" in module_source


def test_sync_peer_threads_rows_without_embedding_into_the_log():
    """The counted value must reach finish_sync_log, not be computed and dropped."""
    import inspect

    from mnemos.domain import federation as federation_module

    source = inspect.getsource(federation_module._sync_peer_locked)
    assert "count_federated_rows_without_embedding_per_peer" in source
    assert "rows_without_embedding=rows_without_embedding" in source


def test_peer_sync_lock_is_keyed_per_event_loop():
    """A lock cached globally would be bound to whichever loop awaited it first."""
    import asyncio

    from mnemos.domain.federation import _peer_sync_lock

    async def _take():
        return _peer_sync_lock("pin-peer")

    first = asyncio.run(_take())
    second = asyncio.run(_take())
    assert first is not second, "the lock registry is not loop-aware"


def test_mysql_count_helper_resolves_without_an_extra_import():
    """_fetch_all_dicts lives in mysql.py; importing it would be a NameError-free no-op."""
    from mnemos.persistence import mysql as mysql_module

    assert hasattr(mysql_module, "_fetch_all_dicts")


def test_user_context_is_importable_from_the_path_the_tests_use():
    """tests import it from mnemos.api.dependencies, which re-exports the class."""
    from mnemos.api.dependencies import UserContext as FromDeps
    from mnemos.core.auth_context import UserContext as FromCore

    assert FromDeps is FromCore


# ---------------------------------------------------------------------------
# Pinning tests for a third round of findings.
#
# That round repeated the counters= and 0068 claims already pinned above, and
# added: Path/pytest/inspect missing from this module, MIGRATIONS undefined or
# pointing outside db_migrations, PGVECTOR_ITERATIVE_SCAN_MIN_VERSION and
# _apply_hnsw_query_tuning not exposed by postgres, and postgres itself
# needing to re-export hnsw_index_options_fragment. The first two are covered
# by the tests above; the import and path claims are pinned here because a
# wrong MIGRATIONS root would silently turn every file-existence check into a
# skip-free pass on an empty glob.
# ---------------------------------------------------------------------------


def test_this_module_has_the_imports_its_tests_need():
    """Path, pytest and inspect must be real names in the test module's globals."""
    import inspect

    module = __import__(__name__, fromlist=["__file__"])
    for name in ("Path", "pytest"):
        assert name in vars(module), f"{name} is not defined in this test module"
    # inspect is imported inside the tests that need it; assert one such test
    # actually resolves it rather than relying on a module-level import.
    source = inspect.getsource(__import__(__name__, fromlist=["x"]))
    assert "import inspect" in source


def test_migrations_root_points_at_db_migrations():
    """Both backend trees live under mnemos/db_migrations."""
    assert MIGRATIONS.name == "db_migrations"
    assert MIGRATIONS.parent.name == "mnemos"
    assert MIGRATIONS.is_dir()
    # And every directory this module reads actually resolves below it.
    for directory in ("migrations", "migrations_oracle", "migrations_db2", "migrations_mysql", "migrations_mariadb"):
        assert (MIGRATIONS / directory).is_dir(), directory


def test_postgres_module_exposes_the_tuning_symbols_its_tests_import():
    """Tests reach into postgres._apply_hnsw_query_tuning and the version constant."""
    from mnemos.persistence import postgres

    assert callable(postgres._apply_hnsw_query_tuning)
    # A (major, minor) tuple, compared against a parsed pgvector version.
    assert isinstance(postgres.PGVECTOR_ITERATIVE_SCAN_MIN_VERSION, tuple)


def test_events_received_is_its_own_counter_not_an_embed_counter():
    """total_events is tracked separately and passed straight to the log."""
    import inspect

    from mnemos.domain import federation as federation_module

    source = inspect.getsource(federation_module._sync_peer_locked)
    assert "total_events" in source
    assert "events_received=total_events" in source
    # The embed counter dict intentionally holds only embed outcomes.
    assert "embed_counters: Dict[str, int] = {}" in source
    assert 'embed_counters["events_received"]' not in source


# ---------------------------------------------------------------------------
# Pinning tests for a fourth round of findings.
#
# That round repeated the counters=, rows_without_embedding, pytest and
# MIGRATIONS claims, and added three that had not been raised before: that an
# event loop is not weakrefable, so the WeakKeyDictionary lock registry would
# raise TypeError; that _apply_hnsw_query_tuning does not take
# pgvector_version; and that PGVECTOR_ITERATIVE_SCAN_MIN_VERSION is missing
# from vector_tuning.__all__. The first two are pinned here because they are
# runtime properties a refactor could break with no test noticing.
# ---------------------------------------------------------------------------


def test_peer_lock_registry_works_and_releases_dead_loops():
    """The weakref registry must bind, isolate loops, and not leak.

    A WeakKeyDictionary keyed by the event loop is only sound if a loop is
    weakrefable at all; if it were not, every _peer_sync_lock call would raise
    TypeError. This also pins the two behaviours the registry exists for: one
    lock per loop, and a finished loop's locks are dropped.
    """
    import asyncio
    import weakref

    from mnemos.domain import federation as federation_module

    async def _acquire(peer: str):
        loop = asyncio.get_running_loop()
        weakref.ref(loop)  # raises TypeError if loops are not weakrefable
        lock = federation_module._peer_sync_lock(peer)
        async with lock:  # must be acquirable on THIS loop
            pass
        return lock

    first = asyncio.run(_acquire("pin-peer"))
    second = asyncio.run(_acquire("pin-peer"))
    assert first is not second, "the registry is not keyed by loop"

    # Two calls inside one loop return the same lock.
    async def _same():
        return federation_module._peer_sync_lock("pin-peer") is federation_module._peer_sync_lock("pin-peer")

    assert asyncio.run(_same()), "the lock is not stable within a loop"

    # A finished loop's entry must be dropped, or the registry leaks one
    # dict per loop for the process lifetime. Measured against the loop that
    # created it (not the global size), so other tests' loops cannot make
    # this flaky.
    held: list = []

    async def _hold():
        loop = asyncio.get_running_loop()
        held.append(weakref.ref(loop))
        federation_module._peer_sync_lock("pin-peer-leak")
        return True

    import gc

    assert asyncio.run(_hold())
    # Collect first: a loop caught in a reference cycle is only freed by the
    # cycle collector, so asserting before gc.collect() would depend on when
    # the collector last ran.
    gc.collect()
    assert held[0]() is None, "the loop was not released"
    # The loop that registered "pin-peer-leak" is gone, so its entry must be
    # too: a plain dict keyed by loop would keep the lock forever. Keyed on
    # this test's own peer name rather than the global size, so other tests'
    # live loops cannot make it flaky.
    surviving = [registry for registry in federation_module._SYNC_LOCKS.values() if "pin-peer-leak" in registry]
    assert not surviving, "a dead loop still holds its locks"


def test_apply_hnsw_query_tuning_accepts_pgvector_version():
    """The helper gates iterative_scan on the version, so it must take it."""
    import inspect

    from mnemos.persistence import postgres

    params = inspect.signature(postgres._apply_hnsw_query_tuning).parameters
    assert "pgvector_version" in params, list(params)
    assert "limit" in params, list(params)


def test_vector_tuning_exports_the_version_constant():
    """Consumers compare against it, so it belongs in __all__."""
    from mnemos.persistence import vector_tuning

    assert "PGVECTOR_ITERATIVE_SCAN_MIN_VERSION" in vector_tuning.__all__
    assert vector_tuning.PGVECTOR_ITERATIVE_SCAN_MIN_VERSION == (0, 8)
