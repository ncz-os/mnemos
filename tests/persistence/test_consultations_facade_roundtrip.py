"""User-facing consultation repositories on every backend.

Covers the two halves of the GRAEAE consultation storage contract that the
hand-operated database backends were missing:

* tier lineup and explicit model resolution read the seeded
  ``model_registry`` on Oracle and Db2 instead of returning an empty list
  because the method was a stub;
* MySQL and MariaDB expose a real ``ConsultationsRepository`` as
  ``backend.consultations`` (lineup resolution, write-with-audit, and the
  owner/namespace-scoped read paths), while
  ``backend.consultations_audit`` stays the separate audit-chain surface.

Oracle and Db2 need a live server, so those two exercise the repository
against a recording connection (``RecordingConnection`` below): the SQL the
repository emits is executed against an in-memory SQLite database holding the
backend's schema, which proves the statement shapes and the selection rules
without a driver. Anything that needs the real driver (bind-name translation,
LOB materialisation, ``RETURNING * INTO``) is not covered here and is called
out in the class docstrings. MySQL/MariaDB round-trips run the real
repository code against a recording connection whose cursors execute on
in-memory SQLite as well; the DDL used is the MySQL backend's own
``_DDL_GRAEAE_CONSULTATIONS`` / ``_DDL_GRAEAE_AUDIT_LOG`` /
``_DDL_CONSULTATION_MEMORY_REFS`` / ``_DDL_MODEL_REGISTRY`` text with the
MySQL-only clauses removed.
"""

from __future__ import annotations

import re
import sqlite3
import uuid
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import (
    CONSULTATIONS_CAPABILITY,
    ConsultationAuditRepository,
    ConsultationsRepository,
)
from mnemos.persistence.db2 import Db2Backend, Db2ConsultationsRepository
from mnemos.persistence.mariadb import MariadbBackend, MariadbConsultationsRepository
from mnemos.persistence.mysql import MysqlBackend, MysqlConsultationsRepository
from mnemos.persistence.oracle import OracleBackend, OracleConsultationsRepository

_GENESIS_HASH = "0" * 64


# ── Recording connections ───────────────────────────────────────────────────


_ORACLE_PAGING_RE = re.compile(r"OFFSET (?P<offset>:\w+) ROWS FETCH NEXT (?P<limit>:\w+) ROWS ONLY")
_ORACLE_FIRST_RE = re.compile(r"FETCH FIRST (?P<limit>:\w+) ROWS ONLY")


class RecordingCursor:
    """Cursor whose statements run on in-memory SQLite.

    Oracle-flavoured SQL (``SYSTIMESTAMP``, ``:name`` binds, ``FETCH NEXT``)
    is rewritten to SQLite before execution; MySQL-flavoured SQL (``%s``
    binds, ``NOW()``) is rewritten the other way. Everything else — the
    projection, the WHERE scoping, the ORDER BY — runs verbatim.
    """

    def __init__(
        self,
        conn: sqlite3.Connection,
        recorder: list[tuple[str, Any]],
        row_mapper: Any = None,
    ) -> None:
        self._conn = conn
        self._recorder = recorder
        self._cursor = conn.cursor()
        self._row_mapper = row_mapper
        self.description = None
        self.rowcount = -1

    # -- dialect adaptation -------------------------------------------------
    def _adapt(self, sql: str, params: Any) -> tuple[str, Any]:
        sql = sql.replace("SYSTIMESTAMP", "CURRENT_TIMESTAMP")
        sql = sql.replace("CURRENT_TIMESTAMP(6)", "CURRENT_TIMESTAMP")
        sql = " ".join(sql.split())
        # ORA-01745 avoidance: a reserved word cannot be a bind name, so the
        # Oracle INSERT binds ``:mode_val`` for the ``"mode"`` column. SQLite
        # has no such rule; map that one reserved-word bind back.
        if isinstance(params, dict) and "mode_val" in params:
            sql = re.sub(r":mode\b(?!_val)", ":mode_val", sql)

        if isinstance(params, dict):

            def _paging(match: re.Match[str]) -> str:
                offset_name = match.group("offset").lstrip(":")
                limit_name = match.group("limit").lstrip(":")
                return f"LIMIT :__{limit_name} OFFSET :__{offset_name}"

            sql = _ORACLE_PAGING_RE.sub(_paging, sql)
            sql = _ORACLE_FIRST_RE.sub(lambda match: f"LIMIT :__{match.group('limit').lstrip(':')}", sql)
            remapped = {}
            for key, value in params.items():
                remapped[f"__{key}" if f":__{key}" in sql else key] = value
            return sql, (remapped or None)

        if isinstance(params, (list, tuple)):
            values = list(params)
            # MySQL's ON DUPLICATE KEY UPDATE is a no-op here: the refs table
            # is keyed on (consultation_id, memory_id) and the suite never
            # inserts a duplicate pair.
            sql = re.sub(r"\s*ON DUPLICATE KEY UPDATE .*?(?=\s*$)", "", sql, flags=re.S)
            # The live schema assigns graeae_audit_log.sequence_num from a
            # BIGINT AUTO_INCREMENT column (the repository does not insert
            # it); mirror that on the in-memory stand-in.
            parts = sql.split("%s")
            rebuilt = parts[0]
            for part in parts[1:]:
                rebuilt += "?" + part
            if "INSERT INTO graeae_audit_log" in sql:
                rebuilt = rebuilt.replace(
                    "INSERT INTO graeae_audit_log (",
                    "INSERT INTO graeae_audit_log (sequence_num, ",
                    1,
                )
                rebuilt = rebuilt.replace(
                    ") VALUES (",
                    ") VALUES (COALESCE((SELECT MAX(sequence_num) + 1 FROM graeae_audit_log), 1), ",
                    1,
                )
            # sqlite3 refuses ``execute(sql, None)``; a statement with no
            # remaining placeholders takes the parameterless form.
            if "?" not in rebuilt:
                return rebuilt, None
            return rebuilt, tuple(values)
        return sql, params

    # -- driver surface -----------------------------------------------------
    # The awaitable form is also provided: the Oracle/Db2 repositories wrap
    # driver calls in ``await _call(...)``, the MySQL ones ``await`` directly.

    def execute(self, sql: str, params: Any = None) -> "RecordingCursor":
        adapted_sql, adapted_params = self._adapt(sql, params)
        self._recorder.append((sql, params))
        if adapted_params is None:
            self._cursor.execute(adapted_sql)
        else:
            self._cursor.execute(adapted_sql, adapted_params)
        self.description = self._cursor.description
        self.rowcount = self._cursor.rowcount
        return self

    def fetchone(self) -> Any:
        row = self._cursor.fetchone()
        return row if self._row_mapper is None else self._row_mapper(row)

    def fetchall(self) -> list[Any]:
        rows = self._cursor.fetchall()
        if self._row_mapper is None:
            return rows
        return [self._row_mapper(row) for row in rows]

    def close(self) -> None:
        self._cursor.close()

    def __await__(self):
        async def _identity():
            return self

        return _identity().__await__()


class _Awaitable:
    """Awaitable proxy for a result the MySQL repositories ``await``."""

    def __init__(self, value: Any) -> None:
        self._value = value

    def __await__(self):
        async def _identity():
            return self._value

        return _identity().__await__()


class RecordingMysqlCursor(RecordingCursor):
    def execute(self, sql: str, params: Any = None) -> Any:
        super().execute(sql, params)
        return _Awaitable(self)

    def fetchone(self) -> Any:  # type: ignore[override]
        return _Awaitable(super().fetchone())

    def fetchall(self) -> Any:  # type: ignore[override]
        return _Awaitable(super().fetchall())


class RecordingConnection:
    """Connection double: ``cursor()`` yields a RecordingCursor."""

    def __init__(self, conn: sqlite3.Connection, recorder: list[tuple[str, Any]] | None = None) -> None:
        self._conn = conn
        self.recorder = recorder if recorder is not None else []
        self._pending = False
        # MySQL supplies the audit row ids and AUTO_INCREMENT sequence numbers
        # itself; the in-memory stand-in mirrors that so the repository's
        # INSERT statement shape is what the test exercises.
        conn.create_function("UUID", 0, lambda: uuid.uuid4().hex)
        conn.create_function("GET_LOCK", 2, lambda name, timeout: 1)
        conn.create_function("RELEASE_LOCK", 1, lambda name: 1)

    def cursor(self) -> RecordingCursor:
        return RecordingCursor(self._conn, self.recorder)

    def commit(self) -> None:  # pragma: no cover - exercised by rollback paths
        self._conn.commit()

    def rollback(self) -> None:  # pragma: no cover
        self._conn.rollback()


class _MysqlCursorCM:
    def __init__(self, cursor: RecordingCursor) -> None:
        self._cursor = cursor

    async def __aenter__(self) -> RecordingCursor:
        return self._cursor

    async def __aexit__(self, *exc: Any) -> bool:
        return False


class RecordingMysqlConnection(RecordingConnection):
    """Connection double exposing aiomysql's ``conn.cursor()`` context manager."""

    @staticmethod
    def _to_mapping(row: Any) -> Any:
        return dict(row) if isinstance(row, sqlite3.Row) else row

    def cursor(self, *args: Any, **kwargs: Any) -> Any:  # type: ignore[override]
        return _MysqlCursorCM(RecordingMysqlCursor(self._conn, self.recorder, self._to_mapping))


def _tx(connection: Any) -> SimpleNamespace:
    # ``named_lock_held`` reports the MySQL audit-chain named lock as already
    # held: the lock itself is a live-server feature (``GET_LOCK``) with no
    # in-memory equivalent, and it is not what this module covers.
    return SimpleNamespace(conn=connection, named_lock_held=lambda name: True)


# ── Schema helpers ──────────────────────────────────────────────────────────


_SEEDED_REGISTRY_ROWS = (
    # provider, model_id, input, output, graeae_weight, arena_rank, available, deprecated
    ("openai", "gpt-frontier", 10.0, 30.0, 0.96, 1, 1, 0),
    ("anthropic", "claude-premium", 3.0, 15.0, 0.90, 9, 1, 0),
    ("groq", "llama-budget", 0.2, 0.4, 0.80, 40, 1, 0),
    ("mistral", "mistral-cheap-2", 0.1, 0.2, 0.78, 55, 1, 0),
    # not selectable: retired, and registered but not available
    ("openai", "gpt-retired", 99.0, 99.0, 1.00, 1, 1, 1),
    ("groq", "llama-pending", 0.01, 0.01, 1.00, 1, 0, 0),
    # same provider as llama-budget, higher weight but pricier: the distinct
    # provider rule must still emit only one groq row, the weighted one.
    ("groq", "llama-budget-plus", 1.0, 2.0, 0.85, 20, 1, 0),
)


def _seed_registry(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE model_registry (
            provider TEXT NOT NULL,
            model_id TEXT NOT NULL,
            input_cost_per_mtok REAL,
            output_cost_per_mtok REAL,
            graeae_weight REAL,
            arena_rank INTEGER,
            available INTEGER NOT NULL DEFAULT 1,
            deprecated INTEGER NOT NULL DEFAULT 0
        );
        """
    )
    conn.executemany(
        "INSERT INTO model_registry VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        _SEEDED_REGISTRY_ROWS,
    )


_GRAEAE_DDL = """
CREATE TABLE graeae_consultations (
    id TEXT NOT NULL PRIMARY KEY,
    prompt TEXT NOT NULL,
    task_type TEXT NOT NULL,
    consensus_response TEXT,
    consensus_score REAL,
    winning_muse TEXT,
    cost REAL DEFAULT 0,
    latency_ms INTEGER DEFAULT 0,
    mode TEXT DEFAULT 'single',
    context_uncompressed TEXT,
    context_compressed TEXT,
    model_variants TEXT,
    owner_id TEXT NOT NULL DEFAULT 'default',
    namespace TEXT NOT NULL DEFAULT 'default',
    created TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted_at TEXT
);
CREATE TABLE graeae_audit_log (
    id TEXT NOT NULL PRIMARY KEY,
    sequence_num INTEGER NOT NULL UNIQUE,
    consultation_id TEXT,
    prompt TEXT,
    prompt_hash TEXT,
    provider TEXT,
    model TEXT,
    response_text TEXT,
    response_hash TEXT,
    chain_hash TEXT,
    prev_id TEXT,
    prev_chain_hash TEXT,
    task_type TEXT,
    quality_score REAL,
    latency_ms INTEGER,
    cost_usd REAL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted_at TEXT
);
CREATE TABLE consultation_memory_refs (
    consultation_id TEXT NOT NULL,
    memory_id TEXT NOT NULL,
    relevance_score REAL,
    injected_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (consultation_id, memory_id)
);
"""


# ── Oracle / Db2: lineup and model resolution ───────────────────────────────


@pytest.mark.parametrize(
    "repo_factory",
    [
        pytest.param(OracleConsultationsRepository, id="oracle"),
        pytest.param(Db2ConsultationsRepository, id="db2"),
    ],
)
@pytest.mark.asyncio
async def test_managed_backends_resolve_seeded_lineups(repo_factory):
    """A seeded registry resolves a real lineup on Oracle and Db2.

    Oracle and Db2 do not keep a registry-aware selection guard; before the
    change both resolved from a stub that returned an empty list for any
    seeded registry. The recording connection runs the emitted SQL against
    SQLite so the test proves the query shape and the tier rules, not a driver.
    """
    conn = sqlite3.connect(":memory:")
    _seed_registry(conn)
    try:
        repo = repo_factory()
        tx = _tx(RecordingConnection(conn))

        frontier = await repo.resolve_tier_lineup(tx, "frontier")
        assert [(row["provider"], row["model_id"]) for row in frontier] == [("openai", "gpt-frontier")]

        premium = await repo.resolve_tier_lineup(tx, "premium")
        assert [(row["provider"], row["model_id"]) for row in premium] == [
            ("anthropic", "claude-premium"),
            ("groq", "llama-budget-plus"),
        ]

        budget = await repo.resolve_tier_lineup(tx, "budget")
        # Budget covers everything at or above 0.75 weight with a known price,
        # one model per provider — not only the cheapest provider.
        assert {row["provider"] for row in budget} == {"openai", "anthropic", "groq", "mistral"}
        assert "gpt-retired" not in {row["model_id"] for row in budget}
        assert "llama-pending" not in {row["model_id"] for row in budget}
        # One model per provider; within a tier the budget rules rank by
        # total price first, so groq resolves to its cheaper model.
        assert [row["model_id"] for row in budget if row["provider"] == "groq"] == ["llama-budget"]

        resolved = await repo.resolve_models(tx, ["gpt-frontier", "llama-budget", "gpt-retired", "llama-pending"])
        assert [(row["provider"], row["model_id"]) for row in resolved] == [
            ("groq", "llama-budget"),
            ("openai", "gpt-frontier"),
        ]
        # Unavailable / deprecated models never resolve; neither does an
        # unknown id, and an empty request is an empty result everywhere.
        assert await repo.resolve_models(tx, ["gpt-retired"]) == []
        assert await repo.resolve_models(tx, ["no-such-model"]) == []
        assert await repo.resolve_models(tx, []) == []
    finally:
        conn.close()


@pytest.mark.parametrize(
    "repo_factory",
    [
        pytest.param(OracleConsultationsRepository, id="oracle"),
        pytest.param(Db2ConsultationsRepository, id="db2"),
    ],
)
@pytest.mark.asyncio
async def test_managed_backends_resolve_empty_registry_to_empty_lineup(repo_factory):
    """An empty registry is an empty lineup — the seeded state, not a stub."""
    conn = sqlite3.connect(":memory:")
    _seed_registry(conn)
    try:
        repo = repo_factory()
        tx = _tx(RecordingConnection(conn))
        conn.execute("DELETE FROM model_registry")
        assert await repo.resolve_tier_lineup(tx, "frontier") == []
        assert await repo.resolve_tier_lineup(tx, "budget") == []
        assert await repo.resolve_models(tx, ["gpt-frontier"]) == []
    finally:
        conn.close()


@pytest.mark.parametrize("tier", ["frontier", "premium", "budget"])
@pytest.mark.asyncio
async def test_sqlite_oracle_and_db2_agree_on_lineup(tier):
    """The same seed produces the same lineup on SQLite, Oracle and Db2."""
    conn = sqlite3.connect(":memory:")
    _seed_registry(conn)
    try:
        from mnemos.persistence.sqlite import SqliteConsultationsRepository, SqliteTransaction

        # The SQLite repository tests elsewhere drive it with a connection
        # whose row factory yields sqlite3.Row; this plain connection does not,
        # so the explicit row factory is set for parity with those tests.
        parity_conn = sqlite3.connect(":memory:")
        parity_conn.row_factory = sqlite3.Row
        _seed_registry(parity_conn)
        sqlite_rows = await SqliteConsultationsRepository().resolve_tier_lineup(SqliteTransaction(parity_conn), tier)
        recording_tx = _tx(RecordingConnection(conn))
        oracle_rows = await OracleConsultationsRepository().resolve_tier_lineup(recording_tx, tier)
        db2_rows = await Db2ConsultationsRepository().resolve_tier_lineup(recording_tx, tier)
        assert sqlite_rows
        assert oracle_rows == db2_rows
        assert [(r["provider"], r["model_id"]) for r in sqlite_rows] == [
            (r["provider"], r["model_id"]) for r in oracle_rows
        ]
        parity_conn.close()
    finally:
        conn.close()


# ── MySQL / MariaDB: facade wiring ──────────────────────────────────────────


def _mysql_family_backends() -> list[Any]:
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    return [
        MysqlBackend(pool=object(), settings=settings),
        MariadbBackend(pool=object(), settings=settings),
    ]


def test_mysql_family_facades_are_distinct_repositories():
    backends = _mysql_family_backends()
    assert isinstance(backends[0].consultations, MysqlConsultationsRepository)
    assert isinstance(backends[1].consultations, MariadbConsultationsRepository)
    for backend in backends:
        assert CONSULTATIONS_CAPABILITY in backend.capabilities
        assert isinstance(backend.consultations, ConsultationsRepository)
        assert isinstance(backend.consultations_audit, ConsultationAuditRepository)
        assert not isinstance(backend.consultations_audit, ConsultationsRepository)
        assert backend.consultations is not backend.consultations_audit
        assert backend._supports_consultations_persistence is True


# ── MySQL: user-facing round trip ───────────────────────────────────────────


@pytest.mark.parametrize(
    "backend_factory",
    [
        pytest.param(lambda settings: MysqlBackend(pool=object(), settings=settings), id="mysql"),
        pytest.param(lambda settings: MariadbBackend(pool=object(), settings=settings), id="mariadb"),
    ],
)
@pytest.mark.asyncio
async def test_mysql_family_consultation_roundtrip_with_isolation(backend_factory):
    """Store, read, list and resolve a consultation through the facade.

    Owner and namespace isolation: another owner in the same namespace and
    the same owner in another namespace are both invisible. Accounting is
    durable: the tier lineup persists across calls and the consultation's
    cost / latency / consensus score read back unchanged.
    """
    backend = backend_factory(SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    conn = sqlite3.connect(":memory:")
    conn.executescript(_GRAEAE_DDL)
    _seed_registry(conn)
    tx = _tx(RecordingMysqlConnection(conn))
    repo = backend.consultations
    try:
        lineup = await repo.resolve_tier_lineup(tx, "budget")
        assert {row["provider"] for row in lineup} == {"openai", "anthropic", "groq", "mistral"}
        # Durable: a second read sees the same seeded registry.
        assert [r["model_id"] for r in await repo.resolve_tier_lineup(tx, "budget")] == [r["model_id"] for r in lineup]
        assert [r["model_id"] for r in await repo.resolve_models(tx, ["gpt-frontier"])] == ["gpt-frontier"]

        consultation_id = await repo.create_consultation_with_audit(
            tx,
            prompt="why is the sky blue",
            task_type="reasoning",
            consensus_response="rayleigh scattering",
            consensus_score=0.91,
            winning_muse="openai",
            cost=0.037,
            latency_ms=812,
            mode="consensus",
            owner_id="alice",
            namespace="team-a",
            memory_ids=["mem-1", "mem-2"],
            genesis_hash=_GENESIS_HASH,
        )
        assert isinstance(consultation_id, str) and consultation_id

        stored = await repo.get_consultation(
            tx, consultation_id=consultation_id, root=False, user_id="alice", namespace="team-a"
        )
        assert stored is not None
        assert stored["cost"] == pytest.approx(0.037)
        assert stored["latency_ms"] == 812
        assert stored["consensus_score"] == pytest.approx(0.91)
        assert stored["mode"] == "consensus"

        # Isolation: wrong owner, wrong namespace, and the owner-scoped list.
        assert (
            await repo.get_consultation(
                tx, consultation_id=consultation_id, root=False, user_id="bob", namespace="team-a"
            )
            is None
        )
        assert (
            await repo.get_consultation(
                tx, consultation_id=consultation_id, root=False, user_id="alice", namespace="team-b"
            )
            is None
        )
        listed = await repo.list_audit_log(tx, root=False, user_id="alice", namespace="team-a", limit=10, offset=0)
        assert [row["consultation_id"] for row in listed] == [consultation_id]
        assert listed[0]["chain_hash"] is None
        assert await repo.list_audit_log(tx, root=False, user_id="bob", namespace="team-a", limit=10, offset=0) == []

        artifacts, refs = await repo.get_consultation_artifacts(
            tx, consultation_id=consultation_id, root=False, user_id="alice", namespace="team-a"
        )
        assert artifacts is not None
        assert {ref["memory_id"] for ref in refs} == {"mem-1", "mem-2"}

        full = await repo.fetch_consultation_full(tx, consultation_id, root=False, user_id="alice", namespace="team-a")
        assert full is not None
        assert full["synthesis"]["text"] == "rayleigh scattering"
        assert (
            await repo.fetch_consultation_full(tx, consultation_id, root=False, user_id="bob", namespace="team-a")
            is None
        )

        # Root sees the row and its chain link regardless of namespace.
        root_view = await repo.get_consultation(
            tx, consultation_id=consultation_id, root=True, user_id="", namespace=None
        )
        assert root_view is not None
        chain = await repo.fetch_audit_chain(tx, root=True, user_id="", namespace=None)
        assert [row["prev_id"] for row in chain] == [None]
        assert chain[0]["prompt_hash"] is not None
    finally:
        conn.close()


def test_mysql_consultations_repo_uses_mysql_dialect():
    """Sanity check on the emitted SQL: ``%s`` binds, no Oracle paging."""
    conn = sqlite3.connect(":memory:")
    _seed_registry(conn)
    rec_conn = RecordingMysqlConnection(conn)
    tx = _tx(rec_conn)

    import asyncio

    asyncio.run(MysqlConsultationsRepository().resolve_models(tx, ["a", "b"]))
    sql, params = rec_conn.recorder[-1]
    assert "%s" in sql
    assert ":" not in sql.split("model_id IN")[1]
    assert "FETCH" not in sql
    assert list(params) == ["a", "b"]
    conn.close()


# ── Backend capability declarations ─────────────────────────────────────────


def test_oracle_and_db2_backends_declare_consultations():
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=768, db2_dialect="compat"))
    for backend in (
        OracleBackend(pool=object(), settings=settings),
        Db2Backend(pool=object(), settings=settings),
    ):
        assert CONSULTATIONS_CAPABILITY in backend.capabilities
        assert isinstance(backend.consultations, ConsultationsRepository)
        assert isinstance(backend.consultations_audit, ConsultationAuditRepository)


def test_lineup_rejects_rows_missing_required_columns() -> None:
    from mnemos.persistence.consultation_selection import select_tier_lineup

    row = {"provider": "p", "model_id": "m", "graeae_weight": 0.9}
    with pytest.raises(ValueError, match="missing columns"):
        select_tier_lineup([row], "premium")


def test_lineup_reads_mixed_case_column_names() -> None:
    from mnemos.persistence.consultation_selection import select_tier_lineup

    row = {
        "Provider": "p",
        "Model_Id": "m",
        "Input_Cost_Per_Mtok": 1.0,
        "Output_Cost_Per_Mtok": 2.0,
        "Graeae_Weight": 0.97,
        "Arena_Rank": 3,
    }
    picked = select_tier_lineup([row], "frontier")
    assert [r["model_id"] for r in picked] == ["m"]
