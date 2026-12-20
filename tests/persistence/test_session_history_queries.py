"""Validate repository results with an in-memory SQL adapter."""
import sqlite3
from types import SimpleNamespace

import pytest

from mnemos.persistence.oracle import OracleSessionsRepository
from mnemos.persistence.db2 import Db2SessionsRepository
from mnemos.persistence.base import SessionNotFound


class Cursor:
    def __init__(self, connection):
        self.cursor = connection.cursor()

    def execute(self, sql, params):
        sql = sql.replace('SYSTIMESTAMP', 'CURRENT_TIMESTAMP').replace('TO_CHAR(created_at)', 'created_at')
        sql = sql.replace(' FOR UPDATE', '')
        sql = sql.replace('FETCH FIRST :row_limit ROWS ONLY', 'LIMIT :row_limit')
        sql = sql.replace('OFFSET :row_offset ROWS FETCH NEXT :row_limit ROWS ONLY', 'LIMIT :row_limit OFFSET :row_offset')
        self.cursor.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self.cursor, name)


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [OracleSessionsRepository, Db2SessionsRepository])
async def test_session_history_rows_and_scope(repository):
    connection = sqlite3.connect(':memory:')
    connection.executescript('''
        CREATE TABLE sessions (id TEXT PRIMARY KEY, user_id TEXT, namespace TEXT, model TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP, last_activity TEXT, message_count INTEGER DEFAULT 0,
            total_tokens INTEGER DEFAULT 0, deleted_at TEXT);
        CREATE TABLE session_messages (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT,
            role TEXT, content TEXT, model TEXT, tokens_used INTEGER, memories_injected INTEGER,
            message_id TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP, deleted_at TEXT);
        CREATE TABLE session_memory_injections (id TEXT PRIMARY KEY, session_id TEXT, memory_id TEXT,
            weight REAL, injected_at TEXT DEFAULT CURRENT_TIMESTAMP, deleted_at TEXT);
    ''')
    tx = SimpleNamespace(conn=SimpleNamespace(cursor=lambda: Cursor(connection)))
    repo = repository()
    try:
        session = await repo.create_session(tx, user_id='owner', namespace='default', model='example', initial_context='Context')
        sid = session['id']
        mid = await repo.add_message(tx, session_id=sid, role='user', content='First')
        await repo.add_message(tx, session_id=sid, role='assistant', content='Second')
        rows, total = await repo.fetch_history(tx, sid, 2, 1)
        assert total == 3
        assert [row['content'] for row in rows] == ['First', 'Second']
        assert [row['content'] for row in await repo.fetch_provider_history(tx, sid)] == ['Context', 'First', 'Second']
        await repo.add_memory_injections(tx, session_id=sid, message_id=mid, memory_ids=['example'])
        assert await repo.list_injected_memory_ids(tx, sid) == ['example']
        await repo.update_metrics(tx, session_id=sid, user_id='owner', namespace='default', tokens_used=7)
        row = await repo.get_session(tx, sid, 'owner', 'default')
        assert (row['message_count'], row['total_tokens']) == (2, 7)
        assert not await repo.get_session(tx, sid, 'other', 'default')
        assert not await repo.get_session(tx, sid, 'owner', 'other')
        assert not await repo.delete_session(tx, sid, 'other', 'default')
        assert not await repo.delete_session(tx, sid, 'owner', 'other')
        assert await repo.delete_session(tx, sid, 'owner', 'default')
        assert await repo.fetch_history(tx, sid, 10, 0) == ([], 0)
        assert await repo.list_injected_memory_ids(tx, sid) == []
    finally:
        connection.close()


# --- CROSS-T04: explicit scoped-miss errors and once-per-turn counters -------
#
# These run the real Oracle/Db2 repository SQL through the same in-memory
# adapter as the contract test above. Before the repair the metrics update and
# the injection write silently affected zero rows for a missing or out-of-scope
# session; the contract now surfaces those misses as SessionNotFound, so each
# pytest.raises below fails on the old no-op behavior and passes on the repair.

_SCHEMA = '''
    CREATE TABLE sessions (id TEXT PRIMARY KEY, user_id TEXT, namespace TEXT, model TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP, last_activity TEXT, message_count INTEGER DEFAULT 0,
        total_tokens INTEGER DEFAULT 0, deleted_at TEXT);
    CREATE TABLE session_messages (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT,
        role TEXT, content TEXT, model TEXT, tokens_used INTEGER, memories_injected INTEGER,
        message_id TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP, deleted_at TEXT);
    CREATE TABLE session_memory_injections (id TEXT PRIMARY KEY, session_id TEXT, memory_id TEXT,
        weight REAL, injected_at TEXT DEFAULT CURRENT_TIMESTAMP, deleted_at TEXT);
'''


def _setup(repository):
    connection = sqlite3.connect(':memory:')
    connection.executescript(_SCHEMA)
    tx = SimpleNamespace(conn=SimpleNamespace(cursor=lambda: Cursor(connection)))
    return connection, tx, repository()


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [OracleSessionsRepository, Db2SessionsRepository])
async def test_metrics_update_surfaces_a_scoped_miss(repository):
    connection, tx, repo = _setup(repository)
    try:
        session = await repo.create_session(tx, user_id='owner', namespace='default', model='example', initial_context=None)
        sid = session['id']
        # Missing session id, foreign owner, and foreign namespace each raise.
        with pytest.raises(SessionNotFound):
            await repo.update_metrics(tx, session_id='absent', user_id='owner', namespace='default', tokens_used=5)
        with pytest.raises(SessionNotFound):
            await repo.update_metrics(tx, session_id=sid, user_id='other', namespace='default', tokens_used=5)
        with pytest.raises(SessionNotFound):
            await repo.update_metrics(tx, session_id=sid, user_id='owner', namespace='other', tokens_used=5)
        # The rejected updates left the counters untouched.
        row = await repo.get_session(tx, sid, 'owner', 'default')
        assert (row['message_count'], row['total_tokens']) == (0, 0)
    finally:
        connection.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [OracleSessionsRepository, Db2SessionsRepository])
async def test_metrics_advance_once_per_turn(repository):
    # A turn is a user message plus its assistant reply (two messages). The
    # route appends both, then calls update_metrics once per turn, which
    # advances message_count by 2 and total_tokens by the turn's tokens.
    # add_message itself does not touch the counters, so they advance exactly
    # once per turn: (0,0) -> (2,7) after the first turn, -> (4,10) after the
    # second.
    connection, tx, repo = _setup(repository)
    try:
        session = await repo.create_session(tx, user_id='owner', namespace='default', model='example', initial_context='Context')
        sid = session['id']
        await repo.add_message(tx, session_id=sid, role='user', content='First')
        await repo.add_message(tx, session_id=sid, role='assistant', content='Second')
        await repo.update_metrics(tx, session_id=sid, user_id='owner', namespace='default', tokens_used=7)
        row = await repo.get_session(tx, sid, 'owner', 'default')
        assert (row['message_count'], row['total_tokens']) == (2, 7)
        # A second turn advances the counters again, exactly once.
        await repo.update_metrics(tx, session_id=sid, user_id='owner', namespace='default', tokens_used=3)
        row = await repo.get_session(tx, sid, 'owner', 'default')
        assert (row['message_count'], row['total_tokens']) == (4, 10)
    finally:
        connection.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [OracleSessionsRepository, Db2SessionsRepository])
async def test_injection_write_surfaces_a_missing_session(repository):
    connection, tx, repo = _setup(repository)
    try:
        # A missing session surfaces a miss rather than inserting zero rows.
        with pytest.raises(SessionNotFound):
            await repo.add_memory_injections(tx, session_id='absent', message_id='m', memory_ids=['mem'])
        # An empty injection list is a legitimate no-op even without a session.
        await repo.add_memory_injections(tx, session_id='absent', message_id='m', memory_ids=[])
        # A deleted session also surfaces a miss.
        session = await repo.create_session(tx, user_id='owner', namespace='default', model='example', initial_context=None)
        sid = session['id']
        assert await repo.delete_session(tx, sid, 'owner', 'default')
        with pytest.raises(SessionNotFound):
            await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['mem'])
    finally:
        connection.close()


def _injection_count(connection):
    return connection.execute("SELECT COUNT(*) FROM session_memory_injections").fetchone()[0]


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [OracleSessionsRepository, Db2SessionsRepository])
async def test_injection_write_surfaces_a_scoped_miss(repository):
    # The injection write is fenced by (session_id, user_id, namespace) when
    # scope is supplied: a foreign owner or namespace is a scoped miss even
    # though the session id exists, and is surfaced explicitly.
    connection, tx, repo = _setup(repository)
    try:
        session = await repo.create_session(tx, user_id='owner', namespace='default', model='example', initial_context=None)
        sid = session['id']
        with pytest.raises(SessionNotFound):
            await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['mem'], user_id='other', namespace='default')
        with pytest.raises(SessionNotFound):
            await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['mem'], user_id='owner', namespace='other')
        # Neither rejected write left an orphaned injection row.
        assert _injection_count(connection) == 0
        # The correctly scoped write succeeds and records exactly one row.
        await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['mem'], user_id='owner', namespace='default')
        assert _injection_count(connection) == 1
        assert await repo.list_injected_memory_ids(tx, sid) == ['mem']
    finally:
        connection.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [OracleSessionsRepository, Db2SessionsRepository])
async def test_injection_write_is_atomic_no_orphan_on_miss(repository):
    # The existence check and the insert are one fenced statement, so a miss
    # (missing id, deleted session, or foreign scope) inserts zero rows rather
    # than orphaning a row, and a valid write inserts exactly len(memory_ids).
    connection, tx, repo = _setup(repository)
    try:
        session = await repo.create_session(tx, user_id='owner', namespace='default', model='example', initial_context=None)
        sid = session['id']
        with pytest.raises(SessionNotFound):
            await repo.add_memory_injections(tx, session_id='absent', message_id='m', memory_ids=['a', 'b'], user_id='owner', namespace='default')
        assert _injection_count(connection) == 0
        await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['a', 'b', 'c'], user_id='owner', namespace='default')
        assert _injection_count(connection) == 3
        # A concurrent delete fences subsequent writes: nothing is orphaned.
        assert await repo.delete_session(tx, sid, 'owner', 'default')
        with pytest.raises(SessionNotFound):
            await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['d'], user_id='owner', namespace='default')
        assert _injection_count(connection) == 0
    finally:
        connection.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [OracleSessionsRepository, Db2SessionsRepository])
async def test_injection_batch_check_is_all_or_nothing(repository):
    # The batch is checked once after the loop: a multi-memory batch to a
    # deleted session surfaces a miss and leaves no rows behind (the caller's
    # transaction rolls back the whole batch), while a live batch writes every
    # requested row.
    connection, tx, repo = _setup(repository)
    try:
        session = await repo.create_session(tx, user_id='owner', namespace='default', model='example', initial_context=None)
        sid = session['id']
        await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['a', 'b', 'c'], user_id='owner', namespace='default')
        assert _injection_count(connection) == 3
        assert await repo.delete_session(tx, sid, 'owner', 'default')
        with pytest.raises(SessionNotFound):
            await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['d', 'e', 'f'], user_id='owner', namespace='default')
        # No partial batch survived the miss.
        assert _injection_count(connection) == 0
    finally:
        connection.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [OracleSessionsRepository, Db2SessionsRepository])
async def test_injection_write_unscoped_fence_is_backward_compatible(repository):
    # Omitting scope keeps the session-id-only fence: a live session accepts
    # the write regardless of owner, a missing session still surfaces a miss.
    connection, tx, repo = _setup(repository)
    try:
        session = await repo.create_session(tx, user_id='owner', namespace='default', model='example', initial_context=None)
        sid = session['id']
        await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['mem'])
        assert await repo.list_injected_memory_ids(tx, sid) == ['mem']
        with pytest.raises(SessionNotFound):
            await repo.add_memory_injections(tx, session_id='absent', message_id='m', memory_ids=['mem'])
    finally:
        connection.close()


class _NoRowcountCursor(Cursor):
    """Adapter that simulates a driver which does not report rowcount (-1).

    The repository must not swallow a scoped miss in that case: it falls back
    to an explicit scoped existence check after the fenced write.
    """

    @property
    def rowcount(self):
        return -1


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [OracleSessionsRepository, Db2SessionsRepository])
async def test_miss_is_surfaced_when_driver_does_not_report_rowcount(repository):
    connection = sqlite3.connect(':memory:')
    connection.executescript(_SCHEMA)
    tx = SimpleNamespace(conn=SimpleNamespace(cursor=lambda: _NoRowcountCursor(connection)))
    repo = repository()
    try:
        session = await repo.create_session(tx, user_id='owner', namespace='default', model='example', initial_context=None)
        sid = session['id']
        # Live, correctly scoped writes succeed even without a rowcount.
        await repo.update_metrics(tx, session_id=sid, user_id='owner', namespace='default', tokens_used=5)
        await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['mem'], user_id='owner', namespace='default')
        row = await repo.get_session(tx, sid, 'owner', 'default')
        assert (row['message_count'], row['total_tokens']) == (2, 5)
        # Scoped misses are still surfaced via the existence-check fallback.
        with pytest.raises(SessionNotFound):
            await repo.update_metrics(tx, session_id=sid, user_id='other', namespace='default', tokens_used=5)
        with pytest.raises(SessionNotFound):
            await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['x'], user_id='owner', namespace='other')
        with pytest.raises(SessionNotFound):
            await repo.update_metrics(tx, session_id='absent', user_id='owner', namespace='default', tokens_used=5)
    finally:
        connection.close()


class _InflatedRowcountCursor(Cursor):
    """Simulates a driver/trigger that reports a non-1 rowcount for a
    successful write (here, double the real count). A positive count other
    than one must not be treated as a miss; a reported zero still is.
    """

    @property
    def rowcount(self):
        actual = self.cursor.rowcount
        return actual * 2 if actual > 0 else actual


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [OracleSessionsRepository, Db2SessionsRepository])
async def test_batch_tolerates_non_unit_rowcount(repository):
    # The batch check treats only a reported zero as a miss, so an inflated
    # positive rowcount must not raise and every requested row is still
    # written. A genuine scoped miss still reports zero and is surfaced.
    connection = sqlite3.connect(':memory:')
    connection.executescript(_SCHEMA)
    tx = SimpleNamespace(conn=SimpleNamespace(cursor=lambda: _InflatedRowcountCursor(connection)))
    repo = repository()
    try:
        session = await repo.create_session(tx, user_id='owner', namespace='default', model='example', initial_context=None)
        sid = session['id']
        await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['a', 'b', 'c'], user_id='owner', namespace='default')
        assert await repo.list_injected_memory_ids(tx, sid) == ['a', 'b', 'c']
        with pytest.raises(SessionNotFound):
            await repo.add_memory_injections(tx, session_id=sid, message_id='m', memory_ids=['x'], user_id='owner', namespace='other')
    finally:
        connection.close()
