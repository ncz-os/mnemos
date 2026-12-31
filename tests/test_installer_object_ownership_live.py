"""An upgrade gives away only what it created itself (PostgreSQL).

Runs against ``MNEMOS_TEST_POSTGRES_DSN`` in a database of its own; the role of
the DSN must be a superuser, as the installer's is.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import pytest

from mnemos.installer import db
from mnemos.installer.wizard import Config

DSN = os.environ.get("MNEMOS_TEST_POSTGRES_DSN")

pytestmark = pytest.mark.skipif(not DSN, reason="set MNEMOS_TEST_POSTGRES_DSN to run the live ownership tests")

MIGRATION = """
CREATE TABLE IF NOT EXISTS earlier (id int);
CREATE TABLE IF NOT EXISTS added (id serial PRIMARY KEY);
CREATE VIEW added_view AS SELECT id FROM added;
CREATE OR REPLACE FUNCTION touch_fn(int) RETURNS int LANGUAGE sql AS 'SELECT 1';
"""


def _run(dsn: str, sql: str) -> tuple[int, str, str]:
    import asyncpg

    async def run() -> tuple[int, str, str]:
        notices: list[str] = []
        conn = await asyncpg.connect(dsn)
        try:
            conn.add_log_listener(lambda _c, message: notices.append(f"{message.severity}:  {message.message}"))
            await conn.execute(sql)
        except asyncpg.PostgresError as exc:
            return 1, "", f"ERROR:  {exc}"
        finally:
            await asyncio.sleep(0)
            await conn.close()
        return 0, "", "\n".join(notices)

    return asyncio.run(run())


def _owners(dsn: str) -> dict[str, str]:
    import asyncpg

    async def run() -> dict[str, str]:
        conn = await asyncpg.connect(dsn)
        try:
            rows = await conn.fetch(
                "SELECT oid::regclass::text AS name, relowner::regrole::text AS owner FROM pg_class "
                "WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'v', 'S') "
                "UNION ALL SELECT oid::regprocedure::text, proowner::regrole::text FROM pg_proc "
                "WHERE pronamespace = 'public'::regnamespace"
            )
            return {r["name"]: r["owner"] for r in rows}
        finally:
            await conn.close()

    return asyncio.run(run())


@pytest.fixture
def upgrade(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    tag = uuid.uuid4().hex[:12]
    name, role = f"mnemos_own_{tag}", f"mnemos_owner_{tag}"
    assert _run(DSN, f"CREATE DATABASE {name}")[0] == 0
    dsn = urlunsplit(urlsplit(DSN)._replace(path="/" + name))
    path = tmp_path / "0001_added.sql"
    path.write_text(MIGRATION)
    monkeypatch.setattr(db, "_psql_superuser", lambda sql, dbname="postgres", timeout=30: _run(dsn, sql))
    try:
        rc, _, err = _run(
            dsn,
            f"CREATE ROLE {role}; CREATE TABLE memories (id text); ALTER TABLE memories OWNER TO {role}; "
            "CREATE TABLE earlier (id int); CREATE TABLE unrelated (id int); "
            "CREATE FUNCTION touch_fn(text) RETURNS int LANGUAGE sql AS 'SELECT 2'",
        )
        assert rc == 0, err
        yield dsn, role, path, Config(profile="server", db_name=name)
    finally:
        _run(DSN, f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
        _run(DSN, f"DROP ROLE IF EXISTS {role}")


def _check(dsn: str, role: str) -> None:
    owners = _owners(dsn)
    superuser = owners["unrelated"]
    assert superuser != role
    # Here before the upgrade: a table a migration names too, and an overload.
    assert owners["earlier"] == superuser
    assert owners["touch_fn(text)"] == superuser
    for name in ("added", "added_id_seq", "added_view", "touch_fn(integer)"):
        assert owners[name] == role, name
    assert "mnemos_upgrade_baseline" not in owners


def test_only_new_objects_change_owner(upgrade, capsys) -> None:
    dsn, role, path, config = upgrade
    assert db._record_postgres_objects(config, [path])
    assert _run(dsn, path.read_text())[0] == 0
    assert db._align_postgres_ownership(config, [path])
    _check(dsn, role)
    assert "earlier" in capsys.readouterr().err


def test_upgrade_reports_retained_function_and_third_party_relation(upgrade, capsys) -> None:
    dsn, role, path, config = upgrade
    other = role + "_other"
    path.write_text(MIGRATION + "CREATE OR REPLACE FUNCTION touch_fn(text) RETURNS int LANGUAGE sql AS 'SELECT 3';")
    assert _run(dsn, f"CREATE ROLE {other}; ALTER TABLE earlier OWNER TO {other}")[0] == 0
    try:
        assert db._record_postgres_objects(config, [path])
        assert _run(dsn, path.read_text())[0] == 0
        assert db._align_postgres_ownership(config, [path])
        owners = _owners(dsn)
        assert owners["earlier"] == other
        assert owners["touch_fn(text)"] == owners["unrelated"]
        assert owners["touch_fn(integer)"] == role
        message = capsys.readouterr().err
        assert f"relation earlier (owner {other})" in message
        assert f"function touch_fn(text) (owner {owners['unrelated']})" in message
    finally:
        assert _run(dsn, f"ALTER TABLE earlier OWNER TO CURRENT_USER; DROP ROLE {other}")[0] == 0


def test_a_second_run_requires_review_of_unresolved_ownership(upgrade, capsys) -> None:
    dsn, role, path, config = upgrade
    assert db._record_postgres_objects(config, [path])
    assert _run(dsn, path.read_text())[0] == 0
    assert not db._record_postgres_objects(config, [path])
    message = capsys.readouterr().err
    assert "added_view" in message and "touch_fn(integer)" in message
    assert _run(
        dsn,
        f"ALTER TABLE added OWNER TO {role}; ALTER VIEW added_view OWNER TO {role}; "
        f"ALTER FUNCTION touch_fn(int) OWNER TO {role}",
    )[0] == 0
    assert db._record_postgres_objects(config, [path])
    assert db._align_postgres_ownership(config, [path])
    _check(dsn, role)


def test_retry_checks_intervening_function_before_replacement(upgrade, capsys) -> None:
    dsn, role, path, config = upgrade
    assert db._record_postgres_objects(config, [path])
    assert _run(dsn, "CREATE FUNCTION touch_fn(int) RETURNS int LANGUAGE sql AS 'SELECT 3'")[0] == 0
    assert not db._record_postgres_objects(config, [path])
    assert "touch_fn(integer)" in capsys.readouterr().err
    assert _owners(dsn)["touch_fn(integer)"] != role
    assert _run(dsn, "ALTER FUNCTION touch_fn(int) RENAME TO local_touch")[0] == 0
    assert db._record_postgres_objects(config, [path])
    assert _run(dsn, path.read_text())[0] == 0
    assert db._align_postgres_ownership(config, [path])
    assert _owners(dsn)["local_touch(integer)"] != role
    _check(dsn, role)


def test_a_baseline_of_another_role_is_refused(upgrade) -> None:
    dsn, role, path, config = upgrade
    assert (
        _run(dsn, f"CREATE TABLE mnemos_upgrade_baseline (x int); ALTER TABLE mnemos_upgrade_baseline OWNER TO {role}")[
            0
        ]
        == 0
    )
    assert not db._record_postgres_objects(config, [path])
