import os
import plistlib
import subprocess
import sys
import tomllib
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from typer.testing import CliRunner

from mnemos.cli import main as cli
from mnemos.installer import __main__ as installer
from mnemos.installer import db, detect, service, venv_setup, wizard
from mnemos.installer.wizard import Config
from mnemos.persistence import schema

ROOT = Path(__file__).resolve().parents[1] / "mnemos/db_migrations"


def test_snapshot_replay_keeps_the_current_definition(monkeypatch):
    sent = []
    monkeypatch.setattr(db, "_run", lambda cmd, **kw: (0, sent.append(kw["input"]), ""))
    definitions = []
    for path in schema.postgres_migration_paths():
        if "CREATE OR REPLACE FUNCTION mnemos_version_snapshot()" not in path.read_text():
            continue
        sql = schema.render_migration_sql(path, backend="postgres", embedding_dim=768)
        db._psql_superuser_file(str(path), "test")
        assert sent[-1] == sql
        [definition] = [
            s
            for s in schema.split_postgres_statements(sql)
            if "CREATE OR REPLACE FUNCTION mnemos_version_snapshot()" in s
        ]
        definitions.append(definition)
    assert len(definitions) == 6
    assert all("IF to_regclass('memory_version_groups_cleared') IS NULL" in s for s in definitions[:-1])
    assert "trg_memory_version_delete" in definitions[0]
    assert "$snapshot_replay$" not in definitions[-1]
    assert "deleted_at IS NULL" in definitions[-1]


def test_journal_replay_keeps_current_triggers_in_the_installer_and_runtime(monkeypatch):
    sent = []
    monkeypatch.setattr(db, "_run", lambda cmd, **kw: (0, sent.append(kw["input"]), ""))
    files = {
        "0062_federation_journal.sql", "0064_federation_journal_dialects.sql",
        "0068_federation_journal_narrow_trigger.sql", "0072_federation_journal_metadata_only.sql",
        "0105_federation_publication_scope.sql",
    }
    for path in schema.postgres_migration_paths():
        if path.name not in files:
            continue
        sql = schema.render_migration_sql(path, backend="postgres", embedding_dim=768)
        db._psql_superuser_file(str(path), "test")
        assert sent[-1] == sql
        statements = schema.split_postgres_statements(sql)
        if path.name.startswith("0105"):
            assert statements[0].strip() == "BEGIN"
            assert "LOCK TABLE memories" in statements[2]
            assert sum("CREATE TRIGGER" in s for s in statements) == 3
            assert statements[-1].strip() == "COMMIT"
        else:
            definitions = [s for s in statements if "CREATE OR REPLACE" in s or "DROP TRIGGER" in s]
            assert definitions and all("$journal_replay$" in s and "secret_vaulted" in s for s in definitions)
            assert all("CREATE TRIGGER" in s for s in definitions if "DROP TRIGGER" in s)


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ["oracle", "db2"])
@pytest.mark.parametrize("current", [False, True])
async def test_journal_replay_preserves_installed_vault_scope(monkeypatch, engine, current):
    migration_paths = getattr(schema, f"{engine}_migration_paths")
    paths = [path for path in migration_paths() if path.name[:4] in {"0062", "0064", "0068", "0072", "0105"}]
    monkeypatch.setattr(schema, f"{engine}_migration_paths", lambda: paths)

    async def check_embedding_dim(conn, dim):
        assert dim == 768

    monkeypatch.setattr(schema, f"check_{engine}_embedding_dim", check_embedding_dim)
    sent = []
    probes = []

    def execute(statement):
        if statement.lstrip().startswith("SELECT 1 FROM "):
            probes.append(statement)
        else:
            sent.append(statement)

    cursor = SimpleNamespace(
        execute=execute, fetchone=lambda: (1,) if current else None, close=lambda: None,
    )

    @asynccontextmanager
    async def acquire():
        yield SimpleNamespace(cursor=lambda: cursor)

    ensure = getattr(schema, f"ensure_{engine}_schema")
    await ensure(SimpleNamespace(acquire=acquire), SimpleNamespace(database=SimpleNamespace(embedding_dim=768)))
    catalog = "all_source" if engine == "oracle" else "SYSCAT.TRIGGERS"
    scope = "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')" if engine == "oracle" else "TRIGSCHEMA = CURRENT SCHEMA"
    assert len(probes) == 4
    assert all(catalog in q and scope in q and "FED_JOURNAL_INSERT" in q and "$.secret_vaulted" in q for q in probes)

    split = getattr(schema, f"split_{engine}_statements")
    earlier = [s for path in paths[:-1] for s in split(path.read_text(encoding="utf-8"))]
    latest = split(paths[-1].read_text(encoding="utf-8"))
    trigger = "CREATE OR REPLACE TRIGGER fed_journal_"
    assert sum(trigger in s for s in earlier) == 6
    assert sum(trigger in s and "$.secret_vaulted" in s for s in latest) == 3
    expected = [s for s in earlier if trigger not in s] if current else earlier
    assert sent == expected + latest


def test_operations_uses_the_complete_postgres_upgrade_and_matching_recovery_set():
    text = (ROOT.parents[1] / "docs/OPERATIONS.md").read_text()
    assert "migrations_v3_5_trigger_same_memory_parent.sql" not in text
    assert "python -m mnemos.installer --upgrade" in text
    assert "pg_get_functiondef('mnemos_version_snapshot()'::regprocedure)" in text
    assert "0102_version_snapshot_live_parent.sql" in text
    upgrade = text.split("**Phase 2: Upgrade pg-host**", 1)[1].split("**Phase 4:", 1)[0]
    assert upgrade.index("set -e") < upgrade.index("mnemos.installer --upgrade") < upgrade.index("systemctl restart")
    assert "curl -fsS" in upgrade and "/v1/memories?limit=" in upgrade
    assert "/memories/search" not in upgrade
    assert "set -eo pipefail" in text.split("### 5.3", 1)[1].split("### 5.4", 1)[0]
    rollback = text.split("**Rollback after a schema change**", 1)[1].split("## 5.", 1)[0]
    for term in ("pre-upgrade database", "configuration and keys", "previous build", "standby", "writes after"):
        assert term in rollback


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ["oracle", "db2"])
async def test_single_file_replay_keeps_installed_journal_scope(monkeypatch, engine):
    from importlib import import_module
    from unittest.mock import AsyncMock

    script = import_module(f"scripts.{engine}_apply_migration")
    backend = import_module(f"mnemos.persistence.{engine}")
    execute = AsyncMock()
    cursor = SimpleNamespace(
        execute=execute, fetchone=AsyncMock(return_value=(1,)),
        close=AsyncMock() if engine == "db2" else lambda: None,
    )

    @asynccontextmanager
    async def acquire():
        yield SimpleNamespace(cursor=lambda: cursor, commit=AsyncMock())

    pool = SimpleNamespace(acquire=acquire, close=AsyncMock())
    monkeypatch.setattr(backend, f"create_{engine}_pool", AsyncMock(return_value=pool))
    directory = ROOT / f"migrations_{engine}"
    for name in sorted(schema._EARLIER_JOURNAL_MIGRATIONS):
        await script._apply("unused", directory / name)
    sent = [call.args[0] for call in execute.await_args_list]
    assert any("INSERT INTO federation_changes" in sql for sql in sent)
    assert not any("CREATE OR REPLACE TRIGGER fed_journal_" in sql for sql in sent)


def test_version_group_trigger_replacement_commits_together():
    sql = (ROOT / "migrations/0048_memory_versions_visibility.sql").read_text()
    statements = schema.split_postgres_statements(sql)
    begin, drop, create, commit = [s.strip() for s in statements[-4:]]
    assert begin == "BEGIN" and commit == "COMMIT"
    assert drop.startswith("DROP TRIGGER IF EXISTS trg_memory_version_group_snapshot")
    assert create.startswith("CREATE TRIGGER trg_memory_version_group_snapshot")


def test_entity_constraint():
    sql = (ROOT / "migrations_v3_ownership.sql").read_text()
    guard = sql.split("ADD CONSTRAINT entities_owner_type_name_key")[0].rsplit("IF NOT EXISTS", 1)[1]
    assert "ARRAY[_owner_attnum, _namespace_attnum, _entity_type_attnum, _name_attnum]" in guard


@pytest.mark.parametrize(
    "engine,suffix", [("postgres", ""), ("oracle", "_oracle"), ("db2", "_db2"), ("sqlite", "_sqlite")]
)
def test_snapshot_group_column_leaves_existing_versions_alone(engine, suffix):
    sql = (ROOT / ("migrations" + suffix) / "0048_memory_versions_visibility.sql").read_text()
    head, trigger = sql.split("CREATE INDEX", 1)
    assert "ALTER TABLE memory_versions ADD" in head
    # The group an older version was taken under is unknown, so none is written.
    assert "UPDATE memory_versions" not in head
    assert "TRIGGER" in trigger and "INSERT ON memory_versions" in trigger
    if engine != "sqlite":
        statements = getattr(schema, f"split_{engine}_statements")(sql)
        [change] = [s for s in statements if "ALTER TABLE memory_versions" in s]
        assert change.index("IF ") < change.index("ALTER TABLE memory_versions") < change.index("END IF")
        assert any("CREATE INDEX" in s for s in statements)
        assert any("TRIGGER trg_" in s and "BEFORE INSERT" in s for s in statements)


def test_sqlite_upgrade_keeps_older_versions_without_a_group(tmp_path):
    import sqlite3

    sql = (ROOT / "migrations_sqlite/0048_memory_versions_visibility.sql").read_text()
    conn = sqlite3.connect(tmp_path / "old.db")
    conn.executescript(
        "CREATE TABLE memories (id TEXT PRIMARY KEY, group_id TEXT);"
        "CREATE TABLE memory_versions (id TEXT PRIMARY KEY, memory_id TEXT);"
        "INSERT INTO memories VALUES ('m', 'team-a'); INSERT INTO memory_versions VALUES ('old', 'm');"
    )
    conn.executescript(sql)
    conn.execute("INSERT INTO memory_versions (id, memory_id) VALUES ('new', 'm')")
    assert dict(conn.execute("SELECT id, group_id FROM memory_versions")) == {"old": None, "new": "team-a"}
    conn.close()


@pytest.mark.parametrize("key", ["MNEMOS_SQLITE_PATH", "SQLITE_DB_PATH", "PG_SQLITE_PATH"])
def test_upgrade_path(tmp_path, monkeypatch, key):
    path = tmp_path / "config.toml"
    path.write_text('[database]\nbackend="sqlite"\n')
    monkeypatch.setenv("MNEMOS_CONFIG_PATH", str(path))
    for alias in ("MNEMOS_SQLITE_PATH", "SQLITE_DB_PATH", "PG_SQLITE_PATH"):
        monkeypatch.delenv(alias, raising=False)
    monkeypatch.setenv(key, str(tmp_path / "target"))
    assert Path(installer._load_existing_config(str(tmp_path)).sqlite_path) == tmp_path / "target"


def test_runtime_order(monkeypatch):
    applied = []
    monkeypatch.setattr(db, "_psql_superuser_file", lambda path, name: (0, applied.append(Path(path)), ""))
    monkeypatch.setattr(db, "_alter_postgres_embedding_dim", lambda *args: True)
    monkeypatch.setattr(db, "_align_postgres_ownership", lambda *args: True)
    monkeypatch.setattr(db, "_record_postgres_objects", lambda config, migration_files: True)
    monkeypatch.setattr(db, "_psql_superuser", lambda *args, **kw: (0, '{"empty":true}', ""))
    cfg = Config(profile="server")
    assert db.run_migrations(cfg)
    assert applied == schema.postgres_migration_paths()
    applied.clear()
    cfg.selected_components = ("server",)
    assert db.run_migrations(cfg)
    names = [p.name for p in applied]
    assert names.index("0075_pinakes_review_lifecycle.sql") < names.index("0080_pinakes_source_metadata.sql")
    assert names.index("0029_memory_audit_chain.sql") < names.index("0085_memory_audit_actor.sql")
    assert not any("_hive_" in n or "_morpheus_" in n for n in names)
    for component in ("nats", "hive", "pantheon", "ml"):
        applied.clear()
        cfg.selected_components = (component,)
        assert db.run_migrations(cfg)
        names = [p.name for p in applied]
        for migration, dependency in (
            ("0050_lifecycle_workers.sql", "migrations_v4_2_persephone.sql"),
            ("0062_federation_journal.sql", "migrations_v4_2_persephone.sql"),
            ("0036_hive_agents_subscription_pools.sql", "0021_hive_agents.sql"),
            ("0066_webhook_repository_parity.sql", "migrations_v3_webhooks.sql"),
        ):
            if migration in names:
                assert names.index(dependency) < names.index(migration)


@pytest.mark.parametrize("outcome", ["width", "model", "discovery"])
def test_postgres_checks_existing_vectors_before_any_migration(monkeypatch, outcome, capsys):
    cfg = Config(profile="server", db_name="selected", embedding_dim=1024, embedding_dim_stated=True)
    monkeypatch.setenv("MNEMOS_EMBED_MODEL", "bge-m3")
    calls = []

    def read(sql, dbname, **_kwargs):
        calls.append((dbname, "READ ONLY" in sql))
        if outcome == "discovery":
            return 1, "", "catalog unavailable"
        width = 768 if outcome == "width" else 1024
        return 0, f'{{"type":"vector({width})","rows":true,"vectors":true}}\n{{"claim":"other@1"}}', ""

    monkeypatch.setattr(db, "_psql_superuser", read)
    monkeypatch.setattr(db, "_psql_superuser_file", lambda *args: pytest.fail("unexpected migration"))
    assert not db.run_migrations(cfg)
    assert calls == [("selected", True)]
    reason = {"width": "768", "model": "other@1", "discovery": "catalog unavailable"}
    assert reason[outcome] in capsys.readouterr().err


@pytest.mark.parametrize("vector", ["[1,2,3]", "unreadable"])
def test_sqlite_checks_existing_vectors_before_open(tmp_path, monkeypatch, vector):
    import sqlite3

    from mnemos.persistence.sqlite import SqliteBackend

    path = tmp_path / "existing.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE memories (id TEXT PRIMARY KEY, embedding TEXT)")
        conn.execute("INSERT INTO memories VALUES ('m', ?)", (vector,))
    before = path.read_bytes()
    monkeypatch.setattr(SqliteBackend, "open", lambda self: pytest.fail("unexpected migration"))
    assert not db.setup_sqlite_database(Config(sqlite_path=str(path), embedding_dim=768, embedding_dim_stated=True))
    assert path.read_bytes() == before


@pytest.mark.parametrize("missing", ["0091_source_intake.sql", "0080_pinakes_source_metadata.sql"])
def test_preflight(monkeypatch, missing):
    paths = schema.postgres_migration_paths()
    monkeypatch.setattr(schema, "postgres_migration_paths", lambda: [p for p in paths if p.name != missing])
    real = Path.is_file
    monkeypatch.setattr(Path, "is_file", lambda p: p.name != missing and real(p))
    monkeypatch.setattr(db, "_psql_superuser_file", lambda *args: pytest.fail("unexpected migration"))
    assert not db.run_migrations(Config(profile="server"))


def test_role_input(monkeypatch, capsys):
    value = os.urandom(12).hex()

    def run(cmd, **kwargs):
        assert value not in str(cmd)
        if value in kwargs.get("input", ""):
            assert cmd[cmd.index("-f") + 1] == "-"
            return 1, "", value
        return 0, "", ""

    monkeypatch.setattr(db, "_run", run)
    assert not db.setup_database(Config(profile="server", db_password=value), None)
    assert value not in capsys.readouterr().err


def test_identifiers(monkeypatch):
    statements = []
    monkeypatch.setattr(db, "_psql_superuser", lambda sql, **kwargs: (0, statements.append(sql) or "", ""))
    assert db.setup_database(
        Config(profile="server", db_user="AppRole", db_name="app-db", db_password=os.urandom(8).hex()), None
    )
    sql = "\n".join(statements)
    for prefix in (
        "CREATE USER",
        "ALTER ROLE",
        "GRANT mnemos TO",
        "GRANT mnemos_user TO",
        "GRANT ALL ON SCHEMA public TO",
    ):
        assert f'{prefix} "AppRole"' in sql
    assert 'CREATE DATABASE "app-db" OWNER "AppRole"' in sql
    assert 'GRANT ALL PRIVILEGES ON DATABASE "app-db" TO "AppRole"' in sql


def test_systemd(monkeypatch, tmp_path):
    unit = tmp_path / "unit"

    def run(cmd):
        if cmd[1] == "mv":
            Path(cmd[2]).replace(unit)
        return 0, "", ""

    monkeypatch.setattr(service, "_run", run)
    monkeypatch.setattr(service, "_write_env_file", lambda *args: True)
    assert service.install_systemd(Config(profile="edge", listen_port=8123), str(tmp_path))
    line = next(s for s in unit.read_text().splitlines() if s.startswith("ExecStart="))
    assert "--host 127.0.0.1" in line and "--port 8123" in line


def test_launchd(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    value = os.urandom(8).hex() + "=$"
    cfg = Config(profile="edge", graeae_providers={"sample": value})
    assert service.install_launchd(cfg, str(tmp_path))
    raw = (tmp_path / "Library/LaunchAgents/ai.mnemos.plist").read_bytes()
    assert value.encode() not in raw
    assert (tmp_path / ".mnemos/mnemos.env").stat().st_mode & 0o777 == 0o600
    plist = plistlib.loads(raw)
    binary = tmp_path / "venv/bin/mnemos"
    binary.parent.mkdir(parents=True)
    binary.write_text('#!/bin/sh\nprintf %s "$SAMPLE_API_KEY"\n')
    binary.chmod(0o700)
    args = plist["ProgramArguments"]
    assert args[1] == "-c"
    result = subprocess.run(
        [sys.executable, *args[1:]],
        env=plist.get("EnvironmentVariables", {}),
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout == value


def test_minimal_toml(tmp_path, monkeypatch):
    monkeypatch.setattr(installer, "_resolve_config_write_target", lambda repo: str(tmp_path / "config.toml"))
    cfg = Config(profile="server", db_password=os.urandom(8).hex() + chr(34) + chr(92))
    installer._write_config_toml(cfg, str(tmp_path))
    assert tomllib.loads((tmp_path / "config.toml").read_text())["database"]["password"] == cfg.db_password


def test_validate_minimal_toml(tmp_path, monkeypatch):
    target = tmp_path / "config.toml"
    monkeypatch.setattr(installer, "_resolve_config_write_target", lambda repo: str(target))
    monkeypatch.setattr(installer, "_render_minimal_config", lambda *args: "[database")
    with pytest.raises(tomllib.TOMLDecodeError):
        installer._write_config_toml(Config(profile="edge"), str(tmp_path))
    assert not target.exists()


@pytest.mark.parametrize("auth,step", [(True, "API key"), (False, "database connection")])
def test_install_status(auth, step, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["install", "--wizard"])
    monkeypatch.setattr(detect, "detect", lambda: SimpleNamespace(python_ok=True))
    monkeypatch.setattr(detect, "print_summary", lambda info: None)
    cfg = Config(profile="edge", auth_enabled=auth, create_service=False, install_docling=False)
    monkeypatch.setattr(wizard, "run_wizard", lambda *args, **kw: cfg)
    monkeypatch.setattr(installer, "_install_is_fresh", lambda *args: False)
    monkeypatch.setattr(venv_setup, "create_venv", lambda path: path)
    monkeypatch.setattr(venv_setup, "install_requirements", lambda *a, **kw: True)
    monkeypatch.setattr(db, "setup_sqlite_database", lambda cfg: True)
    monkeypatch.setattr(installer, "_write_config_toml", lambda *args: None)
    monkeypatch.setattr(db, "create_api_key", lambda cfg: None)
    monkeypatch.setattr(db, "verify_connection", lambda cfg: auth)
    assert installer.main() == 1
    output = capsys.readouterr()
    assert step in output.err and "Installation Complete" not in output.out


@pytest.mark.parametrize("adapter,flag", [("letta", "--base"), ("mem0", "--qdrant-url")])
def test_import_url(monkeypatch, adapter, flag):
    monkeypatch.setattr(cli, "_append_adapter_target", lambda *args: None)
    args = []
    url = "https://example.org/path"
    monkeypatch.setattr(cli, "_run_module_main", lambda module, argv: args.extend(argv))
    result = CliRunner().invoke(cli.app, ["import", url, "--from", adapter])
    assert result.exit_code == 0, result.output
    assert args[args.index(flag) + 1] == url
