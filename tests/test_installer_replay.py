import os
import plistlib
import subprocess
import sys
import tomllib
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


def test_entity_constraint():
    sql = (ROOT / "migrations_v3_ownership.sql").read_text()
    guard = sql.split("ADD CONSTRAINT entities_owner_type_name_key")[0].rsplit("IF NOT EXISTS", 1)[1]
    assert "ARRAY[_owner_attnum, _namespace_attnum, _entity_type_attnum, _name_attnum]" in guard


@pytest.mark.parametrize("engine,suffix", [("postgres", ""), ("oracle", "_oracle"), ("db2", "_db2")])
def test_snapshot_backfill(engine, suffix):
    sql = (ROOT / ("migrations" + suffix) / "0048_memory_versions_visibility.sql").read_text()
    statements = getattr(schema, f"split_{engine}_statements")(sql)
    [backfill] = [s for s in statements if "UPDATE memory_versions" in s]
    assert (
        backfill.index("IF ")
        < backfill.index("ALTER TABLE memory_versions")
        < backfill.index("UPDATE memory_versions")
        < backfill.index("END IF")
    )
    assert any("CREATE INDEX" in s for s in statements)
    assert any("TRIGGER trg_" in s and "BEFORE INSERT" in s for s in statements)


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
