"""The audit chain default for NEW installs (V8-O05).

These run the real installer ``main()`` in a temp dir. Only the heavy or
privileged steps (virtualenv, pip, database setup, sudo, systemctl) are
replaced; detection, config writing, env file and unit generation are the
product code.
"""

from __future__ import annotations

import os
import secrets
import shutil
import stat
import subprocess
import sys
import tomllib
from pathlib import Path
from types import SimpleNamespace

import pytest

from mnemos.installer import __main__ as installer
from mnemos.installer import audit_default, service

REPO_ROOT = Path(__file__).resolve().parents[1]

_ENV_PREFIXES = ("MNEMOS_", "PG_", "DATABASE_", "INFERENCE_")


class Harness:
    def __init__(self, tmp_path: Path, monkeypatch, capsys) -> None:
        self.tmp = tmp_path
        self.capsys = capsys
        self.monkeypatch = monkeypatch
        self.repo = tmp_path / "repo"
        self.repo.mkdir()
        shutil.copy(REPO_ROOT / "config.toml.example", self.repo / "config.toml.example")
        self.home = tmp_path / "home"
        self.home.mkdir()
        self.etc = tmp_path / "etc-mnemos"
        self.etc.mkdir()
        self.env_path = self.etc / "mnemos.env"
        self.unit_path = tmp_path / "mnemos.service"
        self.config_path = self.repo / "config.toml"
        self.sqlite_path = tmp_path / "data" / "mnemos.db"
        self.staged_modes: list[int] = []
        self.fail_install = False
        self.unreadable_env = False
        self.plan_calls = 0
        self.plan_results: list[bool] = []
        self.pg_probe = False
        self._wire()

    def _wire(self) -> None:
        mp = self.monkeypatch
        for name in list(os.environ):
            if name.startswith(_ENV_PREFIXES):
                mp.delenv(name)
        # The installer's profile override is written straight into os.environ
        # (``set_profile_override``). Register it with the monkeypatch first so it
        # is removed on teardown; otherwise every later test in the same process
        # runs on the ``server`` profile with authentication on.
        mp.setenv("MNEMOS_PROFILE_OVERRIDE", "")
        mp.delenv("MNEMOS_PROFILE_OVERRIDE")
        mp.setenv("HOME", str(self.home))
        mp.setenv("MNEMOS_SQLITE_PATH", str(self.sqlite_path))
        mp.setenv("MNEMOS_DB_PASSWORD", secrets.token_hex(12))
        mp.setattr(installer, "_default_repo_path", lambda: str(self.repo))
        mp.setattr(installer, "_has_dsn_config", lambda repo_path=None: bool(os.environ.get("DATABASE_URL")))
        mp.setattr(service, "SYSTEMD_ENV_PATH", str(self.env_path))
        mp.setattr(service, "SYSTEMD_UNIT_PATH", str(self.unit_path))
        mp.setattr(service, "SYSTEM_CONFIG_PATH", str(self.etc / "config.toml"))

        import mnemos.installer.db as db
        import mnemos.installer.detect as detect
        import mnemos.installer.venv_setup as venv_setup

        info = SimpleNamespace(python_ok=True, python_version=(3, 13, 0), systemd=True)
        mp.setattr(detect, "detect", lambda: info)
        mp.setattr(detect, "print_summary", lambda _info: None)
        mp.setattr(venv_setup, "create_venv", lambda repo: str(self.tmp / "venv"))
        mp.setattr(venv_setup, "install_requirements", lambda *a, **k: True)
        mp.setattr(venv_setup, "install_docling", lambda *a, **k: True)
        mp.setattr(db, "setup_sqlite_database", lambda cfg: True)
        mp.setattr(db, "setup_database", lambda cfg, info: True)
        mp.setattr(db, "run_migrations", lambda cfg: True)
        mp.setattr(db, "create_api_key", lambda cfg: None)
        mp.setattr(db, "verify_connection", lambda cfg: True)
        mp.setattr(db, "_is_local_postgres_host", lambda host: True)
        mp.setattr(db, "_psql_superuser", lambda sql, **k: (0, "1" if self.pg_probe else "", ""))
        mp.setattr(service, "create_service_user", lambda name: True)
        mp.setattr(service, "enable_service", lambda name: True)
        mp.setattr(service, "start_service", lambda name: True)
        mp.setattr(service, "_run", self._fake_run)

        real_plan = audit_default.plan_audit_chain

        def counting_plan(*args, **kwargs):
            self.plan_calls += 1
            planned = real_plan(*args, **kwargs)
            self.plan_results.append(planned)
            return planned

        mp.setattr(audit_default, "plan_audit_chain", counting_plan)

    def _fake_run(self, cmd, timeout=30):
        """Stand-in for ``sudo``: run the file operations as the test user."""
        argv = list(cmd[1:] if cmd[0] == "sudo" else cmd)
        if argv[0] == "mkdir":
            Path(argv[-1]).mkdir(parents=True, exist_ok=True)
            return 0, "", ""
        if argv[0] == "install":
            if self.fail_install:
                return 1, "", "install refused"
            src, dst = argv[-2], argv[-1]
            self.staged_modes.append(stat.S_IMODE(os.stat(src).st_mode))
            shutil.copyfile(src, dst)
            os.chmod(dst, 0o640)
            return 0, "", ""
        if argv[0] == "mv":
            if self.fail_install:
                return 1, "", "mv refused"
            shutil.move(argv[1], argv[2])
            return 0, "", ""
        if argv[0] == "cat":
            if self.unreadable_env:
                return 1, "", "denied"
            return 0, Path(argv[1]).read_text(), ""
        if argv[0] == "test":
            return (0 if os.path.exists(argv[-1]) else 1), "", ""
        if argv[0] == "getent":
            return 2, "", ""
        return 0, "", ""

    def run(self, *flags: str, profile: str = "server") -> int:
        self.monkeypatch.setenv("MNEMOS_PROFILE", profile)
        self.monkeypatch.setattr(sys, "argv", ["mnemos-installer", "--unattended", "--profile", profile, *flags])
        return installer.main()

    def output(self) -> str:
        captured = self.capsys.readouterr()
        return captured.out + captured.err

    def env_lines(self) -> dict[str, str]:
        out = {}
        for line in self.env_path.read_text().splitlines():
            if line and not line.startswith("#"):
                name, _, value = line.partition("=")
                out[name] = value
        return out


@pytest.fixture(autouse=True)
def _rebuild_settings_after_test():
    """Rebuild the settings singleton once each test's environment is undone.

    These tests call ``reload_settings()`` (directly and through the installer)
    while the installer's environment is loaded, which would leave that state in
    the singleton for every later test in the same process. An autouse fixture is
    set up before ``monkeypatch``, so this teardown runs after the environment is
    restored.
    """
    yield
    from mnemos.core import config as core_config

    core_config.reload_settings()


@pytest.fixture
def h(tmp_path, monkeypatch, capsys):
    return Harness(tmp_path, monkeypatch, capsys)


AUDIT_NAMES = (
    "MNEMOS_AUDIT_CHAIN",
    "MNEMOS_AUDIT_ROOT_PRIVKEY",
    "MNEMOS_REQUIRE_AUDIT_CHAIN_KEY",
    "MNEMOS_SESSION_SECRET",
)


def _no_audit_state(h: Harness) -> None:
    if h.env_path.exists():
        names = h.env_lines()
        assert not [n for n in AUDIT_NAMES if n in names]
    for path in h.tmp.rglob("*"):
        if path.is_file() and path.suffix != ".db":
            text = path.read_text(errors="ignore")
            assert "MNEMOS_AUDIT_ROOT_PRIVKEY" not in text, path


# ---------------------------------------------------------------- fresh installs


@pytest.mark.parametrize("profile", ["server", "edge", "dev"])
def test_fresh_install_turns_the_chain_on_for_every_profile(h, profile) -> None:
    assert h.run(profile=profile) == 0
    lines = h.env_lines()
    assert lines["MNEMOS_AUDIT_CHAIN"] == "on"
    assert lines["MNEMOS_AUDIT_ROOT_PRIVKEY"]
    assert lines["MNEMOS_SESSION_SECRET"]
    assert h.plan_calls == 1


def test_secret_is_staged_0600_and_never_printed_or_in_config(h, caplog) -> None:
    caplog.set_level("DEBUG")
    assert h.run() == 0
    secret = h.env_lines()["MNEMOS_AUDIT_ROOT_PRIVKEY"]
    session = h.env_lines()["MNEMOS_SESSION_SECRET"]
    assert h.staged_modes == [0o600]
    shown = h.output() + caplog.text
    assert secret not in shown and session not in shown
    config_text = h.config_path.read_text()
    assert secret not in config_text and session not in config_text
    assert "MNEMOS_AUDIT" not in config_text
    for path in h.tmp.rglob("*"):
        if path.is_file() and path != h.env_path and path.suffix != ".db":
            assert secret not in path.read_text(errors="ignore"), path


def test_written_config_parses_and_env_file_is_what_the_service_reads(h, monkeypatch) -> None:
    assert h.run() == 0
    tomllib.loads(h.config_path.read_text())

    unit = h.unit_path.read_text()
    assert f"EnvironmentFile={h.env_path}" in unit

    # Load the file the way systemd does (KEY=value per line), then ask the
    # product code what it would do with that environment.
    from mnemos.audit.crypto import load_root_keypair
    from mnemos.core import config as core_config

    for name, value in h.env_lines().items():
        monkeypatch.setenv(name, value)
    assert core_config.audit_chain_enabled_flag() is True
    assert core_config.audit_chain_required_flag() is False
    private, public = load_root_keypair()
    assert len(public) == 32 and private is not None
    core_config.reload_settings()
    assert len(core_config.get_settings().server.session_secret) >= 32


# ---------------------------------------------------------------- existing installs


def _make_config(h):
    h.config_path.write_text((REPO_ROOT / "config.toml.example").read_text())


def _make_env(h):
    h.env_path.write_text("MNEMOS_PROFILE=server\nMNEMOS_LISTEN_PORT=5002\n")


def _make_unit(h):
    h.unit_path.write_text("[Unit]\n")


def _make_db(h):
    h.sqlite_path.parent.mkdir(parents=True)
    h.sqlite_path.write_bytes(b"")


def _make_repo_dotenv(h):
    (h.repo / ".env").write_text("X=1\n")


def _make_etc_config(h):
    (h.etc / "config.toml").write_text("")


def _make_cwd_config(h):
    cwd = h.tmp / "elsewhere"
    cwd.mkdir()
    (cwd / "config.toml").write_text("")
    h.monkeypatch.chdir(cwd)


def _make_home_env(h):
    (h.home / ".mnemos").mkdir()
    (h.home / ".mnemos" / "mnemos.env").write_text("")


@pytest.mark.parametrize(
    "trace",
    [
        _make_config,
        _make_env,
        _make_unit,
        _make_db,
        _make_repo_dotenv,
        _make_etc_config,
        _make_home_env,
        _make_cwd_config,
    ],
    ids=lambda f: f.__name__,
)
@pytest.mark.parametrize("profile", ["server", "edge"])
def test_any_trace_of_an_earlier_install_leaves_the_chain_alone(h, trace, profile) -> None:
    trace(h)
    assert h.run(profile=profile) == 0
    assert h.plan_results == [False]
    _no_audit_state(h)


def test_existing_edge_install_is_not_treated_as_fresh(h) -> None:
    """The rejected version reduced freshness to profile in {edge, dev}."""
    _make_config(h)
    _make_db(h)
    assert h.run(profile="edge") == 0
    _no_audit_state(h)


def test_existing_server_database_or_external_database_is_not_fresh(h, monkeypatch) -> None:
    h.pg_probe = True
    assert h.run() == 0
    _no_audit_state(h)


def test_unknown_server_database_state_is_not_fresh(h, monkeypatch) -> None:
    import mnemos.installer.db as db

    monkeypatch.setattr(db, "_psql_superuser", lambda sql, **k: (1, "", "no access"))
    assert h.run() == 0
    _no_audit_state(h)


def test_remote_server_database_is_not_fresh(h, monkeypatch) -> None:
    import mnemos.installer.db as db

    monkeypatch.setattr(db, "_is_local_postgres_host", lambda host: False)
    assert h.run() == 0
    _no_audit_state(h)


@pytest.mark.parametrize("variable", ["DATABASE_URL", "MNEMOS_CREATE_DB"])
def test_external_or_preexisting_database_settings_are_not_fresh(h, monkeypatch, variable) -> None:
    monkeypatch.setenv(variable, "false" if variable == "MNEMOS_CREATE_DB" else "postgresql://example.invalid/db")
    assert h.run() == 0
    _no_audit_state(h)


def test_upgrade_flag_never_reaches_the_chain_default(h, monkeypatch) -> None:
    _make_config(h)
    _make_db(h)
    h.config_path.write_text('[database]\nbackend = "sqlite"\nembedding_dim = 768\n\n[server]\nprofile = "edge"\n')
    monkeypatch.setenv("MNEMOS_NO_SERVICE_ENV", "1")
    assert h.run("--upgrade", profile="edge") == 0
    assert "Migrations complete" in h.output()
    assert h.plan_calls == 0
    _no_audit_state(h)


# ---------------------------------------------------------------- explicit settings


@pytest.mark.parametrize(
    "setting",
    [
        ("MNEMOS_AUDIT_CHAIN", "off"),
        ("MNEMOS_AUDIT_CHAIN", "on"),
        ("MNEMOS_AUDIT_CHAIN", "required"),
        ("MNEMOS_AUDIT_CHAIN", ""),
        ("MNEMOS_AUDIT_ROOT_PRIVKEY", None),
        ("MNEMOS_REQUIRE_AUDIT_CHAIN_KEY", "YES"),
        ("MNEMOS_SESSION_SECRET", None),
    ],
    ids=lambda s: s[0] + "=" + str(s[1]),
)
def test_an_explicit_operator_setting_always_wins(h, monkeypatch, setting) -> None:
    name, value = setting
    monkeypatch.setenv(name, secrets.token_hex(16) if value is None else value)
    assert h.run() == 0
    _no_audit_state(h)


def test_explicit_off_stays_off_in_the_runtime(h, monkeypatch) -> None:
    from mnemos.core import config as core_config

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "off")
    assert h.run() == 0
    assert core_config.audit_chain_enabled_flag() is False


def test_chain_is_not_enabled_when_the_service_cannot_load_the_env_file(h, monkeypatch) -> None:
    monkeypatch.setenv("MNEMOS_CREATE_SERVICE", "false")
    assert h.run() == 0
    assert h.plan_results == [False]
    _no_audit_state(h)
    assert not h.env_path.exists()


def test_chain_is_not_enabled_without_systemd(h, monkeypatch) -> None:
    import mnemos.installer.detect as detect

    monkeypatch.setattr(
        detect, "detect", lambda: SimpleNamespace(python_ok=True, python_version=(3, 13, 0), systemd=False)
    )
    assert h.run() == 0
    assert h.plan_results == [False]
    _no_audit_state(h)


# ---------------------------------------------------------------- idempotency and failure


def test_a_second_run_keeps_the_same_secret_and_mode(h) -> None:
    assert h.run() == 0
    first = h.env_path.read_text()
    first_lines = h.env_lines()
    assert h.run() == 0
    second_lines = h.env_lines()
    for name in ("MNEMOS_AUDIT_CHAIN", "MNEMOS_AUDIT_ROOT_PRIVKEY", "MNEMOS_SESSION_SECRET"):
        assert second_lines[name] == first_lines[name]
    assert first.count("MNEMOS_AUDIT_ROOT_PRIVKEY=") == 1
    assert h.env_path.read_text().count("MNEMOS_AUDIT_ROOT_PRIVKEY=") == 1
    assert stat.S_IMODE(os.stat(h.env_path).st_mode) == 0o640


def test_rewrite_of_an_existing_env_file_keeps_its_audit_lines(h) -> None:
    secret = secrets.token_hex(16)
    h.env_path.write_text(f"MNEMOS_PROFILE=server\nMNEMOS_AUDIT_CHAIN=required\nMNEMOS_AUDIT_ROOT_PRIVKEY={secret}\n")
    assert h.run() == 0
    lines = h.env_lines()
    assert lines["MNEMOS_AUDIT_CHAIN"] == "required"
    assert lines["MNEMOS_AUDIT_ROOT_PRIVKEY"] == secret


def test_unreadable_existing_env_file_is_never_overwritten(h, monkeypatch) -> None:
    secret = secrets.token_hex(16)
    h.env_path.write_text(f"MNEMOS_AUDIT_ROOT_PRIVKEY={secret}\n")
    h.unreadable_env = True
    real_open = open

    def deny(path, *a, **k):
        if str(path) == str(h.env_path):
            raise PermissionError(13, "denied")
        return real_open(path, *a, **k)

    monkeypatch.setattr(service, "open", deny, raising=False)
    assert h.run() == 1
    assert h.env_path.read_text() == f"MNEMOS_AUDIT_ROOT_PRIVKEY={secret}\n"
    out = h.output()
    assert "cannot read existing" in out
    assert secret not in out


def test_failed_env_write_does_not_report_the_chain_enabled(h) -> None:
    h.fail_install = True
    assert h.run() == 1
    out = h.output()
    assert "Audit chain is on" not in out
    assert not h.env_path.exists()
    assert not h.unit_path.exists()


def test_success_reports_the_chain_only_after_the_files_are_written(h) -> None:
    assert h.run() == 0
    assert "Audit chain is on for this new install" in h.output()
    assert h.env_path.exists() and h.unit_path.exists()


# ---------------------------------------------------------------- freshness unit cases


def test_freshness_treats_unreadable_state_as_existing(tmp_path, monkeypatch) -> None:
    missing = str(tmp_path / "nothing")
    assert audit_default.is_fresh_install([missing]) is True

    def denied(path):
        raise PermissionError(13, "denied")

    monkeypatch.setattr(os, "lstat", denied)
    assert audit_default.is_fresh_install([missing]) is False


def test_freshness_unknown_database_or_probe_error_is_existing(tmp_path) -> None:
    missing = str(tmp_path / "nothing")
    assert audit_default.is_fresh_install([missing], database_exists=lambda: False) is True
    assert audit_default.is_fresh_install([missing], database_exists=lambda: True) is False
    assert audit_default.is_fresh_install([missing], database_exists=lambda: None) is False

    def boom():
        raise RuntimeError("probe failed")

    assert audit_default.is_fresh_install([missing], database_exists=boom) is False


def test_generated_secret_is_a_valid_32_byte_seed() -> None:
    import base64

    seeds = {audit_default.new_root_secret() for _ in range(5)}
    assert len(seeds) == 5
    assert all(len(base64.b64decode(s, validate=True)) == 32 for s in seeds)


def test_secret_value_is_not_in_the_config_repr() -> None:
    from mnemos.installer.wizard import Config

    cfg = Config(audit_root_privkey=secrets.token_hex(16), session_secret=secrets.token_hex(16))
    assert cfg.audit_root_privkey not in repr(cfg)
    assert cfg.session_secret not in repr(cfg)


def test_installer_has_no_dead_helpers_from_the_rejected_design() -> None:
    assert not (REPO_ROOT / "mnemos" / "installer" / "audit_chain_default.py").exists()
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import mnemos.installer.audit_default as m; print(sorted(n for n in dir(m) if n.startswith('write_')))",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == "[]"
