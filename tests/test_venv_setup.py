"""Hermetic tests for mnemos/installer/venv_setup.py.

Fakes subprocess via monkeypatch; tmp_path only; no network.
"""

from __future__ import annotations

import io
import subprocess
import sys

import mnemos.installer.venv_setup as venv_setup
from mnemos.installer.venv_setup import (
    _pip,
    _run,
    create_venv,
    install_docling,
    install_requirements,
    pip_install,
)


class _FakeProc:
    """Minimal stand-in for subprocess.Popen used by venv_setup._run."""

    def __init__(self, rc=0, out="", err="", hang=False, cmd=None):
        self.returncode = rc
        self.stdout = io.StringIO(out)
        self.stderr = io.StringIO(err)
        self._hang = hang
        self._cmd = cmd
        self.killed = False

    def wait(self, timeout=None):
        if self._hang:
            raise subprocess.TimeoutExpired(self._cmd or [], timeout)
        return self.returncode

    def kill(self):
        self.killed = True


def _popen_ok(cmd, **kwargs):
    return _FakeProc(rc=0, out="out-line\n", err="")


# -- _run -----------------------------------------------------------------


def test_run_returns_stdout_and_stderr(monkeypatch):
    seen = {}

    def fake_popen(cmd, **kwargs):
        seen["cmd"] = cmd
        seen["env"] = kwargs.get("env")
        return _FakeProc(rc=0, out="hello\n", err="warn\n")

    monkeypatch.setattr(subprocess, "Popen", fake_popen)
    rc, out, err = _run(["fake", "--help"])
    assert rc == 0
    assert out == "hello\n"
    assert err == "warn\n"
    assert seen["cmd"] == ["fake", "--help"]


def test_run_merges_extra_env(monkeypatch):
    seen = {}

    def fake_popen(cmd, **kwargs):
        seen["env"] = kwargs.get("env")
        return _FakeProc(rc=0, out="", err="")

    monkeypatch.setattr(subprocess, "Popen", fake_popen)
    monkeypatch.setenv("MNEMOS_VENV_TEST_MARKER", "base-value")
    rc, _, _ = _run(["fake"], env={"EXTRA_FLAG": "1"})
    assert rc == 0
    assert seen["env"]["EXTRA_FLAG"] == "1"
    assert seen["env"]["MNEMOS_VENV_TEST_MARKER"] == "base-value"


def test_run_timeout_returns_timeout_marker(monkeypatch):
    def fake_popen(cmd, **kwargs):
        return _FakeProc(hang=True, cmd=cmd)

    monkeypatch.setattr(subprocess, "Popen", fake_popen)
    rc, out, err = _run(["hang"], timeout=1)
    assert (rc, out, err) == (1, "", "timeout")


def test_run_spawn_failure_returns_message(monkeypatch):
    def fake_popen(cmd, **kwargs):
        raise FileNotFoundError(2, "No such file or directory")

    monkeypatch.setattr(subprocess, "Popen", fake_popen)
    rc, out, err = _run(["definitely-not-on-path"])
    assert rc == 1
    assert out == ""
    assert err != ""


# -- _pip -----------------------------------------------------------------


def test_pip_prefers_venv_pip_binary(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin" / "pip").write_text("#!/bin/sh\n")
    calls = []

    def fake_run(cmd, timeout=300):
        calls.append(cmd)
        return 0, "", ""

    monkeypatch.setattr(venv_setup, "_run", fake_run)
    rc, _, _ = _pip(str(venv), ["install", "six"])
    assert rc == 0
    assert calls[0][0] == str(venv / "bin" / "pip")
    assert calls[0][1:] == ["install", "six"]


def test_pip_falls_back_to_python_m_pip(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    calls = []

    def fake_run(cmd, timeout=300):
        calls.append(cmd)
        return 0, "", ""

    monkeypatch.setattr(venv_setup, "_run", fake_run)
    rc, _, _ = _pip(str(venv), ["install", "six"])
    assert rc == 0
    assert calls[0] == [str(venv / "bin" / "python"), "-m", "pip", "install", "six"]


# -- create_venv -----------------------------------------------------------


def test_create_venv_reuses_healthy_existing(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin" / "python").write_text("#!/bin/sh\n")
    calls = []

    def fake_run(cmd, timeout=300, env=None, cwd=None):
        calls.append(cmd)
        return 0, "Python 3.13.0\n", ""

    monkeypatch.setattr(venv_setup, "_run", fake_run)
    result = create_venv(str(tmp_path))
    assert result == str(venv)
    # Only the --version probe ran; no new venv was created.
    assert calls == [[str(venv / "bin" / "python"), "--version"]]


def test_create_venv_builds_new_and_upgrades_pip(tmp_path, monkeypatch):
    calls = []

    def fake_run(cmd, timeout=300, env=None, cwd=None):
        calls.append(cmd)
        if cmd[:3] == [sys.executable, "-m", "venv"]:
            return 0, "", ""
        return 0, "", ""

    monkeypatch.setattr(venv_setup, "_run", fake_run)
    result = create_venv(str(tmp_path))
    assert result == str(tmp_path / "venv")
    assert calls[0][:3] == [sys.executable, "-m", "venv"]
    assert calls[0][3] == str(tmp_path / "venv")
    # Second call is the pip/setuptools/wheel upgrade via _pip fallback.
    assert "install" in calls[1]
    assert "pip" in calls[1]


def test_create_venv_unhealthy_existing_is_rebuilt(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin" / "python").write_text("#!/bin/sh\n")

    def fake_run(cmd, timeout=300, env=None, cwd=None):
        if cmd == [str(venv / "bin" / "python"), "--version"]:
            return 1, "", "broken"
        return 0, "", ""

    monkeypatch.setattr(venv_setup, "_run", fake_run)
    result = create_venv(str(tmp_path))
    assert result == str(venv)


def test_create_venv_failure_raises(tmp_path, monkeypatch):
    def fake_run(cmd, timeout=300, env=None, cwd=None):
        return 1, "", "venv exploded"

    monkeypatch.setattr(venv_setup, "_run", fake_run)
    try:
        create_venv(str(tmp_path))
    except RuntimeError as exc:
        assert "venv exploded" in str(exc)
    else:
        raise AssertionError("expected RuntimeError")


def test_create_venv_pip_upgrade_failure_only_warns(tmp_path, monkeypatch):
    def fake_run(cmd, timeout=300, env=None, cwd=None):
        if cmd[:3] == [sys.executable, "-m", "venv"]:
            return 0, "", ""
        return 1, "", "no network"

    monkeypatch.setattr(venv_setup, "_run", fake_run)
    result = create_venv(str(tmp_path))
    assert result == str(tmp_path / "venv")


# -- pip_install -----------------------------------------------------------


def test_pip_install_empty_list_skips_subprocess(monkeypatch):
    def fake_pip(*args, **kwargs):
        raise AssertionError("_pip must not be called for empty input")

    monkeypatch.setattr(venv_setup, "_pip", fake_pip)
    assert pip_install("/nonexistent/venv", []) is True


def test_pip_install_success_and_failure(monkeypatch):
    monkeypatch.setattr(venv_setup, "_pip", lambda *a, **k: (0, "", ""))
    assert pip_install("/fake/venv", ["six"]) is True
    monkeypatch.setattr(venv_setup, "_pip", lambda *a, **k: (2, "", "boom"))
    assert pip_install("/fake/venv", ["six"]) is False


# -- install_requirements --------------------------------------------------


def test_install_requirements_main_path(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    venv = repo / "venv"
    venv.mkdir(parents=True)
    (repo / "requirements.txt").write_text("six\n")
    calls = []

    def fake_pip(venv_path, args, timeout=300):
        calls.append(list(args))
        return 0, "", ""

    monkeypatch.setattr(venv_setup, "_pip", fake_pip)
    assert install_requirements(str(venv), extra=["wheel"]) is True
    assert any("-r" in c and str(repo / "requirements.txt") in c for c in calls)
    assert any(c == ["install", "wheel"] for c in calls)


def test_install_requirements_missing_file_warns_but_succeeds(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    venv.mkdir(parents=True)
    monkeypatch.setattr(venv_setup, "_pip", lambda *a, **k: (0, "", ""))
    assert install_requirements(str(venv)) is True


def test_install_requirements_failure_returns_false(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    venv = repo / "venv"
    venv.mkdir(parents=True)
    (repo / "requirements.txt").write_text("six\n")
    monkeypatch.setattr(venv_setup, "_pip", lambda *a, **k: (1, "", "no space"))
    assert install_requirements(str(venv)) is False


def test_install_requirements_phi_failure_is_swallowed(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    venv = repo / "venv"
    venv.mkdir(parents=True)
    (repo / "requirements.txt").write_text("six\n")
    (repo / "requirements-phi.txt").write_text("six\n")

    def fake_pip(venv_path, args, timeout=300):
        if "requirements-phi.txt" in " ".join(args):
            return 1, "", "optional blew up"
        return 0, "", ""

    monkeypatch.setattr(venv_setup, "_pip", fake_pip)
    assert install_requirements(str(venv)) is True


def test_install_requirements_extra_failure_returns_false(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    venv.mkdir(parents=True)
    monkeypatch.setattr(venv_setup, "_pip", lambda *a, **k: (1, "", "bad extra"))
    assert install_requirements(str(venv), extra=["no-such-pkg-xyz"]) is False


# -- install_docling -------------------------------------------------------


def test_install_docling_success_and_failure(monkeypatch):
    monkeypatch.setattr(venv_setup, "_pip", lambda *a, **k: (0, "", ""))
    assert install_docling("/fake/venv") is True
    monkeypatch.setattr(venv_setup, "_pip", lambda *a, **k: (1, "", "no system libs"))
    assert install_docling("/fake/venv") is False
