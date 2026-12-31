"""Hermetic tests for mnemos/installer/venv_setup.py.

Monkeypatches ``venv_setup._run`` to record commands and return scripted
(rc, out, err) tuples. No real pip or venv subprocess is spawned; filesystem
layout uses ``tmp_path``.
"""

from __future__ import annotations

import sys

import pytest

import mnemos.installer.venv_setup as venv_setup
from mnemos.installer.venv_setup import (
    _pip,
    create_venv,
    install_docling,
    install_requirements,
    pip_install,
)


class _Recorder:
    """Record calls and return scripted (rc, out, err) results."""

    def __init__(self, responder=None):
        self.calls: list[list[str]] = []
        self._responder = responder or (lambda cmd: (0, "", ""))

    def __call__(self, cmd, timeout=300, env=None, cwd=None):
        self.calls.append(list(cmd))
        return self._responder(cmd)


# -- _pip -----------------------------------------------------------------


def test_pip_uses_venv_bin_pip_when_present(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin" / "pip").write_text("#!/bin/sh\n")
    recorder = _Recorder(lambda cmd: (0, "", ""))

    monkeypatch.setattr(venv_setup, "_run", recorder)
    rc, out, err = _pip(str(venv), ["install", "six"])

    assert (rc, out, err) == (0, "", "")
    assert len(recorder.calls) == 1
    assert recorder.calls[0] == [str(venv / "bin" / "pip"), "install", "six"]


def test_pip_falls_back_to_python_m_pip_without_pip_bin(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    recorder = _Recorder(lambda cmd: (0, "", ""))

    monkeypatch.setattr(venv_setup, "_run", recorder)
    rc, _, _ = _pip(str(venv), ["install", "six"], timeout=42)

    assert rc == 0
    assert recorder.calls == [
        [str(venv / "bin" / "python"), "-m", "pip", "install", "six"]
    ]


# -- create_venv ----------------------------------------------------------


def test_create_venv_reuses_healthy_existing_without_creating(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin" / "python").write_text("#!/bin/sh\n")
    recorder = _Recorder(lambda cmd: (0, "Python 3.13.0\n", ""))

    monkeypatch.setattr(venv_setup, "_run", recorder)
    result = create_venv(str(tmp_path))

    assert result == str(venv)
    assert recorder.calls == [[str(venv / "bin" / "python"), "--version"]]


def test_create_venv_rebuilds_when_existing_probe_fails(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin" / "python").write_text("#!/bin/sh\n")

    def respond(cmd):
        if cmd == [str(venv / "bin" / "python"), "--version"]:
            return 1, "", "broken"
        return 0, "", ""

    recorder = _Recorder(respond)
    monkeypatch.setattr(venv_setup, "_run", recorder)
    result = create_venv(str(tmp_path))

    assert result == str(venv)
    assert recorder.calls[0] == [str(venv / "bin" / "python"), "--version"]
    assert recorder.calls[1] == [sys.executable, "-m", "venv", str(venv)]


def test_create_venv_raises_when_venv_creation_fails(tmp_path, monkeypatch):
    recorder = _Recorder(lambda cmd: (1, "", "venv exploded"))

    monkeypatch.setattr(venv_setup, "_run", recorder)
    with pytest.raises(RuntimeError, match="Failed to create venv: venv exploded"):
        create_venv(str(tmp_path))


def test_create_venv_only_warns_when_pip_upgrade_fails(tmp_path, monkeypatch, capsys):
    def respond(cmd):
        if cmd[:3] == [sys.executable, "-m", "venv"]:
            return 0, "", ""
        return 1, "", "no index"

    recorder = _Recorder(respond)
    monkeypatch.setattr(venv_setup, "_run", recorder)
    result = create_venv(str(tmp_path))

    assert result == str(tmp_path / "venv")
    assert any(
        cmd[:2] == [str(tmp_path / "venv" / "bin" / "python"), "-m"]
        and "install" in cmd
        and "pip" in cmd
        for cmd in recorder.calls
    )
    captured = capsys.readouterr()
    assert "WARNING: pip upgrade failed" in captured.out


def test_create_venv_upgrades_pip_setuptools_wheel(tmp_path, monkeypatch):
    recorder = _Recorder(lambda cmd: (0, "", ""))

    monkeypatch.setattr(venv_setup, "_run", recorder)
    result = create_venv(str(tmp_path))

    assert result == str(tmp_path / "venv")
    upgrade_cmd = recorder.calls[1]
    assert upgrade_cmd == [
        str(tmp_path / "venv" / "bin" / "python"),
        "-m",
        "pip",
        "install",
        "--upgrade",
        "pip",
        "setuptools",
        "wheel",
    ]


# -- pip_install ----------------------------------------------------------


def test_pip_install_empty_list_returns_true_without_running(monkeypatch):
    recorder = _Recorder()
    monkeypatch.setattr(venv_setup, "_run", recorder)

    assert pip_install("/nonexistent/venv", []) is True
    assert recorder.calls == []


def test_pip_install_returns_false_on_nonzero_rc(tmp_path, monkeypatch, capsys):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    recorder = _Recorder(lambda cmd: (2, "", "boom"))

    monkeypatch.setattr(venv_setup, "_run", recorder)
    result = pip_install(str(venv), ["six"])

    assert result is False
    assert "ERROR installing packages: boom" in capsys.readouterr().err


def test_pip_install_returns_true_on_success(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    recorder = _Recorder(lambda cmd: (0, "", ""))

    monkeypatch.setattr(venv_setup, "_run", recorder)
    assert pip_install(str(venv), ["six", "wheel"]) is True
    assert recorder.calls == [
        [str(venv / "bin" / "python"), "-m", "pip", "install", "six", "wheel"]
    ]


# -- install_requirements --------------------------------------------------


def test_install_requirements_reads_files_from_parent_of_venv(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    venv = repo / "venv"
    venv.mkdir(parents=True)
    (repo / "requirements.txt").write_text("six\n")
    (repo / "requirements-phi.txt").write_text("phi-only\n")
    recorder = _Recorder(lambda cmd: (0, "", ""))

    monkeypatch.setattr(venv_setup, "_run", recorder)
    assert install_requirements(str(venv)) is True

    assert len(recorder.calls) == 2
    assert "install" in recorder.calls[0]
    assert "-r" in recorder.calls[0]
    assert str(repo / "requirements.txt") in recorder.calls[0]
    assert "-r" in recorder.calls[1]
    assert str(repo / "requirements-phi.txt") in recorder.calls[1]


def test_install_requirements_missing_requirements_still_succeeds(
    tmp_path, monkeypatch, capsys
):
    venv = tmp_path / "venv"
    venv.mkdir(parents=True)
    recorder = _Recorder(lambda cmd: (0, "", ""))

    monkeypatch.setattr(venv_setup, "_run", recorder)
    assert install_requirements(str(venv)) is True
    assert recorder.calls == []
    assert "requirements.txt not found" in capsys.readouterr().err


def test_install_requirements_returns_false_when_primary_fails(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    venv = repo / "venv"
    venv.mkdir(parents=True)
    (repo / "requirements.txt").write_text("six\n")
    recorder = _Recorder(lambda cmd: (1, "", "no space"))

    monkeypatch.setattr(venv_setup, "_run", recorder)
    assert install_requirements(str(venv)) is False


def test_install_requirements_phi_failure_is_swallowed(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    venv = repo / "venv"
    venv.mkdir(parents=True)
    (repo / "requirements.txt").write_text("six\n")
    (repo / "requirements-phi.txt").write_text("phi-only\n")

    def respond(cmd):
        if str(repo / "requirements-phi.txt") in cmd:
            return 1, "", "optional failed"
        return 0, "", ""

    recorder = _Recorder(respond)
    monkeypatch.setattr(venv_setup, "_run", recorder)
    assert install_requirements(str(venv)) is True


def test_install_requirements_extra_failure_returns_false(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    venv = repo / "venv"
    venv.mkdir(parents=True)
    (repo / "requirements.txt").write_text("six\n")

    def respond(cmd):
        if "extra-pkg" in cmd:
            return 1, "", "bad extra"
        return 0, "", ""

    recorder = _Recorder(respond)
    monkeypatch.setattr(venv_setup, "_run", recorder)
    assert install_requirements(str(venv), extra=["extra-pkg"]) is False


# -- install_docling ------------------------------------------------------


def test_install_docling_returns_true_and_false_by_rc(tmp_path, monkeypatch):
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)

    monkeypatch.setattr(venv_setup, "_run", _Recorder(lambda cmd: (0, "", "")))
    assert install_docling(str(venv)) is True

    monkeypatch.setattr(
        venv_setup, "_run", _Recorder(lambda cmd: (1, "", "missing libs"))
    )
    assert install_docling(str(venv)) is False
