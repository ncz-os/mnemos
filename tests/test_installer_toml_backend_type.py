"""A non-string [database].backend in config.toml is rejected with a clear error."""

from __future__ import annotations

from dataclasses import dataclass

import pytest

from mnemos.installer.__main__ import _resolve_runtime_backend


@dataclass
class _Cfg:
    profile: str = "server"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for k in ("MNEMOS_PERSISTENCE_BACKEND", "PERSISTENCE_BACKEND", "PG_BACKEND"):
        monkeypatch.delenv(k, raising=False)


@pytest.mark.parametrize("literal", ["5", "42", "1.5", "true", "[1, 2]"])
def test_non_string_backend_raises_value_error(tmp_path, literal):
    (tmp_path / "config.toml").write_text(f"[database]\nbackend = {literal}\n")
    with pytest.raises(ValueError) as excinfo:
        _resolve_runtime_backend(_Cfg(), repo_path=str(tmp_path))
    msg = str(excinfo.value)
    assert "[database].backend" in msg
    assert "string" in msg


def test_string_backend_still_resolves(tmp_path):
    (tmp_path / "config.toml").write_text('[database]\nbackend = "sqlite"\n')
    assert _resolve_runtime_backend(_Cfg(), repo_path=str(tmp_path)) == "sqlite"
