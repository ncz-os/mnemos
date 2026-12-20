"""Regression tests for the documented migration-parity exceptions."""

from __future__ import annotations

from pathlib import Path

from scripts import check_migration_parity


def test_full_migration_inventory_has_only_documented_gaps() -> None:
    basenames = check_migration_parity.full_inventory()

    assert check_migration_parity.check(basenames) == []
    assert set(check_migration_parity.EXEMPTIONS) <= basenames
    for basename, exceptions in check_migration_parity.EXEMPTIONS.items():
        assert exceptions
        for backend, reason in exceptions.items():
            assert backend in check_migration_parity.BACKENDS
            assert reason.strip()
            assert not (check_migration_parity.BACKENDS[backend] / basename).exists()


def test_exception_does_not_hide_undocumented_backend_gap(tmp_path: Path, monkeypatch) -> None:
    backend_dirs = {name: tmp_path / name for name in ("pg", "oracle", "db2")}
    for directory in backend_dirs.values():
        directory.mkdir()
    (backend_dirs["pg"] / "0001_example.sql").touch()
    (backend_dirs["oracle"] / "0001_example.sql").touch()
    monkeypatch.setattr(check_migration_parity, "BACKENDS", backend_dirs)
    monkeypatch.setattr(check_migration_parity, "REPO", tmp_path)
    monkeypatch.setattr(check_migration_parity, "EXEMPTIONS", {})

    failures = check_migration_parity.check({"0001_example.sql"})

    assert failures == ["0001_example.sql missing in: db2/0001_example.sql"]
