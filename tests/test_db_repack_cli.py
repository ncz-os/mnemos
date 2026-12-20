"""``mnemos db repack`` reports what ran and fails cleanly without a PostgreSQL backend."""

from __future__ import annotations

from typer.testing import CliRunner

from mnemos.cli import main as cli

runner = CliRunner()


class _FakeBackend:
    def __init__(self):
        self.calls = []

    async def repack_tables(self, tables, **kwargs):
        self.calls.append((tables, kwargs))
        return [("memories", 'REPACK (CONCURRENTLY) "memories"')]


def _open(backend, closes=False):
    async def opener():
        return backend, closes

    return opener


def test_repack_prints_each_statement(monkeypatch):
    backend = _FakeBackend()
    monkeypatch.setattr(cli, "_open_cli_persistence_backend", _open(backend))
    result = runner.invoke(cli.app, ["db", "repack", "--table", "memories", "--verbose"])
    assert result.exit_code == 0, result.output
    assert 'memories: REPACK (CONCURRENTLY) "memories"' in result.output
    assert "Rewrote 1 table(s)." in result.output
    assert backend.calls == [(["memories"], {"concurrently": True, "allow_exclusive_lock": False, "verbose": True})]


def test_repack_passes_no_table_list_when_none_given(monkeypatch):
    backend = _FakeBackend()
    monkeypatch.setattr(cli, "_open_cli_persistence_backend", _open(backend))
    result = runner.invoke(cli.app, ["db", "repack", "--allow-exclusive-lock"])
    assert result.exit_code == 0
    assert backend.calls[0][0] is None and backend.calls[0][1]["allow_exclusive_lock"] is True


def test_repack_needs_a_postgres_backend(monkeypatch):
    monkeypatch.setattr(cli, "_open_cli_persistence_backend", _open(object()))
    result = runner.invoke(cli.app, ["db", "repack"])
    assert result.exit_code == 1
    assert "requires the PostgreSQL backend" in result.output
