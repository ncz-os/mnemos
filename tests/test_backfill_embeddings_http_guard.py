"""Tests for scripts/backfill_embeddings_http.py's empty-URL guard.

The script's embedding endpoint used to carry a default host that no
longer exists; ``MNEMOS_EMBED_HTTP_URL`` now defaults to "". Without a
guard, an unconfigured run would connect to the database, fetch a batch,
POST to an empty URL, and exit 1 with a generic "embed endpoint failing"
message — blaming the endpoint for what is really missing configuration.

These tests lock in the fail-fast behaviour:

  * ``_validate_embed_url("")`` (and whitespace-only) raises SystemExit
    with a non-zero code and a message naming MNEMOS_EMBED_HTTP_URL.
  * the guard runs BEFORE any database connection is attempted, so an
    unconfigured script never opens a DB session.
  * a valid http(s) URL is accepted (stripped) and handed to the shared
    backfill with the HTTP embedder selected.
"""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "backfill_embeddings_http.py"


def _load_script():
    """Import the script as a module without running its __main__ block."""
    spec = importlib.util.spec_from_file_location("backfill_embeddings_http_under_test", _SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def script():
    return _load_script()


@pytest.mark.parametrize("url", ["", "   ", "\t\n"])
def test_validate_embed_url_rejects_empty(script, capsys, url):
    with pytest.raises(SystemExit) as exc:
        script._validate_embed_url(url)
    assert exc.value.code != 0
    err = capsys.readouterr().err
    assert "MNEMOS_EMBED_HTTP_URL" in err
    assert "no embedding endpoint configured" in err


def test_validate_embed_url_rejects_non_http_scheme(script, capsys):
    with pytest.raises(SystemExit) as exc:
        script._validate_embed_url("ftp://example/v1/embeddings")
    assert exc.value.code != 0
    assert "http" in capsys.readouterr().err


@pytest.mark.parametrize(
    "url",
    ["http://127.0.0.1:8090/v1/embeddings", "https://embed.example/v1/embeddings"],
)
def test_validate_embed_url_accepts_http_and_strips(script, url):
    assert script._validate_embed_url(f"  {url}  ") == url


def test_main_exits_before_connecting_when_no_embed_url(script, monkeypatch, capsys):
    """Nothing is opened while the endpoint is not configured."""
    from mnemos.cli import main as cli

    monkeypatch.delenv("MNEMOS_EMBED_HTTP_URL", raising=False)
    monkeypatch.setattr(cli, "run_embedding_backfill", lambda **_: pytest.fail("must not open the database"))
    with pytest.raises(SystemExit) as exc:
        script.main()
    assert exc.value.code == 2 and "MNEMOS_EMBED_HTTP_URL" in capsys.readouterr().err


def test_main_runs_the_shared_backfill_through_the_http_embedder(script, monkeypatch):
    from mnemos.cli import main as cli

    calls = []
    for name in ("MNEMOS_EMBED_BACKEND", "BACKFILL_LIMIT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "llamacpp")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_URL", " http://embed.example/v1/embeddings ")
    monkeypatch.setenv("BACKFILL_BATCH_SIZE", "7")
    monkeypatch.setenv("BACKFILL_DRY_RUN", "1")
    monkeypatch.setattr(cli, "run_embedding_backfill", lambda **kwargs: calls.append(kwargs))
    script.main()
    assert calls == [{"apply": False, "batch_size": 7, "limit": None}]
    assert os.environ["MNEMOS_EMBED_BACKEND"] == "http"
    assert os.environ["MNEMOS_EMBED_HTTP_URL"] == "http://embed.example/v1/embeddings"


@pytest.mark.parametrize(
    ("counts", "code"), [({"failed": 0, "stopped": False}, 0), ({"failed": 1, "stopped": False}, 1)]
)
def test_the_command_fails_when_a_memory_was_not_embedded(monkeypatch, counts, code):
    from typer.testing import CliRunner

    from mnemos.cli import main as cli

    monkeypatch.setattr(cli, "_run_embedding_maintenance", lambda action, **options: counts)
    assert CliRunner().invoke(cli.app, ["db", "backfill-embeddings", "--apply"]).exit_code == code


@pytest.mark.parametrize(("batch_size", "limit"), [(0, None), (-1, None), (32, -1)])
def test_script_backfill_requires_positive_page_sizes_and_limits(monkeypatch, batch_size, limit):
    import typer

    from mnemos.cli import main as cli

    monkeypatch.setattr(cli, "_run_embedding_maintenance", lambda *a, **kw: pytest.fail("unexpected database open"))
    with pytest.raises(typer.Exit) as exc:
        cli.run_embedding_backfill(apply=True, batch_size=batch_size, limit=limit)
    assert exc.value.exit_code == 2


@pytest.mark.parametrize(("refused", "code"), [(0, 0), (1, 1)])
def test_attribute_command_reports_refused_vectors(monkeypatch, refused, code):
    from typer.testing import CliRunner

    from mnemos.cli import main as cli

    monkeypatch.setattr(cli, "_run_embedding_maintenance", lambda action: {"refused": refused})
    result = CliRunner().invoke(cli.app, ["db", "attribute-embeddings", "--model", "e5-base:v2", "--apply"])
    assert result.exit_code == code
