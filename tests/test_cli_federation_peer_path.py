"""The federation peer CLI commands quote the peer id as one path segment."""

from __future__ import annotations

import httpx
import pytest
from typer.testing import CliRunner

from mnemos.cli import main as cli_main

runner = CliRunner()
BASE = "http://mnemos.test:5002"


def _ok_response() -> httpx.Response:
    request = httpx.Request("GET", BASE)
    return httpx.Response(200, json={}, request=request)


@pytest.fixture
def api_env(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(cli_main, "_api_env", lambda require_key: (BASE, {"Authorization": "Bearer test-key"}))


@pytest.mark.parametrize(
    "args,method,action",
    [
        (["federation", "parity"], "get", "parity"),
        (["federation", "reconcile"], "post", "reconcile"),
        (["federation", "repair"], "post", "repair"),
    ],
)
@pytest.mark.parametrize(
    "peer_id,encoded",
    [
        ("peer-1_a.2", "peer-1_a.2"),
        ("peer/with/slash", "peer%2Fwith%2Fslash"),
    ],
)
def test_federation_peer_url_quotes_peer_id(
    api_env, monkeypatch: pytest.MonkeyPatch, args, method, action, peer_id, encoded
) -> None:
    seen: list[str] = []

    def fake_request(url, **_kwargs):
        seen.append(url)
        return _ok_response()

    monkeypatch.setattr(httpx, method, fake_request)

    result = runner.invoke(cli_main.app, [*args, peer_id])

    assert result.exit_code == 0, result.output
    assert seen == [f"{BASE}/v1/federation/peers/{encoded}/{action}"]


def test_federation_rejects_empty_peer_id(api_env, monkeypatch: pytest.MonkeyPatch) -> None:
    def fail_request(*_args, **_kwargs):  # pragma: no cover - must not run
        raise AssertionError("request must not be sent for an empty peer id")

    monkeypatch.setattr(httpx, "get", fail_request)

    result = runner.invoke(cli_main.app, ["federation", "parity", ""])

    assert result.exit_code != 0
    assert "peer id must not be empty" in result.output
