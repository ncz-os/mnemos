"""POST-transport contract shared by the Letta and Mem0 MPF adapters.

Both adapters stream an MPF envelope and, given ``--post URL``, hand it
to MNEMOS's /v1/import in batches. That transport used to be copy-pasted
into each adapter; it now lives once in
``mnemos.tools.adapters._http``. These cases pin the properties an
operator depends on across that move:

  * every request goes to ``<endpoint>/v1/import?preserve_owner=true``
    with the JSON content type and the bearer credential header;
  * batches carry the trimmed envelope header and the normalised record
    window, in order, at the configured window size;
  * a batch the server rejects is reported on stderr and counted as
    failed without aborting the remaining batches;
  * the totals the caller receives carry the server's record and
    sidecar counters, so the CLI exit-code path still sees failures;
  * structurally, exactly one POST body remains and both adapters call
    it.

The HTTP transport is a controlled fake (a ``urlopen`` replacement),
never a live socket, so these cases run in a sandbox that forbids
socket creation.
"""

from __future__ import annotations

import ast
import inspect
import io
import json
import urllib.error
from pathlib import Path
from typing import Any, Dict, List

import pytest

from mnemos.tools.adapters import _http, letta, mem0
from mnemos.tools.adapters._mnemos_import import import_totals_failed

ADAPTERS = [pytest.param(letta, id="letta"), pytest.param(mem0, id="mem0")]

ENDPOINT = "http://mnemos.example:5002/"


class _OkResponse:
    """Minimal stand-in for an ``http.client.HTTPResponse`` context."""

    status = 200

    def __init__(self, body: Dict[str, Any]):
        self._body = body

    def __enter__(self) -> "_OkResponse":
        return self

    def __exit__(self, *exc_info) -> bool:
        return False

    def read(self) -> bytes:
        return json.dumps(self._body).encode()


class _RecordingTransport:
    """Records every request and replies from a scripted queue.

    A queued entry is either a dict (answered with 200 and that body) or
    an ``(status, body)`` tuple (answered with an HTTPError of that
    status).
    """

    def __init__(self, *replies: Any):
        self.replies = list(replies)
        self.requests: List[Dict[str, Any]] = []

    def urlopen(self, request, timeout):
        self.requests.append(
            {
                "url": request.full_url,
                "method": request.get_method(),
                "headers": {k.lower(): v for k, v in request.header_items()},
                "body": json.loads(request.data),
                "timeout": timeout,
            }
        )
        reply = self.replies.pop(0)
        if isinstance(reply, tuple):
            status, body = reply
            raise urllib.error.HTTPError(
                request.full_url,
                status,
                "rejected",
                hdrs=None,
                fp=_BodyFile(body),
            )
        return _OkResponse(reply)


class _BodyFile:
    """Readable, closable stand-in for the rejected response body."""

    def __init__(self, body: str):
        self._stream = io.BytesIO(body.encode())

    def read(self, amt=None) -> bytes:
        return self._stream.read() if amt is None else self._stream.read(amt)

    def close(self) -> None:
        self._stream.close()


def _envelope(record_count: int) -> Dict[str, Any]:
    return {
        "mpf_version": "0.1.0",
        "source_system": "foreign",
        "source_version": "9.9",
        "source_instance": "contract",
        "exported_at": "2026-08-10T00:00:00+00:00",
        "record_count": record_count,
        "records": [
            {
                "id": f"mem-{i}",
                "kind": "memory",
                "payload_version": "mnemos-3.1",
                "payload": {"content": f"memory {i}"},
            }
            for i in range(record_count)
        ],
    }


def _install(monkeypatch, transport: _RecordingTransport) -> _RecordingTransport:
    monkeypatch.setattr(_http.urllib.request, "urlopen", transport.urlopen)
    return transport


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_post_targets_import_route_with_credentials(adapter, monkeypatch):
    transport = _install(monkeypatch, _RecordingTransport({"imported": 1}))

    adapter._post_to_mnemos(_envelope(1), ENDPOINT, "secret-token")

    assert len(transport.requests) == 1
    request = transport.requests[0]
    assert request["url"] == "http://mnemos.example:5002/v1/import?preserve_owner=true"
    assert request["method"] == "POST"
    assert request["headers"]["content-type"] == "application/json"
    assert request["headers"]["authorization"] == "Bearer secret-token"
    assert request["timeout"] == 120


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_post_batches_preserve_header_payload_and_order(adapter, monkeypatch):
    transport = _install(monkeypatch, _RecordingTransport(*[{"imported": 2}] * 3))

    adapter._post_to_mnemos(_envelope(5), ENDPOINT, "token", batch_size=2)

    assert len(transport.requests) == 3
    windows = []
    for request in transport.requests:
        body = request["body"]
        assert body["mpf_version"] == "0.1.0"
        assert body["source_system"] == "foreign"
        assert body["source_version"] == "9.9"
        assert body["exported_at"] == "2026-08-10T00:00:00+00:00"
        # The per-batch envelope carries only the header and its window.
        assert "source_instance" not in body
        assert "record_count" not in body
        windows.append([record["id"] for record in body["records"]])

    assert windows == [["mem-0", "mem-1"], ["mem-2", "mem-3"], ["mem-4"]]
    flattened = [record_id for window in windows for record_id in window]
    assert flattened == [f"mem-{i}" for i in range(5)]


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_post_counts_rejected_batch_and_continues(adapter, monkeypatch, capsys):
    transport = _install(
        monkeypatch,
        _RecordingTransport(
            (400, "rejected payload"),
            {"imported": 1, "skipped": 0, "failed": 0},
        ),
    )

    totals = adapter._post_to_mnemos(_envelope(3), ENDPOINT, "token", batch_size=2)

    assert len(transport.requests) == 2
    assert totals["failed"] == 2
    assert totals["imported"] == 1
    assert import_totals_failed(totals) is True

    err = capsys.readouterr().err
    assert "batch 2: imported=1 skipped=0 failed=0" in err
    assert "WARNING /v1/import HTTP 400: rejected payload" in err


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_post_totals_carry_server_record_and_sidecar_counters(adapter, monkeypatch):
    _install(
        monkeypatch,
        _RecordingTransport(
            {
                "imported": 2,
                "skipped": 1,
                "failed": 0,
                "sidecars_imported": {"kg_triples": 3},
                "sidecars_failed": {"kg_triples": 4},
                "unsupported_kinds": {"fact": 5},
            }
        ),
    )

    totals = adapter._post_to_mnemos(_envelope(2), ENDPOINT, "token")

    assert totals["imported"] == 2
    assert totals["skipped"] == 1
    assert totals["sidecars_imported"] == {"kg_triples": 3}
    assert totals["sidecars_failed"] == {"kg_triples": 4}
    assert totals["unsupported_kinds"] == {"fact": 5}
    assert import_totals_failed(totals) is True


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_post_with_no_records_sends_nothing(adapter, monkeypatch):
    transport = _install(monkeypatch, _RecordingTransport())

    totals = adapter._post_to_mnemos(_envelope(0), ENDPOINT, "token")

    assert transport.requests == []
    assert totals["imported"] == 0 and totals["failed"] == 0
    assert import_totals_failed(totals) is False


# ─── Structural criterion: one body remains, both adapters call it ──────────


def _adapter_source(module) -> ast.Module:
    return ast.parse(Path(inspect.getfile(module)).read_text(encoding="utf-8"))


def _function_node(tree: ast.Module, name: str) -> ast.FunctionDef:
    matches = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == name]
    assert len(matches) == 1, f"expected exactly one module-level {name!r}"
    return matches[0]


def _post_bodies(tree: ast.Module) -> List[ast.FunctionDef]:
    """Module-level functions that talk to the import route themselves."""
    bodies = []
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        for inner in ast.walk(node):
            if isinstance(inner, ast.Call) and getattr(inner.func, "attr", None) == "urlopen":
                bodies.append(node)
                break
    return bodies


def test_exactly_one_adapter_module_carries_the_post_body():
    assert [node.name for node in _post_bodies(_adapter_source(_http))] == ["post_envelope_to_mnemos"]
    for adapter in (letta, mem0):
        assert _post_bodies(_adapter_source(adapter)) == [], f"{adapter.__name__} still carries its own POST body"


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_adapter_post_delegates_to_the_shared_body(adapter):
    tree = _adapter_source(adapter)
    wrapper = _function_node(tree, "_post_to_mnemos")
    called = {
        getattr(node.func, "id", getattr(node.func, "attr", None))
        for node in ast.walk(wrapper)
        if isinstance(node, ast.Call)
    }
    assert "post_envelope_to_mnemos" in called
    # The wrapper is a pass-through, not a reimplementation: it must not
    # build requests or talk to the network itself.
    assert not any(
        getattr(node.func, "attr", None) in {"urlopen", "Request"}
        for node in ast.walk(wrapper)
        if isinstance(node, ast.Call)
    )


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_adapter_and_shared_wrapper_agree_on_default_batch_size(adapter):
    tree = _adapter_source(adapter)
    wrapper = _function_node(tree, "_post_to_mnemos")
    defaults = {}
    for arg, default in zip(wrapper.args.kwonlyargs, wrapper.args.kw_defaults):
        if default is not None:
            defaults[arg.arg] = ast.unparse(default)
    assert defaults == {"batch_size": "DEFAULT_BATCH_SIZE"}
