"""Round-2 fixes for the outbound-policy split (CROSS-T23).

Three findings are pinned here:

1. Provider paths (reranker, APOLLO, judge) must stream the request
   (``client.stream``) so the decoded-body bound applies while the body
   is read, on every status code, and must not be applied only to an
   already-materialised response.
2. ``safe_http`` must bound decompression itself: a single decoded chunk
   of a compressed body can be far larger than the limit, so raw bytes
   are pulled with an output cap (gzip/deflate) and encodings that cannot
   be bounded (br, zstd) are refused/asked for identity instead of being
   decoded unboundedly.
3. The guard script must recognise only the named policy factories in
   ``safe_http.py``, not any ``make_*`` function, and must fail with a
   non-zero exit when the baseline is missing (unless ``--regen`` is
   passed).

These tests run against real loopback HTTP servers for the provider and
reader paths, and inspect module ASTs for the streaming contract, so the
behaviour is observed, not assumed.
"""

from __future__ import annotations

import ast
import asyncio
import gzip
import sys
import threading
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
from dataclasses import replace as dc_replace

from mnemos.core.safe_http import (
    FEDERATION_POLICY,
    OutboundResponseTooLarge,
    make_provider_client,
    make_untrusted_client,
    read_bounded_body,
)

# Loopback is always permitted inside the fence.
LOOPBACK = "127.0.0.1"

# The shipped policies default to the settings-driven private-host rule
# (``allow_private_hosts=None``), which rejects loopback. For server-based
# tests we build the same policy with private hosts explicitly permitted.
FEDERATION_LOOPBACK = dc_replace(FEDERATION_POLICY, allow_private_hosts=True)

REPO_ROOT = Path(__file__).resolve().parents[1]

# Provider paths that must stream their request (client.stream) and apply
# the decoded-body limit while reading.
_RERANKER_PATH = REPO_ROOT / "mnemos" / "domain" / "search" / "reranker.py"
_APOLLO_PATH = REPO_ROOT / "mnemos" / "domain" / "compression" / "apollo.py"
_JUDGE_PATH = REPO_ROOT / "mnemos" / "domain" / "compression" / "judge.py"


# ---------------------------------------------------------------------------
# Loopback server helpers (real httpx stack; pinning + streaming observed)
# ---------------------------------------------------------------------------


def _gzip_handler(status: int):
    """Send a gzip-compressed ~2MB body under one chunk with the given status."""

    def handler(handler: BaseHTTPRequestHandler) -> None:
        handler.send_response(status)
        handler.send_header("Content-Encoding", "gzip")
        handler.send_header("Transfer-Encoding", "chunked")
        handler.end_headers()
        compressed = gzip.compress(b"A" * 2_097_152)
        handler.wfile.write(f"{len(compressed):x}\r\n".encode() + compressed + b"\r\n")
        handler.wfile.write(b"0\r\n\r\n")

    return handler


def _plain_handler(status: int, size: int):
    payload = b"B" * size

    def handler(handler: BaseHTTPRequestHandler) -> None:
        handler.send_response(status)
        handler.send_header("Content-Length", str(len(payload)))
        handler.end_headers()
        handler.wfile.write(payload)

    return handler


def _encoded_handler(status: int, encoding: str, payload_size: int) -> Any:
    """A compressed/chunked body with an arbitrary Content-Encoding value."""

    def handler(handler: BaseHTTPRequestHandler) -> None:
        handler.send_response(status)
        handler.send_header("Content-Encoding", encoding)
        handler.send_header("Transfer-Encoding", "chunked")
        handler.end_headers()
        compressed = gzip.compress(b"C" * payload_size)
        handler.wfile.write(f"{len(compressed):x}\r\n".encode() + compressed + b"\r\n")
        handler.wfile.write(b"0\r\n\r\n")

    return handler


def _start_server(handler_fn: Any) -> tuple[ThreadingHTTPServer, str]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length:
                self.rfile.read(length)
            try:
                handler_fn(self)
            except Exception:
                self.send_response(500)
                self.end_headers()
                self.close_connection = True

        def do_GET(self) -> None:  # noqa: N802
            try:
                handler_fn(self)
            except Exception:
                self.send_response(500)
                self.end_headers()
                self.close_connection = True

        def log_message(self, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer((LOOPBACK, 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://{LOOPBACK}:{server.server_address[1]}"


# ---------------------------------------------------------------------------
# Finding 1: provider paths stream and apply the bound on every status code
# ---------------------------------------------------------------------------


def _provider_path_uses_streaming_request(path: Path) -> bool:
    """True when the module uses ``client.stream(...)``, never ``client.post(...)``."""
    tree = ast.parse(path.read_text(encoding="utf-8"))

    def _call_targets(node: ast.AST) -> set[str]:
        targets: set[str] = set()
        for sub in ast.walk(node):
            if isinstance(sub, ast.Call) and isinstance(sub.func, ast.Attribute):
                targets.add(sub.func.attr)
        return targets

    call_targets = _call_targets(tree)
    return "stream" in call_targets and "post" not in call_targets


def test_reranker_uses_streaming_request_not_buffered_post() -> None:
    assert _provider_path_uses_streaming_request(_RERANKER_PATH), (
        "reranker must use client.stream() (streaming) and must not use a buffered client.post()"
    )


def test_apollo_uses_streaming_request_not_buffered_post() -> None:
    assert _provider_path_uses_streaming_request(_APOLLO_PATH), (
        "APOLLO must use client.stream() (streaming) and must not use a buffered client.post()"
    )


def test_judge_uses_streaming_request_not_buffered_post() -> None:
    assert _provider_path_uses_streaming_request(_JUDGE_PATH), (
        "judge must use client.stream() (streaming) and must not use a buffered client.post()"
    )


# ---------------------------------------------------------------------------
# Finding 1: reranker — oversized compressed and uncompressed, every status
# ---------------------------------------------------------------------------


def test_reranker_path_bounded_on_compressed_oversized_response() -> None:
    """The reranker's own reader must reject an oversized gzip body under a
    tight decoded limit; this is what ``rerank`` feeds from its streamed
    response."""
    server, url = _start_server(_gzip_handler(200))
    try:

        async def _check() -> None:
            from mnemos.domain.search.reranker import _read_provider_answer

            client = make_provider_client(timeout=10.0)
            try:
                async with client.stream("POST", url + "/rerank", json={"query": "q", "documents": ["d"]}) as resp:
                    with pytest.raises(OutboundResponseTooLarge) as exc:
                        await _read_provider_answer(resp)
                    assert exc.value.max_bytes == 1 * 1024 * 1024
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def test_reranker_path_bounded_on_uncompressed_oversized_response() -> None:
    server, url = _start_server(_plain_handler(200, 2 * 1024 * 1024 + 1))
    try:

        async def _check() -> None:
            from mnemos.domain.search.reranker import _read_provider_answer

            client = make_provider_client(timeout=10.0)
            try:
                async with client.stream("POST", url + "/rerank", json={"query": "q"}) as resp:
                    with pytest.raises(OutboundResponseTooLarge) as exc:
                        await _read_provider_answer(resp)
                    assert exc.value.max_bytes == 1 * 1024 * 1024
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def test_reranker_rerank_returns_empty_on_oversized_non_200_without_buffering() -> None:
    """End-to-end through the real reranker path: a non-200 with an
    oversized compressed body comes back as ``[]`` (failure path) and the
    body is abandoned at the stream bound rather than held in memory."""
    from mnemos.domain.search.reranker import Reranker

    server, url = _start_server(_gzip_handler(500))
    try:
        reranker = Reranker(url=url + "/rerank", model="fake-model", timeout=10.0)
        try:
            scores = asyncio.run(reranker.rerank("query", ["doc"]))
            assert scores == []
            assert reranker._consecutive_failures == 1
        finally:
            if reranker._client is not None:
                asyncio.run(reranker._client.aclose())
    finally:
        server.shutdown()


# ---------------------------------------------------------------------------
# Finding 1: APOLLO and judge paths — their provider readers stay bounded
# ---------------------------------------------------------------------------


def test_apollo_reader_bounded_on_compressed_oversized_response(monkeypatch: pytest.MonkeyPatch) -> None:
    """The APOLLO provider reader must reject an oversized gzip body under a
    tight decoded limit; the shared reader applies the bound while reading."""
    from mnemos.domain.compression import apollo as apollo_mod

    tight_policy = dc_replace(apollo_mod.PROVIDER_POLICY, max_response_bytes=1024)
    monkeypatch.setattr(apollo_mod, "PROVIDER_POLICY", tight_policy)

    server, url = _start_server(_gzip_handler(200))
    try:

        async def _check() -> None:
            client = make_provider_client(timeout=10.0)
            try:
                async with client.stream("POST", url + "/completions", json={"prompt": "p"}) as resp:
                    with pytest.raises(OutboundResponseTooLarge) as exc:
                        await apollo_mod._parse_provider_answer(resp)
                    assert exc.value.max_bytes == 1024
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def test_judge_reader_bounded_on_compressed_oversized_response(monkeypatch: pytest.MonkeyPatch) -> None:
    """The judge provider reader must reject an oversized gzip body under a
    tight decoded limit; same contract as APOLLO."""
    from mnemos.domain.compression import judge as judge_mod

    tight_policy = dc_replace(judge_mod.PROVIDER_POLICY, max_response_bytes=1024)
    monkeypatch.setattr(judge_mod, "PROVIDER_POLICY", tight_policy)

    server, url = _start_server(_gzip_handler(200))
    try:

        async def _check() -> None:
            client = make_provider_client(timeout=10.0)
            try:
                async with client.stream("POST", url + "/completions", json={"prompt": "p"}) as resp:
                    with pytest.raises(OutboundResponseTooLarge) as exc:
                        await judge_mod._parse_provider_answer(resp)
                    assert exc.value.max_bytes == 1024
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


# ---------------------------------------------------------------------------
# Finding 2: safe_http bounds decompression with an output cap
# ---------------------------------------------------------------------------


def test_read_bounded_body_gzip_expansion_is_capped_while_reading() -> None:
    """A gzip body that expands to ~2MB must be refused at the decoded
    limit; the reader pulls bounded raw chunks and decompresses
    incrementally with an output cap, so it does not hold the expansion
    in memory."""
    server, url = _start_server(_gzip_handler(200))
    try:

        async def _check() -> None:
            client, _ = await make_untrusted_client(url, policy=FEDERATION_LOOPBACK, timeout=10.0)
            try:
                limit = FEDERATION_POLICY.body_limit(1024, decoded=True)
                async with client.stream("GET", url + "/data") as resp:
                    with pytest.raises(OutboundResponseTooLarge) as exc:
                        await read_bounded_body(resp, limit)
                assert exc.value.decoded is True
                assert exc.value.max_bytes == 1024
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def test_read_bounded_body_deflate_expansion_is_capped_while_reading() -> None:
    """Same contract for deflate: raw bytes are pulled and decompressed
    incrementally, refusing at the decoded limit without holding the full
    expansion."""

    def deflate_handler(handler: BaseHTTPRequestHandler) -> None:
        handler.send_response(200)
        handler.send_header("Content-Encoding", "deflate")
        handler.send_header("Transfer-Encoding", "chunked")
        handler.end_headers()
        compressed = zlib.compress(b"D" * 2_097_152)
        handler.wfile.write(f"{len(compressed):x}\r\n".encode() + compressed + b"\r\n")
        handler.wfile.write(b"0\r\n\r\n")

    server, url = _start_server(deflate_handler)
    try:

        async def _check() -> None:
            client, _ = await make_untrusted_client(url, policy=FEDERATION_LOOPBACK, timeout=10.0)
            try:
                limit = FEDERATION_POLICY.body_limit(1024, decoded=True)
                async with client.stream("GET", url + "/data") as resp:
                    with pytest.raises(OutboundResponseTooLarge) as exc:
                        await read_bounded_body(resp, limit)
                assert exc.value.decoded is True
                assert exc.value.max_bytes == 1024
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def test_read_bounded_body_br_encoding_is_rejected_not_decoded() -> None:
    """A br-compressed body cannot be bounded with an output cap, so the
    reader must reject it (refuse/ask for identity) rather than let
    httpx decode it unboundedly."""
    server, url = _start_server(_encoded_handler(200, "br", 2_097_152))
    try:

        async def _check() -> None:
            client, _ = await make_untrusted_client(url, policy=FEDERATION_LOOPBACK, timeout=10.0)
            try:
                limit = FEDERATION_POLICY.body_limit(1024, decoded=True)
                async with client.stream("GET", url + "/data") as resp:
                    with pytest.raises(OutboundResponseTooLarge):
                        await read_bounded_body(resp, limit)
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def test_read_bounded_body_zstd_encoding_is_rejected_not_decoded() -> None:
    """Same for zstd: it is not decodable with a hard output cap, so it is
    refused rather than expanded past the bound."""
    server, url = _start_server(_encoded_handler(200, "zstd", 2_097_152))
    try:

        async def _check() -> None:
            client, _ = await make_untrusted_client(url, policy=FEDERATION_LOOPBACK, timeout=10.0)
            try:
                limit = FEDERATION_POLICY.body_limit(1024, decoded=True)
                async with client.stream("GET", url + "/data") as resp:
                    with pytest.raises(OutboundResponseTooLarge):
                        await read_bounded_body(resp, limit)
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def test_read_bounded_body_uncompressed_still_returns_body_under_cap() -> None:
    """A body under the cap must still be returned intact."""
    server, url = _start_server(_plain_handler(200, 500))
    try:

        async def _check() -> None:
            client, _ = await make_untrusted_client(url, policy=FEDERATION_LOOPBACK, timeout=10.0)
            try:
                limit = FEDERATION_POLICY.body_limit(1024, decoded=True)
                async with client.stream("GET", url + "/data") as resp:
                    body = await read_bounded_body(resp, limit)
                assert len(body) == 500
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


# ---------------------------------------------------------------------------
# Finding 3: guard script — named factories only; missing baseline fails
# ---------------------------------------------------------------------------


def _load_guard_module(tmp_path: Path) -> Any:
    """Load the guard script as a module with the baseline redirected."""
    import importlib.util

    script_path = REPO_ROOT / "scripts" / "check_outbound_policy_guard.py"
    module_name = "check_outbound_policy_guard_under_test"
    loader = importlib.util.spec_from_file_location(module_name, script_path)
    assert loader is not None
    module = importlib.util.module_from_spec(loader)
    sys.modules[module_name] = module
    assert loader.loader is not None
    loader.loader.exec_module(module)
    module.REPO = tmp_path
    module.BASELINE_PATH = tmp_path / "baseline.json"
    return module


def test_guard_scanner_flags_make_named_factory_not_in_policy_module(tmp_path: Path) -> None:
    """A direct ``AsyncClient`` inside a function named ``make_x_client``
    (which is NOT one of the named factories in ``safe_http.py``) must be
    flagged; it is not a policed factory just because of its name."""
    tmp_file = tmp_path / "mnemos" / "sub" / "bad.py"
    tmp_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_file.write_text(
        "import httpx\n\n\nasync def make_x_client() -> httpx.AsyncClient:\n"
        "    return httpx.AsyncClient(timeout=1.0)\n",
        encoding="utf-8",
    )
    module = _load_guard_module(tmp_path)
    findings = module.scan_file(tmp_file)
    assert findings, (
        "the guard must flag a direct AsyncClient inside an unnamed "
        "make_* factory; it must not recognise any make_ prefix as a "
        "policy factory"
    )


def test_guard_scanner_accepts_named_policy_factory_in_policy_module(tmp_path: Path) -> None:
    """The named factories inside ``safe_http.py`` must not be flagged;
    running the scanner directly on the policy module yields no
    violations."""
    module = _load_guard_module(tmp_path)
    findings = module.scan_file(REPO_ROOT / "mnemos" / "core" / "safe_http.py")
    assert not findings, "the named policy factories inside safe_http.py must not be flagged as violations"


def test_guard_missing_baseline_fails_nonzero_without_regen(tmp_path: Path) -> None:
    """When the baseline file is missing, the guard must exit non-zero
    (unless ``--regen`` is passed); it must not silently create a
    baseline and pass."""
    module = _load_guard_module(tmp_path)
    empty_root = tmp_path / "root"
    (empty_root / "mnemos").mkdir(parents=True, exist_ok=True)
    baseline_path = tmp_path / "baseline.json"
    assert not baseline_path.is_file()
    exit_code = module.main(["--root", str(empty_root), "--baseline", str(baseline_path)])
    assert exit_code != 0, (
        "missing baseline must fail with a non-zero exit unless --regen is "
        "passed; it must not silently write one and pass"
    )


def test_guard_missing_baseline_with_regen_writes_and_passes(tmp_path: Path) -> None:
    """With ``--regen`` the missing baseline is written and the exit is 0."""
    module = _load_guard_module(tmp_path)
    empty_root = tmp_path / "root"
    (empty_root / "mnemos").mkdir(parents=True, exist_ok=True)
    baseline_path = tmp_path / "baseline.json"
    exit_code = module.main(["--regen", "--root", str(empty_root), "--baseline", str(baseline_path)])
    assert exit_code == 0
    assert baseline_path.is_file()


# ── deflate: zlib-wrapped and raw streams both decode, under the cap ──────


def _raw_deflate(data: bytes) -> bytes:
    compressor = zlib.compressobj(wbits=-zlib.MAX_WBITS)
    return compressor.compress(data) + compressor.flush()


@pytest.mark.parametrize("encode", [zlib.compress, _raw_deflate], ids=["zlib-wrapped", "raw"])
def test_deflate_decoder_accepts_wrapped_and_raw_streams(encode) -> None:
    from mnemos.core.safe_http import _DeflateDecompressor

    payload = b'{"ok": true, "n": 12345}' * 40
    blob = encode(payload)
    decoder = _DeflateDecompressor()
    out = b""
    for i in range(0, len(blob), 1):  # one byte at a time: the header may split across chunks
        out += decoder.decompress(blob[i : i + 1], 1024)
    out += decoder.flush(1024)
    assert out == payload
    assert decoder.eof is True


@pytest.mark.parametrize("encode", [zlib.compress, _raw_deflate], ids=["zlib-wrapped", "raw"])
def test_read_bounded_body_decodes_deflate_forms_and_still_enforces_the_cap(encode) -> None:
    payload = b"x" * 5000

    def response(data: bytes) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-encoding": "deflate"},
            stream=httpx.ByteStream(encode(data)),
            request=httpx.Request("GET", "http://example.test/"),
        )

    async def _check() -> None:
        ok = await read_bounded_body(response(payload), FEDERATION_POLICY.body_limit(10_000, decoded=True))
        assert ok == payload
        with pytest.raises(OutboundResponseTooLarge):
            await read_bounded_body(response(payload), FEDERATION_POLICY.body_limit(1024, decoded=True))

    asyncio.run(_check())


def test_guard_prune_does_not_baseline_a_new_finding_when_the_run_fails(tmp_path: Path) -> None:
    """A run that fails on a new violation must leave the baseline untouched,
    even when ``--prune`` acknowledged a different dropped file in the same run."""
    module = _load_guard_module(tmp_path)
    root = tmp_path / "root"
    pkg = root / "mnemos"
    pkg.mkdir(parents=True)
    violation = (
        "import httpx\n\n\nasync def go():\n    async with httpx.AsyncClient() as client:\n        return client\n"
    )
    (pkg / "gone.py").write_text(violation, encoding="utf-8")
    baseline_path = tmp_path / "baseline.json"
    assert module.main(["--regen", "--root", str(root), "--baseline", str(baseline_path)]) == 0

    (pkg / "gone.py").unlink()
    (pkg / "fresh.py").write_text(violation, encoding="utf-8")
    before = baseline_path.read_bytes()

    exit_code = module.main(["--prune", "mnemos/gone.py", "--root", str(root), "--baseline", str(baseline_path)])

    assert exit_code != 0
    assert baseline_path.read_bytes() == before
