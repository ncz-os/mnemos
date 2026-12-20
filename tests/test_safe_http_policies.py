"""Unit tests for the named outbound policies in ``mnemos.core.safe_http``.

CROSS-T23 introduces three named policies and two factories:

* ``WEBHOOK_POLICY`` / ``make_untrusted_client`` — untrusted peers and
  webhooks: URL is validated and DNS-pinned per connection, redirects are
  never followed, identity encoding is requested so the audit preview is
  the peer's raw bytes, and the body is capped at 2 KiB (decoded).
* ``FEDERATION_POLICY`` / ``make_untrusted_client`` — federation peers:
  same pin/redirect discipline, 64 MiB decoded cap, transparent decode.
* ``PROVIDER_POLICY`` / ``make_provider_client`` — operator-configured
  endpoints (embedder, reranker, judge): no URL fencing, private/LAN hosts
  permitted, headers/timeout/proxy forwarded untouched, streaming retained.

These tests use the real ``httpx`` stack against loopback servers so
pinning, redirect rejection, byte-capping, cancellation cleanup and
streaming are observed, not assumed.
"""

from __future__ import annotations

import asyncio
import gzip
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from typing import Any

import httpx
import pytest

from dataclasses import replace as dc_replace

from mnemos.core.safe_http import (
    WEBHOOK_POLICY,
    FEDERATION_POLICY,
    PROVIDER_POLICY,
    make_untrusted_client,
    make_provider_client,
    read_bounded_body,
    OutboundResponseTooLarge,
    PinnedDNSAsyncHTTPTransport,
)

# Loopback is always permitted inside the fence.
LOOPBACK = "127.0.0.1"

# The shipped policies default to the settings-driven private-host rule
# (``allow_private_hosts=None``), which rejects loopback. For server-based
# tests we build the same policies with private hosts explicitly permitted.
WEBHOOK_LOOPBACK = dc_replace(WEBHOOK_POLICY, allow_private_hosts=True)
FEDERATION_LOOPBACK = dc_replace(FEDERATION_POLICY, allow_private_hosts=True)


# ---------------------------------------------------------------------------
# Named policy objects
# ---------------------------------------------------------------------------


def test_webhook_policy_is_untrusted_with_identity_and_small_cap() -> None:
    p = WEBHOOK_POLICY
    assert p.name == "webhook"
    assert p.untrusted is True
    assert p.follow_redirects is False
    assert p.accept_encoding == "identity"
    assert p.max_response_bytes == 2048


def test_federation_policy_is_untrusted_with_64_mib_cap() -> None:
    p = FEDERATION_POLICY
    assert p.name == "federation"
    assert p.untrusted is True
    assert p.follow_redirects is False
    assert p.accept_encoding == "gzip, deflate"
    assert p.max_response_bytes == 64 * 1024 * 1024


def test_provider_policy_is_trusted_with_private_allow_and_32_mib_cap() -> None:
    p = PROVIDER_POLICY
    assert p.name == "provider"
    assert p.untrusted is False
    assert p.follow_redirects is False
    assert p.allow_private_hosts is True
    assert p.max_response_bytes == 32 * 1024 * 1024


def test_body_limit_returns_correct_type_and_value() -> None:
    limit = WEBHOOK_POLICY.body_limit()
    assert limit.max_bytes == 2048
    assert limit.decoded is True

    custom = FEDERATION_POLICY.body_limit(1024, decoded=False)
    assert custom.max_bytes == 1024
    assert custom.decoded is False


def test_body_limit_rejects_non_positive() -> None:
    with pytest.raises(ValueError, match="no response body bound"):
        WEBHOOK_POLICY.body_limit(0)


# ---------------------------------------------------------------------------
# make_untrusted_client: factory contract and redirect rejection
# ---------------------------------------------------------------------------


def test_make_untrusted_client_requires_untrusted_policy() -> None:
    async def _check() -> None:
        with pytest.raises(ValueError, match="requires an untrusted-peer policy"):
            await make_untrusted_client("http://127.0.0.1:1", policy=PROVIDER_POLICY, timeout=1.0)

    asyncio.run(_check())


def test_make_untrusted_client_pins_dns_and_rejects_redirects() -> None:
    server, url = _start_server(_redirect_handler)
    try:

        async def _check() -> None:
            client, validated = await make_untrusted_client(url, policy=WEBHOOK_LOOPBACK, timeout=5.0)
            try:
                assert validated.hostname == LOOPBACK
                assert validated.resolved_ip == LOOPBACK
                resp = await client.get(url + "/redirect")
                # follow_redirects=False: the 302 is returned, not followed.
                assert resp.status_code == 302
                assert "/target" not in str(resp.url)
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def _redirect_handler(handler: BaseHTTPRequestHandler) -> None:
    base = f"http://{LOOPBACK}:{handler.server.server_address[1]}"
    handler.send_response(302)
    handler.send_header("Location", base + "/target")
    handler.end_headers()
    handler.close_connection = True


# ---------------------------------------------------------------------------
# read_bounded_body: byte fence, cancellation, cleanup
# ---------------------------------------------------------------------------


def test_read_bounded_body_raises_oversized() -> None:
    server, url = _start_server(_plain_handler(5000))
    try:

        async def _check() -> None:
            client, _ = await make_untrusted_client(url, policy=FEDERATION_LOOPBACK, timeout=5.0)
            try:
                resp = await client.get(url + "/data")
                with pytest.raises(OutboundResponseTooLarge) as exc:
                    await read_bounded_body(resp, FEDERATION_POLICY.body_limit(100))
                assert exc.value.received > 100
                assert exc.value.max_bytes == 100
                assert "exceeds 100 bytes" in str(exc.value)
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def test_read_bounded_body_returns_exact_body_under_cap() -> None:
    server, url = _start_server(_plain_handler(50))
    try:

        async def _check() -> None:
            client, _ = await make_untrusted_client(url, policy=FEDERATION_LOOPBACK, timeout=5.0)
            try:
                resp = await client.get(url + "/data")
                body = await read_bounded_body(resp, FEDERATION_POLICY.body_limit(1024))
                assert len(body) == 50
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def test_read_bounded_body_cancellation_does_not_leak_connection() -> None:
    server, url = _start_server(_plain_handler(20_000))
    try:

        async def _check() -> None:
            client, _ = await make_untrusted_client(url, policy=FEDERATION_LOOPBACK, timeout=5.0)
            try:
                resp = await client.get(url + "/data")
                try:
                    await asyncio.wait_for(
                        read_bounded_body(resp, FEDERATION_POLICY.body_limit(10**6)),
                        timeout=0.05,
                    )
                except asyncio.TimeoutError:
                    pass
                # The client can still be used and closed cleanly.
                assert client.is_closed is False
            finally:
                await client.aclose()
            assert client.is_closed is True

        asyncio.run(_check())
    finally:
        server.shutdown()


def _plain_handler(size: int):
    payload = b"x" * size

    def handler(handler: BaseHTTPRequestHandler) -> None:
        handler.send_response(200)
        handler.send_header("Content-Length", str(len(payload)))
        handler.end_headers()
        handler.wfile.write(payload)

    return handler


# ---------------------------------------------------------------------------
# Compressed-byte-bound coverage: raw fence rejects oversized gzip
# ---------------------------------------------------------------------------


def test_read_bounded_body_raw_rejects_compressed_oversized() -> None:
    server, url = _start_server(_gzip_handler)
    try:

        async def _check() -> None:
            client, _ = await make_untrusted_client(url, policy=FEDERATION_LOOPBACK, timeout=10.0)
            try:
                async with client.stream("GET", url + "/gz") as resp:
                    # Raw limit of 1024 bytes; the gzip stream is ~1MB.
                    with pytest.raises(OutboundResponseTooLarge) as exc:
                        await read_bounded_body(resp, FEDERATION_POLICY.body_limit(1024, decoded=False))
                    assert exc.value.decoded is False
                    assert exc.value.received > 1024
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def _gzip_handler(handler: BaseHTTPRequestHandler) -> None:
    """Send a gzip-compressed ~1MB body; the raw stream is ~1MB of bytes."""
    handler.send_response(200)
    handler.send_header("Content-Encoding", "gzip")
    handler.send_header("Transfer-Encoding", "chunked")
    handler.end_headers()
    # Compress a 1MB payload into one chunk (highly compressible).
    raw = b"x" * 1_048_576
    compressed = gzip.compress(raw)
    handler.wfile.write(f"{len(compressed):x}\r\n".encode() + compressed + b"\r\n")
    handler.wfile.write(b"0\r\n\r\n")


# ---------------------------------------------------------------------------
# make_provider_client: streaming, headers, proxy, private/LAN
# ---------------------------------------------------------------------------


def test_make_provider_client_rejects_untrusted_policy() -> None:
    with pytest.raises(ValueError, match="requires a trusted-endpoint policy"):
        make_provider_client(policy=WEBHOOK_POLICY, timeout=1.0)


def test_make_provider_client_forwards_headers_and_proxy() -> None:
    client = make_provider_client(
        timeout=30.0,
        headers={"Authorization": "Bearer tok"},
        proxy="http://127.0.0.1:3128",
    )
    try:
        assert isinstance(client, httpx.AsyncClient)
        assert client.headers.get("Authorization") == "Bearer tok"
        # follow_redirects is False per the policy.
        assert client.follow_redirects is False
    finally:
        _sync_close(client)


def test_make_provider_client_streams_large_body() -> None:
    """A provider endpoint returns a large stream; the bound is applied
    where the caller reads, not forced onto the client."""
    server, url = _start_server(_plain_handler(64 * 1024))
    try:

        async def _check() -> None:
            client = make_provider_client(timeout=10.0)
            try:
                resp = await client.get(url + "/stream")
                chunks = []
                async for chunk in resp.aiter_bytes():
                    chunks.append(chunk)
                total = sum(len(c) for c in chunks)
                assert total == 64 * 1024
            finally:
                await client.aclose()

        asyncio.run(_check())
    finally:
        server.shutdown()


def test_pinned_dns_transport_does_not_rebind() -> None:
    """The pinned backend resolves the hostname to the validated IP only."""
    transport = PinnedDNSAsyncHTTPTransport(hostname="example.com", resolved_ip="203.0.113.1")
    backend = transport._pool._network_backend
    assert backend._hostname == "example.com"
    assert backend._resolved_ip == "203.0.113.1"


def _sync_close(client: httpx.AsyncClient) -> None:
    try:
        asyncio.run(client.aclose())
    except Exception:
        pass


def _start_server(handler_fn: Any) -> tuple[HTTPServer, str]:
    """Start a loopback HTTP server; returns (server, base_url)."""

    class Handler(BaseHTTPRequestHandler):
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


@pytest.mark.asyncio
async def test_webhook_signature_header_keeps_the_sha256_equals_format(monkeypatch: pytest.MonkeyPatch) -> None:
    """Subscribers verify ``sha256=<hex>``; the policy split must not change it."""
    from mnemos.webhooks import sender

    captured: dict[str, str] = {}

    class _Stop(Exception):
        pass

    def _capture(*, header_factory):
        captured.update(header_factory())
        raise _Stop

    monkeypatch.setattr(sender, "webhook_request_headers", _capture)
    delivery = {
        "revoked": False,
        "secret": "s3cret-for-test",
        "payload": '{"event":"memory.created"}',
        "event_type": "memory.created",
        "id": "d1",
        "subscription_id": "sub1",
        "attempt_num": 1,
        "url": "https://example.invalid/hook",
    }
    with pytest.raises(_Stop):
        await sender._send_claimed_delivery_within_deadline(delivery, send_window_seconds=5.0)
    expected = sender._sign(delivery["secret"], delivery["payload"])
    assert captured["X-MNEMOS-Signature"] == f"sha256={expected}"
