"""Outbound HTTP client policies, transports and bounded body reads.

Every outbound HTTP call in MNEMOS belongs to exactly one of two
*trust classes*, and each class has its own explicit policy object here:

``WEBHOOK_POLICY`` / ``FEDERATION_POLICY`` — **untrusted peers**
    A webhook subscriber or a federation peer is a URL somebody else
    supplied. The destination is validated against the SSRF blocklist at
    call time, DNS is resolved once and pinned (so the name cannot
    rebind between validation and the request), redirects are never
    followed (so a validated public URL cannot bounce the credential
    carrier to a private address), and the response body this process
    keeps is bounded by a byte cap taken over the DECODED body (so a
    small compressed answer cannot expand past the cap).

``PROVIDER_POLICY`` — **operator-configured endpoints**
    An operator sets the provider URL (embedding server, compression
    model) in configuration. That endpoint is chosen by the operator,
    not by a request, so the peer fence does not apply to it; what still
    applies is the response body bound. Streaming stays available: the
    bounded reader in this module is incremental and works over
    ``aiter_raw``/``aiter_bytes``, so it never buffers a whole body.

The point of naming the two policies is the guard: a new
``httpx.AsyncClient`` call site in an outbound path must state which
policy it obeys (``make_untrusted_client`` / ``make_provider_client``)
or be a caller that passes an already-policed client through. See
``scripts/check_outbound_policy_guard.py``.

The validate-then-pin pattern was first written for webhook delivery;
federation pull reuses it (adversarial review F1): federation pull used
a plain ``httpx.AsyncClient`` and validated only at peer-registration
time, so a state change between registration and a later sync could
route an authenticated pull (carrying the peer bearer token) to an
internal or cloud-metadata endpoint.

The SSRF validator (``validate_webhook_url``) lives in
``mnemos.core.net_validation``; it is imported lazily inside
``make_untrusted_client`` so that importing this module does not trigger
``mnemos.webhooks.__init__`` (which loads the webhook sender, which
imports this module).
"""

from __future__ import annotations

import ssl
import zlib
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Callable,
)

import httpcore
from httpcore._backends.auto import AutoBackend
import httpx

if TYPE_CHECKING:  # pragma: no cover - typing only
    from mnemos.core.net_validation import ValidatedWebhookURL


#: The request header that asks a server for an unencoded body. Sent by
#: the webhook audit-capture path so the operator sees exactly the bytes
#: the peer sent, capped either way.
IDENTITY_ENCODING_HEADER = "identity"

#: Encodings the reader can decompress with a hard OUTPUT cap (raw bytes
#: are pulled incrementally and fed through ``zlib.decompressobj`` with
#: ``decompress(b"", max_length)`` so the expansion is bounded). Anything
#: else (e.g. ``br`` or ``zstd``) cannot be bounded without a dedicated
#: decoder, so it is refused rather than let through httpx's transparent
#: decode.
_BOUNDED_ENCODINGS = frozenset({"gzip", "x-gzip", "deflate"})


class OutboundResponseTooLarge(Exception):
    """A response body exceeded the policy's byte bound.

    Carries the byte count observed (``received``), the bound
    (``max_bytes``) and whether the count was over the decoded or the raw
    stream (``decoded``) so a caller can name the peer's actual answer
    size in its own error. The exception's message always contains the
    words ``exceeds <max_bytes> bytes``.
    """

    def __init__(
        self, message: str, *, received: int | None = None, max_bytes: int | None = None, decoded: bool = True
    ) -> None:
        super().__init__(message)
        self.received = received
        self.max_bytes = max_bytes
        self.decoded = decoded


class ResponseBodyLimit:
    """A byte cap over a response body, plus how to count it.

    ``decoded`` (the default) counts the decompressed bytes a caller
    would actually hold. That is the bound that matters against a
    compressed answer: a few KB of gzip can expand to gigabytes.
    ``raw`` counts the wire bytes instead, for callers that store an
    undecoded preview (the webhook audit capture) — such a caller
    combines the two: a small raw preview AND a decoded ceiling.
    """

    __slots__ = ("max_bytes", "decoded")

    def __init__(self, max_bytes: int, *, decoded: bool = True) -> None:
        self.max_bytes = int(max_bytes)
        self.decoded = bool(decoded)

    def iter_response(self, response: httpx.Response) -> AsyncIterator[bytes]:
        """The chunk iterator this limit is measured over."""
        return response.aiter_bytes() if self.decoded else response.aiter_raw()

    def __repr__(self) -> str:  # pragma: no cover - diagnostics only
        kind = "decoded" if self.decoded else "raw"
        return f"{type(self).__name__}(max_bytes={self.max_bytes}, {kind})"


class _RawBodyLimit(ResponseBodyLimit):
    """A limit measured over the wire chunks (``aiter_raw``)."""

    __slots__ = ()

    def __init__(self, max_bytes: int) -> None:
        super().__init__(max_bytes, decoded=False)


_DECODED_LIMIT = ResponseBodyLimit
_RAW_LIMIT = _RawBodyLimit


@dataclass(frozen=True)
class OutboundPolicy:
    """What an outbound HTTP call obeys about its destination and body.

    Two instances are shipped (``WEBHOOK_POLICY``, ``FEDERATION_POLICY``
    for untrusted peers; ``PROVIDER_POLICY`` for operator endpoints).
    They are data, not class hierarchy: a caller reads the fields it
    needs and the guard recognises the constructor that produced its
    client.
    """

    #: Human-readable class name, used in diagnostics and the guard.
    name: str
    #: True when the URL comes from somebody else and must be validated
    #: and DNS-pinned on every call.
    untrusted: bool
    #: True when a redirect must never be followed (the pin must not be
    #: bypassed; a held credential must not be carried to a new origin).
    follow_redirects: bool
    #: True when the host may be private/loopback after validation. The
    #: never-allowed class (metadata service) stays closed regardless.
    #: ``None`` means "use the caller/setting default".
    allow_private_hosts: bool | None
    #: Request encoding the client asks for, or ``None`` to let httpx
    #: negotiate and decode transparently.
    accept_encoding: str | None
    #: Default body cap in bytes; 0 means the caller must supply one.
    max_response_bytes: int

    def body_limit(self, max_bytes: int | None = None, *, decoded: bool = True) -> ResponseBodyLimit:
        """The cap for one response, defaulting to the policy's own."""
        limit = self.max_response_bytes if max_bytes is None else int(max_bytes)
        if limit <= 0:
            raise ValueError(f"{self.name} policy has no response body bound")
        limit_cls = _DECODED_LIMIT if decoded else _RAW_LIMIT
        return limit_cls(limit)


#: Untrusted peer: a webhook subscriber. Closed by default to private
#: addressing, redirects never followed, identity encoding requested so
#: the audit preview is the bytes the peer sent, capped at 2 KiB.
WEBHOOK_POLICY = OutboundPolicy(
    name="webhook",
    untrusted=True,
    follow_redirects=False,
    allow_private_hosts=None,  # WEBHOOK_ALLOW_PRIVATE_HOSTS
    accept_encoding=IDENTITY_ENCODING_HEADER,
    max_response_bytes=2048,
)

#: Untrusted peer: a federation peer. Private addressing is the deployed
#: LAN posture (FEDERATION_ALLOW_PRIVATE), redirects never followed,
#: encoding negotiated and decoded transparently, 64 MiB default (the
#: per-field caps bound one row; this bounds a page).
FEDERATION_POLICY = OutboundPolicy(
    name="federation",
    untrusted=True,
    follow_redirects=False,
    allow_private_hosts=None,  # FEDERATION_ALLOW_PRIVATE
    accept_encoding="gzip, deflate",
    max_response_bytes=64 * 1024 * 1024,
)

#: Operator-configured provider endpoint: the operator chose the URL, so
#: it is not fenced as a peer; the response body is still bounded, and
#: the bound is taken over the DECODED body wherever the body is streamed.
#: 32 MiB is far above a legitimate embedding or compression answer.
PROVIDER_POLICY = OutboundPolicy(
    name="provider",
    untrusted=False,
    follow_redirects=False,
    allow_private_hosts=True,
    accept_encoding="gzip, deflate",
    max_response_bytes=32 * 1024 * 1024,
)


class _PinnedDNSBackend(httpcore.AsyncNetworkBackend):
    """httpcore network backend that pins one hostname to a validated IP."""

    def __init__(self, hostname: str, resolved_ip: str):
        self._hostname = hostname.lower().rstrip(".")
        self._resolved_ip = resolved_ip
        self._backend = AutoBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Any = None,
    ) -> httpcore.AsyncNetworkStream:
        target_host = self._resolved_ip if host.lower().rstrip(".") == self._hostname else host
        return await self._backend.connect_tcp(
            host=target_host,
            port=port,
            timeout=timeout,
            local_address=local_address,
            socket_options=socket_options,
        )

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Any = None,
    ) -> httpcore.AsyncNetworkStream:
        return await self._backend.connect_unix_socket(
            path=path,
            timeout=timeout,
            socket_options=socket_options,
        )

    async def sleep(self, seconds: float) -> None:
        await self._backend.sleep(seconds)


class PinnedDNSAsyncHTTPTransport(httpx.AsyncHTTPTransport):
    """HTTPX transport whose resolver cannot rebind after URL validation."""

    def __init__(self, *, hostname: str, resolved_ip: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        pool = self._pool
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=getattr(pool, "_ssl_context", ssl.create_default_context()),
            max_connections=getattr(pool, "_max_connections", 100),
            max_keepalive_connections=getattr(pool, "_max_keepalive_connections", 20),
            keepalive_expiry=getattr(pool, "_keepalive_expiry", 5.0),
            http1=getattr(pool, "_http1", True),
            http2=getattr(pool, "_http2", False),
            retries=getattr(pool, "_retries", 0),
            local_address=getattr(pool, "_local_address", None),
            uds=getattr(pool, "_uds", None),
            socket_options=getattr(pool, "_socket_options", None),
            network_backend=_PinnedDNSBackend(hostname, resolved_ip),
        )


def webhook_request_headers(
    *,
    header_factory: Callable[[], dict[str, str]],
) -> dict[str, str]:
    """Build request headers that both ask for identity and claim the cap.

    ``header_factory`` carries the delivery's own headers (signature,
    event, attempt) so the caller keeps ownership of their shape; this
    helper only adds the encoding preference while leaving an explicit
    choice in ``header_factory`` alone.
    """
    headers = dict(header_factory())
    headers.setdefault("Accept-Encoding", IDENTITY_ENCODING_HEADER)
    return headers


async def _validated_url(
    url: str,
    policy: OutboundPolicy,
    *,
    allow_private: bool | None,
) -> "ValidatedWebhookURL":
    from mnemos.core.net_validation import validate_webhook_url

    return await validate_webhook_url(url, allow_private=allow_private)


async def make_untrusted_client(
    url: str,
    *,
    policy: OutboundPolicy,
    timeout: Any,
) -> tuple[httpx.AsyncClient, "ValidatedWebhookURL"]:
    """Validate ``url``, resolve+pin DNS, return a client under ``policy``.

    Returns ``(client, validated_url)``. The caller owns the client's
    lifecycle (``async with`` or explicit ``aclose``). The resolver
    cannot rebind after validation and redirects are not followed, so a
    name that changes answer after validation cannot send the
    authenticated call to an internal endpoint, and a validated public
    URL cannot redirect the credential carrier onward.

    ``policy`` must be an untrusted-peer policy (``WEBHOOK_POLICY`` or
    ``FEDERATION_POLICY``); a provider endpoint is not fenced this way.
    """
    if not policy.untrusted:
        raise ValueError(f"make_untrusted_client requires an untrusted-peer policy, got {policy.name!r}")
    validated = await _validated_url(url, policy, allow_private=policy.allow_private_hosts)
    transport = PinnedDNSAsyncHTTPTransport(
        hostname=validated.hostname,
        resolved_ip=validated.resolved_ip,
    )
    client = _build_client(policy=policy, timeout=timeout, transport=transport)
    return client, validated


def make_provider_client(
    *,
    policy: OutboundPolicy = PROVIDER_POLICY,
    timeout: Any,
    transport: httpx.AsyncBaseTransport | None = None,
    **kwargs: Any,
) -> httpx.AsyncClient:
    """Client for an operator-configured provider endpoint.

    No URL validation or DNS pinning: the endpoint is operator
    configuration, not request data. Redirects are not followed (a
    provider that answers with one is a configuration problem, not a
    hop to take with a credential attached), an explicit transport is
    accepted for tests and for pooled clients, and the response body is
    bounded where the caller streams it (``policy.body_limit()``).
    """
    if policy.untrusted:
        raise ValueError(f"make_provider_client requires a trusted-endpoint policy, got {policy.name!r}")
    return _build_client(policy=policy, timeout=timeout, transport=transport, **kwargs)


def _build_client(
    *,
    policy: OutboundPolicy,
    timeout: Any,
    transport: httpx.AsyncBaseTransport | None = None,
    **kwargs: Any,
) -> httpx.AsyncClient:
    client_kwargs: dict[str, Any] = {
        "timeout": timeout,
        "follow_redirects": policy.follow_redirects,
    }
    if transport is not None:
        client_kwargs["transport"] = transport
    if policy.accept_encoding is not None:
        client_kwargs["headers"] = {"Accept-Encoding": policy.accept_encoding}
    # An explicit transport owns its own connection settings
    # (local_address, socket_options, uds are transport arguments).
    client_kwargs.update(kwargs)
    return httpx.AsyncClient(**client_kwargs)


async def make_safe_client(
    url: str,
    *,
    timeout: float,
    allow_private: bool | None = None,
    policy: OutboundPolicy = FEDERATION_POLICY,
) -> tuple[httpx.AsyncClient, "ValidatedWebhookURL"]:
    """Validate ``url`` against the SSRF blocklist, resolve+pin DNS, return
    a client under an untrusted-peer ``policy`` (federation by default).

    Back-compat entry point for callers written before the policies were
    named; new code should call :func:`make_untrusted_client` so the
    policy it obeys is visible at the call site.

    ``allow_private`` controls whether private/loopback/link-local IPs are
    permitted. ``None`` defers to the policy default (the webhook setting
    ``WEBHOOK_ALLOW_PRIVATE_HOSTS``; pass an explicit bool to override,
    e.g. federation uses ``FEDERATION_ALLOW_PRIVATE``).
    """
    from mnemos.core.net_validation import validate_webhook_url

    validated = await validate_webhook_url(url, allow_private=allow_private)
    transport = PinnedDNSAsyncHTTPTransport(
        hostname=validated.hostname,
        resolved_ip=validated.resolved_ip,
    )
    client = _build_client(policy=policy, timeout=timeout, transport=transport)
    return client, validated


async def read_bounded_body(
    response: httpx.Response,
    limit: ResponseBodyLimit,
) -> bytes:
    """Read a streamed response body, stopping at ``limit``.

    Streaming and the bound are the same operation here: chunks arrive
    one at a time and are counted as they arrive, so the process holds at
    most ``limit`` bytes plus the chunk in flight. A body over the bound
    raises :class:`OutboundResponseTooLarge` and the response is
    abandoned where it stands, so the peer cannot push the rest.

    For a DECODED limit the bound is applied to the decompressed output
    itself: raw bytes are pulled (``aiter_raw``) and fed through a
    persistent ``zlib.decompressobj`` with bounded output windows
    (``decompress(b"", max_length)``). That stops a compressed answer —
    whose single decoded chunk can be far larger than the cap — from
    expanding past it before the check runs, and keeps the held memory
    within the cap plus one decompression window. Encodings that cannot
    be decompressed with such an output cap (e.g. ``br``, ``zstd``) are
    refused immediately rather than handed to httpx's transparent decoder.

    Cancellation propagates: the raw chunks are awaited inside this call,
    so ``CancelledError`` reaches the caller unchanged with no swallowing
    and no partial result.
    """
    chunks: list[bytes] = []
    received = 0
    async for chunk in _iter_body_chunks(response, limit):
        if not chunk:
            continue
        received += len(chunk)
        if received > limit.max_bytes:
            kind = "decoded" if limit.decoded else "raw"
            raise OutboundResponseTooLarge(
                f"{kind} response exceeds {limit.max_bytes} bytes (read {received})",
                received=received,
                max_bytes=limit.max_bytes,
                decoded=limit.decoded,
            )
        chunks.append(chunk)
    return b"".join(chunks)


def _iter_body_chunks(
    response: httpx.Response,
    limit: ResponseBodyLimit,
) -> AsyncIterator[bytes]:
    """The chunk iterator a read is measured over (decoded or raw)."""
    if limit.decoded:
        # ``aiter_bytes`` is httpx's transparent decoder. It is only
        # acceptable here for an identity body — where it yields the
        # wire bytes — because that is exactly what the incremental
        # decompressor does. For an encoded body we pull the raw stream
        # ourselves (see ``_iter_decoded_chunks``); going through
        # ``aiter_bytes`` would let httpx expand a compressed chunk far
        # past the cap before the caller can count it.
        encoding = _content_encoding(response)
        if encoding in ("", IDENTITY_ENCODING_HEADER):
            return response.aiter_bytes()
        return _iter_decoded_chunks(response, limit)
    return response.aiter_raw()


def _content_encoding(response: httpx.Response) -> str:
    headers = getattr(response, "headers", None)
    if headers is None:
        return ""
    return str(headers.get("content-encoding", "") or "").strip().lower()


class _DeflateDecompressor:
    """Incremental ``deflate`` decoder accepting zlib-wrapped and raw streams.

    HTTP ``deflate`` is specified as a zlib-wrapped stream, but some servers
    send the bare deflate bitstream. ``zlib`` does not auto-detect that case,
    so the first bytes pick the form: a valid zlib header (method 8, header
    checksum divisible by 31) means wrapped, anything else means raw. The
    interface mirrors the parts of ``zlib.decompressobj`` the reader uses.
    """

    def __init__(self) -> None:
        self._inner: Any = None
        self._head = b""

    def _pick(self, data: bytes) -> bool:
        head = self._head + data
        if len(head) < 2:
            self._head = head
            return False
        wrapped = (head[0] & 0x0F) == 8 and ((head[0] << 8) | head[1]) % 31 == 0
        self._inner = zlib.decompressobj(zlib.MAX_WBITS if wrapped else -zlib.MAX_WBITS)
        self._head = head
        return True

    def decompress(self, data: bytes, max_length: int = 0) -> bytes:
        if self._inner is None:
            if not self._pick(data):
                return b""
            data = self._head
            self._head = b""
        return self._inner.decompress(data, max_length)

    def flush(self, length: int = 0) -> bytes:
        return self._inner.flush(length) if self._inner is not None else b""

    @property
    def eof(self) -> bool:
        return bool(self._inner.eof) if self._inner is not None else False

    @property
    def unused_data(self) -> bytes:
        return self._inner.unused_data if self._inner is not None else b""

    @property
    def unconsumed_tail(self) -> bytes:
        return self._inner.unconsumed_tail if self._inner is not None else b""


def _make_decompressor(encoding: str) -> Any:
    """The incremental decompressor for a bounded encoding, or ``None``.

    A single decoded chunk of a compressed body can be far larger than
    the caller's cap, so decoding feeds raw bytes through
    ``decompressobj.decompress(data, max_length)`` and drains the buffered
    remainder with ``flush(max_length)`` — never expanding a whole buffer
    at once. ``deflate`` accepts a zlib-wrapped or a raw stream
    (:class:`_DeflateDecompressor`); gzip uses the gzip wrapper explicitly.
    """
    if encoding == "deflate":
        return _DeflateDecompressor()
    if encoding in ("gzip", "x-gzip"):
        return zlib.decompressobj(16 + zlib.MAX_WBITS)
    return None


async def _iter_decoded_chunks(
    response: httpx.Response,
    limit: ResponseBodyLimit,
) -> AsyncIterator[bytes]:
    """Yield DECODED chunks bounded by ``limit`` over the raw stream.

    Identity (no ``content-encoding``) bodies are yielded as pulled from
    the raw stream (``aiter_raw``). gzip/deflate bodies are fed through a
    persistent :class:`zlib.decompressobj` in bounded output windows of
    ``limit.max_bytes + 1`` bytes: each raw chunk is fed with
    ``decompress(raw, window)``, and at the end of the stream the
    remaining buffered bytes are drained with ``flush(window)`` — never
    expanding a whole buffer at once. The running total of DECODED bytes
    is counted inside this iterator and :class:`OutboundResponseTooLarge`
    is raised as soon as the cap is exceeded. Any other encoding is
    refused with :class:`OutboundResponseTooLarge` — it cannot be bounded
    without letting httpx decode an unbounded expansion.
    """
    encoding = _content_encoding(response)
    received = 0

    def _check(piece: bytes) -> bytes:
        nonlocal received
        received += len(piece)
        if received > limit.max_bytes:
            raise OutboundResponseTooLarge(
                f"decoded response exceeds {limit.max_bytes} bytes (read {received})",
                received=received,
                max_bytes=limit.max_bytes,
                decoded=True,
            )
        return piece

    if encoding in ("", IDENTITY_ENCODING_HEADER):
        async for chunk in response.aiter_raw():
            if chunk:
                yield _check(chunk)
        return

    decompressor = _make_decompressor(encoding)
    if decompressor is None:
        raise OutboundResponseTooLarge(
            f"decoded response with unsupported encoding {encoding!r} exceeds "
            f"{limit.max_bytes} bytes (unbounded expansion refused; identity "
            "requested)",
            received=None,
            max_bytes=limit.max_bytes,
            decoded=True,
        )

    window = max(64, limit.max_bytes + 1)
    try:
        async for raw_chunk in response.aiter_raw():
            if not raw_chunk:
                continue
            # If decompressor already reached EOF, any further data is trailing
            if getattr(decompressor, "eof", False):
                raise OutboundResponseTooLarge(
                    f"decoded response exceeds {limit.max_bytes} bytes (trailing data after EOF)",
                    received=received,
                    max_bytes=limit.max_bytes,
                    decoded=True,
                )
            # Feed the raw chunk; ``decompress`` returns up to ``window``
            # decoded bytes and buffers the rest inside the object.
            out = decompressor.decompress(raw_chunk, window)
            if out:
                yield _check(out)
        # End of stream: drain any remaining buffered decoded bytes in
        # bounded pieces. ``flush`` is for stream termination, not for
        # per-chunk draining — calling it mid-stream would release
        # partially-decoded state prematurely.
        while True:
            rest = decompressor.flush(window)
            if rest:
                yield _check(rest)
            if not rest:
                break
        # After flush, verify stream ended cleanly
        if not getattr(decompressor, "eof", False):
            raise OutboundResponseTooLarge(
                f"decoded response exceeds {limit.max_bytes} bytes (truncated stream)",
                received=received,
                max_bytes=limit.max_bytes,
                decoded=True,
            )
        # Reject trailing data after EOF
        unused = getattr(decompressor, "unused_data", b"") or getattr(decompressor, "unconsumed_tail", b"")
        if unused:
            raise OutboundResponseTooLarge(
                f"decoded response exceeds {limit.max_bytes} bytes (trailing data after EOF)",
                received=received,
                max_bytes=limit.max_bytes,
                decoded=True,
            )
    except OutboundResponseTooLarge:
        raise
    except zlib.error as exc:
        # Corrupt or truncated compressed stream: raise rather than return partial data
        raise OutboundResponseTooLarge(
            f"decoded response exceeds {limit.max_bytes} bytes (decompression error)",
            received=received,
            max_bytes=limit.max_bytes,
            decoded=True,
        ) from exc


async def read_bounded_json(
    response: httpx.Response,
    limit: ResponseBodyLimit,
) -> Any:
    """:func:`read_bounded_body` plus JSON decoding, with the bound applied
    over the DECODED body regardless of ``limit``'s own mode."""
    decoded_limit = limit if limit.decoded else ResponseBodyLimit(limit.max_bytes, decoded=True)
    raw = await read_bounded_body(response, decoded_limit)
    return httpx.Response(200, content=raw).json()


def max_response_bytes_from_settings(section: str, default: int) -> int:
    """Read ``<section>.max_response_bytes`` from settings, falling back.

    A settings build failure must never widen a bound to "unlimited", so
    anything unreadable or non-positive falls back to ``default``.
    """
    try:
        from mnemos.core.config import get_settings

        cap = int(getattr(getattr(get_settings(), section), "max_response_bytes", 0) or 0)
    except Exception:
        cap = 0
    return cap if cap > 0 else int(default)


__all__ = (
    "FEDERATION_POLICY",
    "IDENTITY_ENCODING_HEADER",
    "OutboundPolicy",
    "OutboundResponseTooLarge",
    "PROVIDER_POLICY",
    "PinnedDNSAsyncHTTPTransport",
    "ResponseBodyLimit",
    "WEBHOOK_POLICY",
    "make_provider_client",
    "make_safe_client",
    "make_untrusted_client",
    "max_response_bytes_from_settings",
    "read_bounded_body",
    "read_bounded_json",
    "webhook_request_headers",
)
