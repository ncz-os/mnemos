"""Request-ID middleware + log correlation (v3.2 observability).

Assigns a unique ID to every incoming request, binds it to a
ContextVar for the request's lifetime, emits it in the X-Request-ID
response header, and injects it into every log record produced during
the request via a logging.Filter.

Foundation commit: Prometheus /metrics, OpenTelemetry tracing, and
structlog integration follow in their own commits and reuse the
`current_request_id()` accessor defined here.

## Usage

    from mnemos.core.observability import RequestIDMiddleware, current_request_id

    app.add_middleware(RequestIDMiddleware)

Any code path reached during a request can call
`current_request_id()` to get the correlating UUID. Outside a request
context, it returns None.

## Callers bringing their own correlation ID

If the inbound request carries an `X-Request-ID` header, we honor it
verbatim so correlation survives across a load balancer / gateway
hop. Validation is minimal — we strip to 128 ASCII printables and
cap length at 128 chars, defensive against an adversary trying to
inject control characters or blow up log lines. If the inbound header
is absent or fails validation, we generate a fresh UUID4 hex.
"""

from __future__ import annotations

import logging
import re
import time
import uuid
from contextvars import ContextVar
from typing import Any, Awaitable, Callable, Optional

from fastapi import APIRouter
from starlette.middleware.base import BaseHTTPMiddleware

from mnemos.core.config import get_settings

logger = logging.getLogger(__name__)
from starlette.requests import Request
from starlette.responses import Response

try:  # Soft-optional — if prometheus_client isn't installed, the
      # /metrics endpoint serves a tiny stub and the middleware no-ops.
    from prometheus_client import (
        CONTENT_TYPE_LATEST,
        Counter,
        Histogram,
        generate_latest,
    )
    _PROMETHEUS_AVAILABLE = True
except ImportError:  # pragma: no cover — dev environments that skip the dep
    _PROMETHEUS_AVAILABLE = False
    CONTENT_TYPE_LATEST = "text/plain; version=0.0.4"

try:  # Soft-optional — if opentelemetry isn't installed, tracing is a no-op.
    from opentelemetry import trace as _otel_trace
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    _OTEL_AVAILABLE = True
except ImportError:  # pragma: no cover
    _OTEL_AVAILABLE = False
    _otel_trace = None
    Resource = None
    TracerProvider = None
    BatchSpanProcessor = None

try:  # Soft-optional — if structlog isn't installed, install_structured_logging
      # is a no-op and logs stay in the human-readable format.
    import structlog
    _STRUCTLOG_AVAILABLE = True
except ImportError:  # pragma: no cover
    _STRUCTLOG_AVAILABLE = False
    structlog = None


# The header name operators see and can override from upstream proxies.
REQUEST_ID_HEADER = "X-Request-ID"

# Max length we accept for an incoming correlation ID. Anything longer
# is discarded and replaced with a fresh UUID — keeps log lines
# bounded even when a caller passes an absurdly long header.
_MAX_INBOUND_LENGTH = 128

# Only ASCII printables (no whitespace / no control chars). Prevents
# an adversary from smuggling newlines into logs via X-Request-ID.
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9._\-]+$")


# ContextVar is task-local — asyncio tasks spawned from within a
# request inherit the bound value. Good enough for FastAPI's default
# "per-request is one task" shape.
_request_id_ctx: ContextVar[Optional[str]] = ContextVar("mnemos_request_id", default=None)


def current_request_id() -> Optional[str]:
    """Return the request_id bound to the current async context, or
    None if we're outside a request (e.g. module import, background
    worker tick)."""
    return _request_id_ctx.get()


def _validate_inbound(value: str) -> Optional[str]:
    """Accept the inbound ID only if it's reasonably shaped.
    Returns the sanitized value or None to indicate "generate fresh"."""
    if not value:
        return None
    value = value.strip()
    if not value or len(value) > _MAX_INBOUND_LENGTH:
        return None
    if not _SAFE_ID_RE.match(value):
        return None
    return value


class RequestIDMiddleware(BaseHTTPMiddleware):
    """Starlette middleware that binds a request ID for the lifetime
    of every HTTP request.

    Preferred ID source order:
      1. Inbound X-Request-ID header (validated)
      2. Fresh uuid4().hex

    The bound value is:
      * stored in the `_request_id_ctx` ContextVar — visible to any
        code in the request's task tree via `current_request_id()`
      * echoed to the client in the X-Request-ID response header
      * picked up by `_RequestIDLogFilter` for every log record
        produced during the request

    We intentionally do NOT stash the ID on request.state. Starlette's
    BaseHTTPMiddleware creates a distinct Request object for its
    dispatch, so a state setter here would not propagate to the
    handler's Request. The ContextVar is the single source of truth;
    handlers that need the ID should call `current_request_id()`.
    """

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        inbound = request.headers.get(REQUEST_ID_HEADER, "")
        request_id = _validate_inbound(inbound) or uuid.uuid4().hex

        token = _request_id_ctx.set(request_id)
        try:
            response = await call_next(request)
        finally:
            _request_id_ctx.reset(token)

        # Echo the ID so the client can cite it when reporting an issue.
        response.headers[REQUEST_ID_HEADER] = request_id
        return response


class _RequestIDLogFilter(logging.Filter):
    """Attaches the current request_id (or '-' outside a request) to
    every log record as `record.request_id`. Configure the root
    formatter to print `%(request_id)s` to surface it in log lines.

    Attached by `install_log_correlation()` to the root logger — every
    handler already in place picks up the filter automatically
    because logging.Filter walks up the hierarchy.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        record.request_id = current_request_id() or "-"
        return True


def install_log_correlation(
    fmt: Optional[str] = None,
    *,
    replace_root_formatter: bool = True,
) -> None:
    """Attach `_RequestIDLogFilter` to the root logger and optionally
    replace the root handler's formatter with one that prints
    request_id. Call once at startup, before any handlers fire.

    `fmt` overrides the default format string.
    """
    if fmt is None:
        fmt = (
            "%(asctime)s [%(levelname)s] [req:%(request_id)s] "
            "%(name)s: %(message)s"
        )

    root = logging.getLogger()
    filt = _RequestIDLogFilter()
    # Only install once — idempotent on repeated calls (dev-server reloads).
    if not any(isinstance(f, _RequestIDLogFilter) for f in root.filters):
        root.addFilter(filt)

    if replace_root_formatter:
        formatter = logging.Formatter(fmt)
        for handler in root.handlers:
            handler.addFilter(filt)
            handler.setFormatter(formatter)


# ─── Prometheus metrics (v3.2 observability slice 2) ────────────────────────

# Default histogram buckets, optimized for web-request latency. The
# prometheus_client default buckets are fine but stretch into the
# many-second range; MNEMOS hot paths at p99 are in the 10ms-3s band,
# so we compress to get better resolution where it matters.
_LATENCY_BUCKETS = (
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75,
    1.0, 2.5, 5.0, 7.5, 10.0, 30.0,
)

if _PROMETHEUS_AVAILABLE:
    HTTP_REQUESTS_TOTAL = Counter(
        "mnemos_http_requests_total",
        "HTTP requests served, by method + route template + status class.",
        ["method", "route", "status"],
    )
    HTTP_REQUEST_DURATION_SECONDS = Histogram(
        "mnemos_http_request_duration_seconds",
        "Wall-clock time spent producing an HTTP response, by route.",
        ["method", "route"],
        buckets=_LATENCY_BUCKETS,
    )
else:  # pragma: no cover
    HTTP_REQUESTS_TOTAL = None
    HTTP_REQUEST_DURATION_SECONDS = None


# ─── Federation per-peer telemetry ─────────────────────────────────────────
#
# The per-peer federation gauges have ONE owner: this module. Two callers
# publish into it — the sync engine right after a sync pass persists a
# peer's new state (mnemos.domain.federation), and the API's /status route
# (mnemos.api.routes.federation). When the API route owned the gauges, a
# scrape only reflected the newest sync after somebody happened to GET
# /status; from here a scrape reflects it as soon as the sync persisted it.
#
# Labels are the peer NAME (the operator-facing identity, and what appears
# in alerts and dashboards). A series for a peer that is no longer
# configured is dropped by the publish path, so the label cardinality stays
# bounded by the number of configured peers instead of growing with every
# peer name the process ever saw.
try:
    from prometheus_client import Gauge as _Gauge

    FEDERATION_PEER_GAUGES = {
        "lag_seconds": _Gauge(
            "mnemos_federation_peer_lag_seconds",
            "Age of the newest remote event this replica has applied, in seconds.",
            ["peer"],
        ),
        "consecutive_failures": _Gauge(
            "mnemos_federation_peer_consecutive_failures_total",
            "Consecutive failed sync passes for this peer (0 after a success).",
            ["peer"],
        ),
        "rows_last_sync": _Gauge(
            "mnemos_federation_peer_rows_last_sync",
            "Rows moved by this peer's last successful sync pass.",
            ["peer"],
        ),
        "embedding_status": _Gauge(
            "mnemos_federation_peer_embedding_copy_enabled",
            "1 when vectors may be copied from this peer, 0 when disabled.",
            ["peer"],
        ),
    }
    FEDERATION_PEER_METRICS_AVAILABLE = True
except Exception:  # pragma: no cover - prometheus_client is soft-optional
    FEDERATION_PEER_GAUGES = {}
    FEDERATION_PEER_METRICS_AVAILABLE = False


# Peers this process has published a series for. Used to drop the series of
# a peer that is no longer configured.
# Gauges are process-local; multi-process metric sharing is not supported.
_FEDERATION_PUBLISHED_PEERS: set[str] = set()


def _peer_field(peer: Any, key: str, default: Any = None) -> Any:
    """Read one peer attribute from a row, a record or a model.

    Peers reach this module in three shapes: a mapping (SQLite/Oracle rows),
    a driver record (asyncpg) and a pydantic model (the API's projection),
    so the lookup is deliberately shape-agnostic.
    """
    getter = getattr(peer, "get", None)
    if callable(getter):
        try:
            value = getter(key, default)
        except TypeError:  # pragma: no cover - exotic mapping signature
            try:
                value = getter(key)
            except Exception:
                value = default
        except Exception:
            value = default
    else:
        value = getattr(peer, key, default)
    return default if value is None else value


def federation_peer_metric_values(peer: Any) -> dict:
    """Project one peer onto the per-peer metric fields.

    The same projection feeds the gauges and any caller that wants the
    numbers without a model; keeping it in one place stops the gauge and
    the JSON from drifting apart.

    True only for a *healthy* embedding status: no sample at all ("never
    checked", "cannot verify") is copied nowhere, and an explicit
    "disabled" reason is a refusal. Anything else means the fingerprints
    matched.
    """
    embedding_status = _peer_field(peer, "embedding_status")
    return {
        "last_cursor_ts": _peer_field(peer, "last_cursor_ts"),
        "lag_seconds": _peer_field(peer, "lag_seconds"),
        "last_error": _peer_field(peer, "last_error"),
        "consecutive_failures": int(_peer_field(peer, "consecutive_failures", 0) or 0),
        "rows_last_sync": _peer_field(peer, "rows_last_sync"),
        "embedding_status": embedding_status,
        "embedding_copy_enabled": bool(
            embedding_status and not str(embedding_status).startswith("copy_embeddings disabled")
        ),
    }


def publish_federation_peer_metrics(values_by_peer, *, prune_missing: bool = False) -> None:
    """Publish the per-peer gauges from ``federation_peer_metric_values`` output.

    ``values_by_peer`` is an iterable of ``(peer_name, values)`` pairs. With
    ``prune_missing`` the series of every peer that is not in the input is
    dropped — that is how a deleted peer stops being reported.
    """
    names = set()
    for peer_name, values in values_by_peer:
        names.add(peer_name)
        for key, gauge in FEDERATION_PEER_GAUGES.items():
            value = values.get(key)
            if key == "embedding_status":
                if values.get("embedding_status") is None:
                    # Remove stale series when value goes to null
                    try:
                        gauge.remove(peer_name)
                    except Exception:
                        pass
                    continue
                value = 1.0 if values.get("embedding_copy_enabled") else 0.0
            elif value is None:
                # Value went to null: remove the labelled series instead of
                # leaving a stale sample in place.
                try:
                    gauge.remove(peer_name)
                except Exception:
                    pass
                continue
            elif isinstance(value, bool):
                value = 1.0 if value else 0.0
            gauge.labels(peer=peer_name).set(float(value))
        _FEDERATION_PUBLISHED_PEERS.add(peer_name)
    if prune_missing:
        remove_federation_peer_metrics(_FEDERATION_PUBLISHED_PEERS - names)


def remove_federation_peer_metrics(peer_names) -> None:
    """Drop the labelled series of the named peers."""
    for peer_name in list(peer_names):
        for gauge in FEDERATION_PEER_GAUGES.values():
            try:
                gauge.remove(peer_name)
            except Exception:  # pragma: no cover - series may not exist
                pass
        _FEDERATION_PUBLISHED_PEERS.discard(peer_name)


def _route_template(request: Request) -> str:
    """Extract the matched route's path template, not the concrete
    URL. `/v1/memories/mem_abc123` -> `/v1/memories/{memory_id}`.

    Using the template as the `route` label bounds cardinality — one
    time series per endpoint, not one per memory_id. If no route
    matched (404), returns '__no_route__' so these show up as a
    single bucket rather than polluting the metric surface with every
    misspelled URL an adversary might probe.
    """
    route = request.scope.get("route")
    if route is not None and hasattr(route, "path"):
        return route.path
    return "__no_route__"


class PrometheusMiddleware(BaseHTTPMiddleware):
    """Timing + counter middleware. Records one observation per request
    on `mnemos_http_request_duration_seconds` and bumps
    `mnemos_http_requests_total` with a status-class label (2xx/3xx/
    4xx/5xx) instead of raw status code — the raw code would explode
    cardinality and is less useful for alerting than the class.

    Runs inside RequestIDMiddleware so metric exemplars (added in a
    follow-up) can attach the request_id.
    """

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        if not _PROMETHEUS_AVAILABLE:
            return await call_next(request)

        started = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            elapsed = time.perf_counter() - started
            route = _route_template(request)
            method = request.method
            status_class = f"{status_code // 100}xx"
            HTTP_REQUESTS_TOTAL.labels(
                method=method, route=route, status=status_class,
            ).inc()
            HTTP_REQUEST_DURATION_SECONDS.labels(
                method=method, route=route,
            ).observe(elapsed)


# The /metrics router is defined here so operators importing this
# module get one place to hook everything. api_server.py includes
# this router alongside the others. Auth is opt-in via the
# ``MNEMOS_METRICS_REQUIRE_AUTH`` setting (default False, matching
# the Prometheus convention of network-scoping the scrape endpoint).
# When flipped on, /metrics requires the same Bearer token as the
# rest of the API.
metrics_router = APIRouter(tags=["observability"])


def _metrics_auth_required() -> bool:
    """Read the runtime metrics-auth setting.

    Returns True when ``MNEMOS_METRICS_REQUIRE_AUTH`` is set; False
    when the setting reads as a clean False. A settings-read failure
    is NOT swallowed back to ``False`` — that would silently
    fail-open for the protected endpoint if a config regression or
    bootstrap edge case landed in production. The caller propagates
    the exception so ``_verify_metrics_token`` can convert it to a
    503 (fail-closed) response.
    """
    return bool(get_settings().observability.metrics_require_auth)


async def _verify_metrics_token(request: Request) -> None:
    """Reject /metrics scrapes that don't carry a valid Bearer token
    from a root-role API key.

    Only runs when ``MNEMOS_METRICS_REQUIRE_AUTH`` is True. The
    endpoint surfaces global process and traffic telemetry across
    every tenant, so a regular tenant key MUST NOT pass the gate —
    only the operator (root) role is admitted. The check joins
    ``api_keys`` with ``users`` so the role lookup happens in one
    indexed query.

    Returning ``None`` means the request is authorized (or auth is
    disabled at the metrics layer). Anything else raises
    ``HTTPException`` with the appropriate status code:
      * 401 — missing / non-Bearer / unknown / revoked token, OR
              the token resolves to a non-root user.
      * 503 — settings read failed, or auth is required but the DB
              pool isn't installed (fail-closed for both).
    """
    from fastapi import HTTPException

    try:
        require_auth = _metrics_auth_required()
    except Exception:
        # Settings unavailable while auth is supposed to gate the
        # endpoint → fail closed. Surfaces as 503 so an operator
        # debugging a config drift sees a clear signal instead of
        # the gate silently degrading to no-auth.
        raise HTTPException(
            status_code=503,
            detail="Metrics auth setting unavailable; failing closed",
        )

    if not require_auth:
        return None

    auth_header = request.headers.get("authorization", "")
    parts = auth_header.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise HTTPException(
            status_code=401,
            detail="Bearer token required for /metrics",
            headers={"WWW-Authenticate": "Bearer"},
        )

    raw_token = parts[1].strip()
    pool = getattr(request.app.state, "pool", None)
    if pool is None:
        # Auth is required but no DB pool — fail closed rather than
        # silently letting the scrape through.
        raise HTTPException(
            status_code=503, detail="Database pool not available for auth check",
        )

    import hashlib

    key_hash = hashlib.sha256(raw_token.encode()).hexdigest()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT ak.revoked, u.role "
            "FROM api_keys ak JOIN users u ON u.id = ak.user_id "
            "WHERE ak.key_hash = $1",
            key_hash,
        )
    if row is None or row["revoked"]:
        raise HTTPException(
            status_code=401,
            detail="Invalid or revoked API key",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if row["role"] != "root":
        # /metrics surfaces cross-tenant process telemetry; non-root
        # keys can be authentic but still must not see global
        # latency / error / counter data they didn't generate.
        # 403 (not 401) communicates "we know who you are; you
        # can't have this resource" — same convention the rest of
        # the API uses for role-gated endpoints.
        raise HTTPException(
            status_code=403,
            detail="Operator (root) role required for /metrics",
        )
    return None


@metrics_router.get("/metrics", include_in_schema=False)
async def prometheus_metrics(request: Request) -> Response:
    """Prometheus text-exposition endpoint. Returns the default-registry
    payload — every metric defined against the default registry shows
    up here.

    When ``MNEMOS_METRICS_REQUIRE_AUTH`` is ``true``, the request must
    carry a valid Bearer token (same ``api_keys`` table as the rest
    of the API). Default behaviour (env unset / false) is unchanged:
    no per-request auth, scope-by-ingress.

    Returns a stub when prometheus_client isn't installed, so scrapers
    pointed at this endpoint see a clear empty-but-valid response
    instead of a 500.
    """
    await _verify_metrics_token(request)
    if not _PROMETHEUS_AVAILABLE:
        return Response(
            content="# prometheus_client not installed\n",
            media_type=CONTENT_TYPE_LATEST,
        )
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


# ─── OpenTelemetry tracing (v3.2 observability slice 3) ────────────────────

_TRACING_INSTALLED: bool = False


def install_tracing(service_name: str = "mnemos") -> None:
    """Install the global OpenTelemetry TracerProvider.

    Idempotent — repeat calls are a no-op. Export target is chosen from
    standard OTel env vars:

      OTEL_EXPORTER_OTLP_ENDPOINT   — OTLP/HTTP URL. When set, spans
                                      are batched and shipped there.
      OTEL_SERVICE_NAME             — overrides the default "mnemos".

    When no endpoint is set, the TracerProvider is still installed
    so code using `_get_tracer()` records spans (useful for tests
    and for any in-process consumers) — they just aren't exported.

    When `opentelemetry` isn't installed at all, this is a log-and-
    return no-op; the middleware short-circuits too.
    """
    global _TRACING_INSTALLED

    if _TRACING_INSTALLED:
        return

    if not _OTEL_AVAILABLE:
        logger.info(
            "[observability] opentelemetry not installed; tracing is a no-op"
        )
        _TRACING_INSTALLED = True
        return

    observability_settings = get_settings().observability
    effective_name = observability_settings.otel_service_name or service_name
    resource = Resource.create({"service.name": effective_name})
    provider = TracerProvider(resource=resource)

    endpoint = observability_settings.otel_exporter_otlp_endpoint.strip()
    if endpoint:
        try:  # Exporter-proto-http is also soft-optional — a leaner
              # operator may install only the SDK and export some
              # other way (file, in-memory for tests).
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
                OTLPSpanExporter,
            )
            provider.add_span_processor(
                BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint))
            )
            logger.info(
                "[observability] OTLP span exporter configured for %s",
                endpoint,
            )
        except ImportError:
            logger.warning(
                "[observability] OTEL_EXPORTER_OTLP_ENDPOINT set to %s but "
                "opentelemetry-exporter-otlp-proto-http isn't installed; "
                "spans will be recorded but not exported",
                endpoint,
            )

    _otel_trace.set_tracer_provider(provider)
    _TRACING_INSTALLED = True


_tracer = None


def _get_tracer():
    """Lazy tracer accessor. Uses the global TracerProvider — call
    install_tracing() at startup to bind it."""
    global _tracer
    if _tracer is None and _OTEL_AVAILABLE:
        _tracer = _otel_trace.get_tracer("mnemos.api")
    return _tracer


class TracingMiddleware(BaseHTTPMiddleware):
    """Wraps each HTTP request in an OTel span.

    Attributes set:
      http.method         — request method
      http.route          — Starlette-matched route template (same
                            shape as the Prometheus `route` label;
                            bounds cardinality)
      http.status_code    — response status (integer)
      mnemos.request_id   — the request-ID bound by RequestIDMiddleware
                            (enables log<->trace correlation)

    Placed INSIDE RequestIDMiddleware in the stack so
    `current_request_id()` is already populated when the span starts.
    """

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        if not _OTEL_AVAILABLE:
            return await call_next(request)

        tracer = _get_tracer()
        if tracer is None:
            return await call_next(request)

        # Starlette matches the route INSIDE its router, which runs
        # after middleware dispatch starts. We open the span with a
        # placeholder name keyed on method and refine it in finally
        # once the router has populated request.scope["route"]. This
        # mirrors the finally-based pattern in PrometheusMiddleware.
        method = request.method

        with tracer.start_as_current_span(method) as span:
            span.set_attribute("http.method", method)
            rid = current_request_id()
            if rid:
                span.set_attribute("mnemos.request_id", rid)

            status_code = 500
            try:
                response = await call_next(request)
                status_code = response.status_code
                return response
            finally:
                route = _route_template(request)
                span.update_name(f"{method} {route}")
                span.set_attribute("http.route", route)
                span.set_attribute("http.status_code", status_code)


# ─── structlog JSON rendering (v3.2 observability slice 4) ────────────────

_STRUCTLOG_INSTALLED: bool = False


def _structlog_add_request_id(_logger, _method, event_dict):
    """structlog processor: inject the bound request_id onto every
    record. Runs after standard logging's LoggerAdapter so
    request_id is already set by _RequestIDLogFilter, but the
    processor also handles the case where structlog is used
    directly (not via standard logging) by reading from our
    ContextVar."""
    if "request_id" not in event_dict:
        rid = current_request_id()
        if rid:
            event_dict["request_id"] = rid
        else:
            event_dict["request_id"] = "-"
    return event_dict


def install_structured_logging(
    *,
    stream: Optional[object] = None,
) -> None:
    """Switch log rendering to JSON via structlog.

    No-op when `structlog` isn't installed. When it is, this:

      * Configures structlog's render chain to emit JSON.
      * Replaces every root handler's formatter with one that
        delegates to structlog's ProcessorFormatter, so code using
        plain `logging.getLogger(...)` ALSO produces JSON.
      * Registers `_structlog_add_request_id` as a processor so
        every event carries the request_id from our ContextVar.

    Intended call site: operators who want structured log output
    for a collector (Loki, Elasticsearch, Datadog). They import
    and invoke at startup; no env-var magic — it's an explicit opt-in.
    """
    global _STRUCTLOG_INSTALLED

    if _STRUCTLOG_INSTALLED:
        return

    if not _STRUCTLOG_AVAILABLE:
        logger.info(
            "[observability] structlog not installed; "
            "install_structured_logging is a no-op"
        )
        _STRUCTLOG_INSTALLED = True
        return

    timestamper = structlog.processors.TimeStamper(fmt="iso", utc=True)

    shared_processors = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        _structlog_add_request_id,
        timestamper,
    ]

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    # Pipe standard-logging records through structlog's formatter so
    # ordinary `logger.info(...)` call sites also render as JSON.
    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            structlog.processors.JSONRenderer(),
        ],
    )

    root = logging.getLogger()
    for handler in root.handlers:
        handler.setFormatter(formatter)

    _STRUCTLOG_INSTALLED = True


# ─── Recall token accounting (roadmap 8.1 — measurement only) ──────────────
#
# One counter pair per source type records the estimated prompt tokens a
# recall call returned and how many items contributed them, and a third
# counter tracks calls whose result a token budget truncated. Labels are
# fixed (source — raw|compiled|compressed; truncated — true|false): no memory
# content, query text, id or namespace ever becomes a label, and no
# caller-supplied value can either (the recorder coerces an unknown source
# to "other").
if _PROMETHEUS_AVAILABLE:
    RECALL_TOKENS_TOTAL = Counter(
        "mnemos_recall_tokens_total",
        "Estimated prompt tokens returned by recall calls, by source type.",
        ["source"],
    )
    RECALL_ITEMS_TOTAL = Counter(
        "mnemos_recall_items_total",
        "Items returned by recall calls, by source type.",
        ["source"],
    )
    RECALL_CALLS_TOTAL = Counter(
        "mnemos_recall_calls_total",
        "Recall calls measured, by whether a token budget truncated the result.",
        ["truncated"],
    )
else:  # pragma: no cover
    RECALL_TOKENS_TOTAL = None
    RECALL_ITEMS_TOTAL = None
    RECALL_CALLS_TOTAL = None


def note_recall_tokens(
    *,
    total_tokens: int,
    tokens_raw: int,
    tokens_compiled: int,
    tokens_compressed: int,
    count_raw: int,
    count_compiled: int,
    count_compressed: int,
    truncated: bool,
    source: str,
) -> None:
    """Increment the recall token counters for one recorded recall call.

    Called by :mod:`mnemos.core.recall_accounting` right after it stores a
    sample; a no-op when ``prometheus_client`` is not installed. Only the
    numeric accounting is passed in — no text reaches this function.
    """
    if not _PROMETHEUS_AVAILABLE:
        return
    RECALL_TOKENS_TOTAL.labels(source="raw").inc(int(tokens_raw))
    RECALL_TOKENS_TOTAL.labels(source="compiled").inc(int(tokens_compiled))
    RECALL_TOKENS_TOTAL.labels(source="compressed").inc(int(tokens_compressed))
    RECALL_ITEMS_TOTAL.labels(source="raw").inc(int(count_raw))
    RECALL_ITEMS_TOTAL.labels(source="compiled").inc(int(count_compiled))
    RECALL_ITEMS_TOTAL.labels(source="compressed").inc(int(count_compressed))
    RECALL_CALLS_TOTAL.labels(truncated="true" if truncated else "false").inc(1)


__all__ = [
    "REQUEST_ID_HEADER",
    "RequestIDMiddleware",
    "PrometheusMiddleware",
    "TracingMiddleware",
    "current_request_id",
    "install_log_correlation",
    "install_structured_logging",
    "install_tracing",
    "metrics_router",
    "HTTP_REQUESTS_TOTAL",
    "HTTP_REQUEST_DURATION_SECONDS",
    "RECALL_TOKENS_TOTAL",
    "RECALL_ITEMS_TOTAL",
    "RECALL_CALLS_TOTAL",
    "note_recall_tokens",
]
