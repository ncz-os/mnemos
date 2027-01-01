"""MNEMOS API Server v3.0.0 — unified service with consultations + providers + OpenAI-compat gateway."""

import importlib
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from mnemos.api import embedding_store_access  # noqa: F401 - registers the model fetch's store functions
from mnemos.api.routes.acl import router as acl_router
from mnemos.api.routes.admin import router as admin_router
from mnemos.api.routes.admin_agents import router as admin_agents_router
from mnemos.api.routes.admin_decay import router as admin_decay_router
from mnemos.api.routes.audit import router as audit_router
from mnemos.api.routes.mcp_audit import router as mcp_audit_router
from mnemos.api.routes.dag import router as dag_router
from mnemos.api.routes.entities import router as entities_router
from mnemos.api.routes.federation import router as federation_router
from mnemos.api.routes.health import router as health_router
from mnemos.api.routes.ingest import router as ingest_router
from mnemos.api.routes.journal import router as journal_router
from mnemos.api.routes.kronos import router as kronos_router
from mnemos.api.routes.kg import router as kg_router
from mnemos.api.routes.memories import router as memories_router
from mnemos.api.routes.morpheus import router as morpheus_router
from mnemos.api.routes.narrate import router as narrate_router
from mnemos.api.routes.oauth import router as oauth_router
from mnemos.api.routes.openai_compat import router as openai_compat_router
from mnemos.api.routes.pinakes import router as pinakes_router
from mnemos.api.routes.portability import router as portability_router
from mnemos.api.routes.sessions import router as sessions_router
from mnemos.api.routes.state import router as state_router
from mnemos.api.routes.tunnels import router as tunnels_router
from mnemos.api.routes.versions import router as versions_router
from mnemos.api.routes.webhooks import router as webhooks_router
from mnemos.api.routes.document_import import router as document_import_router
from mnemos.api.routes.intake import router as intake_router
from mnemos.api.lifecycle_hooks import register_lifespan_hooks
from mnemos.core.config import get_settings, pinakes_compiled_audit_enabled, session_secret_required
from mnemos.core.extras import EXTERNAL_EXTRA_DISTS, is_extra_installed
from mnemos.core.lifecycle import lifespan
from mnemos.core.services import service_enabled
from mnemos.core.rate_limit import (
    RateLimitExceeded,
    SlowAPIMiddleware,
    rate_limit_exception_handler,
    limiter,
)

_settings = get_settings()
logging.basicConfig(
    level=getattr(logging, _settings.logging.level.upper(), logging.INFO),
    format=_settings.logging.format,
)
logger = logging.getLogger(__name__)

# v3.2 observability foundation: request-ID correlation across logs +
# response headers. Must run BEFORE any handler emits log records so
# each line is tagged with [req:<id>] from the first one.
from mnemos.core.observability import (  # noqa: E402
    PrometheusMiddleware,
    RequestIDMiddleware,
    TracingMiddleware,
    install_log_correlation,
    install_structured_logging,
    install_tracing,
    metrics_router,
)

install_log_correlation()
install_tracing()  # no-op unless opentelemetry is installed
# Structured JSON logs are OPT-IN via env var — enabling changes
# every log line's shape and would break operators whose log
# parsers expect the default format. Without `structlog` installed,
# or without the env flag set, the standard formatter (with
# [req:<id>]) is used.
if _settings.observability.structured_logs:
    install_structured_logging()

from mnemos._version import __version__ as _MNEMOS_VERSION  # noqa: E402

register_lifespan_hooks()

app = FastAPI(
    title="MNEMOS API",
    version=_MNEMOS_VERSION,
    description="Unified service: GRAEAE consultations + MNEMOS memory + multi-provider inference gateway",
    lifespan=lifespan,
)

# ── Request body size limit (SEC-04) ──────────────────────────────────────────
# Default 5 MB. Override via MAX_BODY_BYTES env var.
# Implemented as a pure ASGI middleware (not BaseHTTPMiddleware) so we can
# reject oversized bodies as they stream in, including requests that use
# Transfer-Encoding: chunked and omit Content-Length. The previous
# BaseHTTPMiddleware version only inspected Content-Length and was bypassed
# by chunked uploads, which Starlette then buffered into memory unbounded.
_MAX_BODY_BYTES = _settings.server.max_body_bytes


class _BodySizeLimitASGI:
    """Reject HTTP requests whose body exceeds MAX_BODY_BYTES.

    Works for both Content-Length-declared and chunked uploads: we intercept
    `http.request` messages as they stream past and short-circuit with 413
    as soon as the running byte count exceeds the limit.
    """

    def __init__(self, app, max_bytes: int):
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["method"] not in ("POST", "PATCH", "PUT", "DELETE"):
            await self.app(scope, receive, send)
            return

        headers = dict(scope.get("headers") or [])
        try:
            declared = int(headers.get(b"content-length", b"0"))
        except ValueError:
            declared = 0
        if declared > self.max_bytes:
            await self._send_413(send)
            return

        # Methods that carry (or may carry) a body are validated up front: the
        # body is buffered (bounded) and replayed to the app so no parser or
        # response writer is invoked for an oversized request. Body-less
        # requests (e.g. GET, HEAD, OPTIONS) never reach this code — they are
        # passed straight through above — so receive() is never called for
        # them and streaming bodies are not fully drained before the app runs.
        buffered = bytearray()
        received = 0
        while True:
            message = await receive()
            if message["type"] != "http.request":
                # A non-request message arrived where a body message was
                # expected (typically http.disconnect mid-upload). Returning
                # silently here would exit with no http.response.start at
                # all, leaving the client with a bare closed connection and
                # no status to act on. Answer with an explicit 400 instead.
                logger.debug(
                    "body-limit: unexpected %s message during body validation (%s %s)",
                    message["type"],
                    scope.get("method"),
                    scope.get("path"),
                )
                await self._send_400(send)
                return
            received += len(message.get("body", b""))
            if received > self.max_bytes:
                await self._send_413(send)
                return
            if message.get("body"):
                buffered.extend(message["body"])
            if not message.get("more_body", False):
                break
        body = bytes(buffered)
        del buffered
        replayed = False

        async def replay():
            nonlocal replayed
            if replayed:
                return await receive()
            replayed = True
            return {"type": "http.request", "body": body, "more_body": False}

        await self.app(scope, replay, send)

    async def _send_400(self, send):
        body = b'{"detail":"Request body interrupted"}'
        await send(
            {
                "type": "http.response.start",
                "status": 400,
                "headers": [
                    (b"content-type", b"application/json"),
                    # content-length counts BYTES, so it is taken from the
                    # encoded body rather than from a character count.
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": body,
            }
        )

    async def _send_413(self, send):
        msg = f'{{"detail":"Request body exceeds {self.max_bytes // 1024 // 1024} MB limit"}}'
        await send(
            {
                "type": "http.response.start",
                "status": 413,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(msg)).encode("ascii")),
                ],
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": msg.encode("utf-8"),
            }
        )


class _BodyTooLarge(Exception):
    """Internal signal used by _BodySizeLimitASGI to short-circuit."""


# ── Middleware stack (LIFO: last add_middleware = outermost on the wire) ───
#
# Desired evaluation order on an incoming request (outer → inner):
#
#   RequestIDMiddleware      bind request_id ContextVar BEFORE anything logs
#     CORSMiddleware         preflight + CORS headers on every response
#       SessionMiddleware    authlib OAuth-state cookie for /oauth/*
#         SlowAPIMiddleware  rate-limit rejections tagged with request_id
#           TracingMiddleware  span reads current_request_id() into attrs
#             PrometheusMiddleware  histogram tagged
#               _BodySizeLimitASGI  413 for oversized bodies (innermost)
#                 <handler>
#
# Codex v3.2 re-audit found that the earlier version added
# RequestIDMiddleware BEFORE SlowAPI / Session / CORS, which under LIFO
# makes it INNER to all three — so a 429 from the rate limiter, a CORS
# rejection, or an OAuth session decode would log with no request_id.
# Fix: add RequestIDMiddleware LAST so it's truly outermost.

app.add_middleware(_BodySizeLimitASGI, max_bytes=_MAX_BODY_BYTES)
app.add_middleware(PrometheusMiddleware)
app.add_middleware(TracingMiddleware)

# Rate limiting (opt-in via RATE_LIMIT_ENABLED=true — see api/rate_limit.py)
app.state.limiter = limiter
# Use the wrapper, not SlowAPI's raw handler: the middleware routes storage
# failures here too, and the raw handler assumes a RateLimitExceeded.
app.add_exception_handler(RateLimitExceeded, rate_limit_exception_handler)
app.add_middleware(SlowAPIMiddleware)

# Starlette SessionMiddleware — required by authlib for OAuth state (PKCE verifier,
# CSRF nonce) carried across the authorize -> callback redirect. This cookie is
# DIFFERENT from the application session cookie set after successful login.
#
# IMPORTANT: set MNEMOS_SESSION_SECRET to a stable value in production. When
# unset we generate a random one at startup, which invalidates any in-flight
# OAuth login on every server restart (the 10-min redirect roundtrip breaks).
import secrets as _secrets

from starlette.middleware.sessions import SessionMiddleware as _SessionMiddleware

# #155: minimum token length to consider "strong enough" for the
# trust boundary. The installer's autogen produces 256-bit
# (`secrets.token_hex(32)` = 64 chars), so anything materially shorter
# than that suggests a hand-typed value or operator typo. 32 hex chars
# = 128 bits is the lower floor for "still cryptographically robust";
# below that we WARN but don't refuse. The dependency check itself
# uses `hmac.compare_digest`, which doesn't care about length — but
# a 4-char token is trivially brute-forceable.
_AUDIT_TOKEN_MIN_LENGTH = 32


def _warn_if_audit_token_unset(settings) -> bool:
    """Emit a one-time startup WARN when the audit token is unset OR
    suspiciously short.

    Slice #152: after #150/#151 the installer makes
    ``[server].internal_audit_token`` default-on. An unset token at
    API startup therefore signals an operator-initiated downgrade
    OR a partial upgrade — surface it so nobody is surprised that
    ``/v1/internal/mcp_audit`` is in legacy bearer-token mode.

    Slice #155: also warn when a token IS set but is below the
    minimum-length floor (``_AUDIT_TOKEN_MIN_LENGTH``). The
    dependency's ``hmac.compare_digest`` check doesn't care about
    length, so a short token still locks down the endpoint, but a
    4-char token is trivially brute-forceable. The autogen path
    produces 64-char hex; anything dramatically shorter is almost
    certainly a typo or placeholder.

    Returns True iff the warning was emitted (testable separately
    from the module import-time call site, which avoids forcing
    test-side reloads of mnemos.api.main + mnemos.core.config).
    """
    token = (settings.server.internal_audit_token or "").strip()
    if not token:
        logging.getLogger(__name__).warning(
            "MNEMOS_INTERNAL_AUDIT_TOKEN / [server].internal_audit_token is "
            "not set — /v1/internal/mcp_audit is operating in LEGACY mode. "
            "Any authenticated bearer-token caller can POST audit rows. "
            "Run `python -m mnemos.installer --upgrade` to autogen a "
            "service-only credential, or set MNEMOS_INTERNAL_AUDIT_TOKEN "
            "in your service environment to a 256-bit hex value."
        )
        return True
    if len(token) < _AUDIT_TOKEN_MIN_LENGTH:
        logging.getLogger(__name__).warning(
            "MNEMOS_INTERNAL_AUDIT_TOKEN / [server].internal_audit_token is "
            "set but is only %d characters (minimum recommended: %d). "
            "/v1/internal/mcp_audit lockdown is engaged, but the configured "
            "token is below the brute-force-resistance floor. Rotate to a "
            "256-bit hex value (e.g. `python -c 'import secrets; "
            "print(secrets.token_hex(32))'`).",
            len(token),
            _AUDIT_TOKEN_MIN_LENGTH,
        )
        return True
    return False


def _validate_audit_chain_startup() -> bool:
    """Warn, or fail when opted in, if an enabled chain cannot be sealed."""
    from mnemos.audit import load_root_keypair
    from mnemos.core.config import audit_chain_enabled_flag, audit_chain_key_required

    if not audit_chain_enabled_flag():
        return False
    try:
        load_root_keypair()
    except (TypeError, ValueError) as exc:
        message = (
            "MNEMOS_AUDIT_CHAIN is enabled but no usable "
            "MNEMOS_AUDIT_ROOT_PRIVKEY is configured — audit entries cannot "
            "be sealed. Set MNEMOS_AUDIT_ROOT_PRIVKEY or disable "
            f"MNEMOS_AUDIT_CHAIN. Root-key error: {exc}"
        )
        if audit_chain_key_required():
            raise RuntimeError(message + " (MNEMOS_REQUIRE_AUDIT_CHAIN_KEY=YES requires startup to fail.)") from exc
        logging.getLogger(__name__).warning(
            message + " Set MNEMOS_REQUIRE_AUDIT_CHAIN_KEY=YES to make this " "configuration fail-loud at startup."
        )
        return True
    return False


_oauth_state_secret = _settings.server.session_secret
if not _oauth_state_secret:
    # v6.1-roadmap #38 — operators running in production MUST set
    # MNEMOS_SESSION_SECRET to a stable value. Setting
    # MNEMOS_REQUIRE_SESSION_SECRET=YES (recommended for all
    # multi-user / public-facing deployments) makes a missing secret
    # fail-loud at startup instead of silently generating a per-process
    # ephemeral key (which invalidates every logged-in session on every
    # restart).
    _require_secret = session_secret_required()
    if _require_secret:
        raise RuntimeError(
            "MNEMOS_SESSION_SECRET is required but not set "
            "(MNEMOS_REQUIRE_SESSION_SECRET=YES). Generate one with "
            "'python -c \"import secrets; print(secrets.token_urlsafe(48))\"' "
            "and export it before starting the server. OAuth sessions "
            "will not survive restart without a stable secret."
        )
    logging.getLogger(__name__).warning(
        "MNEMOS_SESSION_SECRET is not set — generating a random key for this "
        "process. In-flight OAuth logins will break on restart. Set a stable "
        "value in your environment for production, and set "
        "MNEMOS_REQUIRE_SESSION_SECRET=YES to make this missing-value path "
        "fail-loud at startup."
    )
    _oauth_state_secret = _secrets.token_urlsafe(48)

_warn_if_audit_token_unset(_settings)
_validate_audit_chain_startup()

logger.info("PINAKES compiled audit enabled=%s", pinakes_compiled_audit_enabled())
app.add_middleware(
    _SessionMiddleware,
    secret_key=_oauth_state_secret,
    session_cookie="mnemos_oauth_state",
    max_age=600,  # 10 minutes — just for the redirect roundtrip
    same_site="lax",
    https_only=_settings.server.session_https_only,
)

# CORS: set CORS_ORIGINS env var to restrict in production (comma-separated list).
# Defaults to "*" for local dev. Example: CORS_ORIGINS=https://app.example.com
_cors_origins_raw = _settings.server.cors_origins
_cors_origins = [o.strip() for o in _cors_origins_raw.split(",")]
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE"],
    allow_headers=["Authorization", "Content-Type"],
    allow_credentials=_cors_origins != ["*"],
)

# RequestIDMiddleware MUST be the final add_middleware call so it ends up
# outermost under Starlette LIFO. See the stack diagram above.
app.add_middleware(RequestIDMiddleware)


def _include_optional_router(
    extra_name: str,
    module_path: str,
    *,
    label: str | None = None,
    required: bool = False,
) -> bool:
    """Mount an add-on router only when its external distribution is importable."""
    display = label or extra_name.upper()
    dist_name = EXTERNAL_EXTRA_DISTS.get(extra_name, f"mnemos-core[{extra_name}]")
    strict = _settings.layers.strict_layers or required
    if not is_extra_installed(extra_name):
        if strict:
            message = (
                f"{display} is enabled by configuration, but the {dist_name} distribution "
                f"is missing; install {dist_name} or disable the configured layer/service."
            )
            logger.error(message)
            raise RuntimeError(message)
        logger.debug(
            "%s add-on distribution %s is not installed; skipping router %s",
            display,
            dist_name,
            module_path,
        )
        return False
    try:
        module = importlib.import_module(module_path)
    except ImportError as exc:
        if strict:
            raise RuntimeError(
                f"layer '{display}' is enabled (strict_layers) but its module "
                f"'{module_path}' / distribution could not be imported: {exc}"
            ) from exc
        missing_module = getattr(exc, "name", None) or "<unknown>"
        logger.warning(
            "%s add-on distribution %s is installed, but importing router %s failed "
            "because module %s could not be imported; skipping route mount. Install "
            "or repair %s, or set MNEMOS_STRICT_LAYERS=true to fail fast. ImportError: %s",
            display,
            dist_name,
            module_path,
            missing_module,
            dist_name,
            exc,
        )
        return False
    router = getattr(module, "router", None)
    if router is None or not hasattr(router, "routes"):
        logger.warning("%s does not expose a usable FastAPI router at module-level `router`; skipping", module_path)
        return False
    app.include_router(router)
    return True


app.include_router(health_router)
app.include_router(metrics_router)  # v3.2 observability: Prometheus /metrics
# ── Optional add-on router mounts ────────────────────────────────────────────
# Add-on distributions extend the mnemos namespace (PEP 420). Core must boot
# without them, so route modules are imported only after their extra probe
# succeeds. Their route surfaces are absent when that add-on is absent; core
# probes such as /health stay mounted above, and umbrella deploys install+enable
# all add-ons for full route parity.
if _settings.layers.enable_graeae:
    _include_optional_router(
        "graeae",
        "mnemos.api.routes.consultations",
        label="GRAEAE",
        required=_settings.layers.strict_layers,
    )
    # providers is a GRAEAE-domain route: lazy graeae.engine dependency, intentionally graeae-gated.
    _include_optional_router(
        "graeae",
        "mnemos.api.routes.providers",
        label="GRAEAE",
        required=_settings.layers.strict_layers,
    )
if _settings.layers.enable_hive:
    _include_optional_router(
        "knemon",
        "mnemos.api.routes.ledger",
        label="KNEMON",
        required=_settings.layers.strict_layers,
    )
    _include_optional_router(
        "knemon",
        "mnemos.api.routes.knemon_dashboard",
        label="KNEMON",
        required=_settings.layers.strict_layers,
    )
    _include_optional_router(
        "knemon",
        "mnemos.api.routes.knemon_router",
        label="KNEMON",
        required=_settings.layers.strict_layers,
    )
    _include_optional_router(
        "knemon",
        "mnemos.api.routes.knemon_utilization",
        label="KNEMON",
        required=_settings.layers.strict_layers,
    )
app.include_router(openai_compat_router)  # Phase 0: OpenAI-compatible gateway
if service_enabled(_settings, "pantheon"):
    _include_optional_router(
        "pantheon",
        "mnemos.api.routes.pantheon",
        label="PANTHEON",
        required=_settings.layers.strict_layers,
    )
app.include_router(sessions_router)  # Phase 0: Session management for stateful chat
app.include_router(dag_router)  # Phase 3: DAG versioning (git-like)
app.include_router(webhooks_router)  # v3.0.0: Outbound webhook subscriptions
app.include_router(oauth_router)  # v3.0.0: OAuth/OIDC browser login
app.include_router(federation_router)  # v3.0.0: Cross-instance memory federation
app.include_router(memories_router)
app.include_router(pinakes_router)  # V8-P04: tiered, token-budgeted compiled-record read
app.include_router(acl_router)  # multiuser ACL: per-principal memory grants (capability-gated)
app.include_router(audit_router)  # v6.2 M-2.2.1: audit chain pubkey + proof
app.include_router(admin_decay_router)  # v6.2 M-2.2.4: category-decay admin
app.include_router(narrate_router)  # v3.3 S-II: APOLLO dense-form narration
app.include_router(kg_router)
# CHARON is a first-party core capability: MIF/MPF portability and universal
# ingest must be present in every installation.  The document-import route is
# also always mounted, but its handler returns a clear 501 until the optional
# ``mnemos-core[docling]`` dependency set is installed.
app.include_router(portability_router)
app.include_router(ingest_router)
app.include_router(admin_router)
app.include_router(admin_agents_router)
app.include_router(mcp_audit_router)  # Phase-D MCP audit (#146)
app.include_router(tunnels_router)  # /admin/tunnels/*: public tunnel bridge (root + MNEMOS_TUNNELS_ENABLED)
app.include_router(kronos_router)
app.include_router(versions_router)
app.include_router(journal_router)
app.include_router(state_router)
app.include_router(entities_router)
app.include_router(morpheus_router)  # v3.3 MORPHEUS dream-state subsystem

app.include_router(document_import_router)
app.include_router(intake_router)

if __name__ == "__main__":
    import uvicorn

    # Multi-worker is supported when Redis backs the shared resilience
    # primitives. In-process fallback remains available and logs a startup
    # warning when MNEMOS_WORKERS > 1 with RATE_LIMIT_STORAGE_URI=memory://.
    settings = get_settings().server
    port = settings.port
    host = settings.bind
    uvicorn.run("mnemos.api.main:app", host=host, port=port, workers=settings.workers)
