"""Guided remote-connector checks and copy-ready client steps.

Two read-only helpers back ``mnemos remote status`` and
``mnemos remote connect-info <client>``:

* :func:`collect_status` probes the local MCP edge and the configured public
  URL and returns a list of :class:`Check` rows, each with a one-line
  ``ok`` / ``warn`` / ``fail`` verdict and the fix for a ``fail``.
* :func:`connect_info` renders the copy-ready steps for a named client.

The only network calls are to loopback (the local MCP edge) and to the
configured public URL (``MNEMOS_OAUTH_ISSUER`` or ``MNEMOS_PUBLIC_URL``).
No secret value or secret length is ever read into a result row, printed or
returned as JSON; the checks only report whether a credential is configured.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Optional, Sequence
from urllib.parse import urlsplit

import httpx

from mnemos.core.config import runtime_env_snapshot

#: Environment variables read by the status command.
ENV_ISSUER = "MNEMOS_OAUTH_ISSUER"
ENV_PUBLIC_URL = "MNEMOS_PUBLIC_URL"
ENV_PASSPHRASE = "MNEMOS_OAUTH_ADMIN_PASSPHRASE"
ENV_MCP_AUTH_ENABLED = "MNEMOS_MCP_AUTH_ENABLED"
ENV_MCP_TOKEN = "MNEMOS_MCP_TOKEN"
ENV_MCP_TOKENS = "MNEMOS_MCP_TOKENS"
ENV_MCP_EXTRA_PATHS = "MNEMOS_MCP_EXTRA_PATHS"
ENV_MCP_PORT = "MNEMOS_MCP_PORT"

#: Default port of ``mnemos serve mcp-http`` (see docs/REMOTE_ACCESS.md).
DEFAULT_MCP_PORT = 5004
#: Default streamable-MCP path served by the MCP edge.
DEFAULT_MCP_PATH = "/mcp"

AUTHORIZATION_SERVER_PATH = "/.well-known/oauth-authorization-server"
PROTECTED_RESOURCE_PATH = "/.well-known/oauth-protected-resource"
HEALTH_PATH = "/healthz"

#: HTTP timeout for the status probe, seconds.
PROBE_TIMEOUT_SECONDS = 5.0

OK = "ok"
WARN = "warn"
FAIL = "fail"

#: Client identifiers accepted by :func:`connect_info`.
CLIENTS = ("claude-code", "claude-ai", "chatgpt", "codex", "cursor", "generic")

#: Connecting gives an agent the tools; these point at what makes it use them.
MEMORY_HINTS = {
    "claude-code": "Run integrations/claude-code/install.sh to add the memory hooks.",
    "claude-ai": "Paste integrations/chatgpt/custom-instructions.md into a Project's instructions.",
    "chatgpt": "Paste integrations/chatgpt/custom-instructions.md into Custom instructions, a Project, or a Custom GPT.",
    "codex": "Run integrations/codex/install.sh, trust the hooks with /hooks, and append integrations/codex/AGENTS.md.snippet to AGENTS.md.",
    "cursor": "Add integrations/generic-mcp/AGENTS.md.snippet to your Cursor rules.",
    "generic": "Add integrations/generic-mcp/AGENTS.md.snippet to the agent's standing instructions.",
}


@dataclass
class Check:
    """One line of ``mnemos remote status``."""

    name: str
    status: str
    detail: str
    fix: str = ""
    data: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": self.name,
            "status": self.status,
            "detail": self.detail,
        }
        if self.fix:
            out["fix"] = self.fix
        if self.data:
            out["data"] = self.data
        return out


@dataclass
class StatusReport:
    """Everything ``mnemos remote status`` collected."""

    checks: list[Check] = field(default_factory=list)
    public_url: str = ""
    public_url_source: str = ""
    connector_url: str = ""
    extra_paths: list[str] = field(default_factory=list)
    mcp_port: int = DEFAULT_MCP_PORT

    @property
    def ok(self) -> bool:
        """True only when every check is ``ok`` (a ``warn`` is not a pass)."""
        return all(check.status == OK for check in self.checks)

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "public_url": self.public_url,
            "public_url_source": self.public_url_source,
            "connector_url": self.connector_url,
            "extra_paths": list(self.extra_paths),
            "mcp_port": self.mcp_port,
            "checks": [check.as_dict() for check in self.checks],
        }


# ---------------------------------------------------------------------------
# Environment readers (only presence is reported, never a value)
# ---------------------------------------------------------------------------


def _env(env: Mapping[str, str], name: str) -> str:
    return (env.get(name) or "").strip()


def configured_public_url(env: Mapping[str, str]) -> tuple[str, str]:
    """Return ``(url, source)`` for the public URL, and which variable won.

    ``MNEMOS_OAUTH_ISSUER`` wins over ``MNEMOS_PUBLIC_URL``: the issuer is the
    one value the discovery documents are built from, so status must judge
    what clients actually receive. ``MNEMOS_PUBLIC_URL`` is the fallback for
    an operator who has not set an issuer yet.
    """
    issuer = _env(env, ENV_ISSUER)
    if issuer:
        return issuer, ENV_ISSUER
    public = _env(env, ENV_PUBLIC_URL)
    if public:
        return public, ENV_PUBLIC_URL
    return "", ""


def mcp_port(env: Mapping[str, str]) -> int:
    """Port of the local MCP edge (``MNEMOS_MCP_PORT``, default 5004)."""
    raw = _env(env, ENV_MCP_PORT)
    if raw:
        try:
            port = int(raw)
        except ValueError:
            return DEFAULT_MCP_PORT
        if 0 < port < 65536:
            return port
    return DEFAULT_MCP_PORT


def extra_mcp_paths(env: Mapping[str, str]) -> list[str]:
    """Validated ``MNEMOS_MCP_EXTRA_PATHS`` aliases (default empty).

    Uses the same validator as the server so status reports exactly the
    aliases the MCP edge actually serves.
    """
    from mnemos.core.config import mcp_extra_paths_env

    return list(mcp_extra_paths_env(raw=_env(env, ENV_MCP_EXTRA_PATHS)))


def _static_bearer_configured(env: Mapping[str, str]) -> bool:
    return bool(_env(env, ENV_MCP_TOKEN) or _env(env, ENV_MCP_TOKENS))


def _mcp_auth_enabled(env: Mapping[str, str]) -> Optional[bool]:
    """Explicit ``MNEMOS_MCP_AUTH_ENABLED``, or None when unset.

    When unset, the MCP edge follows the resolved REST auth setting; status
    cannot know the profile defaults without loading the whole config, so it
    reports "not set" rather than guessing.
    """
    raw = _env(env, ENV_MCP_AUTH_ENABLED)
    if not raw:
        return None
    return raw.lower() in {"1", "true", "yes", "on"}


def _configured_mcp_settings(env: Mapping[str, str]) -> tuple[bool, bool]:
    """Return ``(auth_enabled, token_configured)`` from the real settings.

    Reads the same settings object the MCP edge starts with (environment plus
    optional config.toml, with the profile default applied to
    ``mcp.auth_enabled``) so the status verdict matches what the server
    actually enforces. Only booleans are returned; no value is kept.
    """
    from mnemos.core.config import get_settings

    settings = get_settings()
    mcp = settings.mcp
    token_configured = bool((mcp.token or "").strip() or (mcp.tokens or "").strip())
    return bool(mcp.auth_enabled), token_configured


def connector_url(public_url: str, extra_paths: Sequence[str] = ()) -> str:
    """Return the primary connector URL, ``<public URL>/mcp``.

    ``extra_paths`` is accepted for symmetry with :func:`alias_connector_urls`;
    the canonical path is always ``/mcp``.
    """
    base = public_url.rstrip("/")
    return f"{base}{DEFAULT_MCP_PATH}"


def alias_connector_urls(public_url: str, extra_paths: Sequence[str]) -> list[str]:
    """Return one connector URL per ``MNEMOS_MCP_EXTRA_PATHS`` alias."""
    base = public_url.rstrip("/")
    return [f"{base}{path}" for path in extra_paths]


# ---------------------------------------------------------------------------
# HTTP probing (injectable for tests)
# ---------------------------------------------------------------------------


def _default_fetch(url: str, timeout: float = PROBE_TIMEOUT_SECONDS) -> httpx.Response:
    """GET *url* without following redirects.

    Used only for the local edge and the operator-configured public URL.
    """
    with httpx.Client(timeout=timeout, follow_redirects=False) as client:
        return client.get(url)


def _probe(fetch, url: str) -> tuple[Optional[int], Optional[httpx.Response], str]:
    """Return ``(status_code, response, error)`` for one GET."""
    try:
        response = fetch(url)
    except httpx.RequestError as exc:
        return None, None, type(exc).__name__
    except Exception as exc:  # noqa: BLE001 - status must never crash on a probe
        return None, None, type(exc).__name__
    return int(response.status_code), response, ""


def _json_body(response: Optional[httpx.Response]) -> Optional[dict[str, Any]]:
    if response is None or response.status_code != 200:
        return None
    try:
        body = response.json()
    except ValueError:
        return None
    return body if isinstance(body, dict) else None


def _is_reachable(status: Optional[int]) -> bool:
    """Any HTTP answer means something is listening on the port."""
    return status is not None and status < 500


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------


def _check_local_mcp_edge(port: int, fetch) -> Check:
    url = f"http://127.0.0.1:{port}{HEALTH_PATH}"
    status, _response, error = _probe(fetch, url)
    if _is_reachable(status):
        return Check(
            "local_mcp_edge",
            OK if status == 200 else WARN,
            f"local MCP edge answered on port {port} (HTTP {status})",
            "" if status == 200 else f"Check the MCP edge log; {url} returned HTTP {status}.",
            {"port": port, "url": url},
        )
    detail = f"local MCP edge not reachable on port {port}"
    if error:
        detail += f" ({error})"
    return Check(
        "local_mcp_edge",
        FAIL,
        detail,
        f"Start it with `mnemos serve mcp-http --port {port}` and confirm `curl -fsS {url}` prints ok.",
        {"port": port, "url": url},
    )


def _public_url_usable(public_url: str) -> bool:
    """True when the configured URL is an absolute HTTPS URL."""
    if not public_url:
        return False
    parts = urlsplit(public_url)
    return (parts.scheme or "").lower() == "https" and bool(parts.hostname)


def _check_public_url(public_url: str, source: str, other_source: str = "") -> Check:
    if not public_url:
        detail = "no public URL configured"
        if other_source:
            detail = f"{other_source} is set but is not a usable HTTPS URL"
        return Check(
            "public_url",
            FAIL,
            detail,
            f"Set {ENV_ISSUER} (preferred) or {ENV_PUBLIC_URL} to the tunnel's "
            "public HTTPS URL, then restart the MCP edge.",
            {"source": ""},
        )
    if not _public_url_usable(public_url):
        return Check(
            "public_url",
            FAIL,
            f"{source} is not an https URL",
            f"Point {source} at the tunnel's HTTPS URL (for example https://mnemos.example.com).",
            {"source": source},
        )
    detail = f"public URL comes from {source}"
    if other_source:
        detail += f" (overrides {other_source})"
    return Check(
        "public_url",
        OK,
        detail,
        "",
        {"source": source},
    )


def _check_public_probe(name: str, url: str, fetch) -> tuple[Check, Optional[httpx.Response]]:
    status, response, error = _probe(fetch, url)
    if status is None:
        detail = f"{url} did not answer"
        if error:
            detail += f" ({error})"
        return (
            Check(
                name,
                FAIL,
                detail,
                "The tunnel or reverse proxy is not forwarding to the MCP edge. "
                "Start the tunnel unit (it should carry PartOf=mnemos-api.service "
                "so it follows server restarts) and retry.",
                {"url": url},
            ),
            None,
        )
    if status == 200:
        return Check(name, OK, f"{url} answered HTTP 200", "", {"url": url}), response
    fix = (
        "Check that the tunnel forwards to the MCP edge port, not the REST API, "
        "and that the edge is running the current version."
    )
    if status >= 500:
        fix = (
            "The tunnel reached nothing behind it. Check that the tunnel unit is running "
            "and carries PartOf=mnemos-api.service so it follows server restarts "
            "(not BindsTo=), then confirm the MCP edge answers on loopback."
        )
    return (
        Check(
            name,
            FAIL,
            f"{url} answered HTTP {status}",
            fix,
            {"url": url, "status": status},
        ),
        response,
    )


def _check_issuer_consistency(
    public_url: str, source: str, authorization: Optional[dict], resource: Optional[dict]
) -> Check:
    """Compare the configured URL with the two discovery documents.

    ``MNEMOS_OAUTH_ISSUER`` is normalised to ``<url>/`` inside the service
    (``OAuthService.base_url``). The authorization-server document carries
    that trailing slash, and the protected-resource document's
    ``authorization_servers`` entry carries it too. A client that joins
    issuer and endpoint paths handles the slash, so a trailing-slash-only
    difference is not reported as a mismatch; a host, scheme or path
    difference is.
    """
    if not public_url:
        return Check(
            "issuer_consistency",
            FAIL,
            "cannot compare discovery documents without a configured public URL",
            f"Set {ENV_ISSUER} to the public HTTPS URL and restart the MCP edge.",
        )
    configured = public_url.rstrip("/")
    problems: list[str] = []
    if authorization is not None:
        issuer = str(authorization.get("issuer") or "").rstrip("/")
        if issuer and issuer != configured:
            problems.append(f"authorization-server issuer is {issuer}")
    if resource is not None:
        servers = resource.get("authorization_servers")
        if isinstance(servers, list) and servers:
            listed = str(servers[0] or "").rstrip("/")
            if listed and listed != configured:
                problems.append(f"protected-resource authorization server is {listed}")
    if problems:
        return Check(
            "issuer_consistency",
            FAIL,
            f"{source} does not match the discovery documents: " + "; ".join(problems),
            "Set the issuer to the exact public URL the tunnel serves and restart the "
            "MCP edge so both discovery documents are rebuilt from it.",
        )
    if authorization is None and resource is None:
        return Check(
            "issuer_consistency",
            FAIL,
            "neither discovery document was readable, so the issuer cannot be compared",
            "Fix the public discovery endpoints first (tunnel forwarding to the MCP edge), then retry.",
        )
    compared = [
        name
        for name, document in (
            ("authorization-server", authorization),
            ("protected-resource", resource),
        )
        if document is not None
    ]
    return Check(
        "issuer_consistency",
        OK,
        f"issuer scheme, host and path match the {' and '.join(compared)} document(s)",
    )


def _check_passphrase(env: Mapping[str, str]) -> Check:
    if _env(env, ENV_PASSPHRASE):
        return Check("admin_passphrase", OK, "OAuth admin passphrase is configured")
    return Check(
        "admin_passphrase",
        FAIL,
        "OAuth admin passphrase is not configured",
        f"Set {ENV_PASSPHRASE} in the MCP edge environment and restart it. "
        "This is the value typed on the OAuth consent page; it is not the static bearer token.",
    )


def _check_static_bearer(env: Mapping[str, str]) -> Check:
    enabled = _mcp_auth_enabled(env)
    static = _static_bearer_configured(env)
    if enabled is None and not static:
        try:
            enabled, static = _configured_mcp_settings(env)
        except Exception:  # noqa: BLE001 - settings load must not crash status
            enabled = None
    if enabled is True:
        if static:
            return Check(
                "static_bearer_auth",
                OK,
                "static bearer auth is enabled and a static bearer token is configured",
            )
        return Check(
            "static_bearer_auth",
            WARN,
            "static bearer auth is enabled but no static bearer token is configured (OAuth-only clients still work)",
            f"Set {ENV_MCP_TOKEN} or {ENV_MCP_TOKENS} for header-token clients, "
            "or leave it unset for OAuth-only clients.",
        )
    if enabled is False:
        if static:
            return Check(
                "static_bearer_auth",
                WARN,
                "static bearer auth is disabled; configured static tokens are ignored",
                f"Set {ENV_MCP_AUTH_ENABLED}=true before exposing the edge.",
            )
        return Check(
            "static_bearer_auth",
            WARN,
            "static bearer auth is disabled",
            f"Set {ENV_MCP_AUTH_ENABLED}=true before exposing the edge.",
        )
    if static:
        return Check(
            "static_bearer_auth",
            OK,
            "static bearer token is configured (auth follows the profile default)",
        )
    return Check(
        "static_bearer_auth",
        WARN,
        f"{ENV_MCP_AUTH_ENABLED} is not set and no static bearer token is configured",
        f"Set {ENV_MCP_AUTH_ENABLED}=true on the MCP edge unless it is on a trusted network.",
    )


def collect_status(
    env: Optional[Mapping[str, str]] = None,
    *,
    fetch=None,
) -> StatusReport:
    """Collect the checks behind ``mnemos remote status``.

    ``env`` defaults to the process environment. ``fetch`` is an injectable
    ``url -> httpx.Response`` callable; tests pass a fake to avoid network.
    """
    env_map: Mapping[str, str] = runtime_env_snapshot() if env is None else env
    fetcher = fetch or _default_fetch

    port = mcp_port(env_map)
    public_url, source = configured_public_url(env_map)
    other_source = ""
    if source == ENV_ISSUER and _env(env_map, ENV_PUBLIC_URL):
        other_source = ENV_PUBLIC_URL
    usable = _public_url_usable(public_url)
    extras = extra_mcp_paths(env_map)
    report = StatusReport(
        public_url=public_url if usable else "",
        public_url_source=source,
        connector_url=connector_url(public_url, extras) if usable else "",
        extra_paths=extras,
        mcp_port=port,
    )

    report.checks.append(_check_local_mcp_edge(port, fetcher))
    report.checks.append(_check_public_url(public_url, source, other_source))

    authorization: Optional[dict] = None
    resource: Optional[dict] = None
    if usable:
        base = public_url.rstrip("/")
        health_check, _ = _check_public_probe("public_health", f"{base}{HEALTH_PATH}", fetcher)
        report.checks.append(health_check)
        auth_check, auth_response = _check_public_probe(
            "public_oauth_authorization_server",
            f"{base}{AUTHORIZATION_SERVER_PATH}",
            fetcher,
        )
        report.checks.append(auth_check)
        authorization = _json_body(auth_response)
        resource_check, resource_response = _check_public_probe(
            "public_oauth_protected_resource",
            f"{base}{PROTECTED_RESOURCE_PATH}",
            fetcher,
        )
        report.checks.append(resource_check)
        resource = _json_body(resource_response)
    else:
        report.checks.append(
            Check(
                "public_health",
                FAIL,
                "public URL probe skipped: no HTTPS public URL configured",
                f"Set {ENV_ISSUER} (or {ENV_PUBLIC_URL}) to the tunnel's HTTPS URL.",
            )
        )
        report.checks.append(
            Check(
                "public_oauth_authorization_server",
                FAIL,
                "public URL probe skipped: no HTTPS public URL configured",
                f"Set {ENV_ISSUER} (or {ENV_PUBLIC_URL}) to the tunnel's HTTPS URL.",
            )
        )
        report.checks.append(
            Check(
                "public_oauth_protected_resource",
                FAIL,
                "public URL probe skipped: no HTTPS public URL configured",
                f"Set {ENV_ISSUER} (or {ENV_PUBLIC_URL}) to the tunnel's HTTPS URL.",
            )
        )

    report.checks.append(_check_issuer_consistency(public_url if usable else "", source, authorization, resource))
    report.checks.append(_check_passphrase(env_map))
    report.checks.append(_check_static_bearer(env_map))

    connector = report.connector_url
    if connector:
        detail = f"connector URL: {connector}"
        if extras:
            detail += " (aliases: " + ", ".join(alias_connector_urls(public_url, extras)) + ")"
        report.checks.append(
            Check("connector_url", OK, detail, "", {"alias_urls": alias_connector_urls(public_url, extras)})
        )
    else:
        report.checks.append(
            Check(
                "connector_url",
                FAIL,
                "connector URL unknown until a public URL is configured",
                f"Set {ENV_ISSUER} to the public HTTPS URL; the connector URL is <public URL>{DEFAULT_MCP_PATH}.",
            )
        )
    return report


def render_status(report: StatusReport) -> str:
    """Plain-text rendering of :class:`StatusReport`.

    Each ``fail`` carries its fix on the next line; a ``warn`` is shown with
    its hint if it has one. Exit 0 is reserved for an all-``ok`` report.
    """
    lines: list[str] = []
    width = max((len(check.name) for check in report.checks), default=0)
    for check in report.checks:
        lines.append(f"{check.status:<4}  {check.name:<{width}}  {check.detail}")
        if check.status == FAIL and check.fix:
            lines.append(f"      fix: {check.fix}")
    lines.append("")
    lines.append(f"connector URL: {report.connector_url or '(not configured)'}")
    if report.extra_paths and report.public_url:
        lines.append("alias URLs: " + ", ".join(alias_connector_urls(report.public_url, report.extra_paths)))
    failures = sum(1 for check in report.checks if check.status == FAIL)
    warnings = sum(1 for check in report.checks if check.status == WARN)
    verdict = "ok" if report.ok else f"not ready ({failures} fail, {warnings} warn)"
    lines.append(f"verdict: {verdict}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# connect-info
# ---------------------------------------------------------------------------


def connect_info(client: str, public_url: str = "", extra_paths: Sequence[str] = ()) -> str:
    """Return copy-ready connection steps for *client*.

    Every OAuth flow (``claude-code`` over HTTP, ``claude-ai``, ``chatgpt``,
    ``codex``)
    uses the admin passphrase on the consent page and never the static
    bearer token. Header-token clients (``cursor``, ``generic``) use the
    static bearer token in an ``Authorization`` header.

    *public_url* is required: the steps are only useful against the
    operator's actual tunnelled URL, so an unset URL raises ``ValueError``
    rather than printing steps for a placeholder host.
    """
    client_norm = (client or "").strip().lower()
    if client_norm not in CLIENTS:
        raise ValueError(f"unknown client {client!r}; expected one of: {', '.join(CLIENTS)}")
    if not (public_url or "").strip():
        raise ValueError(
            f"no public URL configured; set {ENV_ISSUER} (preferred) or {ENV_PUBLIC_URL} "
            "to the tunnel's public HTTPS URL, or pass --public-url"
        )

    url = connector_url(public_url, extra_paths)
    aliases = alias_connector_urls(public_url, extra_paths)
    lines: list[str] = []

    if client_norm == "claude-code":
        lines.extend(
            [
                f"Claude Code -> {url}",
                "",
                "1. Register the remote MCP server over HTTP (OAuth 2.1):",
                "",
                f"   claude mcp add --transport http mnemos {url}",
                "",
                "2. Authenticate: Claude Code opens the browser consent page. Enter the",
                "   OAuth admin passphrase (MNEMOS_OAUTH_ADMIN_PASSPHRASE) on that page.",
                "   Do not paste the static bearer token; it is not accepted there.",
                "",
                "3. Verify: run `claude mcp list` and confirm the server is connected.",
            ]
        )
    elif client_norm == "claude-ai":
        lines.extend(
            [
                f"Claude AI custom connector -> {url}",
                "",
                "1. In Claude, open Settings -> Connectors -> Add custom connector.",
                f"2. URL: {url}",
                "3. Leave client ID and client secret empty.",
                "4. Save and connect. On the consent page, enter the OAuth admin",
                "   passphrase (MNEMOS_OAUTH_ADMIN_PASSPHRASE).",
                "5. Never paste the static bearer token here; OAuth clients do not use it.",
            ]
        )
    elif client_norm == "chatgpt":
        lines.extend(
            [
                f"ChatGPT custom connector -> {url}",
                "",
                "1. Enable Developer Mode: ChatGPT -> Settings -> Connectors ->",
                "   Advanced -> Enable Developer Mode.",
                "2. Add a custom connector and paste the URL:",
                f"   {url}",
                "3. Leave client ID and client secret empty (dynamic registration is open).",
                "4. Approve the consent page with the OAuth admin passphrase",
                "   (MNEMOS_OAUTH_ADMIN_PASSPHRASE).",
                "5. Never paste the static bearer token here; OAuth clients do not use it.",
                "",
                "If the connector still fails, see docs/REMOTE_ACCESS.md for the full walkthrough.",
            ]
        )
    elif client_norm == "codex":
        lines.extend(
            [
                f"Codex -> {url}",
                "",
                "1. Register the remote MCP server (OAuth 2.1):",
                "",
                f"   codex mcp add mnemos --url {url}",
                "",
                "2. Sign in: run `codex mcp login mnemos`. Codex opens the browser consent",
                "   page. Enter the OAuth admin passphrase (MNEMOS_OAUTH_ADMIN_PASSPHRASE).",
                "   Do not paste the static bearer token; it is not accepted there.",
                "",
                "3. Verify: run `codex mcp list` and confirm the server is listed.",
            ]
        )
    elif client_norm == "cursor":
        lines.extend(
            [
                f"Cursor -> {url} (header token)",
                "",
                "1. Add the server to ~/.cursor/mcp.json:",
                "",
                "   {",
                '     "mcpServers": {',
                '       "mnemos": {',
                f'         "url": "{url}",',
                '         "headers": {',
                '           "Authorization": "Bearer $MNEMOS_MCP_TOKEN"',
                "         }",
                "       }",
                "     }",
                "   }",
                "",
                "2. Use the static bearer token (MNEMOS_MCP_TOKEN) in the header; Cursor",
                "   sends it on every request.",
                "3. Restart Cursor to reload the MCP server list.",
                "",
                "An OAuth-capable Cursor build can use the same OAuth flow as the other",
                "clients, but the header form is the supported baseline.",
            ]
        )
    else:
        lines.extend(
            [
                f"Generic MCP client -> {url}",
                "",
                "1. Point the client at the URL:",
                f"   {url}",
                "2. If the client supports OAuth 2.1 + PKCE, let it discover the",
                "   authorization server and enter the OAuth admin passphrase",
                "   (MNEMOS_OAUTH_ADMIN_PASSPHRASE) on the consent page.",
                "3. If the client sends a fixed header, use the static bearer token:",
                "   Authorization: Bearer <MNEMOS_MCP_TOKEN>",
                "4. Never put the static bearer token on the consent page.",
            ]
        )

    lines.extend(
        [
            "",
            "Make it remember: connecting gives the agent the tools, instructions make it use them.",
            f"  {MEMORY_HINTS[client_norm]}",
        ]
    )
    if aliases:
        lines.extend(["", "Additional paths configured via MNEMOS_MCP_EXTRA_PATHS:"])
        lines.extend(f"  {alias}" for alias in aliases)
    return "\n".join(lines)
