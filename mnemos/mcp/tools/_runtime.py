"""Shared runtime plumbing for MCP tools."""

from __future__ import annotations

import asyncio
import contextvars
import copy
import re
import urllib.parse
from typing import Any

import httpx

from mnemos.core.auth_context import UserContext
from mnemos.core.config import get_settings

HTTP_TIMEOUT = 30.0
MCP_BULK_CREATE_MAX_ITEMS = 100
MCP_DEFAULT_LIMIT_MAX = 500
MCP_TIMELINE_LIMIT_MAX = 1000
MCP_OFFSET_MAX = 100_000
_MCP_REST_CLIENT: httpx.AsyncClient | None = None
_MCP_REST_CLIENT_LOCK = asyncio.Lock()
_MCP_BACKEND_API_KEY: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "mnemos_mcp_backend_api_key",
    default=None,
)
_MCP_BACKEND_USER_ID: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "mnemos_mcp_backend_user_id",
    default=None,
)
_MCP_BACKEND_ROLE: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "mnemos_mcp_backend_role",
    default=None,
)
_MCP_BACKEND_NAMESPACE: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "mnemos_mcp_backend_namespace",
    default=None,
)


def set_mcp_backend_context(
    *,
    api_key: str | None = None,
    user_id: str | None = None,
    role: str | None = None,
    namespace: str | None = None,
) -> tuple[
    contextvars.Token[str | None],
    contextvars.Token[str | None],
    contextvars.Token[str | None],
    contextvars.Token[str | None],
]:
    """Attach per-client backend attribution for the current MCP session."""
    api_key_token = _MCP_BACKEND_API_KEY.set(api_key)
    user_id_token = _MCP_BACKEND_USER_ID.set(user_id)
    role_token = _MCP_BACKEND_ROLE.set(role)
    namespace_token = _MCP_BACKEND_NAMESPACE.set(namespace)
    return api_key_token, user_id_token, role_token, namespace_token


def reset_mcp_backend_context(
    tokens: tuple[
        contextvars.Token[str | None],
        contextvars.Token[str | None],
        contextvars.Token[str | None],
        contextvars.Token[str | None],
    ],
) -> None:
    """Reset context set by set_mcp_backend_context()."""
    api_key_token, user_id_token, role_token, namespace_token = tokens
    _MCP_BACKEND_API_KEY.reset(api_key_token)
    _MCP_BACKEND_USER_ID.reset(user_id_token)
    _MCP_BACKEND_ROLE.reset(role_token)
    _MCP_BACKEND_NAMESPACE.reset(namespace_token)


def current_mcp_backend_user_id() -> str | None:
    return _MCP_BACKEND_USER_ID.get()


def current_mcp_backend_api_key() -> str | None:
    return _MCP_BACKEND_API_KEY.get()


def current_mcp_backend_role() -> str | None:
    return _MCP_BACKEND_ROLE.get()


def current_mcp_backend_namespace() -> str | None:
    return _MCP_BACKEND_NAMESPACE.get()


def user_from_context() -> UserContext | None:
    """Build the authenticated MCP caller context for the active transport."""
    api_key = _MCP_BACKEND_API_KEY.get()
    user_id = _MCP_BACKEND_USER_ID.get()
    role = _MCP_BACKEND_ROLE.get()
    namespace = _MCP_BACKEND_NAMESPACE.get()
    if not all((user_id, role, namespace)):
        return None
    if not api_key and get_settings().auth.enabled:
        return None
    return UserContext(
        user_id=user_id,
        group_ids=[],
        role=role,
        namespace=namespace,
        authenticated=True,
    )


def _mnemos_base() -> str:
    return get_settings().server.base.rstrip("/")


def _backend_headers() -> dict[str, str]:
    api_key = _MCP_BACKEND_API_KEY.get() or get_settings().server.api_key
    headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
    user_id = _MCP_BACKEND_USER_ID.get()
    if user_id:
        headers["X-MNEMOS-User-Id"] = user_id
    return headers


def _agent_signing_headers(
    *,
    method: str,
    path: str,
    query: str = "",
    body: bytes | None = None,
) -> dict[str, str] | None:
    """Signed ``Agent`` headers for one outbound REST call, or ``None``.

    Returns ``None`` (the caller keeps its bearer-token headers) when the
    feature is off or this bridge has no enrolled id configured. A
    configured id always signs: the merged auth branch verifies it through
    the same persistence path as every other ``Agent`` request.

    The private key is read from the file named by ``MNEMOS_AGENT_KEY_FILE``
    at each call, so rotation is a file replacement, and the material never
    reaches a header, a log line, or an error message.
    """
    from mnemos.agent_identity import signing_context
    from mnemos.agent_identity.keyfile import load_private_key, signed_headers

    settings = get_settings()
    if getattr(settings.auth, "agent_identity_enabled", False) is not True:
        return None
    context = signing_context(settings)
    if context is None:
        return None
    agent_id, audience = context
    try:
        private_key = load_private_key()
    except Exception as exc:
        raise RuntimeError("the agent key file cannot be used for signing") from exc
    try:
        return signed_headers(
            private_key=private_key,
            agent_id=agent_id,
            audience=audience,
            method=method,
            path=path,
            body=body,
            query=query,
        )
    except Exception as exc:
        raise RuntimeError("the outbound request cannot be signed") from exc


def _signed_backend_headers(
    *,
    method: str,
    path: str,
    query: str = "",
    body: bytes | None = None,
) -> dict[str, str]:
    """Bearer headers, replaced by signed ``Agent`` headers when enrolled.

    A signed request stands alone: it carries no bearer credential and no
    user hint, because the signature already binds the enrolled principal.
    """
    signed = _agent_signing_headers(method=method, path=path, query=query, body=body)
    if signed is not None:
        return signed
    return _backend_headers()


async def _get_rest_client() -> httpx.AsyncClient:
    global _MCP_REST_CLIENT
    if _MCP_REST_CLIENT is None or getattr(_MCP_REST_CLIENT, "is_closed", False):
        async with _MCP_REST_CLIENT_LOCK:
            if _MCP_REST_CLIENT is None or getattr(_MCP_REST_CLIENT, "is_closed", False):
                _MCP_REST_CLIENT = httpx.AsyncClient(
                    timeout=httpx.Timeout(HTTP_TIMEOUT, connect=5.0),
                    limits=httpx.Limits(
                        max_connections=100,
                        max_keepalive_connections=50,
                    ),
                )
    return _MCP_REST_CLIENT


async def _close_rest_client() -> None:
    global _MCP_REST_CLIENT
    client = _MCP_REST_CLIENT
    _MCP_REST_CLIENT = None
    if client is not None and not getattr(client, "is_closed", False):
        await client.aclose()


# Whitelist tightened around the actual ID grammar mnemos uses:
#   * canonical memory IDs: ``mem_<digits>_<hex>`` (alphanum + _)
#   * federated memory IDs: ``fed:<peer_name>:<remote_id>`` — the
#     ``:`` separator is part of the documented format in
#     ``mnemos.domain.federation.FEDERATION_ID_PREFIX``
#   * commit hashes / branch names: alphanum + ``_``, ``-``
# Dots are deliberately omitted — they're the path-traversal signal
# (``..``) and no current MNEMOS ID format requires them. If a
# future format does, add ``.`` and a separate ``..`` reject.
_PATH_SEGMENT_PATTERN = re.compile(r"\A[A-Za-z0-9_:-]{1,128}\Z")


_LOOSE_PATH_REJECT_PATTERN = re.compile(r"(?:\.\.)|[\/\\\x00-\x1f\x7f?#]")


def _safe_path_value(value: object, *, label: str = "value", max_length: int = 512) -> str:
    """Validate and encode free-form values before path/filter use."""
    if not isinstance(value, str):
        raise ValueError(f"{label} must be a string, got {type(value).__name__}")
    if not value:
        raise ValueError(f"{label} must be non-empty")
    if len(value) > max_length:
        raise ValueError(f"{label} must be at most {max_length} characters")
    if _LOOSE_PATH_REJECT_PATTERN.search(value):
        raise ValueError(f"{label} contains a path-rewrite character or traversal sequence")
    return urllib.parse.quote(value, safe="")


def _safe_path_segment(value: object, *, label: str = "id") -> str:
    """Validate and encode one path segment before URL interpolation."""
    if not isinstance(value, str):
        raise ValueError(f"{label} must be a string, got {type(value).__name__}")
    if not _PATH_SEGMENT_PATTERN.match(value):
        raise ValueError(f"{label} must be a safe path segment")
    return urllib.parse.quote(value, safe=":")


def _bounded_int(
    value: object,
    *,
    label: str,
    minimum: int,
    maximum: int,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{label} must be an integer, got {type(value).__name__}")
    if value < minimum or value > maximum:
        raise ValueError(f"{label} must be between {minimum} and {maximum}")
    return value


def _bounded_list(
    value: object,
    *,
    label: str,
    max_items: int,
) -> list[Any]:
    if not isinstance(value, list):
        raise ValueError(f"{label} must be a list, got {type(value).__name__}")
    if len(value) > max_items:
        raise ValueError(f"{label} must contain at most {max_items} items")
    return value


def _signed_url(path: str, params: dict[str, Any] | None) -> httpx.URL:
    """The absolute request URL with its query string fixed before signing.

    The signature binds the exact query string the server reads, so the URL
    is built once here: the signed query is the URL's own query, and the
    request sends the same URL without re-encoding it. ``params`` is omitted
    entirely when ``None`` so a query string already present in ``path`` is
    preserved instead of cleared.
    """
    if params is None:
        return httpx.URL(f"{_mnemos_base()}{path}")
    return httpx.URL(f"{_mnemos_base()}{path}", params=params)


async def _rest_get(path: str, params: dict[str, Any] | None = None) -> Any:
    client = await _get_rest_client()
    url = _signed_url(path, params)
    query = url.query.decode("ascii") if isinstance(url.query, bytes) else str(url.query)
    response = await client.get(
        str(url),
        headers=_signed_backend_headers(method="GET", path=url.path, query=query),
    )
    response.raise_for_status()
    return response.json() if response.content else {}


async def _rest_get_text(
    path: str,
    *,
    accept: str,
    params: dict[str, Any] | None = None,
) -> tuple[str, str | None]:
    """GET that requests an alternate ``Accept`` representation
    and returns the raw body text and optional supersession notice.

    Used by MCP tools that proxy the HTTP API's content-negotiation
    paths — notably ``get_memory`` with ``format=prose|dense`` which
    surfaces the same prose/dense narrate output as the HTTP
    ``Accept: text/plain`` / ``Accept: application/x-apollo-dense``
    branches without parsing through JSON.
    """
    client = await _get_rest_client()
    url = _signed_url(path, params)
    query = url.query.decode("ascii") if isinstance(url.query, bytes) else str(url.query)
    headers = _signed_backend_headers(method="GET", path=url.path, query=query)
    headers["Accept"] = accept
    response = await client.get(
        str(url),
        headers=headers,
    )
    response.raise_for_status()
    notice = response.headers.get("X-MNEMOS-Supersession")
    return response.text, urllib.parse.unquote(notice) if notice else None


async def _rest_post(path: str, body: dict[str, Any], method: str = "POST") -> Any:
    import json as _json

    client = await _get_rest_client()
    payload = _json.dumps(body).encode("utf-8")
    url = _signed_url(path, None)
    query = url.query.decode("ascii") if isinstance(url.query, bytes) else str(url.query)
    headers = _signed_backend_headers(method=method, path=url.path, query=query, body=payload)
    headers["Content-Type"] = "application/json"
    if method == "PATCH":
        response = await client.patch(
            str(url),
            content=payload,
            headers=headers,
        )
    else:
        response = await client.post(
            str(url),
            content=payload,
            headers=headers,
        )
    response.raise_for_status()
    return response.json() if response.content else {}


async def _rest_delete(path: str) -> int:
    client = await _get_rest_client()
    url = _signed_url(path, None)
    query = url.query.decode("ascii") if isinstance(url.query, bytes) else str(url.query)
    response = await client.delete(
        str(url),
        headers=_signed_backend_headers(method="DELETE", path=url.path, query=query),
    )
    response.raise_for_status()
    return response.status_code


def _mcp_user_required(user: UserContext | None) -> UserContext:
    """Require the authenticated user context used by HTTP-backed MCP."""
    if user is None or not user.authenticated:
        raise PermissionError("authenticated user required for version tools")
    return user


def _mcp_user_or_system(user: UserContext | None) -> UserContext:
    """Authenticated caller if present, else a local system context.

    The in-process / LAN MCP path (MNEMOS_AUTH_ENABLED off) has no authenticated
    caller. Return a system owner so the consultation audit row still persists
    instead of failing closed (which would reject every consult)."""
    if user is not None and user.authenticated:
        return user
    return UserContext(
        user_id="mcp-system",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=False,
    )


def _mcp_is_root(user: UserContext) -> bool:
    return user.role == "root"


def _get_persistence_backend():
    """Resolve the node's active persistence backend facade for MCP tools.

    Module-level helper (not an import) so tests can patch a single point —
    each tool module re-exports this name and monkeypatches its own binding.
    The backend facade (``mnemos.persistence.base``) owns the transaction
    surface: tools open work through ``backend.transactional()`` and the
    repository ABCs it exposes, never through ``lifecycle._pool``.

    Returns ``None`` when no backend is active (startup race / edge profile
    before ``lifespan`` / shutdown) instead of raising: MCP tools shape a
    ``{"success": False, "error": ...}`` result rather than an HTTP
    framework exception, and this module must stay importable outside a
    running app (stdio transport, tests).
    """
    import mnemos.core.lifecycle as _lc

    return _lc._persistence_backend


async def _mcp_assert_memory_readable(backend: Any, tx: Any, memory_id: str, user: UserContext) -> None:
    """Read-visibility gate for MCP DAG tools, via the persistence ABC.

    ``tx`` is the backend ``Transaction`` from ``backend.transactional()``;
    the call goes through ``MemoryRepository.assert_memory_readable`` so the
    visibility predicate is the same one the REST routes enforce, on every
    backend. The backend is passed in (the facade that owns the transaction)
    rather than re-resolved from global state, so the assert always runs
    against the same backend the tool already resolved.
    """
    await backend.memories.assert_memory_readable(tx, memory_id, user)


def _tool(
    description: str,
    parameters: dict[str, Any],
    required: list[str] | None,
    handler: Any,
) -> dict[str, Any]:
    return {
        "description": description,
        "parameters": parameters,
        "required": required or [],
        "handler": handler,
    }


def _nullable_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Return a JSON Schema that accepts the original value or ``null``.

    MCP clients validate tool arguments against this advertised schema before
    dispatch.  Keep the non-null branch intact so constraints such as enums,
    lengths, and array item schemas are preserved exactly.
    """
    if schema.get("type") == "null" or any(
        isinstance(branch, dict) and branch.get("type") == "null"
        for keyword in ("anyOf", "oneOf")
        for branch in schema.get(keyword, [])
    ):
        return copy.deepcopy(schema)
    return {"anyOf": [copy.deepcopy(schema), {"type": "null"}]}
