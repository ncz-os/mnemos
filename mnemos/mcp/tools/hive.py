"""Hive job tools for the MNEMOS MCP server (opt-in).

Three tools let an authenticated MCP client work with a GRAEAE Hive bus:

* ``hive_job_list``   -- list jobs (status / project / repo filters).
* ``hive_job_get``    -- read one job by its FULL id.
* ``hive_job_create`` -- submit a job (root MCP role only).

They are off by default. A deployment turns them on with
``MNEMOS_MCP_HIVE_TOOLS=1`` and points them at a bus with
``MNEMOS_HIVE_URL``. Nothing else changes for deployments that leave the
flag unset: the tools are not listed and cannot be called.

The tools ride on the MCP transport's own authentication (bearer token or
OAuth in ``mnemos/mcp/http.py``), so on a public endpoint they are behind
the same login as every other tool. Submission adds its own limits on top,
because a submitted job runs on worker hosts:

* the caller must hold the ``root`` MCP role;
* the repo must be on ``MNEMOS_MCP_HIVE_REPOS`` (comma list; ``*`` allows
  any well-formed repo name; empty means submission is disabled);
* the job kind must be on ``MNEMOS_MCP_HIVE_KINDS``
  (default ``build:zeroclaw,build:codex``);
* ``head_branch`` and ``base_branch`` are required; the branch is never
  created here (the worker creates it);
* a host pin needs a ``pin_reason``;
* priority is capped at ``MNEMOS_MCP_HIVE_MAX_PRIORITY`` (default 50; the
  bus runs higher priorities first), so a remote caller cannot jump the
  queue;
* the description is capped at 64 KB, and the standard job brief footer
  plus the submitting MCP principal are appended server-side.

The bus accepts a submission only from a registered, active orchestrator
agent. The tool registers one agent (runtime ``mnemos``) with a stable
``instance`` id, so repeated registrations replace the same row instead of
minting new ones, and uses its URN as both ``submitter_urn`` and
``X-Hive-Actor``.

Environment:
  MNEMOS_MCP_HIVE_TOOLS         enable the tools (1/true/yes/on)
  MNEMOS_HIVE_URL               bus base URL (falls back to HIVE_URL)
  MNEMOS_HIVE_TOKEN             optional X-Hive-Token (bus shared secret)
  MNEMOS_HIVE_TIMEOUT           request timeout in seconds (default 15)
  MNEMOS_MCP_HIVE_REPOS         repos a submission may target (* = any)
  MNEMOS_MCP_HIVE_KINDS         job kinds a submission may use
  MNEMOS_MCP_HIVE_MAX_PRIORITY  highest priority a submission may set
  MNEMOS_MCP_HIVE_AGENT_HOST    host recorded on the bus agent row
  MNEMOS_MCP_HIVE_BRIEF_RULES   job rules appended to every description
"""

from __future__ import annotations

import asyncio
import json
import re
import socket
from typing import Any
from urllib.parse import quote

import httpx

from mnemos.core.auth_context import UserContext
from mnemos.core.config import (
    mcp_hive_agent_host_env,
    mcp_hive_brief_rules_env,
    mcp_hive_max_priority_env,
    mcp_hive_csv_env,
    mcp_hive_timeout_env,
    mcp_hive_token_env,
    mcp_hive_tool_url_env,
    mcp_hive_tools_env,
)
from mnemos.core.safe_http import (
    PROVIDER_POLICY,
    OutboundResponseTooLarge,
    make_provider_client,
    max_response_bytes_from_settings,
    read_bounded_body,
)

from ._runtime import _mcp_is_root, _mcp_user_required, _tool

_TRUE = {"1", "true", "yes", "on"}

#: Full Hive job id (UUID text form). Prefixes are refused on purpose: a
#: prefix can match a different job.
_JOB_ID_RE = re.compile(r"\A(?:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|job-[0-9a-f]{32})\Z")
_REPO_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,99}\Z")
_BRANCH_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._/-]{0,199}\Z")
_NAME_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._:@/-]{0,127}\Z")
_IDEMPOTENCY_KEY_RE = re.compile(r"\A[A-Za-z0-9._:@-]{1,200}\Z")
_STATUS_RE = re.compile(r"\A[a-z_-]{1,32}\Z")
_MEM_ID_RE = re.compile(r"\Amem_[A-Za-z0-9_]{1,64}\Z")
_COMPLEXITY = ("light", "standard", "heavy", "critical")

DESCRIPTION_MAX_BYTES = 64 * 1024
LIST_DEFAULT_LIMIT = 50
LIST_MAX_LIMIT = 500
#: Rows the bus is asked for when a client-side filter (project, repo, id)
#: applies, so the filter sees more than the first page.
FILTER_SCAN_LIMIT = 1000
LIST_DESCRIPTION_CHARS = 2000
DEFAULT_KINDS = ("build:zeroclaw", "build:codex")
DEFAULT_MAX_PRIORITY = 50
AGENT_INSTANCE = "mnemos-mcp-hive"

#: Appended to every submitted description. Workers read it as part of the
#: brief; keep it short and neutral.
_DEFAULT_FOOTER_RULES = (
    "Job rules: work only in this job's workspace; do not touch existing clones or build dirs. "
    "Push only to the internal source-of-truth forge. No GitHub or GitLab pushes, PRs or comments. "
    "Get a structured zoder APPROVE from a reviewer outside the author's model family. "
    "The orchestrator merges; do not merge."
)


#: Plain-text/HTML error previews are capped so a verbose 4xx/5xx body
#: cannot bloat the MCP result.
_ERROR_DETAIL_MAX_CHARS = 500


def brief_footer() -> str:
    """Rules appended to every submitted description (MNEMOS_MCP_HIVE_BRIEF_RULES overrides)."""
    rules = mcp_hive_brief_rules_env().strip() or _DEFAULT_FOOTER_RULES
    return "\n\n---\n" + rules[:4000]


#: Default eligible worker kind for each submittable job kind.
_ELIGIBLE_FOR_KIND = {
    "build:zeroclaw": ["zeroclaw"],
    "build:codex": ["codex"],
}

_CLIENT: httpx.AsyncClient | None = None
_CLIENT_LOCK = asyncio.Lock()
_AGENT_LOCK = asyncio.Lock()


class HiveToolError(RuntimeError):
    """A Hive tool call failed; the message is returned to the MCP client."""


def hive_tools_enabled() -> bool:
    return mcp_hive_tools_env().strip().lower() in _TRUE


def hive_url() -> str:
    raw = mcp_hive_tool_url_env().strip()
    return raw.rstrip("/")


def _csv_env(name: str, default: tuple[str, ...] = ()) -> tuple[str, ...]:
    raw = mcp_hive_csv_env(name)
    if raw is None:
        return default
    return tuple(part.strip() for part in raw.split(",") if part.strip())


def allowed_repos() -> tuple[str, ...]:
    return _csv_env("MNEMOS_MCP_HIVE_REPOS")


def allowed_kinds() -> tuple[str, ...]:
    return _csv_env("MNEMOS_MCP_HIVE_KINDS", DEFAULT_KINDS)


def max_priority() -> int:
    raw = mcp_hive_max_priority_env().strip()
    try:
        return int(raw) if raw else DEFAULT_MAX_PRIORITY
    except ValueError:
        return DEFAULT_MAX_PRIORITY


def _timeout() -> float:
    try:
        value = float(mcp_hive_timeout_env())
    except ValueError:
        return 15.0
    return value if value > 0 else 15.0


def _agent_host() -> str:
    host = mcp_hive_agent_host_env().strip()
    return host or socket.gethostname().split(".")[0] or "mnemos"


async def _client() -> httpx.AsyncClient:
    global _CLIENT
    if _CLIENT is None or _CLIENT.is_closed:
        async with _CLIENT_LOCK:
            if _CLIENT is None or _CLIENT.is_closed:
                # The Hive bus URL is operator configuration
                # (MNEMOS_HIVE_URL), so it goes through the shared
                # provider-policy factory.
                _CLIENT = make_provider_client(
                    timeout=httpx.Timeout(_timeout(), connect=5.0),
                )
    return _CLIENT


async def close_client() -> None:
    """Detach and close the shared bus client; the HTTP lifespan calls this on shutdown."""
    global _CLIENT
    async with _CLIENT_LOCK:
        client, _CLIENT = _CLIENT, None
    if client is not None and not client.is_closed:
        await client.aclose()


async def _hive(
    method: str,
    path: str,
    *,
    actor: str | None = None,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
) -> tuple[int, Any]:
    """Call the bus. Returns ``(status, body)``; raises on transport errors.

    ``body`` is the parsed JSON document for a success response (``None``
    when it is not valid JSON), and a capped plain-text preview for a 4xx
    or 5xx response so error callers keep what the bus said. The response
    is streamed through the bounded reader, so an oversized body raises
    ``HiveToolError`` instead of being buffered or swallowed."""
    base = hive_url()
    if not base:
        raise HiveToolError("Hive tools are not configured (MNEMOS_HIVE_URL is not set)")
    headers: dict[str, str] = {}
    token = mcp_hive_token_env().strip()
    if token:
        headers["X-Hive-Token"] = token
    if actor:
        headers["X-Hive-Actor"] = actor
    client = await _client()
    limit = PROVIDER_POLICY.body_limit(max_response_bytes_from_settings("mcp_hive", 16 * 1024 * 1024))
    request = client.build_request(method, f"{base}{path}", headers=headers, params=params, json=json_body)
    try:
        response = await client.send(request, stream=True)
    except httpx.HTTPError as exc:
        raise HiveToolError(f"Hive bus unreachable: {type(exc).__name__}") from exc
    try:
        try:
            raw = await read_bounded_body(response, limit)
        except OutboundResponseTooLarge as exc:
            raise HiveToolError(f"Hive bus response too large: {exc}") from exc
        except httpx.HTTPError as exc:
            raise HiveToolError(f"Hive bus read error: {type(exc).__name__}") from exc
        status = response.status_code
    finally:
        await response.aclose()
    if status >= 400:
        return status, _error_detail(raw)
    try:
        return status, json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return status, None


def _error_detail(raw: bytes) -> str:
    """A capped plain-text/JSON preview of a 4xx/5xx error response body."""
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        return ""
    try:
        parsed = json.loads(text)
    except ValueError:
        return text[:_ERROR_DETAIL_MAX_CHARS]
    detail = parsed.get("detail") if isinstance(parsed, dict) else None
    return str(detail if detail is not None else parsed)[:_ERROR_DETAIL_MAX_CHARS]


def _bus_error(status: int, body: Any) -> dict[str, Any]:
    detail = body.get("detail") if isinstance(body, dict) else body
    text = str(detail if detail is not None else "")[:_ERROR_DETAIL_MAX_CHARS]
    return {"success": False, "error": f"Hive bus returned HTTP {status}", "detail": text}


def _require_enabled() -> None:
    if not hive_tools_enabled():
        raise HiveToolError("Hive tools are disabled on this server")


def _bounded_limit(limit: Any) -> int:
    try:
        value = int(limit)
    except (TypeError, ValueError):
        raise ValueError("limit must be an integer") from None
    return max(1, min(value, LIST_MAX_LIMIT))


def _summarize(job: dict[str, Any], *, include_result: bool) -> dict[str, Any]:
    row = dict(job)
    desc = row.get("description")
    if isinstance(desc, str) and len(desc) > LIST_DESCRIPTION_CHARS:
        row["description"] = desc[:LIST_DESCRIPTION_CHARS] + "... [truncated]"
    if not include_result:
        row.pop("result", None)
    return row


async def _list_rows(*, status: str | None, limit: int, include_result: bool) -> tuple[int, Any]:
    params: dict[str, Any] = {"limit": limit, "include_result": str(include_result).lower()}
    if not include_result:
        params["view"] = "compact"
    if status:
        params["status"] = status
    return await _hive("GET", "/v1/jobs", params=params)


async def tool_hive_job_list(
    status: str | None = None,
    project: str | None = None,
    repo: str | None = None,
    limit: int = LIST_DEFAULT_LIMIT,
    include_result: bool = False,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """List Hive jobs, newest first."""
    _mcp_user_required(user)
    try:
        _require_enabled()
        limit = _bounded_limit(limit)
        if status is not None and not _STATUS_RE.match(str(status)):
            raise ValueError("invalid status")
        for value, label in ((project, "project"), (repo, "repo")):
            if value is not None and not _REPO_RE.match(str(value)):
                raise ValueError(f"invalid {label}")
        filtering = bool(project or repo)
        fetch = FILTER_SCAN_LIMIT if filtering else limit
        code, body = await _list_rows(status=status, limit=fetch, include_result=bool(include_result))
        if code >= 400:
            return _bus_error(code, body)
        jobs = body.get("jobs", []) if isinstance(body, dict) else []
        if project:
            jobs = [j for j in jobs if j.get("project") == project]
        if repo:
            jobs = [j for j in jobs if j.get("repo") == repo]
        jobs = jobs[:limit]
        return {
            "success": True,
            "count": len(jobs),
            "jobs": [_summarize(j, include_result=bool(include_result)) for j in jobs],
        }
    except (HiveToolError, ValueError) as exc:
        return {"success": False, "error": str(exc)}


async def tool_hive_job_get(
    job_id: str,
    include_result: bool = True,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Read one Hive job by its full id."""
    _mcp_user_required(user)
    try:
        _require_enabled()
        job_id = str(job_id or "").strip().lower()
        if not _JOB_ID_RE.match(job_id):
            raise ValueError("job_id must be a full Hive job id")
        # One exact read by full id. The returned id is checked again so a
        # bus that ever resolved prefixes could not hand back another job.
        code, body = await _hive("GET", f"/v1/jobs/{quote(job_id, safe='')}")
        if code == 404:
            return {"success": False, "error": "job not found"}
        if code >= 400:
            return _bus_error(code, body)
        match = (body.get("job") or body) if isinstance(body, dict) else None
        if not isinstance(match, dict) or match.get("id") != job_id:
            return {"success": False, "error": "job not found"}
        job = dict(match)
        if not include_result:
            job.pop("result", None)
        return {"success": True, "job": job}
    except (HiveToolError, ValueError) as exc:
        return {"success": False, "error": str(exc)}


async def _register_agent() -> str:
    # Registered on every submission: the bus replaces the row for this
    # (host, kind, instance), and a fresh registration keeps the agent active.
    async with _AGENT_LOCK:
        code, body = await _hive(
            "POST",
            "/v1/agents/register",
            json_body={
                "runtime": "mnemos",
                "kind": "mnemos",
                "host": _agent_host(),
                "instance": AGENT_INSTANCE,
                "autonomy_level": "confirm-risky",
                "capabilities": ["orchestrate", "orchestrator"],
                "metadata": {"name": "mnemos-mcp", "purpose": "MCP hive_job_create submitter"},
            },
        )
        if code >= 400:
            raise HiveToolError(f"Hive agent registration failed (HTTP {code})")
        if not isinstance(body, dict):
            raise HiveToolError("Hive agent registration response is not an object")
        raw_urn = body.get("urn")
        if not isinstance(raw_urn, str):
            raise HiveToolError("Hive agent registration response has an invalid URN")
        urn = raw_urn.strip()
        if not urn or len(urn) > 256 or any(ord(char) < 33 or ord(char) > 126 for char in urn):
            raise HiveToolError("Hive agent registration response has an invalid URN")
        return urn


def _clean_list(value: Any, *, label: str, pattern: re.Pattern[str], max_items: int = 16) -> list[str] | None:
    if value is None:
        return None
    if not isinstance(value, list) or len(value) > max_items:
        raise ValueError(f"{label} must be a list of at most {max_items} items")
    out: list[str] = []
    for item in value:
        text = str(item).strip()
        if not pattern.match(text):
            raise ValueError(f"invalid {label} entry")
        out.append(text)
    return out


def _principal_label(user: UserContext) -> str:
    label = str(user.user_id or "unknown")
    return re.sub(r"[^A-Za-z0-9._:@-]", "_", label)[:128]


async def tool_hive_job_create(
    repo: str,
    head_branch: str,
    base_branch: str,
    description: str,
    kind: str = "build:zeroclaw",
    project: str | None = None,
    preferred_models: list[str] | None = None,
    eligible_kinds: list[str] | None = None,
    eligible_hosts: list[str] | None = None,
    pin_reason: str | None = None,
    priority: int = DEFAULT_MAX_PRIORITY,
    depends_on: list[str] | None = None,
    mnemos_refs: list[str] | None = None,
    complexity_tier: str | None = None,
    idempotency_key: str | None = None,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Submit a Hive job. Root MCP role only."""
    caller = _mcp_user_required(user)
    if not _mcp_is_root(caller):
        raise PermissionError("root role required for hive_job_create")
    try:
        _require_enabled()
        repos = allowed_repos()
        if not repos:
            raise HiveToolError("Hive job submission is disabled on this server (no repos allowed)")
        repo = str(repo or "").strip()
        if not _REPO_RE.match(repo):
            raise ValueError("invalid repo")
        if "*" not in repos and repo not in repos:
            raise HiveToolError(f"repo {repo!r} is not allowed for submission; allowed: {', '.join(repos)}")
        kind = str(kind or "").strip()
        if kind not in allowed_kinds():
            raise HiveToolError(f"kind {kind!r} is not allowed; allowed: {', '.join(allowed_kinds())}")
        for value, label in ((head_branch, "head_branch"), (base_branch, "base_branch")):
            if not isinstance(value, str) or not _BRANCH_RE.match(value) or ".." in value:
                raise ValueError(f"invalid {label}")
        if head_branch == base_branch:
            raise ValueError("head_branch must differ from base_branch")
        if not isinstance(description, str) or not description.strip():
            raise ValueError("description is required")
        if len(description.encode("utf-8")) > DESCRIPTION_MAX_BYTES:
            raise ValueError("description exceeds 64 KB")
        hosts = _clean_list(eligible_hosts, label="eligible_hosts", pattern=_NAME_RE)
        if hosts and not (pin_reason or "").strip():
            raise ValueError("eligible_hosts requires a pin_reason")
        kinds = _clean_list(eligible_kinds, label="eligible_kinds", pattern=_NAME_RE)
        if not kinds:
            kinds = list(_ELIGIBLE_FOR_KIND.get(kind, [])) or None
        models = _clean_list(preferred_models, label="preferred_models", pattern=_NAME_RE)
        deps = _clean_list(depends_on, label="depends_on", pattern=_JOB_ID_RE, max_items=32)
        refs = _clean_list(mnemos_refs, label="mnemos_refs", pattern=_MEM_ID_RE, max_items=32)
        if complexity_tier is not None and complexity_tier not in _COMPLEXITY:
            raise ValueError("invalid complexity_tier")
        idempotency_value = str(idempotency_key).strip() if idempotency_key is not None else ""
        if idempotency_value and not _IDEMPOTENCY_KEY_RE.fullmatch(idempotency_value):
            raise ValueError("invalid idempotency_key")
        if project is not None and not _REPO_RE.match(str(project)):
            raise ValueError("invalid project")
        try:
            prio = int(priority)
        except (TypeError, ValueError):
            raise ValueError("priority must be an integer") from None
        prio = max(0, min(prio, max_priority()))

        full_description = (
            description.rstrip() + brief_footer() + f"\nSubmitted via MNEMOS MCP by {_principal_label(caller)}."
        )
        urn = await _register_agent()
        job: dict[str, Any] = {
            "submitter_urn": urn,
            "kind": kind,
            "description": full_description,
            "repo": repo,
            "project": project or repo,
            "head_branch": head_branch,
            "base_branch": base_branch,
            "priority": prio,
        }
        optional = {
            "eligible_kinds": kinds,
            "eligible_hosts": hosts,
            "pin_reason": (pin_reason or "").strip() or None,
            "preferred_models": models,
            "depends_on": deps,
            "mnemos_refs": refs,
            "complexity_tier": complexity_tier,
            "idempotency_key": idempotency_value or None,
        }
        job.update({k: v for k, v in optional.items() if v})
        code, body = await _hive("POST", "/v1/jobs", actor=urn, json_body=job)
        if code in (401, 403):
            # The agent row may have gone stale between calls; register once more.
            urn = await _register_agent()
            job["submitter_urn"] = urn
            code, body = await _hive("POST", "/v1/jobs", actor=urn, json_body=job)
        if code >= 400:
            return _bus_error(code, body)
        created = body if isinstance(body, dict) else {}
        return {
            "success": True,
            "job_id": created.get("id"),
            "already_existed": bool(created.get("already")),
            "warnings": created.get("warnings") or [],
            "notices": created.get("notices") or [],
            "submitter_urn": urn,
        }
    except (HiveToolError, ValueError) as exc:
        return {"success": False, "error": str(exc)}


_STR = {"type": "string"}
_STR_LIST = {"type": "array", "items": {"type": "string"}}

TOOLS: dict[str, dict[str, Any]] = {
    "hive_job_list": _tool(
        "List Hive jobs, newest first. Filters: status (queued, claimed, running, needs-review, done, "
        "failed, cancelled, ...), project, repo. Results omit job output unless include_result is true.",
        {
            "status": {**_STR, "description": "Job status filter."},
            "project": {**_STR, "description": "Project filter (exact)."},
            "repo": {**_STR, "description": "Repo filter (exact)."},
            "limit": {"type": "integer", "minimum": 1, "maximum": LIST_MAX_LIMIT, "default": LIST_DEFAULT_LIMIT},
            "include_result": {"type": "boolean", "default": False},
        },
        None,
        tool_hive_job_list,
    ),
    "hive_job_get": _tool(
        "Read one Hive job by its FULL id (prefixes are refused). Includes the result "
        "(branch, review, failure reason) unless include_result is false.",
        {
            "job_id": {**_STR, "description": "Full job id, e.g. 01a28719-0000-7000-8000-000000000000."},
            "include_result": {"type": "boolean", "default": True},
        },
        ["job_id"],
        tool_hive_job_get,
    ),
    "hive_job_create": _tool(
        "Submit a Hive job (root role only). The repo must be on the server's allow list; "
        "head_branch must not exist yet (the worker creates it from base_branch). The server "
        "appends the standard job rules to the description and caps priority.",
        {
            "repo": {**_STR, "description": "Repo name on the internal forge (must be allowed)."},
            "head_branch": {**_STR, "description": "New branch the worker creates and pushes."},
            "base_branch": {**_STR, "description": "Branch the work starts from and merges into."},
            "description": {**_STR, "description": "Job brief (max 64 KB)."},
            "kind": {**_STR, "default": "build:zeroclaw", "description": "Job kind (allowed kinds only)."},
            "project": {**_STR, "description": "Project tag; defaults to repo."},
            "preferred_models": {**_STR_LIST, "description": "Ranked model preference."},
            "eligible_kinds": {**_STR_LIST, "description": "Worker kinds; defaults from kind."},
            "eligible_hosts": {**_STR_LIST, "description": "Host pin (hardware only); needs pin_reason."},
            "pin_reason": {**_STR, "description": "Why eligible_hosts is set."},
            "priority": {"type": "integer", "minimum": 0, "description": "Higher runs first; capped server-side."},
            "depends_on": {**_STR_LIST, "description": "Full job ids that must finish first."},
            "mnemos_refs": {**_STR_LIST, "description": "MNEMOS memory ids for context."},
            "complexity_tier": {"type": "string", "enum": list(_COMPLEXITY)},
            "idempotency_key": {**_STR, "description": "Optional key to force a distinct job."},
        },
        ["repo", "head_branch", "base_branch", "description"],
        tool_hive_job_create,
    ),
}
