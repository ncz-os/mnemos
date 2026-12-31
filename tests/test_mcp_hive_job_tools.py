"""Opt-in Hive job tools on the MNEMOS MCP server (hive_job_list/get/create)."""

from __future__ import annotations

import asyncio
import importlib
import inspect
import json

import httpx
import pytest

from mnemos.core.auth_context import UserContext
from mnemos.mcp.tools import hive

JOB_A = "01a28719-0000-7000-8000-00000000000a"
JOB_B = "01a28719-0000-7000-8000-00000000000b"
URN = "urn:agent:mnemos:host-a:11111111-2222-3333-4444-555555555555"


def _user(role: str = "root") -> UserContext:
    return UserContext(user_id="oauth-admin", group_ids=[], role=role, namespace="default", authenticated=True)


class _Bus:
    """Minimal fake of the Hive bus routes the tools use."""

    def __init__(self) -> None:
        self.calls: list[httpx.Request] = []
        self.jobs = [
            {
                "id": JOB_B,
                "status": "queued",
                "project": "mnemos",
                "repo": "mnemos",
                "description": "b" * 5000,
                "result": {"branch": "x"},
            },
            {
                "id": JOB_A,
                "status": "done",
                "project": "riskyeats",
                "repo": "riskyeats",
                "description": "a",
                "result": {"branch": "y"},
            },
        ]
        self.submit_status = 200
        self.register_count = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        path = request.url.path
        if request.method == "GET" and path == "/v1/jobs":
            return httpx.Response(200, json={"count": len(self.jobs), "total": len(self.jobs), "jobs": self.jobs})
        if request.method == "GET" and path.startswith("/v1/jobs/"):
            wanted = path.rsplit("/", 1)[-1]
            for job in self.jobs:
                if job["id"] == wanted:
                    return httpx.Response(200, json=job)
            return httpx.Response(404, json={"detail": "not found"})
        if request.method == "POST" and path == "/v1/agents/register":
            self.register_count += 1
            return httpx.Response(200, json={"urn": URN})
        if request.method == "POST" and path == "/v1/jobs":
            if self.submit_status != 200:
                status, self.submit_status = self.submit_status, 200
                return httpx.Response(status, json={"detail": "agent is not active"})
            return httpx.Response(200, json={"id": JOB_A, "warnings": [], "notices": []})
        return httpx.Response(500)


@pytest.fixture
def bus(monkeypatch):
    fake = _Bus()
    monkeypatch.setenv("MNEMOS_MCP_HIVE_TOOLS", "1")
    monkeypatch.setenv("MNEMOS_HIVE_URL", "http://bus.invalid:5005")
    monkeypatch.setenv("MNEMOS_MCP_HIVE_REPOS", "mnemos,riskyeats")
    monkeypatch.delenv("MNEMOS_HIVE_TOKEN", raising=False)
    monkeypatch.delenv("MNEMOS_MCP_HIVE_KINDS", raising=False)
    monkeypatch.delenv("MNEMOS_MCP_HIVE_MAX_PRIORITY", raising=False)
    monkeypatch.setattr(hive, "_CLIENT", httpx.AsyncClient(transport=httpx.MockTransport(fake)))
    return fake


def _run(coro):
    return asyncio.run(coro)


class _CountingStream:
    """Wraps a MockTransport and counts body-stream reads."""

    def __init__(self, transport: httpx.MockTransport) -> None:
        self._transport = transport
        self.reads = 0

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = await self._transport.handle_async_request(request)
        inner = response.stream
        outer = self

        class _CountedStream(httpx.AsyncByteStream):
            def __init__(self) -> None:
                self.is_reusable = False

            async def __aiter__(self):
                async for chunk in inner:
                    outer.reads += 1
                    yield chunk

            async def aclose(self) -> None:
                await inner.aclose()

        response.stream = _CountedStream()
        return response


def _create(**overrides):
    args = {
        "repo": "mnemos",
        "head_branch": "hv/cloud-test-20261218",
        "base_branch": "master",
        "description": "Fix the thing.",
        "user": _user(),
    }
    args.update(overrides)
    return _run(hive.tool_hive_job_create(**args))


def _submitted(bus: _Bus) -> dict:
    posts = [c for c in bus.calls if c.method == "POST" and c.url.path == "/v1/jobs"]
    return json.loads(posts[-1].content)


# --- registry -------------------------------------------------------------


def test_tools_not_listed_by_default(monkeypatch):
    # Take the module from sys.modules: a test that snapshots and restores
    # sys.modules can leave the package attribute on a different object, and
    # reload() refuses a module that is not the sys.modules entry.
    tools = importlib.import_module("mnemos.mcp.tools")

    monkeypatch.delenv("MNEMOS_MCP_HIVE_TOOLS", raising=False)
    reloaded = importlib.reload(tools)
    try:
        assert not {"hive_job_list", "hive_job_get", "hive_job_create"} & set(reloaded.TOOL_REGISTRY)
    finally:
        importlib.reload(tools)


def test_tools_listed_when_enabled(monkeypatch):
    # Take the module from sys.modules: a test that snapshots and restores
    # sys.modules can leave the package attribute on a different object, and
    # reload() refuses a module that is not the sys.modules entry.
    tools = importlib.import_module("mnemos.mcp.tools")

    monkeypatch.setenv("MNEMOS_MCP_HIVE_TOOLS", "1")
    reloaded = importlib.reload(tools)
    try:
        assert {"hive_job_list", "hive_job_get", "hive_job_create"} <= set(reloaded.TOOL_REGISTRY)
        assert "hive_job_create" in reloaded._WRITE_TOOLS
    finally:
        monkeypatch.delenv("MNEMOS_MCP_HIVE_TOOLS", raising=False)
        importlib.reload(tools)


def test_disabled_flag_refuses_direct_calls(bus, monkeypatch):
    monkeypatch.delenv("MNEMOS_MCP_HIVE_TOOLS", raising=False)
    out = _run(hive.tool_hive_job_list(user=_user()))
    assert out["success"] is False and "disabled" in out["error"]
    assert bus.calls == []


def test_unauthenticated_caller_refused(bus):
    with pytest.raises(PermissionError):
        _run(hive.tool_hive_job_list(user=None))


# --- list / get -----------------------------------------------------------


def test_list_filters_and_trims(bus):
    out = _run(hive.tool_hive_job_list(project="mnemos", user=_user("user")))
    assert out["success"] is True
    assert [j["id"] for j in out["jobs"]] == [JOB_B]
    job = out["jobs"][0]
    assert "result" not in job
    assert job["description"].endswith("[truncated]")
    params = bus.calls[0].url.params
    assert params["view"] == "compact" and params["limit"] == str(hive.FILTER_SCAN_LIMIT)


def test_list_limit_clamped(bus):
    _run(hive.tool_hive_job_list(limit=100000, user=_user("user")))
    assert bus.calls[0].url.params["limit"] == str(hive.LIST_MAX_LIMIT)


def test_list_rejects_bad_status(bus):
    out = _run(hive.tool_hive_job_list(status="queued;drop", user=_user()))
    assert out["success"] is False


def test_get_by_full_id(bus):
    out = _run(hive.tool_hive_job_get(job_id=JOB_A, user=_user("user")))
    assert out["success"] is True and out["job"]["result"] == {"branch": "y"}
    assert [c.url.path for c in bus.calls] == [f"/v1/jobs/{JOB_A}"]


def test_get_refuses_prefix(bus):
    out = _run(hive.tool_hive_job_get(job_id="01a28719", user=_user()))
    assert out["success"] is False
    assert bus.calls == []


def test_get_unknown_id_not_found(bus):
    out = _run(hive.tool_hive_job_get(job_id="01a28719-0000-7000-8000-0000000000ff", user=_user()))
    assert out == {"success": False, "error": "job not found"}
    assert bus.calls[-1].url.path == "/v1/jobs/01a28719-0000-7000-8000-0000000000ff"


# --- create ---------------------------------------------------------------


def test_create_requires_root(bus):
    with pytest.raises(PermissionError):
        _create(user=_user("user"))
    assert bus.calls == []


def test_create_disabled_without_repo_allowlist(bus, monkeypatch):
    monkeypatch.setenv("MNEMOS_MCP_HIVE_REPOS", "")
    out = _create()
    assert out["success"] is False and "disabled" in out["error"]
    assert bus.calls == []


def test_create_rejects_repo_off_allowlist(bus):
    out = _create(repo="other-repo")
    assert out["success"] is False and "not allowed" in out["error"]
    assert bus.calls == []


def test_create_rejects_kind_off_allowlist(bus):
    out = _create(kind="admin:purge")
    assert out["success"] is False and "not allowed" in out["error"]


def test_create_requires_pin_reason_for_hosts(bus):
    out = _create(eligible_hosts=["builder-a"])
    assert out["success"] is False


def test_create_rejects_oversize_description(bus):
    out = _create(description="x" * (hive.DESCRIPTION_MAX_BYTES + 1))
    assert out["success"] is False


def test_create_rejects_same_branch_and_traversal(bus):
    out = _create(head_branch="master")
    assert out["success"] is False
    out = _create(head_branch="hv/../x")
    assert out["success"] is False


def test_create_body_footer_actor_and_priority_cap(bus):
    out = _create(priority=999, preferred_models=["MiniMax-M3.1-Flash"])
    assert out["success"] is True and out["job_id"] == JOB_A
    body = _submitted(bus)
    assert body["submitter_urn"] == URN
    assert body["priority"] == hive.DEFAULT_MAX_PRIORITY
    assert body["eligible_kinds"] == ["zeroclaw"]
    assert body["project"] == "mnemos"
    assert "No GitHub or GitLab pushes" in body["description"]
    assert body["description"].endswith("Submitted via MNEMOS MCP by oauth-admin.")
    post = [c for c in bus.calls if c.url.path == "/v1/jobs" and c.method == "POST"][-1]
    assert post.headers["X-Hive-Actor"] == URN
    assert "X-Hive-Token" not in post.headers


def test_create_codex_kind_defaults_eligible_kind(bus):
    _create(kind="build:codex")
    assert _submitted(bus)["eligible_kinds"] == ["codex"]


def test_create_sends_shared_secret_when_set(bus, monkeypatch):
    monkeypatch.setenv("MNEMOS_HIVE_TOKEN", "test-shared-secret")
    _create()
    post = [c for c in bus.calls if c.url.path == "/v1/jobs" and c.method == "POST"][-1]
    assert post.headers["X-Hive-Token"] == "test-shared-secret"


def test_create_reregisters_once_on_inactive_agent(bus):
    bus.submit_status = 403
    out = _create()
    assert out["success"] is True
    assert bus.register_count == 2


def test_create_reports_bus_error(bus):
    bus.submit_status = 422
    out = _create()
    assert out == {"success": False, "error": "Hive bus returned HTTP 422", "detail": "agent is not active"}


@pytest.mark.parametrize(
    ("status", "response", "error"),
    [
        (503, {"detail": "unavailable"}, "Hive agent registration failed (HTTP 503)"),
        (200, ["not-an-object"], "Hive agent registration response is not an object"),
        (200, {"urn": ""}, "Hive agent registration response has an invalid URN"),
        (200, {"urn": 42}, "Hive agent registration response has an invalid URN"),
        (200, {"urn": True}, "Hive agent registration response has an invalid URN"),
        (200, {"urn": "bad\nurn"}, "Hive agent registration response has an invalid URN"),
        (200, {"urn": "bad\t urn"}, "Hive agent registration response has an invalid URN"),
        (200, {"urn": "bad café"}, "Hive agent registration response has an invalid URN"),
        (200, {"urn": "bad\x85urn"}, "Hive agent registration response has an invalid URN"),
        (200, {"urn": "x" * 257}, "Hive agent registration response has an invalid URN"),
    ],
)
def test_create_reports_invalid_agent_registration(bus, monkeypatch, status, response, error):
    def invalid(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/agents/register":
            return httpx.Response(status, json=response)
        raise AssertionError("invalid registration must not submit a job")

    monkeypatch.setattr(hive, "_CLIENT", httpx.AsyncClient(transport=httpx.MockTransport(invalid)))
    out = _create()
    assert out == {"success": False, "error": error}
    assert [request.url.path for request in bus.calls] == []


def test_create_passes_valid_idempotency_key_unchanged(bus):
    key = "key:abc-123_XY"
    out = _create(idempotency_key=f"  {key}  ")
    assert out["success"] is True
    assert _submitted(bus)["idempotency_key"] == key


@pytest.mark.parametrize(
    "key",
    ["x" * 201, "has space", "has\nnewline", "../key"],
)
def test_create_refuses_unsafe_idempotency_key(bus, key):
    out = _create(idempotency_key=key)
    assert out == {"success": False, "error": "invalid idempotency_key"}
    assert bus.calls == []


def test_create_registers_stable_instance(bus):
    _create()
    reg = [c for c in bus.calls if c.url.path == "/v1/agents/register"][0]
    body = json.loads(reg.content)
    assert body["runtime"] == "mnemos" and body["instance"] == hive.AGENT_INSTANCE


def test_create_schema_required_parameters_match_handler():
    required = [
        name
        for name, parameter in inspect.signature(hive.tool_hive_job_create).parameters.items()
        if parameter.default is inspect.Parameter.empty and name != "user"
    ]
    assert hive.TOOLS["hive_job_create"]["required"] == required


def test_get_without_result(bus):
    out = _run(hive.tool_hive_job_get(job_id=JOB_A, include_result=False, user=_user("user")))
    assert out["success"] is True and "result" not in out["job"]


def test_bus_unreachable_is_a_failure_result(bus, monkeypatch):
    def boom(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    monkeypatch.setattr(hive, "_CLIENT", httpx.AsyncClient(transport=httpx.MockTransport(boom)))
    out = _run(hive.tool_hive_job_list(user=_user()))
    assert out == {"success": False, "error": "Hive bus unreachable: ConnectError"}


def test_create_reports_existing_job(bus, monkeypatch):
    def already(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/agents/register":
            return httpx.Response(200, json={"urn": URN})
        return httpx.Response(200, json={"id": JOB_A, "already": True, "warnings": ["w"], "notices": []})

    monkeypatch.setattr(hive, "_CLIENT", httpx.AsyncClient(transport=httpx.MockTransport(already)))
    out = _create()
    assert out["already_existed"] is True and out["warnings"] == ["w"]


def test_brief_rules_override(bus, monkeypatch):
    monkeypatch.setenv("MNEMOS_MCP_HIVE_BRIEF_RULES", "Site rules here.")
    _create()
    assert "\n---\nSite rules here.\nSubmitted via MNEMOS MCP by" in _submitted(bus)["description"]


def test_create_wildcard_allows_any_repo(bus, monkeypatch):
    monkeypatch.setenv("MNEMOS_MCP_HIVE_REPOS", "*")
    out = _create(repo="graeae-hive")
    assert out["success"] is True
    assert _submitted(bus)["repo"] == "graeae-hive"


def test_create_wildcard_still_validates_repo_name(bus, monkeypatch):
    monkeypatch.setenv("MNEMOS_MCP_HIVE_REPOS", "*")
    out = _create(repo="../etc")
    assert out["success"] is False
    assert bus.calls == []


def test_get_accepts_legacy_job_id_form(bus):
    legacy = "job-" + "0123456789abcdef" * 2
    bus.jobs.append({"id": legacy, "status": "done", "project": "x", "repo": "x", "description": "d"})
    out = _run(hive.tool_hive_job_get(job_id=legacy, user=_user()))
    assert out["success"] is True and out["job"]["id"] == legacy


# --- response bounds and error bodies ------------------------------------


def test_hive_keeps_plain_text_error_detail(bus, monkeypatch):
    def plain_500(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="Internal Server Error")

    monkeypatch.setattr(hive, "_CLIENT", httpx.AsyncClient(transport=httpx.MockTransport(plain_500)))
    out = _run(hive.tool_hive_job_list(user=_user()))
    assert out == {
        "success": False,
        "error": "Hive bus returned HTTP 500",
        "detail": "Internal Server Error",
    }


def test_hive_keeps_json_error_detail(bus, monkeypatch):
    def json_422(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422, json={"detail": "bad request"})

    monkeypatch.setattr(hive, "_CLIENT", httpx.AsyncClient(transport=httpx.MockTransport(json_422)))
    out = _run(hive.tool_hive_job_list(user=_user()))
    assert out == {
        "success": False,
        "error": "Hive bus returned HTTP 422",
        "detail": "bad request",
    }


def test_hive_raises_when_response_exceeds_limit(bus, monkeypatch):
    def huge_200(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"0123456789" * 2)

    monkeypatch.setattr(hive, "max_response_bytes_from_settings", lambda *a, **kw: 16)
    monkeypatch.setattr(hive, "_CLIENT", httpx.AsyncClient(transport=httpx.MockTransport(huge_200)))
    with pytest.raises(hive.HiveToolError, match="too large"):
        _run(hive._hive("GET", "/v1/jobs"))


def test_hive_wraps_mid_stream_read_timeout(bus, monkeypatch):
    def timeout_handler(request: httpx.Request) -> httpx.Response:
        async def raise_timeout():
            yield b"0" * 10
            raise httpx.ReadTimeout("mid-stream read timeout")

        class _TimeoutStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                async for chunk in raise_timeout():
                    yield chunk

        return httpx.Response(200, stream=_TimeoutStream())

    monkeypatch.setattr(hive, "max_response_bytes_from_settings", lambda *a, **kw: 1024 * 1024)
    monkeypatch.setattr(hive, "_CLIENT", httpx.AsyncClient(transport=httpx.MockTransport(timeout_handler)))
    with pytest.raises(hive.HiveToolError, match="Hive bus read error: ReadTimeout"):
        _run(hive._hive("GET", "/v1/jobs"))


def test_hive_stops_reading_at_limit_before_end_of_stream(bus, monkeypatch):
    def streaming_handler(request: httpx.Request) -> httpx.Response:
        async def chunks():
            for _ in range(64):
                yield b"0" * 64

        class _ChunkedStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                async for chunk in chunks():
                    yield chunk

        return httpx.Response(200, stream=_ChunkedStream())

    counting = _CountingStream(httpx.MockTransport(streaming_handler))
    monkeypatch.setattr(hive, "max_response_bytes_from_settings", lambda *a, **kw: 128)
    monkeypatch.setattr(hive, "_CLIENT", httpx.AsyncClient(transport=counting))
    with pytest.raises(hive.HiveToolError, match="too large"):
        _run(hive._hive("GET", "/v1/jobs"))
    assert 0 < counting.reads < 64
