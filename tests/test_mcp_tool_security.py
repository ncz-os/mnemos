"""Security regressions for the canonical MCP tool surface.

The user-callable tools share mnemos.mcp.tools.execute_tool as their
dispatcher. These tests pin the cross-tenant and input-hardening seams
that are easy to bypass when handlers call REST for one transport and
direct database helpers for another.
"""

from __future__ import annotations

import logging
import inspect
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from mnemos.core.auth_context import UserContext


EXPECTED_USER_TOOLS = [
    "search_memories",
    "update_memory",
    "supersede_memory",
    "unsupersede_memory",
    "get_memory",
    "create_memory",
    "delete_memory",
    "list_memories",
    "read_article",
    # PINAKES wiki-verb set (roadmap P2): corpus listing/search, concept and
    # lineage reads over the derived index, source listing, and cited answers.
    "list_articles",
    "search_articles",
    "get_concept",
    "trace_lineage",
    "list_sources",
    "answer_question",
    # PINAKES compiled records (V8-P04): the tiered, token-budgeted read of
    # the compiled-record layer.
    "read_records",
    "compile_records",
    "export_agent_pack",
    "import_agent_pack",
    # PINAKES source trust (roadmap P5): the tier and provenance recorded for
    # a page's source, and the plan for attributing a reviewer tier.
    "get_source_trust",
    "attribute_source",
    "get_stats",
    "kg_create_triple",
    "kg_search",
    "kg_timeline",
    "update_triple",
    "delete_triple",
    "bulk_create_memories",
    "log_memory",
    "branch_memory",
    "diff_memory_commits",
    "checkout_memory",
    "list_memory_versions",
    "get_memory_version",
    "verify_memory_lineage",
    "recommend_model",
    "list_deletions",
    "intake_list_sources",
    "intake_get_source",
    "intake_pull_source",
    "intake_register_source",
    "intake_unregister_source",
    "kronos_anomalies",
    "kronos_forecast",
]


def _alice() -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=[],
        role="user",
        namespace="alice-ns",
        authenticated=True,
    )


def _root() -> UserContext:
    return UserContext(
        user_id="admin",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=True,
    )


def _http_status_error(status_code: int) -> httpx.HTTPStatusError:
    request = httpx.Request("GET", "http://mnemos.local/v1/memories/mem_1")
    response = httpx.Response(
        status_code,
        request=request,
        json={"detail": "forbidden" if status_code == 403 else "not found"},
    )
    return httpx.HTTPStatusError(
        f"{status_code} error",
        request=request,
        response=response,
    )


def test_mcp_registry_user_callable_surface_is_exact():
    from mnemos.mcp.tools import TOOL_REGISTRY

    from mnemos.core.extras import is_extra_installed

    expected = list(EXPECTED_USER_TOOLS)
    insert_at = expected.index("list_deletions")
    optional = []
    if is_extra_installed("pantheon"):
        optional.extend(["pantheon_list_models", "pantheon_route_explain"])
    if is_extra_installed("graeae"):
        optional.extend(["graeae_consult", "graeae_get_consultation"])
    expected[insert_at:insert_at] = optional
    assert list(TOOL_REGISTRY) == expected


def test_array_typed_tool_parameters_have_explicit_caps():
    from mnemos.mcp.tools import TOOL_REGISTRY

    array_params = []
    for tool_name, tool_info in TOOL_REGISTRY.items():
        for param_name, schema in tool_info["parameters"].items():
            if schema.get("type") == "array":
                array_params.append((tool_name, param_name, schema))

    assert array_params, "expected at least one array parameter on the MCP surface"
    for tool_name, param_name, schema in array_params:
        assert "maxItems" in schema, f"{tool_name}.{param_name} lacks maxItems"
        assert schema["maxItems"] <= 100


def test_none_default_tool_parameters_are_nullable_in_advertised_schema():
    """Every handler argument that accepts ``None`` must advertise it.

    MCP clients validate against ``inputSchema`` before dispatch, so a Python
    default of ``None`` paired with a non-null schema makes the handler's own
    optional contract unreachable for clients that send explicit JSON nulls.
    """
    from jsonschema import Draft202012Validator

    from mnemos.mcp.tools import TOOL_REGISTRY, tool_input_schema

    mismatches = []
    for tool_name, tool_info in TOOL_REGISTRY.items():
        schema = tool_input_schema(tool_info)
        signature = inspect.signature(tool_info["handler"])
        for parameter_name, parameter in signature.parameters.items():
            if parameter_name not in schema["properties"]:
                continue
            if parameter.default is None and not Draft202012Validator(schema["properties"][parameter_name]).is_valid(
                None
            ):
                mismatches.append(f"{tool_name}.{parameter_name}")

    assert mismatches == []


@pytest.mark.asyncio
async def test_create_memory_accepts_explicit_null_for_every_optional_field():
    """Regression for the exact MCP payload rejected by 6.3.7 through 7.0.0."""
    from jsonschema import Draft202012Validator

    from mnemos.mcp.tools import TOOL_REGISTRY, tool_input_schema
    from mnemos.mcp.tools import memory as mcp_memory

    arguments = {
        "content": "Test minimal memory.",
        "category": None,
        "subcategory": None,
        "tags": None,
        "metadata": None,
        "permission_mode": None,
    }
    Draft202012Validator(tool_input_schema(TOOL_REGISTRY["create_memory"])).validate(arguments)

    with patch.object(
        mcp_memory,
        "_rest_post",
        new=AsyncMock(return_value={"id": "mem_test"}),
    ) as mock_post:
        result = await mcp_memory.tool_create_memory(**arguments)

    assert result == {"id": "mem_test"}
    mock_post.assert_awaited_once_with(
        "/v1/memories",
        {"content": "Test minimal memory.", "category": "facts"},
    )


def test_memory_create_and_update_nullable_fields_use_any_of_null():
    from mnemos.mcp.tools import TOOL_REGISTRY, tool_input_schema

    for tool_name, fields in {
        "create_memory": ("category", "subcategory", "tags", "metadata", "permission_mode"),
        "update_memory": ("content", "category", "subcategory", "tags", "metadata", "permission_mode"),
    }.items():
        properties = tool_input_schema(TOOL_REGISTRY[tool_name])["properties"]
        for field in fields:
            assert any(branch == {"type": "null"} for branch in properties[field].get("anyOf", [])), (
                f"{tool_name}.{field} does not advertise JSON null"
            )


@pytest.mark.asyncio
async def test_execute_tool_binds_user_context_to_backend_headers():
    from mnemos.mcp.tools import (
        _backend_headers,
        current_mcp_backend_user_id,
        execute_tool,
    )
    from mnemos.mcp.tools import memory as mcp_memory

    async def fake_get(_path, params=None):
        return {
            "headers": _backend_headers(),
            "current_user_id": current_mcp_backend_user_id(),
        }

    with patch.object(mcp_memory, "_rest_get", new=AsyncMock(side_effect=fake_get)):
        result = await execute_tool("get_stats", {}, user=_alice())

    assert result["headers"]["X-MNEMOS-User-Id"] == "alice"
    assert result["current_user_id"] == "alice"
    assert current_mcp_backend_user_id() is None


@pytest.mark.asyncio
async def test_execute_tool_audit_log_uses_parameter_shape_not_raw_values(
    caplog,
    monkeypatch,
):
    import mnemos.mcp.tools as mcp_tools

    async def fake_handler(**_kwargs):
        return {"success": True}

    monkeypatch.setitem(
        mcp_tools.TOOL_REGISTRY["create_memory"],
        "handler",
        fake_handler,
    )
    caplog.set_level(logging.INFO, logger="mnemos.mcp.audit")

    await mcp_tools.execute_tool(
        "create_memory",
        {"content": "private raw memory", "metadata": {"secret": "raw"}},
        user=_alice(),
    )

    audit_text = caplog.text
    assert "mcp_tool_invocation" in audit_text
    assert "parameter_shape" in audit_text
    assert "private raw memory" not in audit_text
    assert "secret" not in audit_text


@pytest.mark.asyncio
async def test_execute_tool_logs_root_bypass(caplog, monkeypatch):
    import mnemos.mcp.tools as mcp_tools

    async def fake_handler(**_kwargs):
        return {"success": True}

    monkeypatch.setitem(
        mcp_tools.TOOL_REGISTRY["get_stats"],
        "handler",
        fake_handler,
    )
    caplog.set_level(logging.WARNING, logger="mnemos.mcp.audit")

    result = await mcp_tools.execute_tool("get_stats", {}, user=_root())

    assert result == {"success": True}
    assert "mcp_root_bypass" in caplog.text
    assert "admin" in caplog.text


@pytest.mark.asyncio
async def test_execute_tool_touches_read_and_write_rate_buckets(monkeypatch):
    import mnemos.mcp.tools as mcp_tools

    calls = []

    async def fake_rate_limit(*, tool_name, user_id, kind):
        calls.append((tool_name, user_id, kind))

    async def fake_handler(**_kwargs):
        return {"success": True}

    monkeypatch.setattr(mcp_tools, "_mcp_consult_rate_limit", fake_rate_limit)
    monkeypatch.setitem(
        mcp_tools.TOOL_REGISTRY["get_memory"],
        "handler",
        fake_handler,
    )
    monkeypatch.setitem(
        mcp_tools.TOOL_REGISTRY["create_memory"],
        "handler",
        fake_handler,
    )

    await mcp_tools.execute_tool("get_memory", {"memory_id": "mem_1"}, user=_alice())
    await mcp_tools.execute_tool("create_memory", {"content": "x"}, user=_alice())

    assert calls == [
        ("get_memory", "alice", "read"),
        ("create_memory", "alice", "write"),
    ]


@pytest.mark.asyncio
async def test_execute_tool_rejects_mismatched_existing_backend_context():
    from mnemos.mcp.tools import (
        execute_tool,
        reset_mcp_backend_context,
        set_mcp_backend_context,
    )
    from mnemos.mcp.tools import memory as mcp_memory

    tokens = set_mcp_backend_context(api_key="bob-api-key", user_id="bob")
    try:
        with patch.object(mcp_memory, "_rest_get", new=AsyncMock()) as mock_get:
            result = await execute_tool("get_stats", {}, user=_alice())
    finally:
        reset_mcp_backend_context(tokens)

    assert result == {"success": False, "error": "MCP caller context mismatch"}
    mock_get.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [403, 404])
async def test_execute_tool_normalizes_forbidden_and_missing_error_shape(status_code):
    from mnemos.mcp.tools import execute_tool
    from mnemos.mcp.tools import memory as mcp_memory

    with patch.object(
        mcp_memory,
        "_rest_get",
        new=AsyncMock(side_effect=_http_status_error(status_code)),
    ):
        result = await execute_tool(
            "get_memory",
            {"memory_id": "mem_1234567890123_a1b2c3"},
            user=_alice(),
        )

    assert result == {"success": False, "error": "Resource not found"}


@pytest.mark.asyncio
async def test_rest_delete_raises_for_missing_or_forbidden_resources(monkeypatch):
    from mnemos.mcp.tools import _runtime

    class Client:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def delete(self, url, headers=None):
            request = httpx.Request("DELETE", url, headers=headers)
            return httpx.Response(404, request=request, json={"detail": "not found"})

    monkeypatch.setattr(_runtime.httpx, "AsyncClient", lambda **_kwargs: Client())

    with pytest.raises(httpx.HTTPStatusError):
        await _runtime._rest_delete("/v1/memories/mem_missing")


@pytest.mark.asyncio
async def test_bulk_create_memories_rejects_oversized_batches():
    from mnemos.mcp.tools._runtime import MCP_BULK_CREATE_MAX_ITEMS
    from mnemos.mcp.tools.memory import tool_bulk_create_memories

    oversized = [{"content": "x"} for _ in range(MCP_BULK_CREATE_MAX_ITEMS + 1)]
    with patch("mnemos.mcp.tools.memory._rest_post", new=AsyncMock()) as mock_post:
        with pytest.raises(ValueError, match="at most"):
            await tool_bulk_create_memories(oversized)
    mock_post.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "func,args,patch_target",
    [
        ("tool_search_memories", {"query": "x", "limit": 501}, "mnemos.mcp.tools.memory._rest_post"),
        ("tool_list_memories", {"limit": 501}, "mnemos.mcp.tools.memory._rest_get"),
        ("tool_kg_search", {"limit": 501}, "mnemos.mcp.tools.kg._rest_get"),
        ("tool_kg_timeline", {"subject": "alice", "limit": 1001}, "mnemos.mcp.tools.kg._rest_get"),
        (
            "tool_log_memory",
            {"memory_id": "mem_1234567890123_a1b2c3", "limit": 501},
            "mnemos.mcp.tools.dag._rest_get",
        ),
    ],
)
async def test_result_limit_arguments_are_bounded(func, args, patch_target):
    from mnemos.mcp.tools import dag as mcp_dag
    from mnemos.mcp.tools import kg as mcp_kg
    from mnemos.mcp.tools import memory as mcp_memory

    handlers = {
        "tool_search_memories": mcp_memory.tool_search_memories,
        "tool_list_memories": mcp_memory.tool_list_memories,
        "tool_kg_search": mcp_kg.tool_kg_search,
        "tool_kg_timeline": mcp_kg.tool_kg_timeline,
        "tool_log_memory": mcp_dag.tool_log_memory,
    }

    with patch(patch_target, new=AsyncMock()) as mock_call:
        with pytest.raises(ValueError, match="between"):
            await handlers[func](**args)
    mock_call.assert_not_awaited()


@pytest.mark.asyncio
async def test_direct_dag_path_rejects_traversal_before_pool_access(monkeypatch):
    from mnemos.core import lifecycle as lc
    from mnemos.mcp.tools.dag import tool_checkout_memory

    monkeypatch.setattr(lc, "_pool", object())

    with pytest.raises(ValueError):
        await tool_checkout_memory("../../metrics", "abc123", user=_alice())


@pytest.mark.asyncio
async def test_execute_tool_rate_limit_denial_emits_outcome_denied(monkeypatch):
    """#154: PermissionError with "rate limit" in the message must
    audit as outcome="denied" (not "error"). Lets operators query
    `WHERE outcome = 'denied'` for rate-limit events without
    substring-matching the error_class."""
    import mnemos.mcp.tools as mcp_tools

    captured = []

    def _capture_audit(*, caller_id, role, tool_name, parameters, outcome, error_class=None):
        captured.append(
            {
                "caller_id": caller_id,
                "role": role,
                "tool_name": tool_name,
                "outcome": outcome,
                "error_class": error_class,
            }
        )

    async def _rate_limited(*, tool_name, user_id, kind):
        raise PermissionError(f"rate limit exceeded for {tool_name}")

    monkeypatch.setattr(mcp_tools, "_mcp_consult_rate_limit", _rate_limited)
    monkeypatch.setattr(mcp_tools, "_mcp_log_tool_audit", _capture_audit)

    result = await mcp_tools.execute_tool(
        "get_memory",
        {"memory_id": "mem_1"},
        user=_alice(),
    )

    assert result == {"success": False, "error": "Rate limit exceeded"}
    assert len(captured) == 1
    assert captured[0]["outcome"] == "denied"
    assert captured[0]["error_class"] == "PermissionError"


@pytest.mark.asyncio
async def test_execute_tool_non_rate_limit_permission_error_remains_error(monkeypatch):
    """#154: a PermissionError that is NOT a rate-limit must continue
    to emit outcome="error" (no semantic change for the
    Resource-not-found / non-rate-limit denial case)."""
    import mnemos.mcp.tools as mcp_tools

    captured = []

    def _capture_audit(*, caller_id, role, tool_name, parameters, outcome, error_class=None):
        captured.append({"outcome": outcome, "error_class": error_class})

    async def _denied(*, tool_name, user_id, kind):
        # No "rate limit" substring — generic permission error.
        raise PermissionError("some other denial reason")

    monkeypatch.setattr(mcp_tools, "_mcp_consult_rate_limit", _denied)
    monkeypatch.setattr(mcp_tools, "_mcp_log_tool_audit", _capture_audit)

    result = await mcp_tools.execute_tool(
        "get_memory",
        {"memory_id": "mem_1"},
        user=_alice(),
    )

    assert result == {"success": False, "error": "Resource not found"}
    assert len(captured) == 1
    assert captured[0]["outcome"] == "error"
    assert captured[0]["error_class"] == "PermissionError"


@pytest.mark.asyncio
async def test_execute_tool_context_mismatch_emits_outcome_denied(monkeypatch):
    """#156: when an MCP transport context (caller_id / role /
    namespace) doesn't match the authenticated user, dispatch must
    audit as outcome="denied" with error_class="ContextMismatch".
    Operators auditing denials see context mismatches alongside
    rate-limit denials in `WHERE outcome = 'denied'`."""
    import mnemos.mcp.tools as mcp_tools

    captured = []

    def _capture_audit(*, caller_id, role, tool_name, parameters, outcome, error_class=None):
        captured.append({"outcome": outcome, "error_class": error_class})

    monkeypatch.setattr(mcp_tools, "_mcp_log_tool_audit", _capture_audit)
    # Force a stale backend caller_id != user.user_id mismatch.
    monkeypatch.setattr(mcp_tools, "current_mcp_backend_user_id", lambda: "stale-bob")

    result = await mcp_tools.execute_tool(
        "get_memory",
        {"memory_id": "mem_1"},
        user=_alice(),
    )

    assert result == {"success": False, "error": "MCP caller context mismatch"}
    assert captured == [{"outcome": "denied", "error_class": "ContextMismatch"}]


@pytest.mark.asyncio
async def test_execute_tool_role_mismatch_emits_outcome_denied(monkeypatch):
    """Role mismatch (transport-side role != user-claimed role) is a
    privilege-escalation signal — must audit as denied."""
    import mnemos.mcp.tools as mcp_tools

    captured = []

    def _capture_audit(*, caller_id, role, tool_name, parameters, outcome, error_class=None):
        captured.append({"outcome": outcome, "error_class": error_class})

    monkeypatch.setattr(mcp_tools, "_mcp_log_tool_audit", _capture_audit)
    monkeypatch.setattr(mcp_tools, "current_mcp_backend_user_id", lambda: None)
    # Backend says "root", caller asserts "user" — that's a privilege drift.
    monkeypatch.setattr(mcp_tools, "current_mcp_backend_role", lambda: "root")

    result = await mcp_tools.execute_tool(
        "get_memory",
        {"memory_id": "mem_1"},
        user=_alice(),  # role="user"
    )

    assert result == {"success": False, "error": "MCP caller context mismatch"}
    assert captured == [{"outcome": "denied", "error_class": "ContextMismatch"}]


@pytest.mark.asyncio
async def test_execute_tool_namespace_mismatch_emits_outcome_denied(monkeypatch):
    """Namespace mismatch (transport-side namespace != user-claimed
    namespace) is a tenancy boundary violation — must audit as
    denied."""
    import mnemos.mcp.tools as mcp_tools

    captured = []

    def _capture_audit(*, caller_id, role, tool_name, parameters, outcome, error_class=None):
        captured.append({"outcome": outcome, "error_class": error_class})

    monkeypatch.setattr(mcp_tools, "_mcp_log_tool_audit", _capture_audit)
    monkeypatch.setattr(mcp_tools, "current_mcp_backend_user_id", lambda: None)
    monkeypatch.setattr(mcp_tools, "current_mcp_backend_role", lambda: None)
    monkeypatch.setattr(mcp_tools, "current_mcp_backend_namespace", lambda: "wrong-namespace")

    result = await mcp_tools.execute_tool(
        "get_memory",
        {"memory_id": "mem_1"},
        user=_alice(),  # namespace="alice-ns"
    )

    assert result == {"success": False, "error": "MCP caller context mismatch"}
    assert captured == [{"outcome": "denied", "error_class": "ContextMismatch"}]


@pytest.mark.asyncio
async def test_execute_tool_rate_limit_match_is_case_insensitive(monkeypatch):
    """A `Rate Limit` (capitalized) error must still classify as denied.
    Defends against future raise-call variations."""
    import mnemos.mcp.tools as mcp_tools

    captured = []

    def _capture_audit(*, caller_id, role, tool_name, parameters, outcome, error_class=None):
        captured.append({"outcome": outcome})

    async def _rate_limited(*, tool_name, user_id, kind):
        raise PermissionError("Rate Limit Exceeded for this user")

    monkeypatch.setattr(mcp_tools, "_mcp_consult_rate_limit", _rate_limited)
    monkeypatch.setattr(mcp_tools, "_mcp_log_tool_audit", _capture_audit)

    await mcp_tools.execute_tool(
        "get_memory",
        {"memory_id": "mem_1"},
        user=_alice(),
    )

    assert captured[0]["outcome"] == "denied"


@pytest.mark.asyncio
async def test_execute_tool_handler_returning_success_false_emits_outcome_failure(
    monkeypatch,
):
    """#157: handler returning {"success": False, ...} = the tool ran
    but reported failure. Distinct from a raised exception (=
    outcome="error"). After this change, operators can query
        WHERE outcome = 'failure'   -- tool said no
    vs
        WHERE outcome = 'error'     -- tool raised
    without substring-matching error_class."""
    import mnemos.mcp.tools as mcp_tools

    captured = []

    def _capture_audit(*, caller_id, role, tool_name, parameters, outcome, error_class=None):
        captured.append({"outcome": outcome, "error_class": error_class})

    async def _failing_handler(**_kwargs):
        return {"success": False, "error": "tool said no"}

    monkeypatch.setattr(mcp_tools, "_mcp_log_tool_audit", _capture_audit)
    monkeypatch.setitem(
        mcp_tools.TOOL_REGISTRY["get_memory"],
        "handler",
        _failing_handler,
    )

    result = await mcp_tools.execute_tool(
        "get_memory",
        {"memory_id": "mem_1"},
        user=_alice(),
    )

    assert result == {"success": False, "error": "tool said no"}
    assert captured == [{"outcome": "failure", "error_class": "ToolError"}]


@pytest.mark.asyncio
async def test_execute_tool_handler_raising_emits_outcome_error(monkeypatch):
    """Regression: a raised exception still maps to outcome="error"
    (not "failure"). Distinguishes "tool blew up" from "tool said no"."""
    import mnemos.mcp.tools as mcp_tools

    captured = []

    def _capture_audit(*, caller_id, role, tool_name, parameters, outcome, error_class=None):
        captured.append({"outcome": outcome, "error_class": error_class})

    async def _raising_handler(**_kwargs):
        raise RuntimeError("kaboom")

    monkeypatch.setattr(mcp_tools, "_mcp_log_tool_audit", _capture_audit)
    monkeypatch.setitem(
        mcp_tools.TOOL_REGISTRY["get_memory"],
        "handler",
        _raising_handler,
    )

    result = await mcp_tools.execute_tool(
        "get_memory",
        {"memory_id": "mem_1"},
        user=_alice(),
    )

    assert result == {"success": False, "error": "Tool execution failed"}
    assert captured == [{"outcome": "error", "error_class": "RuntimeError"}]


@pytest.mark.asyncio
async def test_execute_tool_handler_returning_success_emits_outcome_success(
    monkeypatch,
):
    """Regression: a successful handler return continues to map to
    outcome="success"."""
    import mnemos.mcp.tools as mcp_tools

    captured = []

    def _capture_audit(*, caller_id, role, tool_name, parameters, outcome, error_class=None):
        captured.append({"outcome": outcome, "error_class": error_class})

    async def _ok_handler(**_kwargs):
        return {"success": True, "data": "ok"}

    monkeypatch.setattr(mcp_tools, "_mcp_log_tool_audit", _capture_audit)
    monkeypatch.setitem(
        mcp_tools.TOOL_REGISTRY["get_memory"],
        "handler",
        _ok_handler,
    )

    result = await mcp_tools.execute_tool(
        "get_memory",
        {"memory_id": "mem_1"},
        user=_alice(),
    )

    assert result == {"success": True, "data": "ok"}
    assert captured == [{"outcome": "success", "error_class": None}]


@pytest.mark.asyncio
async def test_branch_memory_direct_db_path_applies_per_tool_rate_guard(monkeypatch):
    from mnemos.core import lifecycle as lc
    from mnemos.mcp.tools import dag as mcp_dag

    monkeypatch.setattr(lc, "_pool", object())
    with patch.object(
        mcp_dag,
        "_mcp_enforce_write_rate_limit",
        new=AsyncMock(side_effect=PermissionError("rate limit exceeded for branch_memory")),
    ) as mock_guard:
        result = await mcp_dag.tool_branch_memory(
            "mem_1234567890123_a1b2c3",
            "feature",
            user=_alice(),
        )

    mock_guard.assert_awaited_once()
    assert result == {"success": False, "error": "rate limit exceeded for branch_memory"}


@pytest.mark.asyncio
async def test_fetch_memory_log_query_is_identity_scoped_for_non_root():
    from mnemos.db import mcp_repo
    from mnemos.core.visibility import acl_principals

    class Conn:
        def __init__(self):
            self.calls = []

        async def fetch(self, sql, *args):
            self.calls.append((sql, args))
            return []

    conn = Conn()
    user = _alice()
    await mcp_repo.fetch_memory_log(
        conn,
        "mem_1234567890123_a1b2c3",
        "main",
        10,
        user,
    )

    sql, args = conn.calls[0]
    # Placeholder layout after the ACL/group widening slice:
    #   $1=memory_id, $2=branch, $3=limit,
    #   $4=owner_id (user_id), $5=group_ids (text[]), $6=principals (text[]),
    #   $7=namespace.
    assert "mv.owner_id=$4" in sql
    assert "mv.group_id = ANY($5::text[])" in sql
    assert "macl.principal = ANY($6::text[])" in sql
    assert "mv.namespace = $7" in sql
    assert args == (
        "mem_1234567890123_a1b2c3",
        "main",
        10,
        "alice",
        [],
        acl_principals("alice", []),
        "alice-ns",
    )


# --- TOCTOU: the principal a call was authorized as is the one that runs ---


class _PrincipalFrozenMidCall(Exception):
    """Raised from the tool handler to prove what the call observed."""


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("role", "root"),
        ("namespace", "vault"),
        ("user_id", "mallory"),
    ],
)
@pytest.mark.asyncio
async def test_execute_tool_late_principal_mutation_cannot_widen_the_call(
    monkeypatch,
    caplog,
    field,
    value,
):
    """A principal mutated after admission must not reach the tool.

    ``UserContext`` is a mutable dataclass shared across a request. The
    tool handler, the rate-limit bucket key, and the audit record all
    currently read the caller's object, so a mutation landing between
    admission and dispatch would run the tool as 'root' (or in another
    tenant) while the recorded audit row still names the original caller.
    The handler here mutates the object immediately before the dispatch
    and records what it was handed; the tool must see the snapshot.
    """
    import mnemos.mcp.tools as mcp_tools

    observed: dict[str, object] = {}

    async def fake_handler(**kwargs):
        user = kwargs["user"]
        observed["before"] = (user.user_id, user.role, user.namespace)
        setattr(caller, field, value)
        observed["after"] = (user.user_id, user.role, user.namespace)
        raise _PrincipalFrozenMidCall

    monkeypatch.setitem(
        mcp_tools.TOOL_REGISTRY["get_stats"],
        "handler",
        fake_handler,
    )
    caplog.set_level(logging.INFO, logger="mnemos.mcp.audit")

    caller = _alice()
    result = await mcp_tools.execute_tool("get_stats", {}, user=caller)

    # The tool blew up on purpose; execute_tool turns that into a failure.
    assert result["success"] is False
    before = observed["before"]
    after = observed["after"]
    assert before == ("alice", "user", "alice-ns")
    assert after == before, (
        f"the handler observed {field} change to {value!r} mid-call: "
        "the principal was not snapshotted at admission"
    )
    # The caller's own object was mutated by the handler; only the
    # snapshot the tool received is pinned above.
    assert getattr(caller, field) == value
