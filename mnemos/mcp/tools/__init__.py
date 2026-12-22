"""Canonical MCP tool registry and dispatcher for MNEMOS."""

from __future__ import annotations

import copy
import inspect
import logging
from typing import Any

import httpx

from mnemos.core.auth_context import UserContext
from mnemos.core.roles import MCP_ALLOWED_ROLES
from mnemos.core.extras import is_extra_installed
from mnemos.core.replica_error import mcp_replica_read_only

from ._runtime import (
    _backend_headers,
    _mcp_assert_memory_readable,
    _mcp_is_root,
    _mcp_user_required,
    _mnemos_base,
    _nullable_schema,
    _rest_delete,
    _rest_get,
    _rest_post,
    _tool,
    current_mcp_backend_api_key,
    current_mcp_backend_namespace,
    current_mcp_backend_role,
    current_mcp_backend_user_id,
    reset_mcp_backend_context,
    set_mcp_backend_context,
    user_from_context,
)
from ._security import (
    _mcp_consult_rate_limit,
    _mcp_log_root_bypass,
    _mcp_log_tool_audit,
)
from .dag import (
    TOOLS as DAG_TOOLS,
    tool_branch_memory,
    tool_checkout_memory,
    tool_diff_memory_commits,
    tool_get_memory_version,
    tool_list_memory_versions,
    tool_log_memory,
    tool_verify_memory_lineage,
)
from .deletions import (
    TOOLS as DELETION_TOOLS,
    tool_list_deletions,
)
from .intake import TOOLS as INTAKE_TOOLS
from .kg import (
    TOOLS as KG_TOOLS,
    tool_delete_triple,
    tool_kg_create_triple,
    tool_kg_search,
    tool_kg_timeline,
    tool_update_triple,
)
from .memory import (
    TOOLS as MEMORY_TOOLS,
    tool_bulk_create_memories,
    tool_create_memory,
    tool_delete_memory,
    tool_get_memory,
    tool_get_stats,
    tool_list_memories,
    tool_read_article,
    tool_search_memories,
    tool_update_memory,
)
from .pinakes import (
    TOOLS as PINAKES_TOOLS,
    tool_answer_question,
    tool_attribute_source,
    tool_get_concept,
    tool_get_source_trust,
    tool_list_articles,
    tool_list_sources,
    tool_read_records,
    tool_export_agent_pack,
    tool_import_agent_pack,
    tool_search_articles,
    tool_trace_lineage,
)
from .hive import (
    TOOLS as HIVE_TOOLS,
    hive_tools_enabled,
    tool_hive_job_create,
    tool_hive_job_get,
    tool_hive_job_list,
)
from .models import (
    TOOLS as MODEL_TOOLS,
    tool_pantheon_list_models,
    tool_pantheon_route_explain,
    tool_recommend_model,
)

logger = logging.getLogger(__name__)

KRONOS_TOOLS: dict[str, dict[str, Any]] = {}
if is_extra_installed("kronos"):
    from .kronos import (
        TOOLS as KRONOS_TOOLS,
        tool_kronos_anomalies,
        tool_kronos_forecast,
    )
else:

    async def tool_kronos_anomalies(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        return {"success": False, "error": "KRONOS not installed"}

    async def tool_kronos_forecast(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        return {"success": False, "error": "KRONOS not installed"}


GRAEAE_TOOLS: dict[str, dict[str, Any]] = {}
if is_extra_installed("graeae"):
    from .graeae import (
        TOOLS as GRAEAE_TOOLS,
        tool_graeae_consult,
        tool_graeae_get_consultation,
    )
else:

    async def tool_graeae_consult(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        return {"success": False, "error": "GRAEAE not installed"}

    async def tool_graeae_get_consultation(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        return {"success": False, "error": "GRAEAE not installed"}


_DOMAIN_TOOLS: dict[str, dict[str, Any]] = {}
for _domain_tools in (
    MEMORY_TOOLS,
    PINAKES_TOOLS,
    KG_TOOLS,
    DAG_TOOLS,
    MODEL_TOOLS,
    GRAEAE_TOOLS,
    DELETION_TOOLS,
    INTAKE_TOOLS,
    KRONOS_TOOLS,
    HIVE_TOOLS,
):
    _DOMAIN_TOOLS.update(_domain_tools)

_TOOL_ORDER = [
    "search_memories",
    "update_memory",
    "supersede_memory",
    "unsupersede_memory",
    "get_memory",
    "create_memory",
    "delete_memory",
    "list_memories",
    "read_article",
    "list_articles",
    "search_articles",
    "get_concept",
    "trace_lineage",
    "list_sources",
    "answer_question",
    "read_records",
    "compile_records",
    "export_agent_pack",
    "import_agent_pack",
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
    "pantheon_list_models",
    "pantheon_route_explain",
    "graeae_consult",
    "graeae_get_consultation",
    "list_deletions",
    "intake_list_sources",
    "intake_get_source",
    "intake_pull_source",
    "intake_register_source",
    "intake_unregister_source",
    "kronos_anomalies",
    "kronos_forecast",
]


def _filter_unavailable_tools(order: list[str]) -> list[str]:
    extras_for_tool = {
        "pantheon_list_models": "pantheon",
        "pantheon_route_explain": "pantheon",
        "graeae_consult": "graeae",
        "graeae_get_consultation": "graeae",
        "kronos_anomalies": "kronos",
        "kronos_forecast": "kronos",
    }
    filtered: list[str] = []
    for name in order:
        extra = extras_for_tool.get(name)
        if extra is None or is_extra_installed(extra):
            filtered.append(name)
    return filtered


_TOOL_ORDER = _filter_unavailable_tools(_TOOL_ORDER)

# Opt-in Hive job tools (MNEMOS_MCP_HIVE_TOOLS). Kept out of the canonical
# _TOOL_ORDER literal: they are listed only on deployments that enable them.
_HIVE_TOOL_ORDER = ["hive_job_list", "hive_job_get", "hive_job_create"]
if hive_tools_enabled():
    _TOOL_ORDER = [*_TOOL_ORDER, *_HIVE_TOOL_ORDER]

_WRITE_TOOLS = {
    "update_memory",
    "supersede_memory",
    "unsupersede_memory",
    "create_memory",
    "delete_memory",
    "kg_create_triple",
    "update_triple",
    "delete_triple",
    "bulk_create_memories",
    "branch_memory",
    "checkout_memory",
    "log_memory",
    "graeae_consult",
    "import_agent_pack",
    "compile_records",
    "intake_register_source",
    "intake_unregister_source",
    "intake_pull_source",
    "hive_job_create",
}
# NOTE: ``diff_memory_commits`` is deliberately NOT a write tool. Its
# handler only reads two commit rows (``fetch_diff_commit_pair`` is two
# SELECTs) and diffs them in-process with difflib — no INSERT/UPDATE on
# any path. Listing it here used to 503 a pure read on a replica, which
# contradicts "keep reads fully working" (replica-mode item 2).

TOOL_REGISTRY: dict[str, dict[str, Any]] = {name: _DOMAIN_TOOLS[name] for name in _TOOL_ORDER}

TOOLS = TOOL_REGISTRY


def tool_input_schema(tool_info: dict[str, Any]) -> dict[str, Any]:
    properties = copy.deepcopy(tool_info["parameters"])
    handler = tool_info.get("handler")
    if handler is not None:
        parameters = inspect.signature(handler).parameters
        for name, property_schema in properties.items():
            parameter = parameters.get(name)
            if parameter is not None and parameter.default is None:
                properties[name] = _nullable_schema(property_schema)

    schema: dict[str, Any] = {
        "type": "object",
        "properties": properties,
    }
    if tool_info.get("required"):
        schema["required"] = tool_info["required"]
    return schema


async def execute_tool(
    tool_name: str,
    parameters: dict[str, Any],
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Execute an MCP tool.

    ``user`` is provided when an MCP transport authenticated the caller;
    tools that branch on ``user is None`` must fall back to REST-loopback
    only when transport context is unauthenticated.

    The principal is snapshotted here, once, and that snapshot is what the
    tool receives: the caller's ``UserContext`` is mutable and is shared
    across a request, so a mutation landing after admission (role, tenant,
    or user id) would otherwise run the tool under a wider identity than
    the one the audit record and rate-limit bucket were keyed on.
    """
    from dataclasses import replace as _dataclass_replace

    audit_parameters = parameters if isinstance(parameters, dict) else {}
    if user is not None:
        user = _dataclass_replace(user, group_ids=list(user.group_ids))
    context_caller_id = current_mcp_backend_user_id()
    caller_id = user.user_id if user is not None else context_caller_id
    caller_role = user.role if user is not None else current_mcp_backend_role()
    if caller_role is not None and caller_role not in MCP_ALLOWED_ROLES:
        # Deny explicit roles outside the MCP vocabulary (monitor and
        # unknown roles). A None caller role means the transport is
        # unauthenticated (local stdio / LAN path) — that predates the
        # role gate and keeps its prior behaviour here.
        _mcp_log_tool_audit(
            caller_id=caller_id,
            role=caller_role,
            tool_name=tool_name,
            parameters=audit_parameters,
            outcome="denied",
            error_class="RoleNotPermitted",
        )
        return {"success": False, "error": "Role not permitted"}
    if tool_name not in TOOL_REGISTRY:
        _mcp_log_tool_audit(
            caller_id=caller_id,
            role=caller_role,
            tool_name=tool_name,
            parameters=audit_parameters,
            outcome="error",
            error_class="UnknownTool",
        )
        return {"success": False, "error": f"Unknown tool: {tool_name}"}

    tool_info = TOOL_REGISTRY[tool_name]
    handler = tool_info["handler"]

    call_parameters = dict(audit_parameters)
    call_parameters["user"] = user

    context_tokens = None
    if user is not None:
        context_role = current_mcp_backend_role()
        context_namespace = current_mcp_backend_namespace()
        if context_caller_id is not None and context_caller_id != user.user_id:
            _mcp_log_tool_audit(
                caller_id=context_caller_id,
                role=caller_role,
                tool_name=tool_name,
                parameters=audit_parameters,
                outcome="denied",
                error_class="ContextMismatch",
            )
            return {"success": False, "error": "MCP caller context mismatch"}
        if context_role is not None and context_role != user.role:
            _mcp_log_tool_audit(
                caller_id=caller_id,
                role=context_role,
                tool_name=tool_name,
                parameters=audit_parameters,
                outcome="denied",
                error_class="ContextMismatch",
            )
            return {"success": False, "error": "MCP caller context mismatch"}
        if context_namespace is not None and context_namespace != user.namespace:
            _mcp_log_tool_audit(
                caller_id=caller_id,
                role=caller_role,
                tool_name=tool_name,
                parameters=audit_parameters,
                outcome="denied",
                error_class="ContextMismatch",
            )
            return {"success": False, "error": "MCP caller context mismatch"}
        if context_caller_id is None:
            context_tokens = set_mcp_backend_context(
                api_key=current_mcp_backend_api_key(),
                user_id=user.user_id,
                role=user.role,
                namespace=user.namespace,
            )
            caller_id = user.user_id
            caller_role = user.role

    if caller_role == "root":
        _mcp_log_root_bypass(
            caller_id=caller_id,
            tool_name=tool_name,
            parameters=audit_parameters,
        )

    rate_kind = "write" if tool_name in _WRITE_TOOLS else "read"
    try:
        # Replica mode: write tools are rejected with the machine-readable
        # replica_read_only failure before any REST call or rate-limit
        # consumption. Read tools continue unchanged.
        if rate_kind == "write":
            from mnemos.core.replica_mode import replica_mode_enabled

            if replica_mode_enabled():
                _mcp_log_tool_audit(
                    caller_id=caller_id,
                    role=caller_role,
                    tool_name=tool_name,
                    parameters=audit_parameters,
                    outcome="failure",
                    error_class="ReplicaReadOnly",
                )
                return mcp_replica_read_only()
        await _mcp_consult_rate_limit(
            tool_name=tool_name,
            user_id=caller_id,
            kind=rate_kind,
        )
        result = await handler(**call_parameters)
        if isinstance(result, dict) and result.get("success") is False:
            # #157: distinguish handler-returned failure from raised
            # exception. The schema's CHECK constraint already
            # permits "failure"; mapping the success=False return
            # path to it lets operators query
            #   WHERE outcome = 'failure'   -- tool said no
            # vs
            #   WHERE outcome = 'error'     -- tool blew up
            # without substring-matching error_class.
            _mcp_log_tool_audit(
                caller_id=caller_id,
                role=caller_role,
                tool_name=tool_name,
                parameters=audit_parameters,
                outcome="failure",
                error_class="ToolError",
            )
        else:
            _mcp_log_tool_audit(
                caller_id=caller_id,
                role=caller_role,
                tool_name=tool_name,
                parameters=audit_parameters,
                outcome="success",
            )
        logger.info(
            "[MCP] Tool %s executed for caller=%s",
            tool_name,
            caller_id or "unknown",
        )
        return result
    except httpx.HTTPStatusError as e:
        status_code = e.response.status_code
        if status_code in (403, 404):
            logger.info(
                "[MCP] Tool %s returned invisible resource for caller=%s",
                tool_name,
                caller_id or "unknown",
            )
            _mcp_log_tool_audit(
                caller_id=caller_id,
                role=caller_role,
                tool_name=tool_name,
                parameters=audit_parameters,
                outcome="error",
                error_class="HTTPStatusError",
            )
            return {"success": False, "error": "Resource not found"}
        if status_code == 422:
            _mcp_log_tool_audit(
                caller_id=caller_id,
                role=caller_role,
                tool_name=tool_name,
                parameters=audit_parameters,
                outcome="error",
                error_class="HTTPStatusError",
            )
            return {"success": False, "error": "Invalid tool input"}
        logger.error(
            "[MCP] Tool %s failed with HTTP %s for caller=%s",
            tool_name,
            status_code,
            caller_id or "unknown",
        )
        _mcp_log_tool_audit(
            caller_id=caller_id,
            role=caller_role,
            tool_name=tool_name,
            parameters=audit_parameters,
            outcome="error",
            error_class="HTTPStatusError",
        )
        return {"success": False, "error": "Tool execution failed"}
    except ValueError:
        _mcp_log_tool_audit(
            caller_id=caller_id,
            role=caller_role,
            tool_name=tool_name,
            parameters=audit_parameters,
            outcome="error",
            error_class="ValueError",
        )
        return {"success": False, "error": "Invalid tool input"}
    except PermissionError as e:
        is_rate_limit = "rate limit" in str(e).lower()
        error = "Rate limit exceeded" if is_rate_limit else "Resource not found"
        # #154: distinguish rate-limit denials from generic permission
        # errors. The schema's CHECK constraint accepts both "denied"
        # and "error", but operators querying the audit log for
        # rate-limit events shouldn't have to substring-match the
        # error_class. A separate outcome makes
        #   SELECT * FROM mcp_audit_log WHERE outcome = 'denied'
        # cheap and unambiguous.
        outcome = "denied" if is_rate_limit else "error"
        _mcp_log_tool_audit(
            caller_id=caller_id,
            role=caller_role,
            tool_name=tool_name,
            parameters=audit_parameters,
            outcome=outcome,
            error_class=type(e).__name__,
        )
        return {"success": False, "error": error}
    except Exception as e:
        logger.error(
            "[MCP] Tool %s failed with %s for caller=%s",
            tool_name,
            type(e).__name__,
            caller_id or "unknown",
            exc_info=True,
        )
        _mcp_log_tool_audit(
            caller_id=caller_id,
            role=caller_role,
            tool_name=tool_name,
            parameters=audit_parameters,
            outcome="error",
            error_class=type(e).__name__,
        )
        return {"success": False, "error": "Tool execution failed"}
    finally:
        if context_tokens is not None:
            reset_mcp_backend_context(context_tokens)


__all__ = [
    "TOOL_REGISTRY",
    "TOOLS",
    "_backend_headers",
    "_mcp_assert_memory_readable",
    "_mcp_is_root",
    "_mcp_user_required",
    "_mnemos_base",
    "_rest_delete",
    "_rest_get",
    "_rest_post",
    "_tool",
    "current_mcp_backend_api_key",
    "current_mcp_backend_namespace",
    "current_mcp_backend_role",
    "current_mcp_backend_user_id",
    "execute_tool",
    "reset_mcp_backend_context",
    "set_mcp_backend_context",
    "tool_branch_memory",
    "tool_bulk_create_memories",
    "tool_checkout_memory",
    "tool_get_memory_version",
    "tool_list_memory_versions",
    "tool_create_memory",
    "tool_delete_memory",
    "tool_delete_triple",
    "tool_diff_memory_commits",
    "tool_get_memory",
    "tool_get_stats",
    "tool_graeae_consult",
    "tool_graeae_get_consultation",
    "tool_input_schema",
    "tool_kg_create_triple",
    "tool_kg_search",
    "tool_kg_timeline",
    "tool_kronos_anomalies",
    "tool_kronos_forecast",
    "tool_list_deletions",
    "tool_list_memories",
    "tool_log_memory",
    "tool_pantheon_list_models",
    "tool_pantheon_route_explain",
    "tool_recommend_model",
    "tool_search_memories",
    "tool_update_memory",
    "tool_update_triple",
    "user_from_context",
]
