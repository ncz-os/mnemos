"""PINAKES compiled-record routes: the tiered, token-budgeted read (V8-P04).

``GET /v1/pinakes/records/read`` serves compiled knowledge in tiers under
a caller-supplied token budget (``docs/PINAKES.md``; ``docs/ID_EGO_ARCHITECTURE.md``
sections 3 and 10):

* tier 0 — index: titles and ids;
* tier 1 — summaries: the one-line gist of each record;
* tier 2 — full cited records: body, claims and provenance.

The response states which tier was served, the tokens used against the
budget, and which items were cut. Token counting is deterministic and
engine-neutral (:mod:`mnemos.core.tokens`); the rows are read through the
compiled-record ABC, which every shipped engine advertises, so the read is
served on all six engines and answers 503 where the capability is not
advertised.

Namespace and visibility rules are the existing read paths' rules, applied
here exactly as ``GET /v1/memories`` applies them: a non-root principal may
name only its own namespace (403 otherwise, never a silent narrowing), and
the secret vault is never enumerated — the compiled-record layer is
namespace-scoped and the vault namespace is excluded by the same read
scope the memory reads pin.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Optional

from fastapi import APIRouter, Body, Depends, HTTPException, Query

from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.persistence_helpers import backend_or_503, require_write_allowed
from mnemos.api.read_policy import _should_frame_data
from mnemos.core.injection_defense import frame_untrusted
from mnemos.core.secret_detection import redact_content
from mnemos.core.config import pinakes_compile_enabled
from mnemos.core.security import is_root
from mnemos.domain.pinakes.llm_compiler import CompileModelError, model_compiler_from_settings, slug_for_subject
from mnemos.domain.pinakes.agent_pack import (
    AGENT_PACK_FORMAT,
    EXPORT_MAX_WINDOW_LIMIT,
    AgentPackArgumentError,
    AgentPackCollisionError,
    AgentPackScopeError,
    AgentPackTooLargeError,
    export_agent_pack,
    import_envelope,
    pack_envelope,
    verify_pack,
)
from mnemos.domain.pinakes.tiered_read import (
    DEFAULT_TOKEN_BUDGET,
    MAX_RECORDS_PER_READ,
    MAX_TOKEN_BUDGET,
    READ_TIERS,
    read_compiled_records,
    resolve_read_scope,
)

router = APIRouter(prefix="/v1/pinakes", tags=["pinakes"])

#: The free-form text fields a served item may carry. Each is redacted
#: (credential spans masked) and then framed as untrusted reference data —
#: the two gates every default read path applies. The stable identifiers a
#: caller addresses a record by (``slug``, ``revision``,
#: ``source_memory_id``, ``content_hash``) are NOT in this set: they stay
#: machine-readable as stored.
_TEXT_FIELDS = ("title", "gist", "body")


@router.get("/records/read")
async def read_records(
    namespace: Optional[str] = Query(
        None,
        max_length=128,
        description=(
            "Corpus namespace to read. A non-root principal may name only "
            "its own namespace; root may name any. Omit to read the "
            "caller's own namespace."
        ),
    ),
    budget: int = Query(
        DEFAULT_TOKEN_BUDGET,
        ge=1,
        le=MAX_TOKEN_BUDGET,
        description="Token budget the read serves under (estimator-counted).",
    ),
    tier: Optional[int] = Query(
        None,
        description=(
            "Explicit tier to serve (0 index, 1 summaries, 2 full cited "
            "records). Omit to serve the highest tier the budget carries."
        ),
    ),
    state: Optional[str] = Query(
        None,
        description="Narrow to one servable lifecycle state (compiled, verified, published).",
    ),
    limit: int = Query(
        MAX_RECORDS_PER_READ,
        ge=1,
        le=MAX_RECORDS_PER_READ,
        description="Maximum record window the read pages through.",
    ),
    user: UserContext = Depends(get_current_user),
) -> dict:
    """Read compiled records in tiers under a token budget."""
    backend = backend_or_503()
    root = is_root(user)
    if not root and namespace and namespace != user.namespace:
        # Same refusal the memory list applies: a cross-namespace request
        # is rejected explicitly, never silently scoped and hidden.
        raise HTTPException(
            status_code=403,
            detail="cross-namespace read requires root",
        )
    try:
        scope = resolve_read_scope(namespace, user)
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if tier is not None and tier not in READ_TIERS:
        raise HTTPException(status_code=400, detail=f"tier must be one of {list(READ_TIERS)}")
    try:
        result = await read_compiled_records(
            backend,
            namespace=scope,
            budget=budget,
            tier=tier,
            state=state,
            limit=limit,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    # Redact-at-retrieval on every served text field (the default read
    # gate: credential spans masked for everyone on the default path),
    # then the untrusted-data frame on the free-form text.
    for item in result.get("items") or []:
        if not isinstance(item, dict):
            continue
        for key in _TEXT_FIELDS:
            if isinstance(item.get(key), str):
                item[key] = redact_content(item[key])
        for claim in item.get("claims") or []:
            if isinstance(claim, dict) and isinstance(claim.get("claim_text"), str):
                claim["claim_text"] = redact_content(claim["claim_text"])
    if _should_frame_data(user):
        for item in result.get("items") or []:
            if not isinstance(item, dict):
                continue
            for key in _TEXT_FIELDS:
                value = item.get(key)
                if isinstance(value, str) and value:
                    item[key] = frame_untrusted(value)
            for claim in item.get("claims") or []:
                if isinstance(claim, dict):
                    value = claim.get("claim_text")
                    if isinstance(value, str) and value:
                        claim["claim_text"] = frame_untrusted(value)
    return result


@router.get("/packs/export")
async def export_pack(
    namespace: Optional[str] = Query(
        None,
        max_length=128,
        description=(
            "Corpus namespace to export. A non-root principal may name only "
            "its own namespace; root may name any. Omit to export the "
            "caller's own namespace."
        ),
    ),
    tier: int = Query(
        2,
        description=(
            "Export tier (0 index, 1 summaries, 2 full cited records). "
            "Tier 2 reads claims and provenance; tiers 0 and 1 do not."
        ),
    ),
    state: Optional[str] = Query(
        None,
        description="Narrow to one servable lifecycle state (compiled, verified, published).",
    ),
    limit: int = Query(
        1000,
        ge=1,
        le=EXPORT_MAX_WINDOW_LIMIT,
        description="Record-window bound the ABC enforces; a full window reports truncated.",
    ),
    user: UserContext = Depends(get_current_user),
) -> dict:
    """Export one namespace's compiled records as an agent pack."""
    from mnemos.persistence.base import BackendCapabilityMissing

    backend = backend_or_503()
    if not is_root(user) and namespace and namespace != user.namespace:
        raise HTTPException(
            status_code=403,
            detail="cross-namespace read requires root",
        )
    try:
        pack, accounting = await export_agent_pack(
            backend,
            namespace=namespace,
            user=user,
            tier=tier,
            state=state,
            limit=limit,
        )
    except BackendCapabilityMissing as exc:
        raise HTTPException(status_code=503, detail=str(exc.detail)) from exc
    except AgentPackScopeError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except AgentPackTooLargeError as exc:
        detail: dict = {"reason": exc.reason, "measured": dict(exc.measured)}
        raise HTTPException(status_code=413, detail=detail) from exc
    except (AgentPackArgumentError, AgentPackCollisionError) as exc:
        detail = {"reason": exc.reason, "measured": dict(exc.measured)}
        raise HTTPException(status_code=400, detail=detail) from exc
    envelope = pack_envelope(pack, accounting)
    if envelope.get("format") != AGENT_PACK_FORMAT:
        raise HTTPException(status_code=500, detail="agent pack export produced an unknown format")
    return envelope


def _pack_entries(payload: Mapping[str, object]) -> tuple[Mapping[str, str], list[str]]:
    rows = payload.get("entries")
    if not isinstance(rows, list):
        raise HTTPException(status_code=400, detail="entries must be a list")
    contents: dict[str, str] = {}
    paths: list[str] = []
    for row in rows:
        if (
            not isinstance(row, Mapping)
            or not isinstance(row.get("path"), str)
            or not isinstance(row.get("content"), str)
        ):
            raise HTTPException(status_code=400, detail="each entry must include path and content text")
        paths.append(row["path"])
        contents[row["path"]] = row["content"]
    return contents, paths


@router.post("/packs/verify")
async def verify_agent_pack(payload: dict = Body(...)) -> dict:
    """Verify an agent-pack envelope without accessing persistence."""
    manifest = payload.get("manifest")
    if not isinstance(manifest, Mapping):
        raise HTTPException(status_code=400, detail="manifest must be an object")
    entries, paths = _pack_entries(payload)
    result = verify_pack(manifest, entries, paths)
    return {"ok": result.ok, "drift_codes": list(result.drift_codes)}


COMPILE_MAX_MEMORY_IDS = 50


@router.post("/compile")
async def compile_records(payload: dict = Body(...), user: UserContext = Depends(get_current_user)) -> dict:
    """Compile raw memories into cited records with the configured model (root only, off by default)."""
    from mnemos.core.pinakes_rules import CompileError
    from mnemos.persistence.base import StaleContentHash
    from mnemos.persistence.pinakes_compiler import PinakesCompiler

    require_write_allowed()
    if not is_root(user):
        raise HTTPException(status_code=403, detail="compile requires root")
    if not pinakes_compile_enabled():
        raise HTTPException(status_code=403, detail="PINAKES compile is disabled")
    namespace = payload.get("namespace")
    memory_ids = payload.get("memory_ids")
    if not isinstance(namespace, str) or not namespace.strip():
        raise HTTPException(status_code=400, detail="namespace is required")
    if (
        not isinstance(memory_ids, list)
        or not memory_ids
        or len(memory_ids) > COMPILE_MAX_MEMORY_IDS
        or not all(isinstance(item, str) and item for item in memory_ids)
    ):
        raise HTTPException(status_code=400, detail=f"memory_ids must be a list of 1 to {COMPILE_MAX_MEMORY_IDS} ids")
    try:
        model = model_compiler_from_settings()
    except CompileModelError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    compiler = PinakesCompiler.from_backend(backend_or_503(), model)
    try:
        plans = await compiler.compile_sources(namespace=namespace, memory_ids=memory_ids)
    except CompileModelError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except StaleContentHash as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except CompileError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    usage = model.usage
    return {
        "namespace": namespace,
        "records": [
            {
                "slug": slug_for_subject(plan.subject),
                "subject": plan.subject,
                "claims": len(plan.claims),
            }
            for plan in plans
        ],
        "usage": {
            "prompt_tokens": usage.prompt_tokens,
            "completion_tokens": usage.completion_tokens,
            "calls": usage.calls,
            "estimated": usage.estimated,
        },
    }


@router.post("/packs/import")
async def import_agent_pack(payload: dict = Body(...), user: UserContext = Depends(get_current_user)) -> dict:
    """Import a verified envelope through the existing compiled-record repository."""
    require_write_allowed()
    namespace = payload.get("namespace")
    manifest = payload.get("manifest")
    if not isinstance(namespace, str) or not isinstance(manifest, Mapping):
        raise HTTPException(status_code=400, detail="namespace and manifest are required")
    entries, paths = _pack_entries(payload)
    if not is_root(user) and namespace != user.namespace:
        raise HTTPException(status_code=403, detail="cross-namespace write requires root")
    try:
        result = await import_envelope(
            backend_or_503(),
            namespace=namespace,
            user=user,
            manifest=manifest,
            entries=entries,
            entry_files=paths,
        )
    except AgentPackScopeError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except AgentPackTooLargeError as exc:
        raise HTTPException(status_code=413, detail={"reason": exc.reason, "measured": dict(exc.measured)}) from exc
    except (AgentPackArgumentError, AgentPackCollisionError) as exc:
        raise HTTPException(status_code=400, detail={"reason": exc.reason, "measured": dict(exc.measured)}) from exc
    return {
        "namespace": namespace,
        "outcomes": [
            {"slug": slug, "outcome": outcome.outcome, "reason": outcome.reason, "detail": outcome.detail}
            for slug, outcome in result.outcomes
        ],
        "imported": result.imported,
        "conflict_skipped": result.conflict_skipped,
        "refused": result.refused,
    }
