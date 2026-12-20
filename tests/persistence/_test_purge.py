"""Cleanup only rows belonging to explicitly supported contract namespaces."""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

# Child tables precede their parent tables. Identifiers are never caller supplied.
_SUITE_TABLES = {
    "kronos-contract-": ("memories",),
    "other-kronos-contract-": ("memories",),
    "feedback-contract-": ("pinakes_review_rejections", "pinakes_review"),
    "tiered-read-contract-": ("pinakes_record_sources", "pinakes_record_claims", "pinakes_records"),
    "compiled-records-contract-": ("pinakes_record_sources", "pinakes_record_claims", "pinakes_records"),
}


async def purge_pinakes_namespace(
    execute: Callable[..., Awaitable[Any]], backend: Any, *, suite_prefix: str, namespace: str
) -> None:
    """Delete one suite-owned namespace; do not accept patterns or arbitrary tables."""
    if suite_prefix not in _SUITE_TABLES:
        raise ValueError("unknown test namespace prefix")
    if not namespace.startswith(suite_prefix) or not re.fullmatch(r"[A-Za-z0-9-]+", namespace):
        raise ValueError("namespace is not owned by the test suite")
    if len(namespace) == len(suite_prefix):
        raise ValueError("test namespace must have a nonempty suffix")
    for table in _SUITE_TABLES[suite_prefix]:
        await execute(backend, f"DELETE FROM {table} WHERE namespace = ?", (namespace,))


# Child tables precede their parent. The id a caller hands in must carry one
# of the registered run tags, so a fixed literal can never name a live row.
_MEMORY_ROW_TABLES = (
    ("memory_versions", "memory_id"),
    ("memory_branches", "memory_id"),
    ("memories", "id"),
)
_MEMORY_ID = re.compile(r"\A(?:actor|apv|ln|rr|origin)-[0-9a-f]{12}-[A-Za-z0-9._-]+\Z")
# One fixed id is also allowed: the audit-actor contract replays a golden
# version-one entry whose memory id is a literal. Exact match only.
_GOLDEN_MEMORY_IDS = frozenset({"mem_1790000000000_f1x7ur"})
_DELETION_OWNER = re.compile(r"\Afence-[0-9a-f]{8}\Z")


async def purge_owned_memories(
    execute: Callable[..., Awaitable[Any]],
    backend: Any,
    *,
    ids: list[str] | tuple[str, ...],
    include_audit_chain: bool = False,
) -> None:
    """Delete the rows one run-tagged set of memory ids owns; idempotent.

    Every id must be shaped ``<contract>-<run tag>-<name>``, the form the
    contract modules build from their per-process tag, so a literal or a
    caller-supplied pattern is refused instead of deleting live data.
    """
    if not ids:
        return
    for memory_id in ids:
        if not isinstance(memory_id, str) or not (
            _MEMORY_ID.match(memory_id) or memory_id in _GOLDEN_MEMORY_IDS
        ):
            raise ValueError("memory id is not owned by a registered contract")
    if include_audit_chain:
        from mnemos.audit.route_helper import memory_id_to_audit_bytes

    for memory_id in ids:
        if include_audit_chain:
            await execute(
                backend,
                "DELETE FROM memory_audit_chain WHERE memory_id = ?",
                (memory_id_to_audit_bytes(memory_id),),
            )
        for table, column in _MEMORY_ROW_TABLES:
            await execute(backend, f"DELETE FROM {table} WHERE {column} = ?", (memory_id,))


async def purge_owned_deletion_requests(
    execute: Callable[..., Awaitable[Any]], backend: Any, *, owner: str, namespace: str | None
) -> None:
    """Delete the fence request one run-tagged owner seeded; idempotent."""
    if not isinstance(owner, str) or not _DELETION_OWNER.match(owner):
        raise ValueError("deletion-request owner is not owned by a registered contract")
    await execute(
        backend,
        "DELETE FROM deletion_requests WHERE target_user_id = ? AND "
        "((target_namespace = ?) OR (target_namespace IS NULL AND ? IS NULL))",
        (owner, namespace, namespace),
    )


#: Hex digits in a sleeping-peer run token. The peer name is
#: ``sleeping-peer-contract-<token>-<label>`` and the ``federation_peer_name_format``
#: check allows at most 64 characters, so the token stays short: 23 + 8 + 1 leaves
#: 32 characters for the label.
RUN_TOKEN_LENGTH = 8


def new_sleeping_peer_run_token() -> str:
    """Return a fresh random ownership token of ``RUN_TOKEN_LENGTH`` hex digits."""
    return uuid.uuid4().hex[:RUN_TOKEN_LENGTH]


async def purge_sleeping_peer_rows(handle: Any, *, run_token: str) -> None:
    """Delete only peer URLs carrying this test run's random ownership token."""
    if not re.fullmatch(rf"[0-9a-f]{{{RUN_TOKEN_LENGTH}}}", run_token):
        raise ValueError("invalid sleeping-peer test run token")
    prefix = f"https://sleeping-peer-contract-{run_token}-"
    async with handle.transaction() as tx:
        for peer in await handle.backend.federation.list_peers(tx):
            url = str(peer["base_url"])
            suffix = url[len(prefix) :] if url.startswith(prefix) else ""
            if re.fullmatch(r"[1-9][0-9]*\.invalid", suffix):
                await handle.backend.federation.delete_peer(tx, str(peer["id"]))
