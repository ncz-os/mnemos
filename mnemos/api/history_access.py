"""Record reads of historical memory versions.

Search and get return the current row, so history is only read on purpose
(``checkout_memory``, ``get_memory_version`` and their REST routes). Each such
read is written to the caller's journal under :data:`HISTORY_READ_TOPIC`, so
an operator can later see which work was built on an old version. The entry
names the version, never its content.

Recording is best effort: it runs in its own transaction after the read and
never changes or fails the read.
"""

from __future__ import annotations

import logging
import uuid
from typing import Any

from mnemos.api.persistence_helpers import assert_scope_not_deleting, require_write_allowed

logger = logging.getLogger(__name__)

HISTORY_READ_TOPIC = "memory.checkout"


async def record_history_read(
    backend: Any,
    user: Any,
    *,
    memory_id: str,
    version_num: int,
    commit_hash: str | None,
    branch: str,
    via: str,
) -> None:
    """Journal one historical version read for ``user``."""
    try:
        require_write_allowed()
        async with backend.transactional() as tx:
            await assert_scope_not_deleting(
                backend,
                owner_id=user.user_id,
                namespace=user.namespace,
                tx=tx,
                user_role=user.role,
            )
            versions = await backend.memories.fetch_memory_versions(tx, memory_id, "main", user)
            head = max((row["version_num"] for row in versions), default=None)
            stale = branch != "main" or (head is not None and version_num < head)
            await backend.create_journal_entry(
                tx,
                entry_id=str(uuid.uuid4()),
                owner_id=user.user_id,
                namespace=user.namespace,
                entry_date=None,
                topic=HISTORY_READ_TOPIC,
                content=f"{via} read {memory_id} version {version_num} on {branch} (head on main: {head})",
                metadata={
                    "memory_id": memory_id,
                    "commit_hash": commit_hash,
                    "version_num": version_num,
                    "branch": branch,
                    "head_version_num": head,
                    "stale": stale,
                    "via": via,
                },
            )
    except Exception as exc:  # the read already succeeded; never fail it here
        logger.warning("history read of %s was not recorded: %s", memory_id, exc)
