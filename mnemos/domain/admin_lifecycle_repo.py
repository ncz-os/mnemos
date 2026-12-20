"""Admin lifecycle repository — compatibility forwarder.

The storage-adapter bodies live in
``mnemos.persistence.admin_lifecycle`` (ABC-first: storage work is
delivered as ABC method → backends → facade → caller). This module
re-exports the repository and its errors so existing imports and
monkeypatch targets (``mnemos.domain.admin_lifecycle_repo``) keep
working without change.
"""

from __future__ import annotations

from mnemos.persistence.admin_lifecycle import (
    AdminLifecycleRepository,
    DeletionRequestActiveDuplicateError,
    DeletionRequestOverlapError,
)

__all__ = [
    "AdminLifecycleRepository",
    "DeletionRequestActiveDuplicateError",
    "DeletionRequestOverlapError",
]
