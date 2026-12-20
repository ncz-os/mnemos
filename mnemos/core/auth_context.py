"""Shared authentication context DTOs."""
from __future__ import annotations

from dataclasses import dataclass
from typing import List


@dataclass
class UserContext:
    user_id: str
    group_ids: List[str]
    role: str
    namespace: str
    authenticated: bool
    session_id: str | None = None
    # api_keys.id this context was resolved from (Bearer path only). Not part
    # of the identity: it exists so revocation can drop the exact cache entry
    # that authenticated with the key.
    api_key_id: str | None = None
    # Signed agent identity path only (V8-O08 J6). ``agent_id`` names the
    # acting agent distinctly from the principal; ``agent_scopes`` is the set of
    # rights the request holds after the principal's rights were narrowed by the
    # identity's scopes (never wider than the principal). Both stay None on every
    # other credential path.
    agent_id: str | None = None
    agent_scopes: tuple[str, ...] | None = None
