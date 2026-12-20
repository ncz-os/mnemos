"""Engine-independent source connector contract."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from typing import Any, ClassVar


@dataclass(frozen=True)
class FetchLimits:
    max_bytes: int = 8 * 1024 * 1024
    timeout_seconds: float = 30.0


@dataclass(frozen=True)
class FetchedAt:
    content_hash: str | None
    retrieved_at: str | None


@dataclass(frozen=True)
class FetchedDocument:
    content: bytes | str
    ref: str
    kind: str = "document"
    title: str | None = None
    retrieved_at: str | None = None


@dataclass(frozen=True)
class FetchRefusal:
    reason: str


class IntakeConnector(ABC):
    """Turns one registered source into bounded fetched documents."""

    name: ClassVar[str]

    @abstractmethod
    async def validate_config(self, config: Mapping[str, Any]) -> Any:
        """Validate connector-specific configuration."""

    @abstractmethod
    async def fetch(
        self,
        cfg: Any,
        *,
        since: FetchedAt | None,
        limits: FetchLimits,
    ) -> FetchedDocument | FetchRefusal:
        """Fetch one document or return a typed refusal."""

    async def enumerate(
        self, cfg: Any, *, since: FetchedAt | None, limits: FetchLimits
    ) -> AsyncIterator[FetchedDocument | FetchRefusal]:
        """Yield this source's documents; single-document connectors use fetch."""
        yield await self.fetch(cfg, since=since, limits=limits)
