"""A single URL fetched through MNEMOS's untrusted outbound policy."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

from mnemos.core.safe_http import FEDERATION_POLICY, make_untrusted_client, read_bounded_body
from mnemos.domain.intake.connector import FetchLimits, FetchedAt, FetchedDocument, FetchRefusal, IntakeConnector

CONTENT_TYPES = frozenset({"text/plain", "text/markdown", "text/html", "text/csv"})


class SingleURLConnector(IntakeConnector):
    name = "single_url"

    async def validate_config(self, config: Mapping[str, Any]) -> dict[str, Any]:
        url, accept = config.get("url"), config.get("accept", sorted(CONTENT_TYPES))
        if not isinstance(url, str):
            raise ValueError("url must be a string")
        parsed = urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("url must be an HTTP(S) URL without credentials")
        if not isinstance(accept, list) or not accept or any(item not in CONTENT_TYPES for item in accept):
            raise ValueError("accept must narrow the supported content types")
        return {"url": url, "accept": frozenset(accept)}

    async def fetch(self, cfg: Any, *, since: FetchedAt | None, limits: FetchLimits) -> FetchedDocument | FetchRefusal:
        if limits.max_bytes <= 0 or limits.timeout_seconds <= 0:
            return FetchRefusal("size_bound" if limits.max_bytes <= 0 else "time_bound")
        try:
            client, validated = await make_untrusted_client(
                cfg["url"], policy=FEDERATION_POLICY, timeout=limits.timeout_seconds
            )
            async with client:
                async with asyncio.timeout(limits.timeout_seconds):
                    async with client.stream("GET", validated.url) as response:
                        if response.is_redirect:
                            return FetchRefusal("redirect_cap")
                        media_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                        if media_type not in cfg["accept"]:
                            return FetchRefusal("content_type")
                        if response.status_code >= 400:
                            return FetchRefusal("transport_failure")
                        body = await read_bounded_body(response, FEDERATION_POLICY.body_limit(limits.max_bytes))
            return FetchedDocument(body, cfg["url"], kind="url")
        except TimeoutError:
            return FetchRefusal("time_bound")
        except Exception as exc:
            from mnemos.core.safe_http import OutboundResponseTooLarge

            return FetchRefusal("size_bound" if isinstance(exc, OutboundResponseTooLarge) else "transport_failure")
