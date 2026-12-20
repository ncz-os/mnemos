"""Retention worker loop.

Runs bounded retention passes for durable logs when enabled via config.
The API lifespan starts the worker when retention is enabled.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta

from mnemos.core.config import (
    retention_enabled,
    retention_federation_max_age_seconds,
    retention_federation_batch_size,
    retention_webhook_max_age_seconds,
    retention_webhook_batch_size,
    retention_nats_max_age_seconds,
    retention_nats_batch_size,
    retention_oauth_max_age_seconds,
    retention_oauth_batch_size,
    retention_agent_nonce_max_age_seconds,
    retention_agent_nonce_batch_size,
    retention_intake_max_age_seconds,
    retention_intake_batch_size,
    retention_sleep_seconds,
)
from mnemos.persistence.retention import RetentionPolicy

logger = logging.getLogger(__name__)


async def retention_worker(
    backend,
    *,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Run retention passes in bounded batches.

    The worker loops until stop_event is set. It is intended to be started only when
    retention is enabled.
    """
    if not retention_enabled():
        logger.info("Retention worker disabled")
        return

    retention_repo = getattr(backend, "_retention", None)
    if retention_repo is None:
        logger.warning("Backend has no retention repository")
        return

    policies = {
        "federation": RetentionPolicy(
            max_age_seconds=retention_federation_max_age_seconds(),
            batch_size=retention_federation_batch_size(),
        ),
        "webhook": RetentionPolicy(
            max_age_seconds=retention_webhook_max_age_seconds(),
            batch_size=retention_webhook_batch_size(),
        ),
        "nats": RetentionPolicy(
            max_age_seconds=retention_nats_max_age_seconds(),
            batch_size=retention_nats_batch_size(),
        ),
        "oauth": RetentionPolicy(
            max_age_seconds=retention_oauth_max_age_seconds(),
            batch_size=retention_oauth_batch_size(),
        ),
        "agent_nonces": RetentionPolicy(
            max_age_seconds=retention_agent_nonce_max_age_seconds(),
            batch_size=retention_agent_nonce_batch_size(),
        ),
    }

    sleep_seconds = retention_sleep_seconds()
    while True:
        if stop_event and stop_event.is_set():
            logger.info("Retention worker stopping")
            break

        now = datetime.utcnow()
        for name, operation in (
            ("federation", retention_repo.retain_federation_sync_log),
            ("webhook", retention_repo.retain_webhook_deliveries),
            ("nats", retention_repo.retain_nats_dispatch_log),
            ("oauth", retention_repo.retain_mcp_oauth_tokens),
            ("agent_nonces", retention_repo.retain_agent_identity_nonces),
        ):
            try:
                result = await operation(policies[name], now)
                logger.debug("Retention %s: deleted %s, more=%s", name, result.deleted, result.more)
            except Exception:
                logger.exception("Retention %s failed", name)

        intake_repo = getattr(backend, "source_intake", None)
        if intake_repo is not None:
            try:
                cutoff = (now - timedelta(seconds=retention_intake_max_age_seconds())).strftime(
                    "%Y-%m-%dT%H:%M:%S.%fZ"
                )
                async with backend.transactional() as tx:
                    deleted = await intake_repo.prune_intake_history(
                        tx, older_than=cutoff, limit=retention_intake_batch_size()
                    )
                logger.debug("Retention intake: pruned %s hashes", deleted)
            except Exception:
                logger.exception("Retention intake failed")

        try:
            if stop_event is not None:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_seconds)
            else:
                await asyncio.sleep(sleep_seconds)
        except asyncio.TimeoutError:
            continue
