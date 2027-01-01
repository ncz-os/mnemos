"""Register ``MNEMOS_API_KEY`` as the first root API key of a new install.

A fresh server with authentication on has an empty ``api_keys`` table, and
creating a key over the API needs a root key. When the operator sets
``MNEMOS_API_KEY``, startup registers it for the ``default`` root user. Only the
PostgreSQL and SQLite schemas create that user, so it is created here on the
other backends. An existing ``default`` user is never promoted.

It acts only while ``api_keys`` holds no row at all, so an install that already
has keys is never changed and a revoked or deleted-and-replaced key set is not
overridden.
"""

from __future__ import annotations

import hashlib
import logging
from typing import Any

from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

logger = logging.getLogger(__name__)

MIN_KEY_LENGTH = 32
_ROOT_USER = "default"


async def seed_bootstrap_api_key(backend: Any, settings: Any) -> bool:
    """Store the configured key if no API key exists yet. True when stored."""
    try:
        if not settings.auth.enabled:
            return False
        raw_key = settings.server.api_key.strip()
        async with backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            if await ops.scalar("SELECT COUNT(*) FROM api_keys"):
                return False
            if not raw_key:
                logger.warning(
                    "Authentication is on and no API key exists. Set MNEMOS_API_KEY "
                    "(at least %d characters) and restart to create the first root key.",
                    MIN_KEY_LENGTH,
                )
                return False
            if len(raw_key) < MIN_KEY_LENGTH:
                logger.warning(
                    "MNEMOS_API_KEY is shorter than %d characters and was not registered. "
                    "Generate one with: openssl rand -hex 32",
                    MIN_KEY_LENGTH,
                )
                return False
            role = await ops.scalar("SELECT role FROM users WHERE id = ?", _ROOT_USER)
            if role is None:
                await ops.execute(
                    "INSERT INTO users (id, display_name, role, namespace) VALUES (?, ?, 'root', 'default')",
                    _ROOT_USER,
                    "Default User",
                )
            elif role != "root":
                logger.warning("User '%s' is not root; MNEMOS_API_KEY was not registered.", _ROOT_USER)
                return False
            await backend.oauth.create_api_key(
                tx,
                user_id=_ROOT_USER,
                key_hash=hashlib.sha256(raw_key.encode()).hexdigest(),
                key_prefix=raw_key[:8],
                label="bootstrap (MNEMOS_API_KEY)",
            )
    except Exception:
        # Another process may have stored it first. Startup carries on; a
        # server with no key answers 401 and logs this.
        logger.warning("The first API key was not stored", exc_info=True)
        return False
    logger.info("Registered MNEMOS_API_KEY as the first root API key")
    return True
