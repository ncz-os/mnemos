"""Compatibility re-export for asyncpg pool plumbing.

The implementation moved to :mod:`mnemos.persistence.pool` — the acquire
timeout proxy, the acquire/retry/transaction helpers and the
infrastructure-error predicate are PostgreSQL driver-boundary plumbing and
now live under ``mnemos/persistence/`` (the layer that owns pool access).

This module stays importable so existing imports keep resolving; the names
below are the *same objects* as the ones in ``mnemos.persistence.pool``
(the module re-exports, it does not re-define, so exception identity and
``isinstance`` checks across both import paths agree). New code should
import from ``mnemos.persistence.pool``; this shim carries no behaviour of
its own and can be retired once no caller names it.
"""

from __future__ import annotations

from mnemos.persistence.pool import (  # noqa: F401
    DEFAULT_ACQUIRE_TIMEOUT,
    INFRASTRUCTURE_ERRORS,
    RETRY_DELAY_SECONDS,
    PoolManager,
    TimeoutPool,
    _begin_sql,
    _ISOLATION_LEVELS,
    _TRANSIENT_ERRORS,
    get_pool_manager,
    is_infrastructure_error,
    wrap_pool_with_timeout,
)

__all__ = [
    "DEFAULT_ACQUIRE_TIMEOUT",
    "RETRY_DELAY_SECONDS",
    "INFRASTRUCTURE_ERRORS",
    "is_infrastructure_error",
    "TimeoutPool",
    "wrap_pool_with_timeout",
    "PoolManager",
    "get_pool_manager",
]
