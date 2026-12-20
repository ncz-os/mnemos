"""Optional periodic federation journal compaction (F-4).

Compaction itself is a bounded operation: ``FederationRepository.compact_journal``
removes at most one batch of superseded journal events inside the caller's
transaction, and an operator can always run it by hand (``mnemos db
compact-federation-journal``). What this module adds is an *owned* schedule:
when the operator sets ``MNEMOS_FEDERATION_JOURNAL_COMPACTION_INTERVAL_SECONDS``
to a positive value, the server process runs the bounded drain on that cadence
instead of relying on someone remembering to run the CLI.

The schedule is off by default (interval ``0``). Even when it is on, the
existing switch still governs the work: with
``MNEMOS_FEDERATION_JOURNAL_COMPACTION=0`` the loop resolves its batch to
nothing and every call reports zero. The two are deliberately separate knobs --
"may the journal be compacted at all" is a retention decision, "does this node
do it on a timetable" is an operational one.

Lifecycle supervision lives in ``mnemos/api/lifecycle_hooks.py``; this worker
knows how to do the work.

Safety properties the loop preserves from the manual path:

* Every batch is its own transaction, so the row locks a run holds cover at
  most ``batch`` events at a time -- never the whole eligible set.
* A run stops after ``max_batches`` transactions, or on the first short batch,
  so a very large backlog is spread over several ticks instead of one long
  transaction.
* Nothing is remembered between ticks. Eligibility is a predicate over the
  stored rows (published, older than the retention window, not the newest
  event of its memory), so a restart, a crash between two batches or a skipped
  tick loses no progress: the remaining events are exactly as eligible on the
  next pass.
* Cancellation is an ordinary shutdown: the in-flight batch commits or rolls
  back on its own, and the loop exits without touching anything else.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

logger = logging.getLogger(__name__)

#: Default cadence when the loop is constructed without one. Matches the
#: ``MNEMOS_FEDERATION_JOURNAL_COMPACTION_INTERVAL_SECONDS`` default of
#: "no schedule"; a caller that wants the loop to run passes a positive value.
DEFAULT_INTERVAL_SECONDS = 0.0


def journal_compaction_scheduled(settings: Any) -> bool:
    """True when the operator asked this node to compact on a timetable."""
    interval = float(getattr(settings.federation, "journal_compaction_interval_seconds", 0.0) or 0.0)
    return interval > 0


async def compact_journal_once(
    backend: Any,
    *,
    older_than_days: int,
    batch: int,
    max_batches: int,
) -> int:
    """One scheduled run: drain up to ``max_batches`` bounded batches.

    Delegates to the repository's :meth:`compact_journal_all`, which opens one
    transaction per batch through the backend facade. A backend whose journal
    repository is the ABC no-op returns ``0`` here without writing anything --
    the run reports "nothing to do" rather than pretending to compact.
    """
    return await backend.federation.compact_journal_all(
        older_than_days=older_than_days,
        batch=batch,
        max_batches=max_batches,
    )


async def federation_journal_compaction_loop(
    backend: Any,
    *,
    interval_seconds: float | None = None,
    older_than_days: int | None = None,
    batch: int | None = None,
    max_batches: int | None = None,
    settings: Any = None,
    on_started: Any = None,
    on_success: Any = None,
    on_error: Any = None,
    initial_delay: float = 0.0,
) -> None:
    """Run bounded compaction every ``interval_seconds`` until cancelled.

    Every parameter defaults to the corresponding ``settings.federation``
    value, so the lifespan hook passes only the backend. ``interval_seconds``
    of ``0`` means "no schedule": the loop returns immediately (and the hook
    never starts it in that case). Exceptions from one run are logged and
    reported through ``on_error`` and do not end the loop -- a transient
    database error on one tick must not disable compaction until restart.
    """
    if settings is None:
        from mnemos.core.config import get_settings

        settings = get_settings()
    federation = settings.federation
    interval = float(
        getattr(federation, "journal_compaction_interval_seconds", 0.0) if interval_seconds is None else interval_seconds
    )
    if interval <= 0:
        logger.info("federation journal compaction schedule disabled (interval <= 0)")
        return
    older = int(
        getattr(federation, "journal_compaction_older_than_days", 30) if older_than_days is None else older_than_days
    )
    cap = int(getattr(federation, "journal_compaction_batch", 500) if batch is None else batch)
    passes = int(
        getattr(federation, "journal_compaction_max_batches", 20) if max_batches is None else max_batches
    )

    logger.info(
        "federation journal compaction enabled: interval=%.1fs older_than_days=%d batch=%d max_batches=%d",
        interval,
        older,
        cap,
        passes,
    )
    if on_started is not None:
        on_started()
    if initial_delay > 0:
        await asyncio.sleep(initial_delay)
    while True:
        try:
            removed = await compact_journal_once(
                backend,
                older_than_days=older,
                batch=cap,
                max_batches=passes,
            )
            if on_success is not None:
                on_success()
            if removed:
                logger.info("federation journal compaction removed %d event(s)", removed)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - one failed tick must not stop the schedule
            if on_error is not None:
                on_error(exc)
            logger.exception("federation journal compaction run failed")
        await asyncio.sleep(interval)


async def main() -> None:
    """Run the loop against the configured persistence backend."""
    from mnemos.core.config import get_settings
    from mnemos.core.lifecycle import build_configured_persistence_backend

    settings = get_settings()
    if not journal_compaction_scheduled(settings):
        logger.info("federation journal compaction schedule disabled (interval <= 0)")
        return
    _backend_type, backend = await build_configured_persistence_backend()
    try:
        await federation_journal_compaction_loop(backend, settings=settings)
    finally:
        await backend.close()


if __name__ == "__main__":
    asyncio.run(main())
