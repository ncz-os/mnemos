"""v6.2 M-2.2.1 audit-chain sealer worker.

Periodic loop (default 60s cadence) that:

1. Claims unsealed entries via ``backend.audit_chain.claim_unsealed_window``
   (FOR UPDATE SKIP LOCKED on PG / Oracle / Db2; single-writer on SQLite).
2. Builds a Merkle tree over ``SHA-256(entry_id || signature)`` leaves,
   pad-to-power-of-two with zeros (see ``mnemos.audit.merkle_root``).
3. Signs the root with the per-instance Ed25519 root key from
   ``MNEMOS_AUDIT_ROOT_PRIVKEY``.
4. INSERTs the (global_root, signature, window) row into
   ``memory_audit_roots`` AND UPDATEs each claimed entry's
   ``global_root`` + ``global_seq`` — both writes in the same tx so
   the seal commits atomically.

Design ref: docs/v6.2-nexus-pattern-adoption.md § 1 "Global Merkle root".

The whole sealer is no-op when ``MNEMOS_AUDIT_CHAIN`` is unset or set
to something other than ``on`` — same opt-in switch the route handler
checks before calling ``build_entry``.

Startup and ownership
---------------------
The sealer is an owned worker: one object owns its task from start to
stop, and every supported entry point goes through that object.

* In-process (the API): :func:`mnemos.api.lifecycle_hooks._audit_sealer_worker`
  builds an :class:`AuditSealer` and returns ``sealer.run()``, which the
  lifespan tracks and cancels on shutdown.
* Standalone (no API): :func:`main` builds the configured persistence
  backend and runs the same worker loop as its own service, e.g.
  ``python -m mnemos.workers.audit_sealer``.

Windows are sealed on a fixed cadence (``--poll-interval``), not just at
shutdown, so a running sealer produces sealed roots that the
``/v1/audit/inclusion_proof`` route can serve.

Duplicate writers
-----------------
``claim_unsealed_window`` serialises concurrent claimers on Postgres,
Oracle, Db2, MySQL and MariaDB (row-level claim under lock), so several
sealers fenced against the same server are safe there. SQLite is
single-writer: a second sealer against the same database file would
contend for the write lock on every window. :func:`main` therefore takes
an exclusive advisory lock on a sibling ``<db>.audit-sealer.lock`` file
before it starts, refuses with a clear message when another sealer
already holds it, and releases the lock when the loop stops.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from datetime import datetime, timezone
from typing import Any, Callable

from mnemos.audit import (
    load_root_keypair,
    merkle_leaf,
    merkle_root,
)
from mnemos.core.config import audit_chain_enabled_flag
from mnemos.persistence.base import AuditPersistence

logger = logging.getLogger(__name__)


DEFAULT_WINDOW_SECONDS = 60
DEFAULT_BATCH_SIZE = 1000
DEFAULT_POLL_INTERVAL = 60


def _coerce_iso8601(value: Any) -> str:
    """Normalize a backend-provided ``signed_at`` to ISO 8601 string.

    Postgres returns ``datetime``; Oracle / Db2 also return ``datetime``;
    SQLite returns ``str`` already. Format mask matches what
    ``OracleAuditChainRepository.insert_audit_entry`` accepts.
    """
    if hasattr(value, "isoformat"):
        return value.isoformat()  # type: ignore[attr-defined]
    return str(value)


class AuditSealer:
    """Sealer worker bound to a single backend.

    Owns exactly one task. The claim path takes a row lock so several
    sealer instances against the SAME server coexist on Postgres,
    Oracle, Db2, MySQL and MariaDB (e.g. for high availability);
    single-writer SQLite would contend, so deploy one sealer per SQLite
    database — :func:`main` enforces that with an advisory lock.
    """

    def __init__(
        self,
        backend: AuditPersistence,
        *,
        window_seconds: int = DEFAULT_WINDOW_SECONDS,
        batch_size: int = DEFAULT_BATCH_SIZE,
        poll_interval: int = DEFAULT_POLL_INTERVAL,
    ) -> None:
        if backend.audit_chain is None:
            raise ValueError(
                "backend has no audit_chain repository; cannot seal (check MNEMOS_AUDIT_CHAIN env + backend impl)"
            )
        self._backend = backend
        self._window_seconds = max(int(window_seconds), 1)
        self._batch_size = max(int(batch_size), 1)
        self._poll_interval = max(int(poll_interval), 1)
        self._root_priv, self._root_pub = load_root_keypair()
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None

    @property
    def root_pubkey(self) -> bytes:
        return self._root_pub

    async def run_once(self) -> int:
        """Seal one window. Returns number of entries sealed.

        Empty window returns 0 — sealer caller sleeps and retries.
        """
        async with self._backend.transactional() as tx:
            claimed = await self._backend.audit_chain.claim_unsealed_window(
                tx,
                max_window_seconds=self._window_seconds,
                limit=self._batch_size,
            )
            if not claimed:
                return 0

            # Build Merkle tree over leaf-hashed entries.
            leaves = [merkle_leaf(r["entry_id"], r["signature"]) for r in claimed]
            root = merkle_root(leaves)

            # Sign the root with the per-instance root key.
            root_signature = self._root_priv.sign(root)

            # Window timestamps: earliest claimed signed_at → now.
            signed_ats = sorted(_coerce_iso8601(r["signed_at"]) for r in claimed)
            window_start = signed_ats[0]
            sealed_at = datetime.now(tz=timezone.utc).isoformat()
            window_end = sealed_at

            entry_ids = [r["entry_id"] for r in claimed]
            await self._backend.audit_chain.stamp_window_with_root(
                tx,
                entry_ids=entry_ids,
                global_root=root,
                starting_seq=1,
            )
            await self._backend.audit_chain.insert_audit_root(
                tx,
                global_root=root,
                window_start=window_start,
                window_end=window_end,
                entry_count=len(claimed),
                root_signature=root_signature,
                signer_pubkey=self._root_pub,
                sealed_at=sealed_at,
            )

        logger.info(
            "[AUDIT_SEALER] sealed n=%d window=[%s..%s] root=%s",
            len(claimed),
            window_start,
            window_end,
            root.hex()[:16],
        )
        return len(claimed)

    async def run_forever(self) -> None:
        """Run the seal loop until ``stop()`` is called.

        The loop is cadence-driven: on the first iteration it seals every
        window older than ``window_seconds`` and then repeats every
        ``poll_interval`` seconds, so seals land while the worker runs
        rather than only on shutdown.

        Exceptions inside `run_once` are logged and swallowed — the
        next poll retries. Persistent failures show in logs but don't
        kill the worker. Cancellation propagates so the owner can stop
        the loop promptly; a window in flight either commits or rolls
        back atomically, so a cancelled seal never half-applies.
        """
        logger.info(
            "[AUDIT_SEALER] starting: window=%ds batch=%d poll=%ds pubkey=%s",
            self._window_seconds,
            self._batch_size,
            self._poll_interval,
            self._root_pub.hex()[:16],
        )
        try:
            while not self._stop.is_set():
                try:
                    await self.run_once()
                except asyncio.CancelledError:
                    raise
                except Exception:  # noqa: BLE001 - log + continue is the spec
                    logger.exception("[AUDIT_SEALER] run_once raised; continuing")
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=self._poll_interval)
                except asyncio.TimeoutError:
                    pass
        finally:
            logger.info("[AUDIT_SEALER] stopped")

    def stop(self) -> None:
        """Request the loop to finish; the owning task exits at the next check."""
        self._stop.set()

    @property
    def task(self) -> asyncio.Task | None:
        """The loop task this instance owns, if it was started."""
        return self._task

    def run(self) -> asyncio.Task:
        """Start the loop as this instance's owned task and return it.

        Idempotent: a second call while the task is alive returns the
        same task, so a caller cannot start a second loop against one
        backend by accident. This is the single start entry point used
        by the API lifespan, by :func:`main`, and by tests.
        """
        if self._task is not None and not self._task.done():
            return self._task
        self._task = asyncio.create_task(self.run_forever(), name="audit_sealer")
        return self._task

    async def start_background(self) -> asyncio.Task:
        """Launch ``run_forever`` as a background task (alias of ``run``)."""
        return self.run()

    async def aclose(self, *, timeout: float = 10.0) -> None:
        """Stop the loop and drain its task.

        Sets the stop flag first so a loop parked on its poll timer wakes
        and exits cleanly, waits up to ``timeout`` for that, and only
        cancels if it is still running (a window mid-commit). Safe to
        call when the loop was never started.
        """
        self._stop.set()
        task = self._task
        if task is None:
            return
        if not task.done():
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=timeout)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        elif not task.cancelled():
            # Surface a crash instead of hiding it behind shutdown.
            task.result()


def audit_chain_enabled() -> bool:
    """Whether sealer + route-side audit writes are active.

    Honors ``MNEMOS_AUDIT_CHAIN``: ``on`` enables the chain; anything
    else disables it. Same opt-in semantics as in spec § 1
    "MNEMOS_AUDIT_CHAIN=on (default in v6.2)".
    """
    return audit_chain_enabled_flag()


# ── Standalone service ───────────────────────────────────────────────────────


def sealer_options() -> dict[str, int]:
    """Seal cadence from the environment, with the module defaults.

    ``MNEMOS_AUDIT_SEALER_WINDOW_SECONDS``, ``..._BATCH_SIZE`` and
    ``..._POLL_INTERVAL`` bound the window and the cadence for both the
    in-process worker and the standalone service, so an operator tunes one
    place. Unset or non-numeric values fall back to the defaults.
    """
    from mnemos.core.config import runtime_env_int

    return {
        "window_seconds": runtime_env_int("MNEMOS_AUDIT_SEALER_WINDOW_SECONDS", DEFAULT_WINDOW_SECONDS),
        "batch_size": runtime_env_int("MNEMOS_AUDIT_SEALER_BATCH_SIZE", DEFAULT_BATCH_SIZE),
        "poll_interval": runtime_env_int("MNEMOS_AUDIT_SEALER_POLL_INTERVAL", DEFAULT_POLL_INTERVAL),
    }


def is_sqlite_backend(backend: Any) -> bool:
    """Whether ``backend`` is the single-writer SQLite backend."""
    try:
        from mnemos.persistence.sqlite import SqliteBackend
    except Exception:  # pragma: no cover - import only fails on a broken install
        return False
    return isinstance(backend, SqliteBackend)


def _sqlite_path_of(backend: Any) -> str | None:
    """Best-effort filesystem path of a SQLite backend's database file."""
    path = getattr(backend, "_db_path", None) or getattr(backend, "_path", None)
    if path is not None:
        return str(path)
    return None


@contextlib.contextmanager
def single_sealer_lock(database_path: str):
    """Hold an exclusive advisory lock for one SQLite database file.

    SQLite has a single writer; two sealers against the same file contend
    for the write lock on every window. The lock file is a sibling of the
    database (``<db>.audit-sealer.lock``) so the fence survives restarts
    and is scoped to the database, not to a host or a port.

    The fence is the ``flock`` on the open handle, not the presence of the
    file: the path is opened without truncating it, and the file is not
    removed on release — unlinking a lock file another process may already
    have opened would fence two sealer generations against different
    inodes. The empty marker is harmless and its presence is never treated
    as "locked". Raises :class:`RuntimeError` when the lock file cannot be
    created, and a distinct :class:`RuntimeError` when another sealer
    already holds the lock.
    """
    if is_memory_database_path(database_path):
        raise RuntimeError(
            "an in-memory SQLite database has no file to fence; run the sealer in-process (API lifespan) instead"
        )
    path = lock_path_for(database_path)
    try:
        # ``a+`` opens read/write and never truncates, so a concurrent opener
        # cannot clobber the file another process is holding.
        handle = open(path, "a+", encoding="utf-8")  # noqa: SIM115 - held for the block
    except OSError as exc:
        raise RuntimeError(
            f"cannot create the audit sealer lock file {path}: {exc}; "
            "the sealer needs write access to the database directory"
        ) from exc

    locked = False
    try:
        try:
            _lock_file(handle)
        except OSError as exc:
            if os.name == "nt":  # pragma: no cover - Windows deployment is not supported
                raise RuntimeError(f"cannot acquire the audit sealer lock on {path}: {exc}") from exc
            raise RuntimeError(
                f"another audit sealer already holds {path}; run exactly one sealer per SQLite database"
            ) from exc
        locked = True
        yield path
    finally:
        try:
            if locked:
                with contextlib.suppress(OSError):
                    _unlock_file(handle)
        finally:
            handle.close()


def is_memory_database_path(database_path: str) -> bool:
    """Whether a SQLite database path refers to a private in-memory database."""
    return database_path in (":memory:", "") or database_path.startswith("file::memory:")


def lock_path_for(database_path: str) -> str:
    """Sibling lock file used to fence sealers on one SQLite database file."""
    # Resolve symlinks and relative segments so two services that open the
    # same database through different paths contend on the same lock file.
    return f"{os.path.realpath(database_path)}.audit-sealer.lock"


def _lock_file(handle) -> None:
    """Take a non-blocking exclusive lock on an open file handle."""
    if os.name == "nt":  # pragma: no cover - Windows deployment is not supported
        import msvcrt

        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        return
    import fcntl

    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock_file(handle) -> None:
    if os.name == "nt":  # pragma: no cover - Windows deployment is not supported
        import msvcrt

        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        return
    import fcntl

    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


async def main(
    *,
    window_seconds: int | None = None,
    batch_size: int | None = None,
    poll_interval: int | None = None,
    on_started: Callable[[AuditSealer], None] | None = None,
) -> None:
    """Run the sealer as a standalone service against the configured backend.

    This is the supported no-API entry point (``mnemos worker audit-sealer``
    or ``python -m mnemos.workers.audit_sealer``). It builds the configured
    persistence backend, honours ``MNEMOS_AUDIT_CHAIN`` and the root key —
    disabled mode starts nothing and returns — fences SQLite to a single
    sealer, and drains the loop on exit.

    Full policy — no-op when ``MNEMOS_AUDIT_CHAIN`` is off: nothing is
    constructed, no backend is opened and no window is claimed. The
    entries stay signed and are sealed later by a sealer that is started
    with the chain enabled.
    """
    if not audit_chain_enabled():
        logger.info("[AUDIT_SEALER] disabled (MNEMOS_AUDIT_CHAIN is not 'on'); nothing started")
        return

    from mnemos.core.lifecycle import build_configured_persistence_backend

    _backend_type, backend = await build_configured_persistence_backend()
    lock = contextlib.nullcontext()
    try:
        if is_sqlite_backend(backend):
            db_path = _sqlite_path_of(backend)
            if db_path is None:
                raise RuntimeError(
                    "cannot locate the SQLite database file to fence a second sealer; "
                    "run the sealer in-process (API lifespan) instead"
                )
            lock = single_sealer_lock(db_path)
        options = sealer_options()
        if window_seconds is not None:
            options["window_seconds"] = window_seconds
        if batch_size is not None:
            options["batch_size"] = batch_size
        if poll_interval is not None:
            options["poll_interval"] = poll_interval
        with lock:
            sealer = AuditSealer(backend, **options)
            task = sealer.run()
            logger.info(
                "[AUDIT_SEALER] standalone service running (backend=%s pubkey=%s)",
                type(backend).__name__,
                sealer.root_pubkey.hex()[:16],
            )
            if on_started is not None:
                on_started(sealer)
            try:
                await task
            finally:
                sealer.stop()
                await sealer.aclose()
    finally:
        await backend.close()


if __name__ == "__main__":  # pragma: no cover - exercised through main() in tests
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
