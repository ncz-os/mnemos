"""Lease-based MORPHEUS queue shared by every persistence engine.

Queued execution used to live in a class that owned Postgres session
advisory locks, which tied a durable queue to one engine and to a pool that
could hand out a dedicated connection for the whole run. This module states
the same contract in engine-neutral terms on top of the
:class:`~mnemos.persistence.base.MorpheusRepository` ABC:

* ``admit_run`` enforces the admission limits (at most 16 outstanding
  queued/running API jobs, one outstanding job per namespace, and an
  all-namespace job conflicts with every namespace). A namespace conflict
  and a full queue are reported as distinct outcomes so the API can answer
  429 with ``Retry-After`` in both cases.
* ``claim_next_run`` writes a lease row (owner, token, expiry) and moves the
  run to phase ``claimed``. Exactly one caller wins per run, across
  processes, because the claim is one conditional statement group inside
  the caller's write transaction — and only while no other live lease
  exists, so one job executes at a time across the whole queue.
* ``heartbeat_run`` extends a live lease; ``release_run`` drops it once the
  work is finished.
* ``verify_execution_lease`` is the fence: every transaction a claimed run
  writes through begins by locking its lease row and confirming that this
  owner and token still hold an unexpired lease, read against the database
  clock at the check itself. A worker whose lease expired, was released or
  was superseded stops writing at the next statement group.
* ``rollback_blocked_by_lease`` answers whether a live, unexpired lease is
  still held, inside the same transaction that performs the rollback, so
  rollback can refuse (409) instead of racing the worker — and, on engines
  with real row locks, instead of racing a concurrent claim.

An expired lease on a claimed run is never reclaimed. The row keeps its
``claimed`` phase and surfaces for operator inspection exactly as before:
the queue cannot know whether the worker committed partial work, and
silently replaying destructive phases is worse than asking a human.

Concurrency ownership, in one place
-----------------------------------
Every SQL statement body lives in an engine facade (~ten lines each) so the
dialect stays where the driver lives. What decides whether two callers can
both win lives here, so the decision is stated once instead of being
re-derived per engine:

* The transaction the facade is handed is a **write transaction**. On
  SQLite that is ``BEGIN IMMEDIATE`` — the single-connection backend takes
  the reserved write lock before the first statement, so an admission read
  and the following insert, or a claim select and the following lease
  insert, cannot interleave with a competing process. On Postgres it is a
  ``READ COMMITTED`` transaction whose statements are written as single
  ``INSERT``/``UPDATE`` operations that re-check their own conditions.
* **Admission** never counts and then inserts as two independent ideas: the
  count is taken from the set of outstanding rows under the write lock
  (SQLite), and the insert happens in the same transaction, so a second
  admission sees the first one's row and refuses.
* **Claiming** never selects and then inserts as two independent ideas: the
  queue prefers a single ``UPDATE ... RETURNING`` that both claims the run
  and produces the lease token, and a facade that cannot express that (or
  wants the lease in its own table) must take a write lock that covers the
  select. A facade that cannot make the pair atomic leaves
  ``claim_is_atomic`` ``False`` and the shared code refuses to use it
  instead of pretending the race does not exist.

SQLite was the first implementation. The MySQL family (MySQL 8+ and
MariaDB 10.6+) follows in the same module: their facade serialises the
claim check-and-insert with a single ``morpheus_claim_gate`` row locked
``FOR UPDATE`` for the life of the claim transaction (InnoDB has no
transaction-scoped advisory lock that survives the pool hand-off), takes
the candidate with ``FOR UPDATE SKIP LOCKED`` and a conditional phase
update, and ships the lease and gate tables through migration 0079.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

DEFAULT_MAX_OUTSTANDING = 16
DEFAULT_LEASE_SECONDS = 600.0

#: Phase a run carries while it waits in the queue.
QUEUED_PHASE = "queued"
#: Phase a run carries once a worker holds its lease.
CLAIMED_PHASE = "claimed"

#: Config key marking a run row as an API job admitted through this queue.
DURABLE_QUEUE_KEY = "durable_queue"

#: Admission outcome names, stable strings for callers that log them.
ADMITTED = "admitted"
CONFLICT = "conflict"
FULL = "full"


class MorpheusQueueError(RuntimeError):
    """Base class for MORPHEUS queue admission/claim failures."""


class MorpheusQueueFull(MorpheusQueueError):
    """The queue already holds the maximum number of outstanding jobs."""


class MorpheusQueueConflict(MorpheusQueueError):
    """The requested namespace already has an outstanding job."""


class MorpheusQueueUnavailable(MorpheusQueueError):
    """The active backend does not serve the queued-execution contract."""


class MorpheusExecutionActive(MorpheusQueueError):
    """A live, unexpired lease still owns the run; rollback is refused."""


class LeaseLost(MorpheusQueueError):
    """The worker's lease is gone, so the run must not be written.

    Raised inside a phase transaction when the lease row no longer matches
    ``(run_id, owner, token)`` or has expired as of the database clock. It is
    a runtime error, not a ``CancelledError``: the transaction aborts with
    it, and the caller stops the run without recording a terminal state on
    the owner's behalf — the run's fate is decided by whoever holds or
    inspects the lease (the operator recovery path).
    """


@dataclass(frozen=True, slots=True)
class MorpheusClaim:
    """A run this owner has leased: id, config and the lease token."""

    run_id: str
    config: dict
    owner: str
    token: str


@dataclass(frozen=True, slots=True)
class MorpheusAdmission:
    """Result of an admission attempt.

    ``run_id`` is set only when ``outcome`` is :data:`ADMITTED`. The
    ``conflict`` / ``full`` outcomes carry no run row, so the caller maps
    them to the API's 429 response without inspecting the database again.
    """

    outcome: str
    run_id: str | None = None

    @property
    def admitted(self) -> bool:
        return self.outcome == ADMITTED


@dataclass(frozen=True, slots=True)
class OutstandingRun:
    """One row of the outstanding-job set, trimmed to what admission needs.

    ``durable_queue`` is already parsed: a facade hands back the boolean it
    read, so no caller re-decodes the config blob (and a malformed blob
    cannot masquerade as a queue job).
    """

    run_id: str
    namespace: str | None
    durable_queue: bool


def _namespace_label(namespace: str | None) -> str:
    return "all namespaces" if namespace is None else f"namespace {namespace!r}"


def namespace_conflict(namespace: str | None, outstanding: list[OutstandingRun]) -> str | None:
    """Return the reason a new job in ``namespace`` conflicts, or ``None``.

    Namespaces are exclusive scopes, so two outstanding API jobs must not
    overlap. ``None`` means "all namespaces": it overlaps every scope.
    Enumerated positively — an existing all-namespace job blocks any new
    job, and a new all-namespace job is blocked by any existing job — so
    the answer reads the same for both orders.
    """
    for run in outstanding:
        if not run.durable_queue:
            continue
        if run.namespace is None:
            return "an outstanding MORPHEUS job covers all namespaces"
        if namespace is None:
            return f"an outstanding MORPHEUS job holds {_namespace_label(run.namespace)}"
        if run.namespace == namespace:
            return f"an outstanding MORPHEUS job already holds {_namespace_label(namespace)}"
    return None


def queue_only(outstanding: list[OutstandingRun]) -> list[OutstandingRun]:
    """The API jobs among ``outstanding``."""
    return [run for run in outstanding if run.durable_queue]


def parse_durable_queue_flag(raw_config: Any) -> bool:
    """Whether a stored config blob marks the row as an API queue job.

    Accepts the shapes a driver can hand back for a JSON column (``dict``,
    ``str`` or ``bytes``). Anything else, including a blob that fails to
    parse, is not treated as a queue job: admission refuses to count a row
    it cannot read rather than guessing what it is.
    """
    config = raw_config
    if isinstance(config, (bytes, bytearray, memoryview)):
        try:
            config = bytes(config).decode("utf-8")
        except UnicodeDecodeError:
            return False
    if isinstance(config, str):
        try:
            config = json.loads(config)
        except (TypeError, ValueError):
            return False
    if not isinstance(config, dict):
        return False
    return bool(config.get(DURABLE_QUEUE_KEY))


def parsed_run_config(raw_config: Any, *, field: str = "config") -> dict:
    """A stored run config blob as a dict.

    Accepts the shapes a driver hands back for a JSON column: a mapping, a
    JSON string, or the bytes of one. Anything else — including a string
    that does not parse and a value ``json`` cannot decode — raises
    ``ValueError`` naming the field. Substituting ``{}`` silently would make
    a corrupt row look like a run with defaults, and the claim path reads
    :data:`DURABLE_QUEUE_KEY` from the result, so an unreadable row must be
    reported rather than mistaken for an ordinary run.

    ``None`` is the one value treated as an empty mapping: a run row stores
    a config for every admitted job, and a ``NULL`` necessarily means "no
    config was recorded", which the claim path treats the same as an empty
    object. Callers that must distinguish a ``NULL`` from ``{}`` read the
    raw column (``fetch_run`` returns it unchanged).
    """
    config = raw_config
    if config is None:
        return {}
    try:
        if isinstance(config, (bytes, bytearray, memoryview)):
            config = bytes(config).decode("utf-8")
        if isinstance(config, str):
            config = json.loads(config)
    except (TypeError, ValueError, UnicodeDecodeError) as exc:
        raise ValueError(f"{field} column is not a readable JSON object: {exc}") from exc
    if not isinstance(config, dict):
        raise ValueError(f"{field} column is {type(config).__name__}, expected a JSON object")
    return config


def decide_admission(
    *,
    namespace: str | None,
    outstanding: list[OutstandingRun],
    max_outstanding: int,
) -> MorpheusAdmission:
    """Apply the admission limits to the outstanding set.

    Order matters for the operator-facing answer: a namespace conflict is
    named first because it is actionable (wait for that job), whereas a
    full queue only tells the caller to wait for any slot. The count is
    taken over queue jobs only, so a run started outside the queue never
    consumes a slot.
    """
    if max_outstanding < 1:
        raise ValueError("max_outstanding must be positive")
    jobs = queue_only(outstanding)
    conflict = namespace_conflict(namespace, jobs)
    if conflict is not None:
        return MorpheusAdmission(outcome=CONFLICT)
    if len(jobs) >= int(max_outstanding):
        return MorpheusAdmission(outcome=FULL)
    return MorpheusAdmission(outcome=ADMITTED)


class MorpheusQueue:
    """Drive admission, claiming and leases through one backend facade.

    ``backend`` is any facade that exposes ``.morpheus`` with the queue
    methods. The object holds no state between calls: every answer comes
    from the database, so a fresh instance models a restarted process.
    """

    def __init__(
        self,
        backend: Any,
        *,
        max_outstanding: int = DEFAULT_MAX_OUTSTANDING,
    ) -> None:
        if max_outstanding < 1:
            raise ValueError("max_outstanding must be positive")
        self.backend = backend
        self.max_outstanding = max_outstanding

    def _repository(self) -> Any:
        repository = getattr(self.backend, "morpheus", None)
        if repository is None:
            raise MorpheusQueueUnavailable(f"{type(self.backend).__name__} does not expose a MORPHEUS repository")
        if not getattr(repository, "supports_queue", False):
            raise MorpheusQueueUnavailable(f"{type(self.backend).__name__} does not serve the queued MORPHEUS contract")
        return repository

    async def admit_run(
        self,
        *,
        window_hours: int,
        cluster_min_size: int,
        config: dict | None,
        namespace: str | None,
        triggered_by: str = "api",
    ) -> MorpheusAdmission:
        """Queue one run, or report why admission was refused.

        The outstanding read, the limit check and the insert share one
        write transaction: the check runs on the set the insert is about
        to join, so two concurrent admissions cannot both pass it. The
        facade names the cause (``queued``/``claimed``/finished is its
        own decision); this method decides only conflict vs full.
        """
        repository = self._repository()
        async with self.backend.transactional() as tx:
            outstanding = await repository.list_outstanding_runs(tx)
            decision = decide_admission(
                namespace=namespace,
                outstanding=outstanding,
                max_outstanding=self.max_outstanding,
            )
            if decision.outcome == CONFLICT:
                raise MorpheusQueueConflict(
                    f"cannot admit a MORPHEUS job for {_namespace_label(namespace)}: "
                    f"{namespace_conflict(namespace, queue_only(outstanding))}"
                )
            if decision.outcome == FULL:
                raise MorpheusQueueFull(
                    f"MORPHEUS queue is full ({len(queue_only(outstanding))} outstanding, limit {self.max_outstanding})"
                )
            run_id = await repository.begin_queued_run(
                tx,
                triggered_by=triggered_by,
                window_hours=window_hours,
                cluster_min_size=cluster_min_size,
                config={**(config or {}), DURABLE_QUEUE_KEY: True},
                namespace=namespace,
            )
            return MorpheusAdmission(outcome=ADMITTED, run_id=run_id)

    async def claim_next_run(
        self,
        *,
        owner: str,
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
    ) -> "MorpheusClaim | None":
        """Lease the oldest queued run, or return ``None`` when none waits.

        A run whose lease expired is left exactly as it is: the claim
        predicate only matches rows that are still ``queued``.

        The returned :class:`MorpheusClaim` carries the lease token produced
        by the claiming statement itself, so the caller presents exactly
        that token on heartbeat and release, and no second read can observe
        a different owner.
        """
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        repository = self._repository()
        async with self.backend.transactional() as tx:
            job = await repository.claim_next_run(
                tx,
                owner=owner,
                lease_seconds=float(lease_seconds),
            )
            if job is None:
                return None
            run_id, config, token = job
            return MorpheusClaim(run_id=run_id, config=config, owner=owner, token=token)

    async def claim_committed_inside(
        self, tx: Any, *, owner: str, lease_seconds: float = DEFAULT_LEASE_SECONDS
    ) -> "MorpheusClaim | None":
        """Claim the next run on an already-open transaction handle.

        A normal claim opens (and commits) its own transaction. An engine
        with row locks can order that commit against a rollback by locking
        the run and lease rows; SQLite serialises writers instead, so a
        test that needs to place a claim *inside* another operation's
        transaction window uses this entry point instead. Production callers
        use :meth:`claim_next_run`.
        """
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        repository = self._repository()
        job = await repository.claim_next_run(
            tx,
            owner=owner,
            lease_seconds=float(lease_seconds),
        )
        if job is None:
            return None
        run_id, config, token = job
        # Same phase promotion the normal claim performs, so the handle the
        # test injects through leaves the run in the state a real claim
        # leaves it in rather than half-claimed.
        await repository.set_phase(tx, run_id, CLAIMED_PHASE)
        return MorpheusClaim(run_id=run_id, config=config, owner=owner, token=token)

    async def heartbeat_run(
        self,
        run_id: str,
        *,
        owner: str,
        token: str,
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
    ) -> bool:
        """Extend a lease this owner still holds; ``False`` when it lost it."""
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        repository = self._repository()
        async with self.backend.transactional() as tx:
            return await repository.heartbeat_run(
                tx,
                run_id,
                owner=owner,
                token=token,
                lease_seconds=float(lease_seconds),
            )

    async def release_run(self, run_id: str, *, owner: str, token: str) -> bool:
        """Drop the lease row for ``run_id`` when this owner still holds it."""
        repository = self._repository()
        async with self.backend.transactional() as tx:
            return await repository.release_run(tx, run_id, owner=owner, token=token)

    async def verify_execution_lease(self, tx: Any, run_id: str, *, owner: str, token: str) -> None:
        """Fence one transaction: lock and confirm the live lease, or raise.

        Called at the top of every transaction a claimed run writes through.
        The repository reads the lease with the database clock at the check
        itself (not a value captured when the transaction began), so a write
        transaction that waited on a lock past the deadline cannot proceed on
        the strength of its start time. A ``False`` answer raises
        :class:`LeaseLost`, which aborts the transaction.
        """
        repository = self._repository()
        held = await repository.verify_execution_lease(tx, run_id, owner=owner, token=token)
        if not held:
            raise LeaseLost(f"MORPHEUS run {run_id} is no longer leased by this worker")

    async def rollback_blocked_by_lease(self, run_id: str) -> bool:
        """Whether a live, unexpired lease still owns ``run_id``."""
        repository = self._repository()
        async with self.backend.transactional() as tx:
            return await repository.rollback_blocked_by_lease(tx, run_id)


def queue_served_by(backend: Any) -> bool:
    """Whether ``backend`` advertises the queued MORPHEUS contract.

    A backend that can claim a run can serve the queue, so the check reads
    the repository's ``supports_queue`` flag rather than a second facade
    attribute that could drift from it.
    """
    try:
        repository = getattr(backend, "morpheus", None)
    except (AttributeError, NotImplementedError):
        return False
    if repository is None:
        return False
    return bool(getattr(repository, "supports_queue", False))


__all__ = [
    "ADMITTED",
    "CLAIMED_PHASE",
    "CONFLICT",
    "DEFAULT_LEASE_SECONDS",
    "DEFAULT_MAX_OUTSTANDING",
    "DURABLE_QUEUE_KEY",
    "FULL",
    "LeaseLost",
    "MorpheusAdmission",
    "MorpheusClaim",
    "MorpheusExecutionActive",
    "MorpheusQueue",
    "MorpheusQueueConflict",
    "MorpheusQueueError",
    "MorpheusQueueFull",
    "MorpheusQueueUnavailable",
    "OutstandingRun",
    "QUEUED_PHASE",
    "decide_admission",
    "namespace_conflict",
    "parse_durable_queue_flag",
    "parsed_run_config",
    "queue_only",
    "queue_served_by",
]
