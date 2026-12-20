"""PINAKES review lifecycle storage adapter (persistence layer).

Implements :class:`mnemos.persistence.base.PinakesReviewRepository` — the
``pinakes_review`` / ``pinakes_review_rejections`` tables — with one body
that serves all six shipped engines. The dialect is resolved from the
:class:`~mnemos.persistence.base.Transaction` handle and statements are
written once in the neutral ``?`` template, rendered per engine by
:class:`~mnemos.persistence.worker_lifecycle._Ops` (``$N`` for asyncpg,
``%s`` for the MySQL family, ``:N`` for Oracle/Db2, positional ``?`` for
SQLite). No caller writes a placeholder style and no pool is touched: every
method runs on the caller's transaction, so the content write that the fence
guards and the review row it stamps commit or roll back together.

Why the fences are compare-and-set SQL
--------------------------------------
The hand-edit protection and the transition claim are both decisions that
have to be *evaluated by the database at write time*, not by the caller
beforehand. A Python-side "read, compare, write" would let a hand edit that
commits between the read and the write be overwritten — exactly the case
this contract exists to prevent. So:

* :meth:`PinakesReviewRepository.record_content_write` updates only where
  ``content_hash`` still equals the expected hash — and, when the caller
  supplies them, ``state`` and ``revision`` still equal the values it
  observed. A concurrent verify or publish changes the state and the
  revision but not the hash, so a hash-only predicate would let a write
  prepared before that transition overwrite its result; the state and
  revision predicates are what make a content write a claim on the exact row
  version the writer read. Zero rows changed is reported as
  :class:`~mnemos.persistence.base.StaleContentHash`.
* A write that finds an existing row it did not know about (it lost the
  first-compile race) is treated as a lost claim, never as a first write: the
  writer never read that row, so it cannot be current against it.
* :meth:`PinakesReviewRepository.transition` updates only where
  ``state = expected_state`` (and ``revision = expected_revision`` when
  supplied), so the second of two racing reviewers sees zero rows and gets
  ``None`` back.

First creation is insert-if-absent, resolved by the database rather than by a
second query after a failed one: the insert is conflict-safe per dialect
(``ON CONFLICT (namespace, slug) DO NOTHING`` on Postgres/SQLite, where the
named target scopes the no-op to the row-key race rather than to any unique
violation; ``INSERT IGNORE`` on the MySQL family; and an explicit
``INSERT ... SELECT ... WHERE NOT EXISTS`` on Oracle/Db2 whose column list and
``SELECT`` list are written out rather than derived from the ``VALUES`` text).
When the row turns out to exist the write is a lost claim. A raise-then-query
handler is not used: on Postgres a failed statement aborts the transaction, so
the follow-up query could not run, and a broad integrity-error catch would
confuse a constraint violation with a duplicate key.

Why the feedback table is bounded
---------------------------------
Rejection feedback (PINAKES feature 5.4) is what the next compile of a page is
allowed to read back, so its size is part of the contract rather than an
implementation detail. A page that is rejected repeatedly must not be able to
grow an unbounded notes table, and a caller must not be able to push a very
long reason into the prompt of the next compile by way of this store:

* :meth:`PinakesReviewAdapter.append_rejection` clips the reason and the detail
  to the column widths every engine's migration declares (64 and 2000
  characters) *before* the insert, so a value longer than the column cannot
  reach a driver that would otherwise raise on an over-long bind;
* every read applies a row limit, defaulting to
  :data:`MAX_FEEDBACK_PER_PAGE` so an unbounded call cannot return an unbounded
  window, and a caller may ask for fewer;
* the text is stored verbatim and framed on the way out
  (:meth:`mnemos.domain.pinakes.lifecycle.PinakesLifecycle.compile_context`).
  Framing at the read is what keeps one definition of the boundary: a caller
  that reads the rows straight from storage gets the stored text, and the only
  path that turns feedback into prompt material goes through the frame.
"""

from __future__ import annotations

import inspect
import json
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

from mnemos.persistence.base import PinakesReviewRepository as _PinakesReviewABC
from mnemos.persistence.base import PINAKES_UNSET, StaleContentHash, Transaction
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

DEFAULT_STATE = "draft"
DEFAULT_CONFIDENCE = 0.5

#: Widest ``reason`` any shipped engine's migration declares for
#: ``pinakes_review_rejections`` (``VARCHAR(64)`` / ``TEXT``-backed columns).
#: A longer reason is clipped here rather than left to raise on an over-long
#: bind, so one caller cannot make the next compile's feedback read fail.
MAX_REASON_LENGTH = 64

#: Widest ``detail`` clipped before the insert. The column is a
#: ``TEXT``/``CLOB`` on every engine, so the bound is a policy limit rather
#: than a storage one: feedback is a note for the next compile, not a place to
#: carry a document, and the clip is what keeps one rejection from dominating
#: the read that comes back.
MAX_DETAIL_LENGTH = 2000

#: Default row window for a feedback read. Every read is bounded, including
#: one that asks for nothing: an unbounded call must not return an unbounded
#: window of a page's history.
MAX_FEEDBACK_PER_PAGE = 8

#: Hard ceiling on a requested row window. A caller may ask for fewer rows
#: than this, never more.
MAX_FEEDBACK_READ_LIMIT = 64


# Engines whose row limit is expressed with the SQL standard clause.
_FETCH_FIRST_DIALECTS = frozenset({"oracle", "db2"})

_REVIEW_TABLE = "pinakes_review"

_REVIEW_COLUMNS = (
    "namespace, slug, state, content_hash, confidence, revision, reviewer, "
    "source_metadata, invalidated_at, updated_at"
)

_REJECTION_COLUMNS = "id, namespace, slug, revision, reason, detail, rejected_by, created_at"


# Engines that take ``INSERT IGNORE`` instead of the standard
# ``ON CONFLICT DO NOTHING`` clause.
_IGNORE_INSERT_DIALECTS = frozenset({"mysql"})

# Engines whose insert-if-absent is an ``INSERT ... SELECT`` guarded by a
# correlated ``NOT EXISTS`` on the row key, because neither has a usable
# conflict clause on this shape (Db2 has no ``ON CONFLICT``/``INSERT IGNORE``,
# and a ``MERGE`` spends a row lock the insert does not need).
_GUARDED_INSERT_DIALECTS = frozenset({"oracle", "db2"})

# The primary key of ``pinakes_review``. An unqualified ``ON CONFLICT DO
# NOTHING`` is accepted by PostgreSQL and by SQLite 3.24+, but it makes *any*
# failed unique constraint a no-op; naming the target restricts the no-op to
# the row-key race this insert exists to resolve, so a different uniqueness
# bug still surfaces instead of being silently swallowed.
_CONFLICT_TARGET = "namespace, slug"

_FIRST_ROW_COLUMNS = (
    "namespace, slug, state, content_hash, confidence, revision, reviewer, "
    "source_metadata, invalidated_at, updated_at"
)


from mnemos.persistence.duplicate_errors import (  # noqa: E402
    is_oracle_db2_unique_violation as _is_unique_violation,
)


def _conflict_safe_insert(ops: _Ops, insert_sql: str) -> str:
    """Render ``insert_sql`` so a duplicate key inserts nothing, per dialect.

    ``insert_sql`` is the neutral ``?`` template *with* its ``VALUES`` list.
    The insert is the first-write claim; making the duplicate a no-op in the
    statement itself keeps the outcome a single, atomic decision. It also
    avoids the raise-then-query shape, which aborts a Postgres transaction and
    needs a broad integrity-error catch that cannot tell a duplicate key from
    any other constraint violation.

    * Postgres and SQLite: ``ON CONFLICT (namespace, slug) DO NOTHING``. Both
      accept a targetless clause for ``DO NOTHING``; naming the target scopes
      the no-op to the row key.
    * MySQL family: ``INSERT IGNORE`` in place of the leading ``INSERT``.
    * Oracle / Db2: rewritten by :func:`_guarded_insert_sql`, which carries its
      own column list and ``SELECT`` list so the shape is not derived by
      splitting the ``VALUES`` clause.
    """
    if ops.dialect in _IGNORE_INSERT_DIALECTS:
        prefix = "INSERT INTO "
        assert insert_sql.startswith(prefix), insert_sql
        return "INSERT IGNORE INTO " + insert_sql[len(prefix) :]
    if ops.dialect in {"postgres", "sqlite"}:
        return f"{insert_sql} ON CONFLICT ({_CONFLICT_TARGET}) DO NOTHING"
    if ops.dialect in _GUARDED_INSERT_DIALECTS:
        return _guarded_insert_sql(insert_sql)
    raise ValueError(f"no conflict-safe insert rendering for dialect {ops.dialect!r}")


def _guarded_insert_sql(insert_sql: str) -> str:
    """Render the neutral insert as ``INSERT ... SELECT ... WHERE NOT EXISTS``.

    The statement is built from the explicit column list and the ``VALUES``
    list, which must line up one-for-one — a mismatch is a caller bug and is
    rejected here rather than becoming SQL that binds the wrong column. The
    guard binds the row key again after the insert parameters.

    ``VALUES (?, ?, ...)`` becomes ``SELECT ?, ?, ... FROM dual``; the row
    source is ``dual`` on Oracle and is rewritten to ``SYSIBM.SYSDUMMY1`` by
    the Db2 bind adapters before it reaches the server.
    """
    prefix = f"INSERT INTO {_REVIEW_TABLE} ({_FIRST_ROW_COLUMNS}) VALUES ("
    if not insert_sql.startswith(prefix) or not insert_sql.endswith(")"):
        raise ValueError(f"unexpected first-creation insert shape: {insert_sql!r}")
    values = insert_sql[len(prefix) : -1].split(", ")
    columns = [column.strip() for column in _FIRST_ROW_COLUMNS.split(",")]
    if len(values) != len(columns):
        raise ValueError(f"first-creation insert binds {len(values)} values for {len(columns)} columns")
    selected = ", ".join(values)
    return (
        f"INSERT INTO {_REVIEW_TABLE} ({_FIRST_ROW_COLUMNS}) "
        f"SELECT {selected} FROM dual "
        f"WHERE NOT EXISTS (SELECT 1 FROM {_REVIEW_TABLE} "
        "WHERE namespace = ? AND slug = ?)"
    )


def _clip(text: object, maximum: int, *, field: str) -> str:
    """Return ``text`` as a string no longer than ``maximum`` characters.

    Clipping happens before the insert, so a value longer than the column its
    engine declares cannot reach a driver that would raise on an over-long
    bind. The result is never empty when a value was supplied: a caller that
    wrote a reason gets a reason back, trimmed of surrounding whitespace, so
    the feedback row records what was judged rather than nothing.
    """
    if text is None:
        return ""
    if not isinstance(text, str):
        raise ValueError(f"{field} must be a string, got {type(text).__name__}")
    clipped = text.strip()
    if len(clipped) > maximum:
        clipped = clipped[:maximum]
    return clipped


def _bound_limit(limit: int | None) -> int:
    """Resolve a requested row window into ``[1, MAX_FEEDBACK_READ_LIMIT]``.

    ``None`` means the default window. A value outside the interval is a
    caller bug and is refused rather than silently clamped, so a read that
    asks for more rows than the contract allows fails instead of quietly
    returning fewer.
    """
    if limit is None:
        return MAX_FEEDBACK_PER_PAGE
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ValueError("limit must be an integer")
    if not 1 <= limit <= MAX_FEEDBACK_READ_LIMIT:
        raise ValueError(f"limit must be between 1 and {MAX_FEEDBACK_READ_LIMIT}")
    return limit


def _encode_source_metadata(source_metadata: Mapping[str, Any] | None) -> str | None:
    """Serialise a source metadata record for storage, or ``None`` for absent.

    The document is stored as JSON text on every engine, so one column carries
    the raw source reference, its type and (once recorded) the trust tier and
    provenance without a per-engine schema split. Values are written whole and
    read whole by the lifecycle; no query filters on them.
    """
    if source_metadata is None:
        return None
    if not isinstance(source_metadata, Mapping):
        raise ValueError("source_metadata must be a mapping")
    return json.dumps(dict(source_metadata), sort_keys=True, separators=(",", ":"))


def _materialize_row(row: dict[str, Any] | None) -> dict[str, Any] | None:
    """Normalise a review row read back from any engine.

    ``_Ops.fetchone`` already resolves LOB handles; this keeps the confidence
    column a float and the revision an int regardless of the driver's native
    numeric type so callers compare them without coercion.

    It also decodes ``source_metadata``: the column stores a JSON document and
    a driver may hand it back as parsed JSON, as text, or (Oracle/Db2) as a LOB
    handle. :func:`_decode_source_metadata` yields the mapping every reader
    expects, or ``None`` for a NULL column, so the trust gate never receives a
    raw text blob where it expects a record.
    """
    if row is None:
        return None
    out = dict(row)
    if out.get("confidence") is not None:
        out["confidence"] = float(out["confidence"])
    if out.get("revision") is not None:
        out["revision"] = int(out["revision"])
    if "source_metadata" in out:
        out["source_metadata"] = _decode_source_metadata(out["source_metadata"])
    return out


def _read_metadata_lob(value: Any) -> Any:
    """Materialize a LOB-like metadata value through its ``read()``.

    A driver can hand a metadata column back as a LOB object instead of plain
    text (an Oracle/Db2 CLOB, a streamed MySQL/MariaDB ``LONGTEXT``). When the
    value carries a callable ``read()`` this helper calls it and returns the
    materialized text; a value with no ``read()`` is returned unchanged.

    The helper NEVER raises and never runs an event loop of its own:

    * a ``read()`` that raises surfaces as ``None`` (undecodable) so the caller
      refuses the value instead of seeing an untyped driver error;
    * a ``read()`` that returns a coroutine (an async driver's CLOB) is
      refused — surfaced as ``None`` — rather than awaited, because awaiting it
      would require an event loop this synchronous helper cannot run
      (``asyncio.run()`` fails outright when one is already running, the common
      case in async database drivers and test suites). The refused coroutine is
      closed before the refusal so it never leaks an un-awaited coroutine — but
      only when the awaitable is a real coroutine object whose ``close()``
      succeeds: a custom awaitable without ``close()``, or a ``close()`` that
      raises, must not turn the refusal into a second error.
    * a ``read()`` that returns another LOB-like value (a pathological
      double-read) is refused rather than chased.

    A refused value is ``None``; the caller treats it exactly like an
    undecodable column — the page reads as untrusted, never as a half-read
    record.
    """
    read = getattr(value, "read", None)
    if not callable(read):
        return value
    try:
        result = read()
    except Exception:
        return None
    if inspect.isawaitable(result):
        # Refuse rather than await: this synchronous helper has no event loop.
        # Close a real coroutine so the interpreter does not warn "coroutine
        # was never awaited"; a close() that raises must not leak out.
        if inspect.iscoroutine(result):
            try:
                result.close()
            except Exception:
                pass
        return None
    if callable(getattr(result, "read", None)):
        # A read() that returns another LOB-like value: refuse rather than
        # chase it. A real driver returns the materialized value.
        return None
    return result


def _decode_source_metadata(value: Any) -> dict[str, Any] | None:
    """Decode the stored ``source_metadata`` JSON document into a mapping.

    The column holds a JSON object; anything that is not a decodable object is
    treated as absent so the trust gate reads the page as untrusted rather than
    on a half-read record. A value that is already a mapping (a driver that
    parses the column) is copied through unchanged.

    A LOB-like value (anything with a callable ``read()``) is materialized
    through :func:`_read_metadata_lob` and the materialized text is decoded; a
    ``read()`` that fails, or an async ``read()`` returning a coroutine, is
    undecodable (``None``) rather than a crash. The helper never raises.
    """
    if value is None:
        return None
    if not isinstance(value, (str, bytes, bytearray, memoryview)) and callable(getattr(value, "read", None)):
        # A LOB-like driver value: materialize it through read() first.
        value = _read_metadata_lob(value)
        if value is None:
            return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            value = bytes(value).decode("utf-8")
        except (TypeError, ValueError):
            return None
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError, RecursionError):
            return None
    return dict(value) if isinstance(value, Mapping) else None


def _limit(ops: _Ops, sql: str, limit: int | None) -> tuple[str, list[Any]]:
    """Append a portable row limit to ``sql`` (bound, never spliced)."""
    if limit is None:
        return sql, []
    if ops.dialect in _FETCH_FIRST_DIALECTS:
        return f"{sql} FETCH FIRST ? ROWS ONLY", [int(limit)]
    return f"{sql} LIMIT ?", [int(limit)]


class PinakesReviewAdapter(_PinakesReviewABC):
    """Backend-neutral PINAKES review lifecycle storage."""

    def _ops(self, tx: Transaction) -> _Ops:
        return _Ops(tx, transaction_dialect(tx))

    async def get(self, tx: Transaction, *, namespace: str, slug: str) -> dict[str, Any] | None:
        ops = self._ops(tx)
        row = await ops.fetchone(
            f"SELECT {_REVIEW_COLUMNS} FROM pinakes_review WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )
        return _materialize_row(row)

    async def record_content_write(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        content_hash: str,
        expected_content_hash: str | None,
        confidence: float | None = None,
        state: str | None = None,
        author: str | None = None,
        invalidate: bool = False,
        expected_state: str | None = None,
        expected_revision: int | None = None,
        create_only: bool = False,
        source_metadata: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        ops = self._ops(tx)
        if confidence is not None and not 0.0 <= float(confidence) <= 1.0:
            raise ValueError("confidence must be in [0, 1]")
        encoded_source = _encode_source_metadata(source_metadata)
        existing = await self.get(tx, namespace=namespace, slug=slug)
        if existing is None:
            if create_only:
                return await self._insert_first_row(
                    tx,
                    ops,
                    namespace=namespace,
                    slug=slug,
                    content_hash=content_hash,
                    confidence=confidence,
                    state=state,
                    author=author,
                    invalidate=invalidate,
                    source_metadata=encoded_source,
                )
            # The writer believed the letter existed; it does not. There is no
            # row version to claim, so this is a stale write, not a creation.
            raise StaleContentHash()
        if create_only:
            # A first creation that finds a row lost the race to whatever
            # produced it; the writer never read that row, so it cannot claim
            # it.
            raise StaleContentHash()
        if expected_content_hash is None:
            # A write over stored content must name the hash it was prepared
            # against, or a hand edit that landed since would match any hash
            # this writer read and be overwritten.
            raise ValueError("expected_content_hash is required to write over an existing row")
        if existing.get("content_hash") != expected_content_hash:
            raise StaleContentHash()
        predicates: list[str] = ["namespace = ?", "slug = ?", "content_hash = ?"]
        params: list[Any] = [namespace, slug, expected_content_hash]
        # The observed row version is part of the predicate: a concurrent
        # verify or publish changes ``state`` and ``revision`` without
        # changing ``content_hash``, so a hash-only fence would let a write
        # prepared before that transition overwrite its result (including the
        # published-content fence).
        if expected_state is not None:
            predicates.append("state = ?")
            params.append(expected_state)
        if expected_revision is not None:
            predicates.append("revision = ?")
            params.append(int(expected_revision))

        new_state = state if state is not None else existing["state"]
        if confidence is not None:
            new_confidence = float(confidence)
        else:
            # Reset confidence to default when content changes, otherwise keep existing
            if existing is None:
                new_confidence = DEFAULT_CONFIDENCE
            elif content_hash != existing.get("content_hash"):
                new_confidence = DEFAULT_CONFIDENCE
            else:
                new_confidence = float(existing["confidence"])
        now = datetime.now(timezone.utc)
        assignments = [
            "content_hash = ?",
            "state = ?",
            "confidence = ?",
            "revision = revision + 1",
            "reviewer = ?",
            "updated_at = ?",
        ]
        set_params: list[Any] = [content_hash, new_state, new_confidence, author, now]
        if encoded_source is not None:
            assignments.append("source_metadata = ?")
            set_params.append(encoded_source)
        if invalidate:
            assignments.append("invalidated_at = ?")
            set_params.append(now)
        changed = await ops.execute(
            f"UPDATE pinakes_review SET {', '.join(assignments)} WHERE {' AND '.join(predicates)}",
            *set_params,
            *params,
        )
        if changed != 1:
            # Lost the compare-and-set to a concurrent write or transition:
            # the row is no longer the version this write read.
            raise StaleContentHash()
        row = await self.get(tx, namespace=namespace, slug=slug)
        if row is None:  # pragma: no cover - update committed
            raise RuntimeError(f"pinakes_review row for {slug!r} vanished after update")
        return row

    async def _insert_first_row(
        self,
        tx: Transaction,
        ops: _Ops,
        *,
        namespace: str,
        slug: str,
        content_hash: str,
        confidence: float | None,
        state: str | None,
        author: str | None,
        invalidate: bool,
        source_metadata: str | None,
    ) -> dict[str, Any]:
        """Create a letter's review row if, and only if, none exists.

        The insert is conflict-safe per dialect, so a concurrent creator is a
        no-op statement rather than an exception: the outcome is decided by
        the database atomically and the transaction is never aborted. Zero
        rows inserted means the row already exists — a lost first-compile
        claim, refused as :class:`StaleContentHash`.
        """
        new_state = state or DEFAULT_STATE
        new_confidence = DEFAULT_CONFIDENCE if confidence is None else float(confidence)
        now = datetime.now(timezone.utc)
        insert = f"INSERT INTO {_REVIEW_TABLE} ({_FIRST_ROW_COLUMNS}) VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?)"
        params: list[Any] = [
            namespace,
            slug,
            new_state,
            content_hash,
            new_confidence,
            author,
            source_metadata,
            now if invalidate else None,
            now,
        ]
        sql = _conflict_safe_insert(ops, insert)
        if ops.dialect in _GUARDED_INSERT_DIALECTS:
            # The Oracle/Db2 shape guards the insert with a NOT EXISTS on the
            # row key, so it binds the key a second time.
            params.extend([namespace, slug])
        try:
            inserted = await ops.execute(sql, *params)
        except Exception as exc:
            if ops.dialect in _GUARDED_INSERT_DIALECTS and _is_unique_violation(exc):
                # Concurrent creator won the race; treat as stale content conflict
                raise StaleContentHash() from exc
            raise
        if inserted != 1:
            raise StaleContentHash()
        # Read back on the same handle the statement ran on: the caller's
        # transaction, reached through the same wrapper every other method
        # uses, so the dialect and connection are identical.
        row = await self.get(tx, namespace=namespace, slug=slug)
        if row is None:  # pragma: no cover - insert committed
            raise RuntimeError(f"pinakes_review row for {slug!r} vanished after insert")
        return row

    async def record_source_metadata(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        source_metadata: Mapping[str, Any],
        expected_source_metadata: object = PINAKES_UNSET,
    ) -> dict[str, Any] | None:
        """Atomically replace the source metadata recorded on a review row.

        Only the trust record changes; the review state, hash, confidence and
        revision are untouched, so a tier attribution is not a content write
        and does not invalidate a verification.

        The update is a compare-and-set, not a blind overwrite. When
        ``expected_source_metadata`` is supplied the write applies only if the
        stored document still equals it (``None`` matching a NULL column); if
        another transaction changed the metadata since the caller read it the
        predicate matches no row and :class:`StaleContentHash` is raised,
        nothing written. That is what prevents a lost update when two
        attributions race: the loser is told to re-read and re-plan rather
        than silently discarding the winner's elevation.

        Returns the updated row, or ``None`` when the row does not exist --
        there is no page to attribute -- so the caller can refuse rather than
        create a review row from an attribution.

        The table name is a module constant (:data:`_REVIEW_TABLE`) and is
        never taken from input; every value (including the JSON document) is
        passed as a bound parameter.
        """
        ops = self._ops(tx)
        encoded = _encode_source_metadata(source_metadata)
        sql = f"UPDATE {_REVIEW_TABLE} SET source_metadata = ? WHERE namespace = ? AND slug = ?"
        params: list[Any] = [encoded, namespace, slug]
        if expected_source_metadata is not PINAKES_UNSET:
            encoded_expected = _encode_source_metadata(expected_source_metadata)
            if encoded_expected is None:
                sql += " AND source_metadata IS NULL"
            else:
                sql += " AND source_metadata = ?"
                params.append(encoded_expected)
        changed = await ops.execute(sql, *params)
        if changed != 1:
            # The row exists but the stored metadata no longer matches what the
            # caller read (or there is no row at all). Distinguish the two so a
            # lost race is reported as stale, not as a missing page.
            current = await self.get(tx, namespace=namespace, slug=slug)
            if current is None:
                return None
            if expected_source_metadata is not PINAKES_UNSET:
                raise StaleContentHash()
            # No fence was requested but the row still did not change: there is
            # nothing to update against. Treat as missing to be safe.
            return None
        return _materialize_row(await self.get(tx, namespace=namespace, slug=slug))

    async def transition(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        expected_state: str,
        target_state: str,
        expected_revision: int | None = None,
        confidence: float | None = None,
        reviewer: str | None = None,
        invalidate: bool = False,
        clear_invalidation: bool = False,
    ) -> dict[str, Any] | None:
        ops = self._ops(tx)
        if confidence is not None and not 0.0 <= float(confidence) <= 1.0:
            raise ValueError("confidence must be in [0, 1]")
        if invalidate and clear_invalidation:
            raise ValueError("a transition either invalidates or clears the stale marker, not both")
        predicates: list[str] = ["namespace = ?", "slug = ?", "state = ?"]
        params: list[Any] = [namespace, slug, expected_state]
        if expected_revision is not None:
            predicates.append("revision = ?")
            params.append(int(expected_revision))
        assignments = ["state = ?", "revision = revision + 1", "reviewer = ?", "updated_at = ?"]
        now = datetime.now(timezone.utc)
        set_params: list[Any] = [target_state, reviewer, now]
        if confidence is not None:
            assignments.append("confidence = ?")
            set_params.append(float(confidence))
        if invalidate:
            assignments.append("invalidated_at = ?")
            set_params.append(now)
        elif clear_invalidation:
            # A verification re-attests to the content, so the stale marker an
            # earlier edit or transition set no longer applies.
            assignments.append("invalidated_at = NULL")
        changed = await ops.execute(
            f"UPDATE pinakes_review SET {', '.join(assignments)} WHERE {' AND '.join(predicates)}",
            *set_params,
            *params,
        )
        if changed != 1:
            return None
        return _materialize_row(await self.get(tx, namespace=namespace, slug=slug))

    async def append_rejection(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        revision: int,
        reason: str,
        detail: str = "",
        rejected_by: str | None = None,
    ) -> dict[str, Any] | None:
        """Store one rejection, clipped to the widths the columns declare.

        The reason and the detail are clipped before the insert (see
        :func:`_clip`), so an over-long value cannot fail the write on any
        engine. Both are stored verbatim otherwise — framing is a read-side
        decision, made by the lifecycle when feedback is turned into prompt
        material, not a mutation of what the reviewer wrote.

        The insert and the read-back run on the caller's transaction, so the
        feedback row commits or rolls back with the transition that recorded
        it.
        """
        ops = self._ops(tx)
        await ops.execute(
            "INSERT INTO pinakes_review_rejections "
            "(namespace, slug, revision, reason, detail, rejected_by, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            namespace,
            slug,
            int(revision),
            _clip(reason, MAX_REASON_LENGTH, field="reason"),
            _clip(detail, MAX_DETAIL_LENGTH, field="detail"),
            rejected_by,
            datetime.now(timezone.utc),
        )
        rows = await self.list_rejections(tx, namespace=namespace, slug=slug, revision=revision, limit=1)
        return rows[0] if rows else None

    async def list_rejections(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        revision: int | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        """Return feedback rows, newest first, optionally for one revision.

        The window is bounded on every call: ``limit`` defaults to
        :data:`MAX_FEEDBACK_PER_PAGE` and is capped at
        :data:`MAX_FEEDBACK_READ_LIMIT` (see :func:`_bound_limit`), so a read
        that names no window still reads a bounded one. Ordering is newest
        first, which is what makes the bounded window the *most recent*
        feedback rather than the oldest.

        ``revision`` is returned as an ``int`` regardless of driver type.
        """
        ops = self._ops(tx)
        predicates = ["namespace = ?", "slug = ?"]
        params: list[Any] = [namespace, slug]
        if revision is not None:
            predicates.append("revision = ?")
            params.append(int(revision))
        sql = (
            f"SELECT {_REJECTION_COLUMNS} FROM pinakes_review_rejections "
            f"WHERE {' AND '.join(predicates)} ORDER BY created_at DESC, id DESC"
        )
        sql, tail = _limit(ops, sql, _bound_limit(limit))
        rows = await ops.fetchall(sql, *params, *tail)
        return [{**row, "revision": int(row["revision"])} if row.get("revision") is not None else row for row in rows]

    async def clear_rejection(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        revision: int,
    ) -> int:
        ops = self._ops(tx)
        return await ops.execute(
            "DELETE FROM pinakes_review_rejections WHERE namespace = ? AND slug = ? AND revision = ?",
            namespace,
            slug,
            int(revision),
        )


__all__ = [
    "DEFAULT_CONFIDENCE",
    "DEFAULT_STATE",
    "MAX_DETAIL_LENGTH",
    "MAX_FEEDBACK_PER_PAGE",
    "MAX_FEEDBACK_READ_LIMIT",
    "MAX_REASON_LENGTH",
    "PinakesReviewAdapter",
]
