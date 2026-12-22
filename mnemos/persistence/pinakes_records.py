"""PINAKES compiled-record storage adapter (persistence layer).

Implements :class:`mnemos.persistence.base.CompiledRecordRepository` — the
``pinakes_records`` / ``pinakes_record_claims`` / ``pinakes_record_sources``
tables — with one body written in the neutral ``?`` statement template and
rendered per engine by :class:`~mnemos.persistence.worker_lifecycle._Ops`
(``$N`` for asyncpg, positional ``?`` for SQLite; the MySQL family, Oracle
and Db2 renderings exist in the same helper and are exercised once their
facades and migrations ship). Every method runs on the caller's transaction,
so a compile, a recompile or a same-transaction stale marking commits or
rolls back as one unit and no pool is touched.

Why the fence is compare-and-set SQL
------------------------------------
:meth:`CompiledRecordAdapter.replace_record` is a compare-and-set on the
stored ``revision``. A first creation (``expected_revision=None``) inserts
the header in a conflict-safe form — ``ON CONFLICT (namespace, slug) DO
NOTHING`` on PostgreSQL and SQLite — so a creator that lost the race sees
zero rows inserted and is refused with
:class:`~mnemos.persistence.base.StaleContentHash` instead of replacing the
row that won. A rebuild names the revision it read; the update matches only
while that revision is still stored, so a compiler that prepared against an
older build writes nothing rather than interleaving its claims with a newer
compile. Every accepted write bumps the revision by one, which is the value
a reader compares to detect that a record was rebuilt.

The reverse index is part of the write
--------------------------------------
Provenance (raw memory id, version, content hash, permission and vault
state at compile time) and the reverse index (source memory id -> records)
are one table, :data:`_SOURCE_TABLE`, written by the same fenced statement
as the header. :meth:`CompiledRecordAdapter.mark_records_stale_for_sources`
then stamps ``stale_at`` on exactly the records a changed source cites, so
the marker and the source change commit in the caller's one transaction;
the stamp is chunked and deduplicated so a large source batch stays under
every engine's bind-parameter limit.

Validation runs before the first write
--------------------------------------
:meth:`CompiledRecordAdapter.replace_record` validates the whole claim and
provenance set — claim text, source ids, duplicates — before it issues the
header insert, the fence update or the children delete. A refused compile
therefore leaves the previously stored record untouched instead of a
half-written one.
"""

from __future__ import annotations

from mnemos.core.secret_detection import VAULT_NAMESPACE
import inspect
import json
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from mnemos.persistence.base import (
    COMPILED_RECORD_DEFAULT_CONFIDENCE,
    COMPILED_RECORD_DEFAULT_STATE,
    COMPILED_RECORD_STATES,
    CompiledRecordRepository as _CompiledRecordABC,
    StaleContentHash,
    Transaction,
)
from mnemos.persistence.pinakes_compiled_audit import CompiledAuditMixin
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from mnemos.persistence.duplicate_errors import is_oracle_db2_unique_violation as _is_unique_violation

_RECORD_TABLE = "pinakes_records"
_CLAIM_TABLE = "pinakes_record_claims"
_SOURCE_TABLE = "pinakes_record_sources"

_RECORD_COLUMNS = (
    "namespace, slug, subject, gist, body, entities, valid_from, valid_until, "
    "confidence, state, stale_at, revision, content_hash, permission, "
    "compiler_version, compiled_at, updated_at"
)

_CLAIM_COLUMNS = (
    "namespace, slug, claim_index, claim_text, source_memory_ids, quote, source_span, quote_hash, source_hashes"
)

_SOURCE_COLUMNS = (
    "namespace, slug, source_memory_id, source_version, content_hash, permission, vault_state, compiled_at"
)

# Engines that take ``INSERT IGNORE`` instead of the standard
# ``ON CONFLICT DO NOTHING`` clause (the MySQL family has no ``ON CONFLICT``;
# ``INSERT IGNORE`` turns the duplicate-key write into a zero-row statement
# so the lost-race outcome is decided by the rowcount, not an exception).
_IGNORE_INSERT_DIALECTS = frozenset({"mysql"})
_RECORD_INSERT_COLUMNS = (
    "namespace, slug, subject, gist, body, entities, valid_from, valid_until, "
    "confidence, state, stale_at, revision, content_hash, permission, "
    "compiler_version, compiled_at, updated_at"
)

#: The primary key of ``pinakes_records``. Naming the target scopes the
#: conflict no-op to the row-key race this insert exists to resolve, so a
#: different uniqueness bug still surfaces instead of being swallowed.
_CONFLICT_TARGET = "namespace, slug"

#: How many source ids one ``mark_records_stale_for_sources`` statement
#: binds. SQLite's ``SQLITE_MAX_VARIABLE_NUMBER`` is 999 on releases
#: before 3.32 and 32766 after; binding a timestamp plus this many ids
#: stays under the limit on every engine in the slice.
_MAX_STALE_MARK_PARAMS = 500


def _chunks(items: Sequence[Any], size: int) -> list[list[Any]]:
    """Split ``items`` into consecutive chunks of at most ``size``."""
    return [list(items[start : start + size]) for start in range(0, len(items), size)]


# Document columns stored as canonical JSON text on every engine and decoded
# back on read; a driver may hand them back parsed, as text, or as a LOB
# handle, and the reader always gets a plain Python value.
_JSON_COLUMNS = ("entities", "permission", "source_memory_ids", "source_hashes")


def _conflict_safe_insert(ops: _Ops, insert_sql: str) -> str:
    """Render ``insert_sql`` so a duplicate key inserts nothing, per dialect.

    ``insert_sql`` is the neutral ``?`` template *with* its ``VALUES`` list.
    The insert is the first-write claim; making the duplicate a no-op in the
    statement itself keeps the outcome a single, atomic decision. It also
    avoids the raise-then-query shape, which aborts a Postgres transaction and
    needs a broad integrity-error catch that cannot tell a duplicate key from
    any other constraint violation.

    * Postgres and SQLite: ``ON CONFLICT (namespace, slug) DO NOTHING``.
      Naming the target scopes the no-op to the row-key race this insert
      exists to resolve, so a different uniqueness bug still surfaces.
    * MySQL family: ``INSERT IGNORE`` in place of the leading ``INSERT``
      (mirrors ``pinakes_review._conflict_safe_insert``; MySQL has no
      ``ON CONFLICT``). The caller reads the lost race from the zero
      rowcount, unchanged — but only on a pool without the CLIENT_FOUND_ROWS
      flag, which would report a matched-but-unwritten row as affected.
    """
    if ops.dialect in _IGNORE_INSERT_DIALECTS:
        prefix = "INSERT INTO "
        assert insert_sql.startswith(prefix), insert_sql
        return "INSERT IGNORE INTO " + insert_sql[len(prefix) :]
    if ops.dialect in {"postgres", "sqlite"}:
        return f"{insert_sql} ON CONFLICT ({_CONFLICT_TARGET}) DO NOTHING"
    if ops.dialect in {"oracle", "db2"}:
        # Neither engine has a usable conflict clause on this shape (and a
        # MERGE spends a row lock the insert does not need): turn the VALUES
        # list into a SELECT from ``dual`` guarded by a NOT EXISTS on the row
        # key, bound after the values. ``dual`` is rewritten to SYSIBM.SYSDUMMY1
        # for Db2 by its bind adapter, as in the review adapter.
        head, _, values = insert_sql.partition(" VALUES (")
        return (
            f"{head} SELECT {values[:-1]} FROM dual "
            f"WHERE NOT EXISTS (SELECT 1 FROM {_RECORD_TABLE} WHERE namespace = ? AND slug = ?)"
        )
    raise ValueError(f"no conflict-safe insert rendering for dialect {ops.dialect!r}")


def _encode_document(value: Any) -> str:
    """Serialise a JSON document for storage, or ``'[]'`` for absent.

    The stored form is canonical: keys sorted, no whitespace. Two writes of
    the same document produce byte-identical text, so a read-back comparison
    cannot disagree over formatting.
    """
    if value is None:
        return "[]"
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _read_document_lob(value: Any) -> Any:
    """Materialize a LOB-like document value through its ``read()``.

    A driver can hand a document column back as a LOB object instead of plain
    text (an Oracle/Db2 CLOB, a streamed MySQL/MariaDB ``LONGTEXT``). When the
    value carries a callable ``read()`` this helper calls it and returns the
    materialized text; a value with no ``read()`` is returned unchanged.

    The helper NEVER raises and never runs an event loop of its own:

    * a ``read()`` that raises surfaces as ``None`` (undecodable) so the caller
      treats the column as absent instead of seeing an untyped driver error;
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

    A refused value is ``None``; the caller treats it exactly like a column
    that does not decode — absent, never a raw blob and never a crash.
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


def _decode_document(value: Any) -> Any:
    """Decode a stored JSON document into a plain Python value.

    A value that is already decoded (a driver that parses the column) is
    copied through unchanged. A LOB-like value (anything with a callable
    ``read()``) is materialized through :func:`_read_document_lob` and the
    materialized text is decoded; a ``read()`` that fails, or an async
    ``read()`` returning a coroutine, is undecodable (``None``) rather than a
    crash. Text that does not decode is treated as absent rather than
    half-read: a reader must never receive a raw blob where it expects a
    record. The helper never raises.
    """
    if value is None:
        return None
    if not isinstance(value, (str, bytes, bytearray, memoryview)) and callable(getattr(value, "read", None)):
        # A LOB-like driver value: materialize it through read() first.
        value = _read_document_lob(value)
        if value is None:
            return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            value = bytes(value).decode("utf-8")
        except (TypeError, ValueError):
            return None
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, ValueError, RecursionError):
            return None
    return value


def _materialize_record(row: dict[str, Any] | None) -> dict[str, Any] | None:
    """Normalize a record header row read back from any engine."""
    if row is None:
        return None
    out = dict(row)
    if out.get("confidence") is not None:
        out["confidence"] = float(out["confidence"])
    if out.get("revision") is not None:
        out["revision"] = int(out["revision"])
    out["entities"] = _decode_document(out.get("entities")) or []
    out["permission"] = _decode_document(out.get("permission"))
    return out


def _materialize_claim(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    if out.get("claim_index") is not None:
        out["claim_index"] = int(out["claim_index"])
    out["source_memory_ids"] = _decode_document(out.get("source_memory_ids")) or []
    out["source_hashes"] = _decode_document(out.get("source_hashes")) or []
    return out


def _materialize_source(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    if out.get("source_version") is not None:
        out["source_version"] = int(out["source_version"])
    out["permission"] = _decode_document(out.get("permission"))
    return out


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _limit(ops: _Ops, sql: str, limit: int | None) -> tuple[str, list[Any]]:
    """Append a portable row limit to ``sql`` (bound, never spliced)."""
    if limit is None:
        return sql, []
    # SQLite and the MySQL family take LIMIT; the rest of the engines in
    # this slice are PostgreSQL and SQLite, but the clause is rendered from
    # the dialect so a future engine cannot receive the wrong syntax.
    if ops.dialect in {"oracle", "db2"}:
        # Oracle and Db2 require a literal row count here, not a bind
        # marker. ``int()`` coerces first so only digits reach the text.
        return f"{sql} FETCH FIRST {int(limit)} ROWS ONLY", []
    return f"{sql} LIMIT ?", [int(limit)]


def _validate_state(state: str) -> None:
    if state not in COMPILED_RECORD_STATES:
        raise ValueError(f"unknown compiled-record state: {state!r}")


def _validate_states(states: Sequence[str]) -> None:
    """Validate a multi-state narrowing: known states, no duplicates.

    Raised before any statement runs, the same policy :func:`_validate_state`
    applies to a single state, so a misspelled or repeated state can never
    silently return an empty or duplicated window.
    """
    for state in states:
        _validate_state(state)
    if len(set(states)) != len(states):
        raise ValueError("states must not contain duplicates")


def _state_filter_clause(
    state: str | None,
    states: Sequence[str] | None,
) -> tuple[str, list[Any]]:
    """Build the ``state`` / ``states`` narrowing shared by the record reads.

    Returns the ``(clause, params)`` pair the callers append to their WHERE
    text (empty clause and params when no narrowing is asked for). When both
    are given the ``states`` set must contain the one ``state`` names — a
    caller that narrows to one state through both arguments cannot ask for
    two — and every named state is validated before any statement runs. Both
    engines' record repositories call this so the validation and the
    predicate shape cannot drift between them.
    """
    if states is None:
        if state is None:
            return "", []
        _validate_state(state)
        return " AND state = ?", [state]
    # The explicit state is one of the set's members (checked below), so the
    # bound names are the set's members in a stable order — listing the
    # state twice would only duplicate a bound the IN list already carries.
    names = list(states)
    if state is not None and state not in names:
        raise ValueError("state and states disagree: a read narrows to one state at a time")
    _validate_states(names)
    if len(names) == 1:
        return " AND state = ?", [names[0]]
    # The state values are bound as parameters, one marker per state; the
    # placeholder count is fixed at call time, never spliced from data.
    placeholders = ", ".join("?" for _ in names)
    return f" AND state IN ({placeholders})", list(names)


def _validate_confidence(confidence: float) -> float:
    value = float(confidence)
    if not 0.0 <= value <= 1.0:
        raise ValueError("confidence must be in [0, 1]")
    return value


def _validate_claim(index: int, claim: Mapping[str, Any]) -> str:
    """Validate one claim's text and return it.

    Raised before any write statement (see :meth:`CompiledRecordAdapter.
    replace_record`), so a compile carrying a claim without text can never
    half-write: the previous header, claims and provenance rows survive a
    refused rebuild untouched.
    """
    claim_text = claim.get("claim_text")
    if not isinstance(claim_text, str) or not claim_text:
        raise ValueError(f"claim at index {index} carries no claim_text")
    return claim_text


def _validate_source(index: int, source: Mapping[str, Any], seen: set[str]) -> str:
    """Validate one provenance entry's source id and return it.

    Raised before any write statement: a duplicate ``source_memory_id``
    would double-count the citation in the reverse index, so the caller
    folds duplicates instead of writing them. A ``vault_state`` recorded
    as something other than ``open`` or ``clean`` stays storable: the
    export-time source gate redacts such records (``source_vaulted``).
    """
    source_memory_id = source.get("source_memory_id")
    if not isinstance(source_memory_id, str) or not source_memory_id:
        raise ValueError(f"source entry at index {index} carries no source_memory_id")
    vault_state = source.get("vault_state")
    if vault_state is not None and not isinstance(vault_state, str):
        # Only non-string values are refused: a structured state can never
        # match any open/clean value on read. String values (open, clean,
        # sealed, ...) are recorded as-is.
        raise ValueError(f"source entry at index {index} is not eligible for compilation")
    if source_memory_id in seen:
        # Two provenance rows for one source would double-count the
        # citation in the reverse index; the caller folds duplicates.
        raise ValueError(f"duplicate source_memory_id in provenance: {source_memory_id!r}")
    seen.add(source_memory_id)
    return source_memory_id


def _validate_write_inputs(
    claims: Sequence[Mapping[str, Any]],
    sources: Sequence[Mapping[str, Any]],
    *,
    namespace: str,
) -> None:
    """Every claim/source check :meth:`replace_record` needs, before any write.

    One pass over both sequences: claim text per claim, and a non-empty,
    unique ``source_memory_id`` per provenance entry. Any failure raises
    before the first write statement, so the caller's transaction holds no
    partial record — the previously stored header, claims and provenance
    rows are untouched when a bad compile is refused.
    """
    if namespace == VAULT_NAMESPACE:
        raise ValueError("vault namespace is not eligible for compilation")
    seen_sources: set[str] = set()
    for index, claim in enumerate(claims):
        _validate_claim(index, claim)
    for index, source in enumerate(sources):
        _validate_source(index, source, seen_sources)


class CompiledRecordAdapter(CompiledAuditMixin, _CompiledRecordABC):
    """Backend-neutral PINAKES compiled-record storage."""

    def _ops(self, tx: Transaction) -> _Ops:
        return _Ops(tx, transaction_dialect(tx))

    async def get_record(self, tx: Transaction, *, namespace: str, slug: str) -> dict[str, Any] | None:
        ops = self._ops(tx)
        row = await ops.fetchone(
            f"SELECT {_RECORD_COLUMNS} FROM {_RECORD_TABLE} WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )
        return _materialize_record(row)

    async def get_revision(self, tx: Transaction, *, namespace: str, slug: str) -> int | None:
        ops = self._ops(tx)
        value = await ops.scalar(
            f"SELECT revision FROM {_RECORD_TABLE} WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )
        return int(value) if value is not None else None

    async def list_records(
        self,
        tx: Transaction,
        *,
        namespace: str,
        state: str | None = None,
        states: Sequence[str] | None = None,
        limit: int | None = None,
        after_slug: str | None = None,
    ) -> list[dict[str, Any]]:
        ops = self._ops(tx)
        clause, params = _state_filter_clause(state, states)
        sql = f"SELECT {_RECORD_COLUMNS} FROM {_RECORD_TABLE} WHERE namespace = ?{clause}"
        if after_slug is not None:
            sql += " AND slug > ?"
            params = (*params, after_slug)
        sql += " ORDER BY slug"
        sql, tail = _limit(ops, sql, limit)
        rows = await ops.fetchall(sql, namespace, *params, *tail)
        return [row for row in (_materialize_record(item) for item in rows) if row is not None]

    async def list_claims(
        self, tx: Transaction, *, namespace: str, slug: str, limit: int | None = None
    ) -> list[dict[str, Any]]:
        ops = self._ops(tx)
        sql = f"SELECT {_CLAIM_COLUMNS} FROM {_CLAIM_TABLE} WHERE namespace = ? AND slug = ? ORDER BY claim_index"
        sql, tail = _limit(ops, sql, limit)
        rows = await ops.fetchall(sql, namespace, slug, *tail)
        return [_materialize_claim(row) for row in rows]

    async def list_record_sources(
        self, tx: Transaction, *, namespace: str, slug: str, limit: int | None = None
    ) -> list[dict[str, Any]]:
        ops = self._ops(tx)
        sql = (
            f"SELECT {_SOURCE_COLUMNS} FROM {_SOURCE_TABLE} WHERE namespace = ? AND slug = ? ORDER BY source_memory_id"
        )
        sql, tail = _limit(ops, sql, limit)
        rows = await ops.fetchall(sql, namespace, slug, *tail)
        return [_materialize_source(row) for row in rows]

    async def records_for_source(
        self, tx: Transaction, *, source_memory_id: str, namespace: str | None = None
    ) -> list[dict[str, Any]]:
        ops = self._ops(tx)
        sql = f"SELECT namespace, slug, source_version, content_hash FROM {_SOURCE_TABLE} WHERE source_memory_id = ?"
        params: list[Any] = [source_memory_id]
        if namespace is not None:
            sql += " AND namespace = ?"
            params.append(namespace)
        sql += " ORDER BY namespace, slug"
        rows = await ops.fetchall(sql, *params)
        # The projection carries no permission column, so the reverse-index
        # rows are normalized by hand: adding a ``permission: None`` key
        # here would fabricate a column the caller never asked for, and a
        # reader could mistake the absence for "no permission recorded".
        return [
            {
                "namespace": row["namespace"],
                "slug": row["slug"],
                "source_version": int(row["source_version"]) if row.get("source_version") is not None else None,
                "content_hash": row.get("content_hash"),
            }
            for row in rows
        ]

    async def replace_record(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        subject: str | None,
        gist: str | None,
        body: str | None,
        entities: Sequence[str],
        valid_from: Any,
        valid_until: Any,
        confidence: float,
        content_hash: str,
        permission: Mapping[str, Any] | None,
        compiler_version: str,
        claims: Sequence[Mapping[str, Any]],
        sources: Sequence[Mapping[str, Any]],
        state: str | None = None,
        expected_revision: int | None = None,
        compiled_at: Any = None,
        audit: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        ops = self._ops(tx)
        state = state if state is not None else COMPILED_RECORD_DEFAULT_STATE
        _validate_state(state)
        confidence = _validate_confidence(confidence)
        # Every claim/source check runs BEFORE the first write statement:
        # the header insert, the fence update and the children delete are
        # the write path, and a compile carrying a claim without text or a
        # duplicate provenance id must be refused without a partial record
        # behind it. The insert helpers re-check the same invariants, so a
        # future call path that bypasses this gate still cannot half-write.
        _validate_write_inputs(claims, sources, namespace=namespace)
        now = compiled_at if compiled_at is not None else _now()

        prior = (
            await self.get_record(tx, namespace=namespace, slug=slug)
            if self._audit_enabled() and expected_revision is not None
            else None
        )
        existing = await self.get_revision(tx, namespace=namespace, slug=slug)
        if existing is None:
            if expected_revision is not None:
                # The writer believed the record existed; it does not. There
                # is no row version to claim, so this is a stale write.
                raise StaleContentHash()
            new_revision = 1
            await self._insert_first_record(
                tx,
                ops,
                namespace=namespace,
                slug=slug,
                subject=subject,
                gist=gist,
                body=body,
                entities=entities,
                valid_from=valid_from,
                valid_until=valid_until,
                confidence=confidence,
                state=state,
                content_hash=content_hash,
                permission=permission,
                compiler_version=compiler_version,
                compiled_at=now,
            )
        else:
            if expected_revision is None:
                # An un-fenced write over an existing record would silently
                # clobber whatever revision is stored. The caller lost the
                # first-compile race: it believed no row existed, but one
                # does. StaleContentHash is a ValueError subclass, so callers
                # catching either still refuse the write and nothing changes.
                raise StaleContentHash(f"record {namespace}/{slug} already exists at revision {existing}")
            if existing != int(expected_revision):
                raise StaleContentHash()
            new_revision = int(existing) + 1
            await self._update_record(
                tx,
                ops,
                namespace=namespace,
                slug=slug,
                subject=subject,
                gist=gist,
                body=body,
                entities=entities,
                valid_from=valid_from,
                valid_until=valid_until,
                confidence=confidence,
                state=state,
                content_hash=content_hash,
                permission=permission,
                compiler_version=compiler_version,
                expected_revision=int(expected_revision),
                now=now,
            )

        await self._delete_children(tx, ops, namespace=namespace, slug=slug)
        await self._insert_claims(tx, ops, namespace=namespace, slug=slug, claims=claims)
        await self._insert_sources(tx, ops, namespace=namespace, slug=slug, sources=sources, compiled_at=now)

        await self._append_mutation_audit(
            tx,
            namespace=namespace,
            slug=slug,
            sources=sources,
            content_hash=content_hash,
            compiler_version=compiler_version,
            new_revision=new_revision,
            prior_revision=None if expected_revision is None else int(expected_revision),
            audit=audit,
            prior_content_hash=prior.get("content_hash") if prior else None,
            stale=bool(prior and prior.get("stale_at") is not None),
        )

        row = await self.get_record(tx, namespace=namespace, slug=slug)
        if row is None:  # pragma: no cover - write committed
            raise RuntimeError(f"pinakes_records row for {slug!r} vanished after write")
        return row

    async def _insert_first_record(
        self,
        tx: Transaction,
        ops: _Ops,
        *,
        namespace: str,
        slug: str,
        subject: str | None,
        gist: str | None,
        body: str | None,
        entities: Sequence[str],
        valid_from: Any,
        valid_until: Any,
        confidence: float,
        state: str,
        content_hash: str,
        permission: Mapping[str, Any] | None,
        compiler_version: str,
        compiled_at: datetime,
    ) -> None:
        """Create the record row if, and only if, none exists.

        The insert is conflict-safe per dialect, so a concurrent creator is
        a no-op statement rather than an exception: the outcome is decided by
        the database atomically and the transaction is never aborted. Zero
        rows inserted means the row already exists — a lost first-compile
        claim, refused as :class:`StaleContentHash`.
        """
        values = "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, 1, ?, ?, ?, ?, ?"
        insert = f"INSERT INTO {_RECORD_TABLE} ({_RECORD_INSERT_COLUMNS}) VALUES ({values})"
        params: list[Any] = [
            namespace,
            slug,
            subject,
            gist,
            body,
            _encode_document(list(entities)),
            valid_from,
            valid_until,
            confidence,
            state,
            content_hash,
            _encode_document(permission) if permission is not None else None,
            compiler_version,
            compiled_at,
            compiled_at,
        ]
        sql = _conflict_safe_insert(ops, insert)
        if ops.dialect in {"oracle", "db2"}:
            params.extend([namespace, slug])
        try:
            inserted = await ops.execute(sql, *params)
        except Exception as exc:
            if ops.dialect in {"oracle", "db2"} and _is_unique_violation(exc):
                # A concurrent creator won the race between the guard and the insert.
                raise StaleContentHash() from exc
            raise
        if inserted != 1:
            raise StaleContentHash()

    async def _update_record(
        self,
        tx: Transaction,
        ops: _Ops,
        *,
        namespace: str,
        slug: str,
        subject: str | None,
        gist: str | None,
        body: str | None,
        entities: Sequence[str],
        valid_from: Any,
        valid_until: Any,
        confidence: float,
        state: str,
        content_hash: str,
        permission: Mapping[str, Any] | None,
        compiler_version: str,
        expected_revision: int,
        now: datetime,
    ) -> None:
        """Rebuild the header under the revision fence; claims follow."""
        assignments = [
            "subject = ?",
            "gist = ?",
            "body = ?",
            "entities = ?",
            "valid_from = ?",
            "valid_until = ?",
            "confidence = ?",
            "state = ?",
            "stale_at = NULL",
            "revision = revision + 1",
            "content_hash = ?",
            "permission = ?",
            "compiler_version = ?",
            "compiled_at = ?",
            "updated_at = ?",
        ]
        # The SET values bind first, then the WHERE values — the statement
        # template lists them in that order.
        set_params: list[Any] = [
            subject,
            gist,
            body,
            _encode_document(list(entities)),
            valid_from,
            valid_until,
            confidence,
            state,
            content_hash,
            _encode_document(permission) if permission is not None else None,
            compiler_version,
            now,
            now,
        ]
        where_params: list[Any] = [namespace, slug, int(expected_revision)]
        changed = await ops.execute(
            f"UPDATE {_RECORD_TABLE} SET {', '.join(assignments)} WHERE namespace = ? AND slug = ? AND revision = ?",
            *set_params,
            *where_params,
        )
        if changed != 1:
            # Lost the compare-and-set to a concurrent rebuild: the row is no
            # longer the revision this write read.
            raise StaleContentHash()

    async def _delete_children(self, tx: Transaction, ops: _Ops, *, namespace: str, slug: str) -> None:
        """Remove the previous claims and provenance rows of one record."""
        await ops.execute(
            f"DELETE FROM {_CLAIM_TABLE} WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )
        await ops.execute(
            f"DELETE FROM {_SOURCE_TABLE} WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )

    async def _insert_claims(
        self,
        tx: Transaction,
        ops: _Ops,
        *,
        namespace: str,
        slug: str,
        claims: Sequence[Mapping[str, Any]],
    ) -> None:
        for index, claim in enumerate(claims):
            claim_text = _validate_claim(index, claim)
            await ops.execute(
                f"INSERT INTO {_CLAIM_TABLE} ({_CLAIM_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                namespace,
                slug,
                index,
                claim_text,
                _encode_document(claim.get("source_memory_ids") or []),
                claim.get("quote"),
                claim.get("source_span"),
                claim.get("quote_hash"),
                _encode_document(claim.get("source_hashes") or []),
            )

    async def _insert_sources(
        self,
        tx: Transaction,
        ops: _Ops,
        *,
        namespace: str,
        slug: str,
        sources: Sequence[Mapping[str, Any]],
        compiled_at: datetime,
    ) -> None:
        seen: set[str] = set()
        for index, source in enumerate(sources):
            source_memory_id = _validate_source(index, source, seen)
            await ops.execute(
                f"INSERT INTO {_SOURCE_TABLE} ({_SOURCE_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                namespace,
                slug,
                source_memory_id,
                source.get("source_version"),
                source.get("content_hash"),
                _encode_document(source["permission"]) if source.get("permission") is not None else None,
                source.get("vault_state"),
                compiled_at,
            )

    async def set_record_permission(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        permission: Mapping[str, Any] | None,
        expected_revision: int | None = None,
    ) -> dict[str, Any] | None:
        ops = self._ops(tx)
        # The SET values bind first, then the WHERE values — the statement
        # template lists them in that order.
        set_params: list[Any] = [
            _encode_document(permission) if permission is not None else None,
            _now(),
        ]
        where_params: list[Any] = [namespace, slug]
        # The revision is deliberately NOT bumped: a permission recomputation
        # is not a content rebuild, and a reader's staleness fence keys on
        # the revision. The predicate, when supplied, fences the write to
        # the revision the caller read.
        sql = f"UPDATE {_RECORD_TABLE} SET permission = ?, updated_at = ? WHERE namespace = ? AND slug = ?"
        if expected_revision is not None:
            sql += " AND revision = ?"
            where_params.append(int(expected_revision))
        changed = await ops.execute(sql, *set_params, *where_params)
        if changed != 1:
            current = await self.get_revision(tx, namespace=namespace, slug=slug)
            if current is None:
                return None
            if expected_revision is not None:
                raise StaleContentHash()
            # No fence was requested but the row still did not change: there
            # is nothing to update against. Treat as missing to be safe.
            return None
        return await self.get_record(tx, namespace=namespace, slug=slug)

    async def mark_records_stale_for_sources(
        self,
        tx: Transaction,
        *,
        source_memory_ids: Sequence[str],
        stale_at: Any = None,
        record_key: tuple[str, str] | None = None,
        reason: str = "source-change",
        operation_id: str | None = None,
        task_id: str = "pinakes-stale-mark",
        source_change: tuple[tuple[Any, Any], tuple[Any, Any]] | None = None,
    ) -> int:
        ops = self._ops(tx)
        # Deduplicate first: one statement per distinct id keeps the OR-ed
        # predicate shape, and the repeat of an id inside one batch is a
        # no-op the SQL would already absorb. The deduplicated ids are then
        # chunked so a large source batch cannot exceed an engine's bind-
        # parameter limit (SQLite: 999 by default) in one statement.
        ids = list(dict.fromkeys(str(source_id) for source_id in source_memory_ids))
        if not ids:
            return 0
        stamp = stale_at if stale_at is not None else _now()
        # Which records will THIS call stamp? Read the unstale dependants
        # before the UPDATE moves them: the audit records only the records
        # this change actually marked, never one that was already stale.
        candidates = await self._unstale_records_for_sources(tx, ids, record_key=record_key)
        # Records already marked keep their original marker: the first
        # change is what a reader needs to know, so a repeat sweep (or a
        # record already stamped by an earlier chunk of this one) is a
        # no-op rather than a refresh — which is why summing the chunks'
        # rowcounts cannot double-count a record.
        target = " AND namespace = ? AND slug = ?" if record_key is not None else ""
        changed = 0
        for chunk in _chunks(ids, _MAX_STALE_MARK_PARAMS):
            # One statement per source id, OR-ed: a correlated join over
            # the reverse index is standard SQL everywhere, but the per-id
            # predicate shape keeps the parameter binding trivial on every
            # dialect the helper renders.
            predicates = [
                f"EXISTS (SELECT 1 FROM {_SOURCE_TABLE} rs "
                "WHERE rs.namespace = pinakes_records.namespace AND rs.slug = pinakes_records.slug "
                f"AND rs.source_memory_id = ?)"
                for _ in chunk
            ]
            where = " OR ".join(predicates)
            params: list[Any] = [stamp]
            params.extend(chunk)
            changed += await ops.execute(
                f"UPDATE {_RECORD_TABLE} SET stale_at = ? WHERE stale_at IS NULL AND ({where}){target}",
                *params,
                *(record_key or ()),
            )
        # Marking is idempotent: an already-stale record gets no new marker
        # and no new event. A record already stale when its source changes
        # again is not a new first marking, so a repeat sweep appends
        # nothing — the source change is recorded by the event that first
        # marked the record.
        if changed:
            await self._append_source_impact_audit(
                tx,
                source_memory_ids=ids,
                reason=reason,
                operation_id=operation_id,
                task_id=task_id,
                record_count=changed,
                source_change=source_change,
                record_key=record_key,
                newly_stale=candidates,
            )
        return changed

    async def _unstale_records_for_sources(
        self,
        tx: Transaction,
        source_ids: Sequence[str],
        *,
        record_key: tuple[str, str] | None = None,
    ) -> set[tuple[str, str]]:
        """The records citing ``source_ids`` whose ``stale_at`` is still NULL."""
        ops = self._ops(tx)
        fresh: set[tuple[str, str]] = set()
        for chunk in _chunks(list(source_ids), _MAX_STALE_MARK_PARAMS):
            predicates = [f"rs.source_memory_id = ?" for _ in chunk]
            sql = (
                f"SELECT r.namespace, r.slug FROM {_RECORD_TABLE} r "
                f"WHERE r.stale_at IS NULL AND EXISTS (SELECT 1 FROM {_SOURCE_TABLE} rs "
                "WHERE rs.namespace = r.namespace AND rs.slug = r.slug AND (" + " OR ".join(predicates) + "))"
            )
            params: list[Any] = list(chunk)
            if record_key is not None:
                sql += " AND r.namespace = ? AND r.slug = ?"
                params.extend(record_key)
            for row in await ops.fetchall(sql, *params):
                fresh.add((row["namespace"], row["slug"]))
        if record_key is not None:
            fresh &= {record_key}
        return fresh

    async def clear_stale(self, tx: Transaction, *, namespace: str, slug: str) -> int:
        ops = self._ops(tx)
        return await ops.execute(
            f"UPDATE {_RECORD_TABLE} SET stale_at = NULL WHERE namespace = ? AND slug = ? AND stale_at IS NOT NULL",
            namespace,
            slug,
        )

    async def delete_record(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        audit: Mapping[str, Any] | None = None,
    ) -> int:
        ops = self._ops(tx)
        row = await self.get_record(tx, namespace=namespace, slug=slug)
        prior_revision = int(row.get("revision")) if row is not None and row.get("revision") is not None else None
        sources = await self.list_record_sources(tx, namespace=namespace, slug=slug)
        await ops.execute(
            f"DELETE FROM {_CLAIM_TABLE} WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )
        await ops.execute(
            f"DELETE FROM {_SOURCE_TABLE} WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )
        removed = await ops.execute(
            f"DELETE FROM {_RECORD_TABLE} WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )
        if removed:
            await self._append_mutation_audit(
                tx,
                namespace=namespace,
                slug=slug,
                sources=sources,
                content_hash=str(row.get("content_hash") or "") if row is not None else "",
                compiler_version=str(row.get("compiler_version") or "") if row is not None else "",
                new_revision=None,
                prior_revision=prior_revision,
                prior_content_hash=row.get("content_hash") if row is not None else None,
                audit=audit,
            )
        return removed


__all__ = [
    "COMPILED_RECORD_DEFAULT_CONFIDENCE",
    "COMPILED_RECORD_DEFAULT_STATE",
    "COMPILED_RECORD_STATES",
    "CompiledRecordAdapter",
]
