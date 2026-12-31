"""Db2-native compiled-record repository (PINAKES, ID_EGO_ARCHITECTURE §3).

Implements :class:`mnemos.persistence.base.CompiledRecordRepository` on the
``pinakes_records`` / ``pinakes_record_claims`` / ``pinakes_record_sources``
tables that ``mnemos/db_migrations/migrations_db2/0086_pinakes_compiled_records.sql``
creates, so the compiled-record layer is served on Db2 through the same ABC
every other engine implements rather than through a Db2-only side path.

Why a native class instead of the neutral adapter
-------------------------------------------------
:meth:`mnemos.persistence.pinakes_records.CompiledRecordAdapter` renders one
statement body per dialect and, until this class landed, could only render the
two conflict-clause engines (``ON CONFLICT (namespace, slug) DO NOTHING`` on
PostgreSQL and SQLite). Db2 has neither ``ON CONFLICT`` nor ``INSERT IGNORE``,
so its first-creation insert is an ``INSERT ... SELECT ... WHERE NOT EXISTS``
on the row key — the shape :mod:`mnemos.persistence.pinakes_review` already
uses on Oracle and Db2. Db2 also needs the ``FETCH FIRST n ROWS ONLY`` row cap
rather than ``LIMIT``.

Three further Db2 facts shape the statements below:

* a parameter marker whose type Db2 cannot infer is refused when it appears
  only in an ``IS NULL`` predicate, so the untyped ``IS NULL`` checks are
  written against columns, never against binds;
* ``FOR UPDATE`` is not allowed on a join or an ordered sub-select, so the
  reads are plain selects inside the caller's transaction and every write is a
  compare-and-set ``UPDATE`` — a lost or expired claim keeps the row as it is
  and the caller sees the refusal instead of a silent overwrite;
* ``ibm_db_dbi`` raises the CLI diagnostic as its own exception class, so a
  duplicate-key check reads the diagnostic fields (SQLSTATE 23505, SQLCODE
  -803) rather than matching prose.

Every method runs on the caller's transaction: a compile, a recompile or a
same-transaction stale marking commits or rolls back as one unit, and no pool
is touched.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from mnemos.persistence.base import (
    COMPILED_RECORD_DEFAULT_STATE,
    CompiledRecordRepository,
    StaleContentHash,
    Transaction,
)
from mnemos.persistence.oracle_helpers import _call, _materialize_value
from mnemos.persistence.pinakes_compiled_audit import CompiledAuditMixin, recorded_vault_state
from mnemos.persistence.pinakes_records import (
    _CLAIM_COLUMNS,
    _MAX_STALE_MARK_PARAMS,
    _RECORD_COLUMNS,
    _RECORD_INSERT_COLUMNS,
    _RECORD_TABLE,
    _SOURCE_COLUMNS,
    _SOURCE_TABLE,
    _chunks,
    _encode_document,
    _limit,
    _materialize_claim,
    _materialize_record,
    _materialize_source,
    _now,
    _state_filter_clause,
    _validate_claim,
    _validate_confidence,
    _validate_source,
    _validate_state,
    _validate_write_inputs,
)

#: The Db2 one-row table. Db2 has no ``DUAL``; a statement that needs a row
#: source reads this catalog view instead.
_DUMMY = "SYSIBM.SYSDUMMY1"

#: The row key the insert-if-absent guard names. Kept here so the statement
#: text and the ABC's documented conflict target cannot drift apart.
_ROW_KEY = ("namespace", "slug")


def _conn_from_tx(tx: Transaction) -> Any:
    """Resolve the Db2 connection a transaction is running on."""
    return getattr(tx, "conn", tx)


def _naive_utc(value: Any) -> Any:
    """Bind a timestamp the way ``ibm_db_dbi`` expects it.

    Db2's ``TIMESTAMP`` columns carry no offset, so an aware ``datetime`` is
    converted to UTC and its ``tzinfo`` dropped. A naive value passes through
    unchanged: it is already the instant the caller means.
    """
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _is_db2_unique_violation(exc: BaseException) -> bool:
    """True for Db2's duplicate-key forms (SQLSTATE 23505, SQL0803N, -803).

    The diagnostic fields are read first; the message text is only a fallback
    because ``ibm_db_dbi`` surfaces the CLI record on the exception as well.
    """
    if str(getattr(exc, "sqlstate", "")).upper() == "23505":
        return True
    code = getattr(exc, "sqlcode", None)
    if code is not None and str(code) in {"-803", "803"}:
        return True
    message = str(exc)
    return "SQLSTATE=23505" in message or "SQL0803N" in message or "SQLCODE=-803" in message


def _rows_to_dicts(cursor: Any, rows: Any) -> list[dict[str, Any]]:
    """Shape Db2 rows into dicts keyed by lower-cased column name."""
    if not rows:
        return []
    names = [str(column[0]).lower() for column in (cursor.description or ())]
    out: list[dict[str, Any]] = []
    for raw in rows:
        if isinstance(raw, dict):
            out.append({str(key).lower(): value for key, value in raw.items()})
        else:
            out.append(dict(zip(names, tuple(raw))))
    return out


class _Db2Rows:
    """Statement runner for the Db2 compiled-record repository.

    Holds the dialect string so the shared row-cap renderer
    (:func:`mnemos.persistence.pinakes_records._limit`) sees the same shape it
    sees for the other engines, and resolves LOB handles on the way out: the
    document columns are ``CLOB`` here, and a reader that skipped this step
    would receive a handle whose ``repr()`` is a memory address.
    """

    dialect = "db2"

    def __init__(self, tx: Transaction):
        self.tx = tx
        self.conn = _conn_from_tx(tx)

    def sql(self, template: str) -> str:
        """Return the statement unchanged: Db2 already takes ``?`` binds."""
        return template

    async def execute(self, template: str, *params: Any) -> int:
        """Run one statement on the caller's transaction and count its rows."""
        cursor = await _call(self.conn.cursor)
        try:
            await _call(cursor.execute, self.sql(template), list(params))
            return max(0, int(getattr(cursor, "rowcount", 0) or 0))
        finally:
            await _call(cursor.close)

    async def fetchall(self, template: str, *params: Any) -> list[dict[str, Any]]:
        """Run one read and materialize every value it returned."""
        cursor = await _call(self.conn.cursor)
        try:
            await _call(cursor.execute, self.sql(template), list(params))
            rows = _rows_to_dicts(cursor, await _call(cursor.fetchall))
        finally:
            await _call(cursor.close)
        return [await _materialize_row(row) for row in rows]

    async def fetchone(self, template: str, *params: Any) -> dict[str, Any] | None:
        """Run one read and return its first row, or ``None``."""
        rows = await self.fetchall(template, *params)
        return rows[0] if rows else None


async def _materialize_row(row: dict[str, Any]) -> dict[str, Any]:
    """Resolve any LOB handle a Db2 read handed back into plain text."""
    out: dict[str, Any] = {}
    for key, value in row.items():
        out[key] = await _materialize_value(value)
    return out


class Db2CompiledRecordRepository(CompiledAuditMixin, CompiledRecordRepository):
    """Db2 spelling of the PINAKES compiled-record storage contract."""

    def _ops(self, tx: Transaction) -> _Db2Rows:
        return _Db2Rows(tx)

    # ── reads ────────────────────────────────────────────────────────────────

    async def get_record(self, tx: Transaction, *, namespace: str, slug: str) -> dict[str, Any] | None:
        row = await self._ops(tx).fetchone(
            f"SELECT {_RECORD_COLUMNS} FROM {_RECORD_TABLE} WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )
        return _materialize_record(row)

    async def get_revision(self, tx: Transaction, *, namespace: str, slug: str) -> int | None:
        value = await self._ops(tx).fetchone(
            f"SELECT revision FROM {_RECORD_TABLE} WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )
        revision = next(iter(value.values())) if value else None
        return int(revision) if revision is not None else None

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
        clause, params = _state_filter_clause(state, states)
        ops = self._ops(tx)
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
        sql = (
            f"SELECT {_CLAIM_COLUMNS} FROM pinakes_record_claims WHERE namespace = ? AND slug = ? ORDER BY claim_index"
        )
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
        self, tx: Transaction, *, source_memory_id: str, namespace: str | None = None, current: bool = False
    ) -> list[dict[str, Any]]:
        ops = self._ops(tx)
        sql = (
            "SELECT namespace, slug, source_version, content_hash FROM pinakes_record_sources "
            "WHERE source_memory_id = ?"
        )
        params: list[Any] = [source_memory_id]
        if namespace is not None:
            sql += " AND namespace = ?"
            params.append(namespace)
        sql += " ORDER BY namespace, slug"
        if current:
            sql += " WITH CS"
        rows = await ops.fetchall(sql, *params)
        # The projection carries no permission column, so the rows are not
        # given one: fabricating ``permission: None`` would let a caller read
        # "no permission recorded" where none was ever asked for.
        return [
            {
                "namespace": row["namespace"],
                "slug": row["slug"],
                "source_version": int(row["source_version"]) if row.get("source_version") is not None else None,
                "content_hash": row.get("content_hash"),
            }
            for row in rows
        ]

    # ── the fenced write path ────────────────────────────────────────────────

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
        resolved_state = state if state is not None else COMPILED_RECORD_DEFAULT_STATE
        _validate_state(resolved_state)
        confidence = _validate_confidence(confidence)
        # Every claim/source check runs BEFORE the first write statement, so a
        # compile carrying a claim without text or a duplicate provenance id
        # is refused with the previously stored record untouched.
        sources = [{**source, "vault_state": recorded_vault_state(source.get("vault_state"))} for source in sources]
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
                namespace=namespace,
                slug=slug,
                subject=subject,
                gist=gist,
                body=body,
                entities=entities,
                valid_from=valid_from,
                valid_until=valid_until,
                confidence=confidence,
                state=resolved_state,
                content_hash=content_hash,
                permission=permission,
                compiler_version=compiler_version,
                compiled_at=now,
            )
        else:
            if expected_revision is None:
                # An un-fenced write over an existing record would silently
                # clobber whatever revision is stored: the caller lost the
                # first-compile race.
                raise StaleContentHash(f"record {namespace}/{slug} already exists at revision {existing}")
            if existing != int(expected_revision):
                raise StaleContentHash()
            new_revision = int(existing) + 1
            await self._update_record(
                tx,
                namespace=namespace,
                slug=slug,
                subject=subject,
                gist=gist,
                body=body,
                entities=entities,
                valid_from=valid_from,
                valid_until=valid_until,
                confidence=confidence,
                state=resolved_state,
                content_hash=content_hash,
                permission=permission,
                compiler_version=compiler_version,
                expected_revision=int(expected_revision),
                now=now,
            )

        await self._delete_children(tx, namespace=namespace, slug=slug)
        await self._insert_claims(tx, namespace=namespace, slug=slug, claims=claims)
        await self._insert_sources(tx, namespace=namespace, slug=slug, sources=sources, compiled_at=now)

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
            state=resolved_state,
        )

        row = await self.get_record(tx, namespace=namespace, slug=slug)
        if row is None:  # pragma: no cover - write committed
            raise RuntimeError(f"pinakes_records row for {slug!r} vanished after write")
        return row

    async def _insert_first_record(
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
        state: str,
        content_hash: str,
        permission: Mapping[str, Any] | None,
        compiler_version: str,
        compiled_at: datetime,
    ) -> None:
        """Create the record row if, and only if, none exists.

        Db2 has no conflict clause, so the guard is a correlated ``NOT EXISTS``
        on the row key: the decision is made by the database inside the
        statement, never by a second query after a failed insert (a failed
        statement aborts the caller's transaction on Db2). The row key is
        bound a second time for the guard. A concurrent creator that wins the
        race makes this statement insert zero rows, and a unique-constraint
        violation is read as the same lost claim rather than raised.
        """
        # The literal ``revision`` and the literal ``NULL`` stale marker are
        # part of the statement text, so only the remaining columns bind.
        selected = ", ".join(["?"] * 10 + ["NULL", "1"] + ["?"] * 5)
        sql = (
            f"INSERT INTO {_RECORD_TABLE} ({_RECORD_INSERT_COLUMNS}) "
            f"SELECT {selected} FROM {_DUMMY} "
            f"WHERE NOT EXISTS (SELECT 1 FROM {_RECORD_TABLE} "
            f"WHERE {_ROW_KEY[0]} = ? AND {_ROW_KEY[1]} = ?)"
        )
        params: list[Any] = [
            namespace,
            slug,
            subject,
            gist,
            body,
            _encode_document(list(entities)),
            _naive_utc(valid_from),
            _naive_utc(valid_until),
            confidence,
            state,
            content_hash,
            _encode_document(permission) if permission is not None else None,
            compiler_version,
            _naive_utc(compiled_at),
            _naive_utc(compiled_at),
            # The row key the guard binds.
            namespace,
            slug,
        ]
        try:
            inserted = await self._ops(tx).execute(sql, *params)
        except Exception as exc:
            if _is_db2_unique_violation(exc):
                # A concurrent creator won the race; the row this writer
                # prepared against is not the row a reader will see.
                raise StaleContentHash() from exc
            raise
        if inserted != 1:
            raise StaleContentHash()

    async def _update_record(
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
        changed = await self._ops(tx).execute(
            f"UPDATE {_RECORD_TABLE} SET {', '.join(assignments)} WHERE namespace = ? AND slug = ? AND revision = ?",
            *[
                subject,
                gist,
                body,
                _encode_document(list(entities)),
                _naive_utc(valid_from),
                _naive_utc(valid_until),
                confidence,
                state,
                content_hash,
                _encode_document(permission) if permission is not None else None,
                compiler_version,
                _naive_utc(now),
                _naive_utc(now),
                namespace,
                slug,
                int(expected_revision),
            ],
        )
        if changed != 1:
            # Lost the compare-and-set to a concurrent rebuild: the row is no
            # longer the revision this write read.
            raise StaleContentHash()

    async def _delete_children(self, tx: Transaction, *, namespace: str, slug: str) -> None:
        """Remove the previous claims and provenance rows of one record."""
        ops = self._ops(tx)
        await ops.execute(
            "DELETE FROM pinakes_record_claims WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )
        await ops.execute(
            f"DELETE FROM {_SOURCE_TABLE} WHERE namespace = ? AND slug = ?",
            namespace,
            slug,
        )

    async def _insert_claims(
        self, tx: Transaction, *, namespace: str, slug: str, claims: Sequence[Mapping[str, Any]]
    ) -> None:
        ops = self._ops(tx)
        for index, claim in enumerate(claims):
            claim_text = _validate_claim(index, claim)
            await ops.execute(
                "INSERT INTO pinakes_record_claims "
                "(namespace, slug, claim_index, claim_text, source_memory_ids, quote, "
                "source_span, quote_hash, source_hashes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
        *,
        namespace: str,
        slug: str,
        sources: Sequence[Mapping[str, Any]],
        compiled_at: datetime,
    ) -> None:
        ops = self._ops(tx)
        seen: set[str] = set()
        for index, source in enumerate(sources):
            source_memory_id = _validate_source(index, source, seen)
            await ops.execute(
                "INSERT INTO pinakes_record_sources "
                "(namespace, slug, source_memory_id, source_version, content_hash, "
                "permission, vault_state, compiled_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                namespace,
                slug,
                source_memory_id,
                source.get("source_version"),
                source.get("content_hash"),
                _encode_document(source["permission"]) if source.get("permission") is not None else None,
                source.get("vault_state"),
                _naive_utc(compiled_at),
            )

    # ── the marker and permission writes ─────────────────────────────────────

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
        # template lists them in that order. The revision is deliberately NOT
        # bumped: a permission recomputation is not a content rebuild, and a
        # reader's staleness fence keys on the revision.
        params: list[Any] = [
            _encode_document(permission) if permission is not None else None,
            _naive_utc(_now()),
            namespace,
            slug,
        ]
        sql = f"UPDATE {_RECORD_TABLE} SET permission = ?, updated_at = ? WHERE namespace = ? AND slug = ?"
        if expected_revision is not None:
            sql += " AND revision = ?"
            params.append(int(expected_revision))
        changed = await ops.execute(sql, *params)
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
        # Deduplicate first so a repeated id is one predicate, then chunk so a
        # large source batch stays under Db2's bind-parameter limit.
        ids = list(dict.fromkeys(str(source_id) for source_id in source_memory_ids))
        if not ids:
            return 0
        stamp = _naive_utc(stale_at if stale_at is not None else _now())
        ops = self._ops(tx)
        # Which records will THIS call stamp? Read the unstale dependants
        # before the UPDATE moves them: the audit records only the records
        # this change actually marked, never one that was already stale.
        candidates = await self._unstale_records_for_sources(tx, ids, record_key=record_key)
        target = " AND namespace = ? AND slug = ?" if record_key is not None else ""
        changed = 0
        for chunk in _chunks(ids, _MAX_STALE_MARK_PARAMS):
            # One statement per source id, OR-ed. ``stale_at IS NULL`` names a
            # column rather than a parameter marker, so Db2 infers its type
            # from the table instead of refusing the statement.
            predicates = [
                "EXISTS (SELECT 1 FROM pinakes_record_sources rs "
                "WHERE rs.namespace = pinakes_records.namespace AND rs.slug = pinakes_records.slug "
                "AND rs.source_memory_id = ?)"
                for _ in chunk
            ]
            changed += await ops.execute(
                f"UPDATE {_RECORD_TABLE} SET stale_at = ? WHERE stale_at IS NULL AND ({' OR '.join(predicates)}){target}",
                stamp,
                *chunk,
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
            predicates = ["rs.source_memory_id = ?" for _ in chunk]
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
        return await self._ops(tx).execute(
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
            "DELETE FROM pinakes_record_claims WHERE namespace = ? AND slug = ?",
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


__all__ = ["Db2CompiledRecordRepository"]
