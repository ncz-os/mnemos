"""Shared SQL for the scoped knowledge-graph repository operations."""

from datetime import timezone

from mnemos.core.identity_sql import identity_comparison
from mnemos.core.security import is_root
from mnemos.persistence.worker_lifecycle import _Ops, row_lock, transaction_dialect

_COLUMNS = (
    "id, subject, predicate, object, subject_type, object_type, "
    "valid_from, valid_until, memory_id, confidence, created, owner_id, namespace"
)
_SCALAR_FILTERS = ("subject", "predicate", "subject_type", "object_type")
# Bind Oracle's CLOB after the scalar filters and assignments.
_FILTERS = (*_SCALAR_FILTERS, "object")
_UPDATES = (*_SCALAR_FILTERS, "confidence", "valid_until", "object")


def kg_timestamp(value, tx):
    if value is None:
        return None
    utc = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    dialect = transaction_dialect(tx)
    if dialect == "sqlite":
        return utc.replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
    if dialect in {"mysql", "db2"}:
        return utc.replace(tzinfo=None)
    return utc


def _scope(ops, user):
    conditions = ["deleted_at IS NULL"]
    params = []
    if not is_root(user):
        if user.namespace is None or user.user_id is None:
            conditions.append("1 = 0")
        else:
            conditions.extend(identity_comparison(col, "?", ops.dialect) for col in ("owner_id", "namespace"))
            params.extend([user.user_id, user.namespace])
    return conditions, params


def object_filter(dialect, value):
    if dialect == "oracle":
        return "DBMS_LOB.COMPARE(object, ?) = 0", [value]
    if dialect == "db2":
        # Compare bounded pieces of the CLOB while retaining exact length and text.
        conditions = ["LENGTH(object, CODEUNITS32) = ?"]
        params = [len(value)]
        for start in range(0, len(value), 4000):
            chunk = value[start : start + 4000]
            conditions.append(
                "HEX(CAST(SUBSTRING(object, CAST(? AS INTEGER), CAST(? AS INTEGER), CODEUNITS32) "
                "AS VARCHAR(16000))) = HEX(CAST(? AS VARCHAR(16000)))"
            )
            params.extend([start + 1, len(chunk), chunk])
        return " AND ".join(conditions), params
    return identity_comparison("object", "?", dialect), [value]


async def list_scoped_triples(tx, user, *, filters, limit, offset, timeline=False):
    ops = _Ops(tx, transaction_dialect(tx))
    conditions, params = _scope(ops, user)
    for col in _FILTERS:
        if filters.get(col) is not None:
            if col == "object":
                clause, values = object_filter(ops.dialect, filters[col])
                if ops.dialect == "oracle":
                    ops.oracle_clob_index = len(params)
                conditions.append(clause)
                params.extend(values)
            else:
                conditions.append(identity_comparison(col, "?", ops.dialect))
                params.append(filters[col])
    where = " AND ".join(conditions)
    created = "mnemos_kg_sort_timestamp(created)" if ops.dialect == "sqlite" else "created"
    valid_from = "mnemos_kg_sort_timestamp(valid_from)" if ops.dialect == "sqlite" else "valid_from"
    order = f"{created} DESC, id ASC"
    if timeline:
        order = f"{valid_from} ASC, {created} ASC, id ASC"
    if ops.dialect in {"oracle", "db2"}:
        page = "OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        window = (offset, limit)
    else:
        page = "LIMIT ? OFFSET ?"
        window = (limit, offset)
    rows = await ops.fetchall(
        f"SELECT {_COLUMNS} FROM kg_triples WHERE {where} ORDER BY {order} {page}", *params, *window
    )
    total = len(rows) if timeline else await ops.scalar(f"SELECT COUNT(*) FROM kg_triples WHERE {where}", *params)
    return rows, int(total)


async def get_scoped_triple(tx, triple_id, user, *, for_update=False):
    ops = _Ops(tx, transaction_dialect(tx))
    conditions, params = _scope(ops, user)
    conditions.append(identity_comparison("id", "?", ops.dialect))
    lock = row_lock(ops) if for_update else ""
    return await ops.fetchone(
        f"SELECT {_COLUMNS} FROM kg_triples WHERE {' AND '.join(conditions)}{lock}", *params, triple_id
    )


async def update_scoped_triple(tx, triple_id, user, fields):
    ops = _Ops(tx, transaction_dialect(tx))
    conditions, params = _scope(ops, user)
    conditions.append(identity_comparison("id", "?", ops.dialect))
    assignments, values = [], []
    for col in _UPDATES:
        if col not in fields:
            continue
        bind = "?"
        value = fields[col]
        if col == "object" and ops.dialect == "oracle":
            ops.oracle_clob_index = len(values)
        if col == "valid_until" and value is not None:
            value = kg_timestamp(value, tx)
            if ops.dialect == "oracle":
                value = value.strftime("%Y-%m-%d %H:%M:%S.%f +00:00")
                bind = "TO_TIMESTAMP_TZ(?, 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM')"
        assignments.append(f"{col} = {bind}")
        values.append(value)
    if assignments:
        await ops.execute(
            f"UPDATE kg_triples SET {', '.join(assignments)} WHERE {' AND '.join(conditions)}",
            *values, *params, triple_id,
        )
    return await get_scoped_triple(tx, triple_id, user, for_update=True)


async def delete_scoped_triple(tx, triple_id, user):
    ops = _Ops(tx, transaction_dialect(tx))
    conditions, params = _scope(ops, user)
    conditions.append(identity_comparison("id", "?", ops.dialect))
    return await ops.execute(f"DELETE FROM kg_triples WHERE {' AND '.join(conditions)}", *params, triple_id) > 0
