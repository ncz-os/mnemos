"""What the vectors of an existing store are: how wide, and of which models.

The one check behind every path that starts a store or writes vectors to it:
startup, the backfills, the re-embedding and the installer. It reads the
vectors themselves where no column fixes their width, and refuses a store
whose vectors cannot be read or do not all have one width.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from mnemos.core.embedding_identity import (
    checked_vector,
    identity_record,
    space_satisfies,
    vector_identity,
    vector_space,
)
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

#: Engines that size an unused vector column to the configured model at startup.
#: The others keep the width the column was created with.
_RESIZES_UNUSED_COLUMN = {"postgres", "mysql"}

#: SQLite has no column of a fixed width without the vector extension; the
#: stored vectors themselves state it. Unreadable text counts as width -1.
SQLITE_STORED_WIDTHS = (
    "SELECT CASE WHEN json_valid(CAST(embedding AS TEXT)) THEN json_array_length(CAST(embedding AS TEXT)) "
    "ELSE -1 END AS width, COUNT(*) AS n FROM {table} WHERE embedding IS NOT NULL GROUP BY 1"
)

#: The width of one vector, for a column that does not fix it.
_VECTOR_WIDTH = {
    "postgres": "vector_dims(embedding)",
    "oracle": "VECTOR_DIMENSION_COUNT(embedding)",
    "mysql": "VECTOR_DIM(embedding)",
}

#: How the engines say that a table or column is not there.
_ABSENT = (
    "no such table",
    "no such column",
    "does not exist",
    "doesn't exist",
    "unknown column",
    "ora-00942",
    "ora-00904",
    "sql0204",
    "sql0206",
    "sqlstate=42704",
    "sqlstate=42703",
)


class StoredVectorsError(RuntimeError):
    """The stored vectors cannot all be used with one model; nothing was changed."""


@dataclass(frozen=True)
class StoredVectors:
    """The vectors a store holds."""

    #: The width the store is bound to; ``None`` while nothing fixes it.
    width: int | None = None
    #: Whether any memory in use has a vector.
    populated: bool = False
    #: The spaces the vectors of memories in use are recorded in.
    spaces: tuple[str, ...] = ()
    #: The space the store is claimed by, while a model record is left for it to describe.
    claim: str | None = None

    @property
    def store_spaces(self) -> tuple[str, ...]:
        """The spaces a vector may be stored in: the claimed one, else those in use."""
        return (self.claim,) if self.claim is not None else self.spaces

    def model_names(self) -> str:
        return ", ".join(self.store_spaces)

    def refuse_width(self, width: int | None, what: str) -> None:
        """Refuse vectors of another width than the store's."""
        if width is not None and self.width is not None and width != self.width:
            raise StoredVectorsError(
                f"{what} produces {width} dimensions and this store holds {self.width}; nothing was changed. "
                "A store cannot change its width in place: create a new store with that model and import an "
                "export of this one (docs/EMBEDDING_MODEL.md)"
            )

    def space_named(self, model: str) -> str:
        """The recorded space ``model`` names; its own when none is recorded.

        A name without a version stands for the one version that is recorded.
        """
        space = vector_space(model)
        if space is None:
            raise ValueError("a model name is required")
        if space in self.spaces:
            return space
        versions = [recorded for recorded in self.spaces if space_satisfies(recorded, space)]
        if len(versions) > 1:
            raise StoredVectorsError(
                f"{model} names several models of this store ({', '.join(versions)}); name one of them. "
                "Nothing was changed"
            )
        return versions[0] if versions else space


def _is_absent(exc: BaseException) -> bool:
    """Whether a statement failed because the schema does not have the object yet."""
    seen: BaseException | None = exc
    while seen is not None:
        text = str(seen).lower()
        if any(mark in text for mark in _ABSENT):
            return True
        seen = seen.__cause__
    return False


def read_transaction(backend: Any) -> Any:
    """A transaction for reading only.

    On SQLite the default takes the writer slot, so a snapshot read is asked
    for. The other engines read in their default transaction.
    """
    if type(backend).__name__.startswith("Sqlite"):
        return backend.transactional(readonly=True, isolation="repeatable_read")
    return backend.transactional()


async def _rows(backend: Any, sql: str) -> list[dict[str, Any]] | None:
    """The rows of a statement of its own transaction, or ``None`` when its table is not there."""
    try:
        async with read_transaction(backend) as tx:
            return await _Ops(tx, transaction_dialect(tx)).fetchall(sql)
    except Exception as exc:
        if _is_absent(exc):
            return None
        raise StoredVectorsError(f"the stored vectors could not be read ({type(exc).__name__})") from exc


async def _dialect(backend: Any) -> str:
    async with read_transaction(backend) as tx:
        return transaction_dialect(tx)


async def _sqlite_width(backend: Any) -> int | None:
    """The one width of both places SQLite keeps vectors in and of the vector table's declaration."""
    widths: set[int] = set()
    for table in ("memory_embeddings", "memories"):
        rows = await _rows(backend, SQLITE_STORED_WIDTHS.format(table=table)) or []
        widths |= {-1 if row["width"] is None else int(row["width"]) for row in rows}
    stored = one_stored_width(widths)
    declared = await backend.embedding_column_dim()
    if stored is not None and declared is not None and stored != declared:
        raise StoredVectorsError(
            f"this store holds {stored}-dimensional vectors but its table memory_embedding_vec is {declared} wide; "
            "nothing was changed. The table is an index of the stored vectors: back up the database, drop it, "
            "and the next start builds it again"
        )
    return declared if stored is None else stored


async def _vector_widths(backend: Any, dialect: str) -> set[int]:
    """The widths of the stored vectors of a column that fixes none."""
    expression = _VECTOR_WIDTH.get(dialect)
    if expression is None:
        return {-1}
    rows = await _rows(
        backend,
        f"SELECT {expression} AS width, COUNT(*) AS n FROM memories WHERE embedding IS NOT NULL GROUP BY {expression}",
    )
    return {-1 if row["width"] is None else int(row["width"]) for row in rows or []}


def one_stored_width(widths: set[int]) -> int | None:
    """The one width among those found, ``None`` for no vector; refuses any other result."""
    if any(width <= 0 for width in widths):
        raise StoredVectorsError("this store holds vectors that cannot be read; nothing was changed")
    if len(widths) > 1:
        raise StoredVectorsError(
            f"this store holds vectors of several widths ({', '.join(map(str, sorted(widths)))}); nothing was "
            "changed. Remove those of the wrong width first"
        )
    return next(iter(widths), None)


async def stored_embedding_width(backend: Any) -> int | None:
    """The width an existing store is bound to, or ``None`` when it is new.

    ``backend`` is open, provisioned or not. A store that never held a memory
    is new on the engines that resize an unused vector column. Raises
    :class:`StoredVectorsError` for vectors of several widths, or unreadable
    ones.
    """
    memory = await _rows(backend, "SELECT 1 AS present FROM memories WHERE id = (SELECT MIN(id) FROM memories)")
    if memory is None:
        return None
    dialect = await _dialect(backend)
    if not memory and dialect in _RESIZES_UNUSED_COLUMN:
        return None
    if dialect == "sqlite":
        return await _sqlite_width(backend)
    column = await backend.embedding_column_dim()
    return column if column is not None else one_stored_width(await _vector_widths(backend, dialect))


async def recorded_spaces(backend: Any) -> tuple[str, ...]:
    """The spaces the vectors of memories in use are recorded in."""
    memories = backend.memories
    recorded = await _rows(
        backend,
        "SELECT DISTINCT emm.model AS model, emm.model_version AS model_version "
        f"FROM {memories._VECTOR_FROM} JOIN memory_embedding_models emm ON emm.memory_id = m.id "
        f"WHERE {memories._VECTOR_COLUMN} IS NOT NULL AND m.deleted_at IS NULL AND m.archived_at IS NULL",
    )
    spaces = {vector_space(row["model"], row.get("model_version")) or str(row["model"]) for row in recorded or []}
    return tuple(sorted(spaces))


async def claimed_space(backend: Any) -> str | None:
    """The space the store is claimed by, while a model record is left for the claim to describe.

    A claim with no record left gives way to the first vector that names
    another model, so it binds nothing. ``None`` also for a schema without
    the claim.
    """
    rows = await _rows(backend, "SELECT vector_space AS vector_space FROM embedding_store_claim WHERE claim_id = 1")
    claim = (rows[0].get("vector_space") or None) if rows else None
    if claim is None:
        return None
    first = " FETCH FIRST 1 ROWS ONLY" if await _dialect(backend) in {"oracle", "db2"} else " LIMIT 1"
    held = await _rows(backend, f"SELECT memory_id AS memory_id FROM memory_embedding_models{first}")
    return str(claim) if held else None


async def store_spaces(backend: Any) -> tuple[str, ...]:
    """The spaces a vector may be stored in: the claimed one, else those of the vectors in use."""
    claim = await claimed_space(backend)
    return (claim,) if claim is not None else await recorded_spaces(backend)


async def store_spaces_when_free(backend: Any) -> tuple[str, ...]:
    """:func:`store_spaces`, or nothing while a transaction of this process holds a SQLite store.

    SQLite runs every transaction on one connection, one at a time. A caller
    that is inside a transaction would wait for its own transaction to end;
    it gets no answer and asks again later.
    """
    lock = getattr(backend, "_lock", None)
    if type(backend).__name__.startswith("Sqlite") and lock is not None and lock.locked():
        return ()
    return await store_spaces(backend)


def unusable_vector(vector: Any, width: int | None, spaces: tuple[str, ...]) -> str | None:
    """Why a vector computed for a store must not be stored in it, or ``None``.

    The vector must be one of finite numbers, name the model that produced
    it, have the store's width, and be of a model the store's vectors come
    from, when any is recorded.
    """
    try:
        numbers = checked_vector(vector)
    except ValueError as exc:
        return str(exc)
    if width is not None and len(numbers) != width:
        return (
            f"the embedder produces {len(numbers)} dimensions but this store holds {width}; "
            "check the embedding model and MNEMOS_EMBEDDING_DIM"
        )
    identity = vector_identity(vector)
    space = vector_space(identity.model, identity.model_version) if identity is not None else None
    if space is None:
        return "the embedder does not name the model of its vectors"
    if identity_record(numbers) is None:
        return "the model record of the embedder's vectors cannot be stored (the model's name or a value is too long)"
    if spaces and space not in spaces:
        return f"the embedder uses {space} but the vectors of this store come from {', '.join(spaces)}"
    return None


async def require_inline_vectors_repaired(backend: Any) -> None:
    """Refuse a SQLite store that holds vectors only in the inline column.

    Earlier versions stored some vectors there only. Opening the store with
    its schema upgraded copies them to the table that search and maintenance
    read; until that has finished their model cannot be accounted for.
    """
    if not type(backend).__name__.startswith("Sqlite"):
        return
    held = await _rows(
        backend,
        "SELECT m.id AS id FROM memories m WHERE m.embedding IS NOT NULL "
        "AND NOT EXISTS (SELECT 1 FROM memory_embeddings me WHERE me.memory_id = m.id) LIMIT 1",
    )
    if held:
        raise StoredVectorsError(
            "the upgrade of this database has not finished copying its stored vectors; nothing was changed. "
            "Start the server once (or run `mnemos db ensure-schema`) first"
        )


async def read_stored_vectors(backend: Any) -> StoredVectors:
    """The width and the recorded models of the stored vectors.

    ``populated`` holds when a memory in use has a vector, and also when any
    row at all, archived and deleted ones included, holds a vector that names
    no model: such a vector can return to search, so the model that produced
    it has to be established like that of a live one.
    """
    width = await stored_embedding_width(backend)
    memories = backend.memories
    sources = [f"FROM {memories._VECTOR_FROM} WHERE {memories._VECTOR_COLUMN} IS NOT NULL"]
    dialect = await _dialect(backend)
    if dialect == "sqlite":  # earlier versions stored the vector of a single created memory only here
        sources.append("FROM memories m WHERE m.embedding IS NOT NULL")
    first = " FETCH FIRST 1 ROWS ONLY" if dialect in {"oracle", "db2"} else " LIMIT 1"
    unrecorded = " AND NOT EXISTS (SELECT 1 FROM memory_embedding_models emm WHERE emm.memory_id = m.id)"
    for source in sources:
        held = await _rows(backend, f"SELECT m.id AS id {source}{unrecorded}{first}")
        if held is None:  # no model records yet: every vector names no model
            held = await _rows(backend, f"SELECT m.id AS id {source}{first}")
        if not held:
            held = await _rows(
                backend, f"SELECT m.id AS id {source} AND m.deleted_at IS NULL AND m.archived_at IS NULL{first}"
            )
        if held:
            return StoredVectors(
                width=width, populated=True, spaces=await recorded_spaces(backend), claim=await claimed_space(backend)
            )
    return StoredVectors(width=width, claim=await claimed_space(backend))
