"""Oracle end of the model-registry contract (phase 2).

This module hosts :class:`OracleModelRegistryRepository` — the Oracle
backend's :class:`mnemos.persistence.base.ModelRegistryRepository` — the way
:mod:`mnemos.persistence.oracle_webhooks` hosts the Oracle webhook
repository. The translation of the historical
``OracleConsultationAuditRepository.upsert_model`` /
``upsert_model_pricing`` write path lives in the same module
(:class:`OracleRegistryWritePath`) so the ABC methods and the legacy path
share one set of SQL builders and cannot drift.

The physical shape the class writes against is the one
``migrations_oracle/0073_model_registry_repository_phase2.sql``,
``0074_model_registry_phase2_schema_repair.sql`` and
``0078_model_registry_oracle_phase2.sql`` establish (``model_prices`` with
band-aware rows, ``model_registry_field_obs``, ``model_benchmarks``, versioned
``curated_routing``, ``model_registry_health``, the additive
``model_registry_sync_log`` counters and the ``model_registry`` ABC columns).

Semantics are the same as the SQLite reference and the Postgres port:

* ``NULL`` means unpriced. A missing price round-trips as ``None`` and is
  never coerced to ``0``; ``0`` means demonstrably free and counts as priced.
* Observations are per FIELD with their own ``source`` / ``fetched_at``.
* The ``model_registry`` row mirrors its ``standard`` band: ``payg`` is
  authoritative, any other pricing model only fills a row that carries no
  price yet, and an unpriced row mirrors nothing.
* The curated layer is append-only and version-numbered; refresh only reads.
* ``export_snapshot`` canonicalises the rows and ``snapshot_digest`` hashes
  exactly that document, so both are independent of insertion order.

Dialect notes for this backend:

* every bind is ``:named`` — Oracle has no positional placeholders;
* the newest curated row is selected with ``ROWNUM`` (``ORDER BY version DESC``
  then ``WHERE ROWNUM = 1``), Oracle's portable ``LIMIT 1``;
* ``record_field_obs`` / ``upsert_benchmark`` replace through ``MERGE`` keyed
  by the row's primary key instead of ``ON CONFLICT`` / ``INSERT OR REPLACE``;
* the price mirror reads the ``model_registry`` row under the caller's
  transaction and applies the SQLite reference's mirror guard in Python,
  because Oracle cannot carry Postgres' conditional
  ``UPDATE ... WHERE (... OR <row has no price>)`` any more safely than a
  read-then-write under one transaction (and doing it in SQL would re-read a
  row this method just locked).

A real Oracle instance is not reachable from the worker that wrote this
module. The contract suite runs this class against an in-memory stand-in for
the Oracle cursor, and ``tests/persistence/test_model_registry_oracle.py``
pins the generated SQL against the dialect rules above. The live check is the
migration plus the contract suite run against a real database.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from mnemos.persistence.base import (
    CuratedRouting,
    FieldObservation,
    ModelFilter,
    ModelRecord,
    ModelRegistryHealth,
    ModelRegistryRepository,
    PRICE_BANDS,
    PRICING_MODELS,
    PriceBand,
    SyncLogEntry,
    Transaction,
    canonical_registry_number,
    model_registry_snapshot_digest,
)
from mnemos.persistence.oracle_helpers import (
    _call,
    _conn_from_tx,
    _fetch_all_dicts,
    _materialize_value,
    _row_to_dict,
)

#: Columns of a ``model_registry`` row that ``merge_fields`` may project from
#: an observation, and the value kind each column stores. Shared by the ABC's
#: ``merge_fields`` and the legacy write path below.
ORACLE_MODEL_FIELD_TYPES: dict[str, str] = {
    "display_name": "text",
    "family": "text",
    "context_window": "int",
    "max_output_tokens": "int",
    "arena_score": "float",
    "arena_rank": "int",
    "graeae_weight": "float",
    "alias_of": "text",
}

#: A model row is priced when ANY price column is ``NOT NULL``. ``price_cached``
#: counts on its own: a cache-only price is a known price, and ``0`` stays a
#: distinct fact from ``NULL``. Interpolated with an alias prefix so a JOIN can
#: qualify the model row's columns.
def _priced_sql(prefix: str = "") -> str:
    p = f"{prefix}." if prefix else ""
    return (
        f"({p}price_in IS NOT NULL OR {p}price_out IS NOT NULL "
        f"OR {p}price_cached IS NOT NULL)"
    )


#: Projection shared by every ``model_registry`` read so a row maps to a
#: :class:`ModelRecord` the same way in every operation. ``NVL`` supplies the
#: ABC defaults for columns whose value is ``NULL`` on legacy rows.
_ORACLE_SELECT_COLUMNS = (
    "provider, model_id, display_name, family, context_window, max_output_tokens, "
    "capabilities, price_in, price_out, price_cached, price_updated_at, "
    "NVL(pricing_model, 'unknown') AS pricing_model, "
    "NVL(band, 'standard') AS band, available, deprecated, alias_of"
)



def _oracle_timestamp(value: Any) -> datetime | None:
    """Coerce an ABC timestamp string to the ``datetime`` Oracle binds.

    The ABC carries ``observed_at`` / ``fetched_at`` / ``synced_at`` /
    ``last_sync_at`` as ISO-8601 strings (SQLite binds them as text). The
    Oracle driver rejects a plain ``str`` for a ``TIMESTAMP WITH TIME ZONE``
    parameter, so the Oracle side parses — the same job
    ``_pg_timestamptz`` does for asyncpg. ``None`` stays ``None`` (the SQL
    wraps it in ``COALESCE(..., SYSTIMESTAMP)``); a real ``datetime`` passes
    through; anything unparseable raises ``ValueError`` rather than silently
    becoming "now".
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"unparseable registry timestamp {value!r}") from exc
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


def _oracle_json_text(value: Any, *, default: Any) -> Any:
    """Return parsed JSON from a CLOB/VARCHAR2 cell, or ``default`` when unusable.

    The async driver hands CLOB columns back as a LOB whose ``read()`` is a
    coroutine; :func:`_materialize_value` resolves that before this runs, but
    a sync driver or a plain ``VARCHAR2`` column arrives as ``str`` already.
    """
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", "replace")
    if value is None:
        return default
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return default


def _oracle_iso(value: Any) -> str | None:
    """ISO-8601 text for a timestamp cell, ``None`` when the cell is ``NULL``."""
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _oracle_capabilities(value: Any) -> tuple[str, ...]:
    """Parse a ``capabilities`` cell into a tuple, tolerating every storage form.

    Rows written before ``capabilities`` became a JSON array carry the raw
    provider text; those degrade to an empty capability set rather than
    failing a read.
    """
    parsed = _oracle_json_text(value, default=[])
    if isinstance(parsed, (list, tuple)):
        return tuple(str(item) for item in parsed)
    return ()


async def _oracle_fetch_one(cursor: Any) -> dict[str, Any] | None:
    row = await _call(cursor.fetchone)
    return await _row_to_dict(cursor, row)


async def _oracle_fetch_scalar(cursor: Any, default: Any = None) -> Any:
    row = await _call(cursor.fetchone)
    if row is None:
        return default
    first = row[0] if not isinstance(row, Mapping) else next(iter(row.values()))
    return await _materialize_value(first)


class _CursorScope:
    """Open a cursor on the transaction's connection and always close it."""

    def __init__(self, tx: Transaction):
        self._tx = tx
        self.cursor: Any = None

    async def __aenter__(self) -> Any:
        conn = _conn_from_tx(self._tx)
        self.cursor = await _call(conn.cursor)
        return self.cursor

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        if self.cursor is not None:
            await _call(self.cursor.close)
        return False


def _normalise_alias_candidate(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", value.lower())


def _text_id(provider: str, model_id: str) -> str:
    """``model_registry.id``: ``provider:model_id``, capped at 100 chars.

    Matches what ``OracleConsultationAuditRepository.upsert_model`` writes, so
    the ABC and the legacy write path land on the same primary key. A 100-char
    cap can collide for two long ``model_id``s in the same provider; when it
    does, the ``uq_model_registry_provider_model`` unique constraint makes the
    insert fail loudly rather than silently overwriting a sibling row.
    """
    return f"{provider}:{model_id}"[:100]


class OracleRegistryWritePath:
    """The ``model_registry`` row-level write path shared by ABC and legacy callers.

    The historical ``OracleConsultationAuditRepository`` sync path issues the
    same catalog write: read the row by ``(provider, model_id)``, then insert or
    update. These builders do exactly that, so the ABC's ``upsert_model`` and
    the legacy ``OracleConsultationAuditRepository.upsert_model`` stay one
    behaviour. They are pure SQL builders over a cursor: callers own the
    transaction and the cursor, and each helper closes nothing.

    Price columns are deliberately absent from both statements. A new row is
    unpriced (``NULL``, never ``0``) until :meth:`OracleModelRegistryRepository.upsert_price`
    says otherwise, and an update never overwrites a price — ``upsert_price``
    and the legacy ``upsert_model_pricing`` own them.
    """

    @staticmethod
    async def fetch_row_for_update(
        cursor: Any,
        provider: str,
        model_id: str,
    ) -> dict[str, Any] | None:
        """Lock and return the registry row keyed by ``(provider, model_id)``."""
        await _call(
            cursor.execute,
            "SELECT provider, model_id, display_name, family, context_window, "
            "max_output_tokens, capabilities, price_in, price_out, price_cached, "
            "pricing_model, band, available, deprecated, alias_of, arena_score "
            "FROM model_registry WHERE provider = :p AND model_id = :m FOR UPDATE",
            {"p": provider, "m": model_id},
        )
        return await _oracle_fetch_one(cursor)

    @staticmethod
    async def row_exists(cursor: Any, provider: str, model_id: str) -> bool:
        """Whether the row exists, without locking it."""
        await _call(
            cursor.execute,
            "SELECT COUNT(*) AS cnt FROM model_registry "
            "WHERE provider = :p AND model_id = :m",
            {"p": provider, "m": model_id},
        )
        return int(await _oracle_fetch_scalar(cursor) or 0) > 0

    @staticmethod
    def _insert_binds(model: ModelRecord) -> dict[str, Any]:
        return {
            "id": _text_id(model.provider, model.model_id),
            "p": model.provider,
            "m": model.model_id,
            "dn": (model.display_name or model.model_id)[:400],
            "fam": (model.family[:200] if model.family else None),
            "cw": model.context_window,
            "mot": model.max_output_tokens,
            "caps": json.dumps(list(model.capabilities)),
            "pm": model.pricing_model,
            "bd": model.band,
            "av": 1 if model.available else 0,
            "dp": 1 if model.deprecated else 0,
            "alias": model.alias_of,
        }

    @staticmethod
    async def insert_model_row(
        cursor: Any,
        model: ModelRecord,
    ) -> None:
        """Insert one catalog row. Price columns stay ``NULL`` until priced."""
        await _call(
            cursor.execute,
            "INSERT INTO model_registry (id, provider, model_id, display_name, "
            "family, context_window, max_output_tokens, capabilities, "
            "pricing_model, band, available, deprecated, alias_of, "
            "first_seen, last_seen, last_synced) "
            "VALUES (:id, :p, :m, :dn, :fam, :cw, :mot, :caps, "
            ":pm, :bd, :av, :dp, :alias, SYSTIMESTAMP, SYSTIMESTAMP, SYSTIMESTAMP)",
            OracleRegistryWritePath._insert_binds(model),
        )

    @staticmethod
    def model_from_legacy_dict(model: Mapping[str, Any]) -> ModelRecord:
        """Adapt the legacy ``OracleConsultationAuditRepository.upsert_model``
        dict payload to a :class:`ModelRecord`.

        The legacy dict carries provider cost columns
        (``input_cost_per_mtok`` …) and ``raw``; those are not part of the ABC
        and are written by :meth:`insert_model_row_legacy` /
        :meth:`update_model_row_legacy` below, which keep the legacy path's
        behaviour byte-for-byte. Only the fields the two shapes share are
        mapped here.
        """
        return ModelRecord(
            provider=model["provider"],
            model_id=model["model_id"],
            display_name=model.get("display_name"),
            family=model.get("family"),
            context_window=model.get("context_window"),
            max_output_tokens=model.get("max_output_tokens"),
            capabilities=tuple(model.get("capabilities") or ()),
        )

    @staticmethod
    def _legacy_binds(model: Mapping[str, Any]) -> dict[str, Any]:
        """The legacy sync payload's own binds (cost columns + ``raw``).

        Identical to what ``OracleConsultationAuditRepository.upsert_model``
        bound before this extraction, so the SQL below produces the same row.
        """
        return {
            "p": model["provider"],
            "m": model["model_id"],
            "dn": (model.get("display_name") or model["model_id"])[:400],
            "fam": (model.get("family") or "")[:200] or None,
            "cw": model.get("context_window"),
            "mot": model.get("max_output_tokens"),
            "caps": json.dumps(model.get("capabilities", [])),
            "ic": model.get("input_cost_per_mtok", 0) or 0,
            "oc": model.get("output_cost_per_mtok", 0) or 0,
            "cr": model.get("cache_read_per_mtok", 0) or 0,
            "cwr": model.get("cache_write_per_mtok", 0) or 0,
            "rawp": json.dumps(model.get("raw", {})),
        }

    @staticmethod
    async def insert_model_row_legacy(cursor: Any, model: Mapping[str, Any]) -> None:
        """The legacy INSERT, including the provider cost columns and raw payload.

        Same statement the consultation audit repository issued before this
        extraction. The ABC's :meth:`insert_model_row` omits these columns
        (they are not part of the contract); the legacy sync path owns them.
        """
        await _call(
            cursor.execute,
            "INSERT INTO model_registry (id, provider, model_id, display_name, "
            "family, context_window, max_output_tokens, capabilities, "
            "input_cost_per_mtok, output_cost_per_mtok, cache_read_per_mtok, "
            "cache_write_per_mtok, available, deprecated, first_seen, last_seen, "
            "last_synced, raw_payload) VALUES (:id, :p, :m, :dn, :fam, :cw, :mot, "
            ":caps, :ic, :oc, :cr, :cwr, 1, 0, SYSTIMESTAMP, SYSTIMESTAMP, "
            "SYSTIMESTAMP, :rawp)",
            {**OracleRegistryWritePath._legacy_binds(model), "id": _text_id(model["provider"], model["model_id"])},
        )

    @staticmethod
    async def update_model_row_legacy(cursor: Any, model: Mapping[str, Any]) -> None:
        """The legacy UPDATE, including the provider cost columns and raw payload."""
        await _call(
            cursor.execute,
            "UPDATE model_registry SET display_name = :dn, family = :fam, "
            "context_window = NVL(:cw, context_window), "
            "max_output_tokens = NVL(:mot, max_output_tokens), "
            "capabilities = :caps, input_cost_per_mtok = :ic, "
            "output_cost_per_mtok = :oc, cache_read_per_mtok = :cr, "
            "cache_write_per_mtok = :cwr, available = 1, deprecated = 0, "
            "last_seen = SYSTIMESTAMP, last_synced = SYSTIMESTAMP, raw_payload = :rawp "
            "WHERE provider = :p AND model_id = :m",
            OracleRegistryWritePath._legacy_binds(model),
        )

    @staticmethod
    async def update_model_row(
        cursor: Any,
        model: ModelRecord,
    ) -> None:
        """Refresh the catalog attributes of an existing row.

        ``context_window`` / ``max_output_tokens`` keep their current value
        when the incoming record carries ``None`` (the observation is unknown,
        not "clear it"), ``alias_of`` is only overwritten by a non-``NULL``
        value, and the price columns are never touched here — ``upsert_price``
        owns them. An update also clears ``deprecated`` and marks the row
        available, matching the ABC's ``upsert_model`` contract: a catalog
        sweep that sees a model again revives it.
        """
        insert_binds = OracleRegistryWritePath._insert_binds(model)
        binds = {key: insert_binds[key] for key in ("dn", "fam", "cw", "mot", "caps", "alias", "p", "m")}
        await _call(
            cursor.execute,
            "UPDATE model_registry SET display_name = :dn, family = :fam, "
            "context_window = NVL(:cw, context_window), "
            "max_output_tokens = NVL(:mot, max_output_tokens), "
            "capabilities = :caps, available = 1, deprecated = 0, "
            "alias_of = NVL(:alias, alias_of), "
            "last_seen = SYSTIMESTAMP, last_synced = SYSTIMESTAMP "
            "WHERE provider = :p AND model_id = :m",
            binds,
        )

    @staticmethod
    def mirrors_standard_band(row: Mapping[str, Any] | None, band: PriceBand) -> bool:
        """Whether a standard-band price row is allowed to update the model row.

        ``payg`` is authoritative and always applies. Any other pricing model
        only fills a row that carries no price yet — it must never displace a
        price someone else mirrored (a later ``subscription`` row overwriting a
        ``free_tier`` 0.0 would make a free model look paid, the regression the
        SQLite reference names). A row with no prices at all mirrors nothing,
        so an unpriced model stays ``NULL`` and never looks free. A non-standard
        band never touches the model row: it lives only on its own price row.
        """
        if row is None:
            return False
        if band.band != "standard":
            return False
        if not (band.price_in is not None or band.price_out is not None or band.price_cached is not None):
            return False
        if band.pricing_model == "payg":
            return True
        return row.get("price_in") is None and row.get("price_out") is None and row.get("price_cached") is None

    @classmethod
    async def mirror_standard_band_on(
        cls,
        cursor: Any,
        row: Mapping[str, Any] | None,
        band: PriceBand,
    ) -> bool:
        """Apply ``band`` to the ``model_registry`` mirror row on an open cursor.

        The caller has already locked ``row`` (``fetch_row_for_update``), so the
        guard sees the values this transaction owns. Returns whether it wrote.
        """
        if not cls.mirrors_standard_band(row, band):
            return False
        await _call(
            cursor.execute,
            "UPDATE model_registry SET price_in = :pi, price_out = :po, "
            "price_cached = :pc, price_updated_at = COALESCE(:oa, SYSTIMESTAMP), "
            "pricing_model = :pm, band = :bd "
            "WHERE provider = :p AND model_id = :m",
            {
                "pi": band.price_in,
                "po": band.price_out,
                "pc": band.price_cached,
                "oa": _oracle_timestamp(band.observed_at),
                "pm": band.pricing_model,
                "bd": band.band,
                "p": band.provider,
                "m": band.model_id,
            },
        )
        return True


class OracleModelRegistryRepository(ModelRegistryRepository):
    """Oracle end of the model-registry contract (phase 2, complete).

    Implements every :class:`ModelRegistryRepository` operation against the
    Oracle phase-2 shape (0073 / 0074 / 0078) with the semantics of the SQLite
    reference: ``NULL`` stays unpriced, per-field provenance, band-aware price
    rows, one-hop aliases that reject lookalikes, an append-only curated layer,
    and a deterministic export whose digest is the canonical hash of the export
    document itself.
    """

    backend_name = "oracle"

    # ── row mapping ──────────────────────────────────────────────────────────

    @staticmethod
    def _row_to_model(row: Mapping[str, Any]) -> ModelRecord:
        return ModelRecord(
            provider=str(row["provider"]),
            model_id=str(row["model_id"]),
            display_name=row.get("display_name"),
            family=row.get("family"),
            context_window=None if row.get("context_window") is None else int(row["context_window"]),
            max_output_tokens=None if row.get("max_output_tokens") is None else int(row["max_output_tokens"]),
            capabilities=_oracle_capabilities(row.get("capabilities")),
            # NULL stays None: 0.0 is a distinct, meaningful value.
            price_in=None if row.get("price_in") is None else float(row["price_in"]),
            price_out=None if row.get("price_out") is None else float(row["price_out"]),
            price_cached=None if row.get("price_cached") is None else float(row["price_cached"]),
            pricing_model=row.get("pricing_model") or "unknown",
            band=row.get("band") or "standard",
            available=bool(row.get("available", 1)),
            deprecated=bool(row.get("deprecated", 0)),
            alias_of=row.get("alias_of"),
            price_updated_at=_oracle_iso(row.get("price_updated_at")),
        )

    @staticmethod
    def _validate_pricing_model(value: str) -> str:
        if value not in PRICING_MODELS:
            raise ValueError(f"invalid pricing_model {value!r}; expected one of {PRICING_MODELS}")
        return value

    @staticmethod
    def _validate_band(value: str) -> str:
        if value not in PRICE_BANDS:
            raise ValueError(f"invalid band {value!r}; expected one of {PRICE_BANDS}")
        return value

    @staticmethod
    def _curated_routing_payload(rules: Sequence[Mapping[str, Any]]) -> str:
        """Canonical JSON **array** text for one curated layer version.

        ``rules`` is serialised as a JSON array (never the object a dict would
        produce) and the reader replays it as a tuple of rules. A non-mapping
        rule is refused before anything is written.
        """
        payload: list[dict[str, Any]] = []
        for rule in rules:
            if not isinstance(rule, Mapping):
                raise ValueError(f"curated routing rules must be mappings; got {type(rule).__name__}")
            payload.append(dict(rule))
        return json.dumps(payload, sort_keys=True, separators=(",", ":"))

    @staticmethod
    def _rules_from_payload(raw: Any) -> tuple[dict[str, Any], ...]:
        parsed = _oracle_json_text(raw, default=[])
        if not isinstance(parsed, (list, tuple)):
            return ()
        return tuple(dict(rule) for rule in parsed if isinstance(rule, Mapping))

    @classmethod
    def _curated_from_row(cls, row: Mapping[str, Any]) -> CuratedRouting:
        return CuratedRouting(
            version=int(row["version"]),
            rules=cls._rules_from_payload(row.get("rules")),
            created_at=_oracle_iso(row.get("created_at")) or "",
            note=row.get("note"),
        )

    # ── catalog rows ─────────────────────────────────────────────────────────

    async def upsert_model(self, tx: Transaction, model: ModelRecord) -> bool:
        """Insert or update one model row; ``True`` when it was inserted.

        The price columns are deliberately absent from both statements: a new
        row is unpriced (``NULL``, never ``0``) until :meth:`upsert_price`
        says otherwise, and an update never overwrites a price. ``context_window``
        / ``max_output_tokens`` keep their current value when the incoming
        record carries ``None``, and ``alias_of`` is only overwritten by a
        non-``NULL`` value.
        """
        pricing_model = self._validate_pricing_model(model.pricing_model)
        band = self._validate_band(model.band)
        persisted = ModelRecord(
            provider=model.provider,
            model_id=model.model_id,
            display_name=model.display_name,
            family=model.family,
            context_window=model.context_window,
            max_output_tokens=model.max_output_tokens,
            capabilities=model.capabilities,
            pricing_model=pricing_model,
            band=band,
            available=model.available,
            deprecated=model.deprecated,
            alias_of=model.alias_of,
        )
        async with _CursorScope(tx) as cursor:
            existing = await OracleRegistryWritePath.fetch_row_for_update(
                cursor, persisted.provider, persisted.model_id
            )
            if existing is None:
                await OracleRegistryWritePath.insert_model_row(cursor, persisted)
                return True
            await OracleRegistryWritePath.update_model_row(cursor, persisted)
            return False

    async def list_models(self, tx: Transaction, filters: ModelFilter | None = None) -> list[ModelRecord]:
        clauses = ["alias_of IS NULL"]
        binds: dict[str, Any] = {}
        filters = filters or ModelFilter()
        if filters.provider is not None:
            binds["f_provider"] = filters.provider
            clauses.append("provider = :f_provider")
        if filters.family is not None:
            binds["f_family"] = filters.family
            clauses.append("family = :f_family")
        if filters.available is not None:
            binds["f_available"] = 1 if filters.available else 0
            clauses.append("available = :f_available")
        if filters.deprecated is not None:
            binds["f_deprecated"] = 1 if filters.deprecated else 0
            clauses.append("deprecated = :f_deprecated")
        priced = _priced_sql()
        if filters.priced is not None:
            clauses.append(priced if filters.priced else f"NOT {priced}")
        sql = (
            f"SELECT {_ORACLE_SELECT_COLUMNS} FROM model_registry "
            f"WHERE {' AND '.join(clauses)} ORDER BY provider ASC, model_id ASC"
        )
        async with _CursorScope(tx) as cursor:
            await _call(cursor.execute, sql, binds)
            rows = await _fetch_all_dicts(cursor)
        models = [self._row_to_model(row) for row in rows]
        if filters.capability is not None:
            # A capability filter is applied to the mapped records, not in SQL:
            # ``capabilities`` is a JSON CLOB whose SQL predicate
            # (``json_table`` / ``json_exists``) cannot run against a legacy
            # non-JSON cell the way ``_oracle_capabilities`` tolerates it. The
            # Python filter sees exactly the capability tuple ``get_model``
            # would, so the two reads agree. Ordering is preserved because the
            # list is only filtered, and the SQL already sorted it.
            models = [m for m in models if filters.capability in m.capabilities]
        return models

    async def get_model(self, tx: Transaction, provider: str, model_id: str) -> ModelRecord | None:
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                f"SELECT {_ORACLE_SELECT_COLUMNS} FROM model_registry "
                "WHERE provider = :p AND model_id = :m",
                {"p": provider, "m": model_id},
            )
            row = await _oracle_fetch_one(cursor)
        return None if row is None else self._row_to_model(row)

    # ── aliases ──────────────────────────────────────────────────────────────

    async def set_alias(self, tx: Transaction, provider: str, alias: str, target_model_id: str) -> None:
        """Register ``alias`` -> ``target_model_id`` for ``provider``.

        Same validation as the SQLite reference: an alias may not point at
        itself, may not point at another alias (one hop only), and may not be a
        case/separator lookalike of an existing id or alias. Distinct aliases
        may share one target by contract. Re-pointing an existing alias is
        allowed. The provider's rows are locked for the duration so two
        concurrent writers cannot both pass the lookalike check.

        The SQLite reference additionally refuses a *second* alias onto one
        target (its ``uq_model_registry_provider_alias`` unique index); Oracle
        and Postgres allow it. This method follows Postgres, which is the
        backend-neutral contract text ("Alias IDs are unique per provider").
        """
        if alias == target_model_id:
            raise ValueError(f"alias {alias!r} may not point at itself")
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "SELECT model_id, alias_of FROM model_registry "
                "WHERE provider = :p AND model_id = :m",
                {"p": provider, "m": target_model_id},
            )
            target = await _oracle_fetch_one(cursor)
            if target is None:
                raise ValueError(
                    f"alias {alias!r}: target model {target_model_id!r} does not exist in provider {provider!r}"
                )
            if target.get("alias_of"):
                raise ValueError(
                    f"alias {alias!r}: target {target_model_id!r} is itself an alias "
                    f"(-> {target['alias_of']!r}); aliases resolve one hop only"
                )
            # ``FOR UPDATE`` (without ``OF``) locks the provider's rows.
            await _call(
                cursor.execute,
                "SELECT model_id, alias_of FROM model_registry "
                "WHERE provider = :p FOR UPDATE",
                {"p": provider},
            )
            siblings = await _fetch_all_dicts(cursor)
            wanted = _normalise_alias_candidate(alias)
            existing_alias = False
            for row in siblings:
                if row.get("model_id") == alias:
                    if row.get("alias_of") is None:
                        raise ValueError(f"alias {alias!r} collides with an existing model id")
                    # Re-pointing the same alias is allowed.
                    existing_alias = True
                    continue
                for candidate in (row.get("model_id"), row.get("alias_of")):
                    if not candidate or candidate == alias:
                        continue
                    if _normalise_alias_candidate(str(candidate)) == wanted:
                        raise ValueError(
                            f"alias {alias!r} is a lookalike of existing id {candidate!r} "
                            f"(same after case/separator normalisation)"
                        )
            if existing_alias:
                await _call(
                    cursor.execute,
                    "UPDATE model_registry SET alias_of = :t WHERE provider = :p AND model_id = :m",
                    {"t": target_model_id, "p": provider, "m": alias},
                )
            else:
                # An alias is a registry row whose model_id is the alias.
                await _call(
                    cursor.execute,
                    "INSERT INTO model_registry (id, provider, model_id, display_name, "
                    "capabilities, pricing_model, band, available, deprecated, alias_of, "
                    "first_seen, last_seen, last_synced) "
                    "VALUES (:id, :p, :m, :dn, :caps, 'unknown', 'standard', 1, 0, :alias, "
                    "SYSTIMESTAMP, SYSTIMESTAMP, SYSTIMESTAMP)",
                    {
                        "id": _text_id(provider, alias),
                        "p": provider,
                        "m": alias,
                        "dn": alias[:400],
                        "caps": "[]",
                        "alias": target_model_id,
                    },
                )

    async def resolve_alias(self, tx: Transaction, provider: str, alias: str) -> ModelRecord | None:
        """Resolve ``alias`` one hop; a real id resolves to itself."""
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "SELECT alias_of FROM model_registry WHERE provider = :p AND model_id = :m",
                {"p": provider, "m": alias},
            )
            row = await _oracle_fetch_one(cursor)
            if row is None:
                return None
            target_id = row.get("alias_of")
            await _call(
                cursor.execute,
                f"SELECT {_ORACLE_SELECT_COLUMNS} FROM model_registry "
                "WHERE provider = :p AND model_id = :m",
                {"p": provider, "m": target_id if target_id is not None else alias},
            )
            target = await _oracle_fetch_one(cursor)
        return None if target is None else self._row_to_model(target)

    # ── prices, observations, benchmarks ─────────────────────────────────────

    async def upsert_price(self, tx: Transaction, band: PriceBand) -> None:
        """Insert or replace one (model, pricing_model, band) price row.

        ``None`` price values are stored as SQL ``NULL`` and a later read
        returns ``None`` — never ``0``. After the row is written, the model's
        standard band mirrors onto the ``model_registry`` price columns under
        the guard in :meth:`OracleRegistryWritePath.mirrors_standard_band`.

        Oracle has no ``ON CONFLICT``: an ``UPDATE`` whose ``rowcount`` is 0
        falls back to an ``INSERT``. Both run on the caller's one cursor, so
        the fallback sees the table state its own transaction owns.
        """
        self._validate_pricing_model(band.pricing_model)
        self._validate_band(band.band)
        binds = {
            "p": band.provider,
            "m": band.model_id,
            "pm": band.pricing_model,
            "bd": band.band,
            "pi": band.price_in,
            "po": band.price_out,
            "pc": band.price_cached,
            "oa": _oracle_timestamp(band.observed_at),
        }
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "UPDATE model_prices SET price_in = :pi, price_out = :po, "
                "price_cached = :pc, observed_at = COALESCE(:oa, SYSTIMESTAMP) "
                "WHERE provider = :p AND model_id = :m AND pricing_model = :pm AND band = :bd",
                binds,
            )
            updated = int(getattr(cursor, "rowcount", 0) or 0)
            if updated == 0:
                await _call(
                    cursor.execute,
                    "INSERT INTO model_prices (provider, model_id, pricing_model, band, "
                    "price_in, price_out, price_cached, observed_at) "
                    "VALUES (:p, :m, :pm, :bd, :pi, :po, :pc, COALESCE(:oa, SYSTIMESTAMP))",
                    binds,
                )
            # Lock the mirror row, then apply the guard, on the same cursor.
            row = await OracleRegistryWritePath.fetch_row_for_update(cursor, band.provider, band.model_id)
            await OracleRegistryWritePath.mirror_standard_band_on(cursor, row, band)

    async def record_field_obs(self, tx: Transaction, obs: FieldObservation) -> None:
        """Upsert one per-field observation, replacing the prior value for that field.

        The observation's ``source`` and ``fetched_at`` are stored next to the
        value and round-trip verbatim — merging one field from one upstream
        never stamps a sibling field as fresh.
        """
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "MERGE INTO model_registry_field_obs tgt "
                "USING (SELECT :p AS provider, :m AS model_id, :fld AS field FROM dual) src "
                "ON (tgt.provider = src.provider AND tgt.model_id = src.model_id AND tgt.field = src.field) "
                "WHEN MATCHED THEN UPDATE SET "
                "tgt.value = :val, tgt.source = :src, tgt.fetched_at = :fa "
                "WHEN NOT MATCHED THEN "
                "INSERT (provider, model_id, field, value, source, fetched_at) "
                "VALUES (:p, :m, :fld, :val, :src, :fa)",
                {
                    "p": obs.provider,
                    "m": obs.model_id,
                    "fld": obs.field,
                    "val": obs.value,
                    "src": obs.source,
                    "fa": _oracle_timestamp(obs.fetched_at),
                },
            )

    @staticmethod
    def _project_observation(field: str, raw: Any) -> tuple[bool, Any]:
        """Coerce one observation value to its column type.

        Returns ``(projected, value)``. A known-unknown (``None``) stays
        ``None`` — it clears the column rather than zeroing it. A value that
        cannot be parsed to the column type is reported as not projected so
        the caller skips it: provider payloads are free-form text and one
        malformed field must not block every other good field, nor abort the
        whole projection.
        """
        kind = ORACLE_MODEL_FIELD_TYPES.get(field)
        if kind is None:
            return False, None
        if raw is None:
            return True, None
        try:
            if kind == "int":
                return True, int(float(raw))
            if kind == "float":
                return True, float(raw)
            return True, raw
        except (TypeError, ValueError):
            return False, None

    async def merge_fields(
        self,
        tx: Transaction,
        provider: str,
        model_id: str,
        *,
        authoritative_source: str | None = None,
    ) -> ModelRecord | None:
        """Project the field observations onto the model row; ``None`` if absent.

        Only fields whose observation ``source`` equals ``authoritative_source``
        (or all fields when it is ``None``) are applied. Fields with no
        observation keep their current value, and an observation never
        creates a model row.
        """
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "SELECT provider FROM model_registry WHERE provider = :p AND model_id = :m",
                {"p": provider, "m": model_id},
            )
            if await _oracle_fetch_one(cursor) is None:
                return None
            sql = (
                "SELECT field, value FROM model_registry_field_obs "
                "WHERE provider = :p AND model_id = :m"
            )
            binds: dict[str, Any] = {"p": provider, "m": model_id}
            if authoritative_source is not None:
                sql += " AND source = :src"
                binds["src"] = authoritative_source
            await _call(cursor.execute, sql, binds)
            observations = await _fetch_all_dicts(cursor)

            updates: dict[str, Any] = {}
            for row in observations:
                projected, value = self._project_observation(str(row.get("field")), row.get("value"))
                if projected:
                    updates[str(row.get("field"))] = value
            if updates:
                # ``updatable`` is a fixed whitelist of column names, so the
                # interpolated identifiers cannot carry caller text. Bind
                # names are positional (``:u0`` ...) so each column's value is
                # unambiguous.
                ordered = sorted(updates)
                assignments = [f"{column} = :u{index}" for index, column in enumerate(ordered)]
                update_binds: dict[str, Any] = {f"u{index}": updates[col] for index, col in enumerate(ordered)}
                update_binds.update({"p": provider, "m": model_id})
                await _call(
                    cursor.execute,
                    f"UPDATE model_registry SET {', '.join(assignments)} "
                    "WHERE provider = :p AND model_id = :m",
                    update_binds,
                )
            await _call(
                cursor.execute,
                f"SELECT {_ORACLE_SELECT_COLUMNS} FROM model_registry "
                "WHERE provider = :p AND model_id = :m",
                {"p": provider, "m": model_id},
            )
            merged = await _oracle_fetch_one(cursor)
        return None if merged is None else self._row_to_model(merged)

    async def upsert_benchmark(
        self,
        tx: Transaction,
        *,
        provider: str,
        model_id: str,
        benchmark: str,
        score: float,
        source: str,
        fetched_at: str,
    ) -> None:
        """Upsert one (model, benchmark) score with its own provenance."""
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "MERGE INTO model_benchmarks tgt "
                "USING (SELECT :p AS provider, :m AS model_id, :bm AS benchmark FROM dual) src "
                "ON (tgt.provider = src.provider AND tgt.model_id = src.model_id "
                "AND tgt.benchmark = src.benchmark) "
                "WHEN MATCHED THEN UPDATE SET "
                "tgt.score = :sc, tgt.source = :src, tgt.fetched_at = :fa "
                "WHEN NOT MATCHED THEN "
                "INSERT (provider, model_id, benchmark, score, source, fetched_at) "
                "VALUES (:p, :m, :bm, :sc, :src, :fa)",
                {
                    "p": provider,
                    "m": model_id,
                    "bm": benchmark,
                    "sc": score,
                    "src": source,
                    "fa": _oracle_timestamp(fetched_at),
                },
            )

    # ── curated routing (append-only, versioned) ─────────────────────────────

    async def curated_routing_get(self, tx: Transaction) -> CuratedRouting | None:
        """Return the newest curated snapshot, or ``None`` if never written.

        A replacement is a single ``INSERT`` of one row, so a read-committed
        reader sees either the previous version or the new one, never a
        partial layer — no lock is taken, which also keeps a reader from
        deadlocking a concurrent writer on a lock upgrade. ``ROWNUM = 1``
        wraps the ordered subquery because Oracle has no ``LIMIT`` clause.
        The high-water version row that serialises writers
        (:meth:`_lock_curated_routing`) is filtered out.
        """
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "SELECT version, rules, note, created_at FROM ("
                "SELECT version, rules, note, created_at FROM curated_routing "
                "WHERE version < :version_lock ORDER BY version DESC"
                ") WHERE ROWNUM = 1",
                {"version_lock": self._CURATED_VERSION_LOCK},
            )
            row = await _oracle_fetch_one(cursor)
        if row is None:
            return None
        return self._curated_from_row(row)

    async def curated_routing_replace(
        self,
        tx: Transaction,
        *,
        rules: Sequence[Mapping[str, Any]],
        note: str | None = None,
    ) -> CuratedRouting:
        """Append a curated snapshot at ``version = previous + 1``.

        Previous snapshots are retained — history is never rewritten — and
        this is the only write path to the curated layer. The new version
        number is allocated from the table itself inside the caller's
        transaction, so a writer that rolls back leaves no gap.

        Allocation is serialised for the caller's transaction through
        :meth:`_lock_curated_routing`, which locks a fixed sentinel row
        (``_CURATED_VERSION_LOCK``). The lock target is a known primary key,
        not the aggregate, so it is valid on an empty table; every version
        read filters the sentinel out with ``version < :version_lock``, which is also
        why an empty table reports version ``0`` and a rolled-back writer
        leaves no gap.

        Oracle has no ``INSERT ... SELECT ... RETURNING`` through the thin
        driver, so the row is re-read after the insert. The transaction holds
        the lock the insert took on the new primary key, so the re-read returns
        this writer's row.
        """
        payload = self._curated_routing_payload(rules)
        async with _CursorScope(tx) as cursor:
            await self._lock_curated_routing(cursor)
            await _call(
                cursor.execute,
                "SELECT MAX(version) FROM curated_routing WHERE version < :version_lock",
                {"version_lock": self._CURATED_VERSION_LOCK},
            )
            current = await _oracle_fetch_scalar(cursor)
            next_version = (int(current) if current is not None else 0) + 1
            await _call(
                cursor.execute,
                "INSERT INTO curated_routing (version, rules, note, created_at) "
                "VALUES (:v, :rules, :note, SYSTIMESTAMP)",
                {"v": next_version, "rules": payload, "note": note},
            )
            await _call(
                cursor.execute,
                "SELECT version, rules, note, created_at FROM curated_routing WHERE version = :v",
                {"v": next_version},
            )
            row = await _oracle_fetch_one(cursor)
        assert row is not None
        return self._curated_from_row(row)

    #: High-water version row that serialises curated replacements. Its value
    #: is never read or returned — only its presence as a locked primary key
    #: is used — and every version read filters it out with
    #: ``version < :version_lock``.
    _CURATED_VERSION_LOCK: int = 2_147_483_647

    async def _lock_curated_routing(self, cursor: Any) -> None:
        """Serialise version allocation for the caller's transaction.

        A fixed sentinel row (``_CURATED_VERSION_LOCK``) is created once and
        then locked with ``SELECT ... FOR UPDATE`` on its primary key, so a
        second writer waits until the first commits or rolls back and then
        reads the committed ``MAX(version)`` (Oracle's default isolation is
        read committed, so the allocation read after the lock sees it). The
        sentinel is created on first use if the migration has not provisioned
        it; a concurrent creator that wins the race is not an error.
        """
        lock_sql = "SELECT version FROM curated_routing WHERE version = :v FOR UPDATE"
        binds = {"v": self._CURATED_VERSION_LOCK}
        await _call(cursor.execute, lock_sql, binds)
        if await _call(cursor.fetchone) is not None:
            return
        try:
            await _call(
                cursor.execute,
                "INSERT INTO curated_routing (version, rules) VALUES (:v, '[]')",
                binds,
            )
        except Exception as exc:
            if "ORA-00001" not in str(exc):
                raise
        await _call(cursor.execute, lock_sql, binds)
        await _call(cursor.fetchone)

    # ── sync log and health ──────────────────────────────────────────────────

    async def sync_log_append(self, tx: Transaction, entry: SyncLogEntry) -> None:
        """Append one provider-sync audit row. Never mutates a prior row.

        ``id`` is the row identity (``RAW(16)`` on the Oracle shape), so it is
        generated here; ``synced_at`` defaults to the database clock when the
        entry does not carry one.
        """
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "INSERT INTO model_registry_sync_log (id, provider, synced_at, "
                "models_found, models_added, models_updated, models_deprecated, "
                "error, duration_ms) "
                "VALUES (:id, :p, COALESCE(:sa, SYSTIMESTAMP), :f, :a, :u, :d, :e, :ms)",
                {
                    "id": uuid.uuid4().bytes,
                    "p": entry.provider,
                    "sa": _oracle_timestamp(entry.synced_at),
                    "f": entry.models_found,
                    "a": entry.models_added,
                    "u": entry.models_updated,
                    "d": entry.models_deprecated,
                    "e": (str(entry.error)[:4000] if entry.error else None),
                    "ms": entry.duration_ms,
                },
            )

    async def health_read(self, tx: Transaction) -> ModelRegistryHealth:
        """Registry counters, treating ``NULL`` and ``0`` prices as distinct.

        The model and priced counters are computed in one pass so the two
        numbers can never come from different snapshots; ``unpriced`` is their
        difference, which is why a free (0.0) model counts as priced.
        The curated version excludes the high-water lock row.
        """
        priced = _priced_sql()
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "SELECT COUNT(*) AS total, "
                f"SUM(CASE WHEN {priced} THEN 1 ELSE 0 END) AS priced "
                "FROM model_registry WHERE alias_of IS NULL",
            )
            counters = await _oracle_fetch_one(cursor)
            await _call(
                cursor.execute,
                "SELECT MAX(version) FROM curated_routing WHERE version < :version_lock",
                {"version_lock": self._CURATED_VERSION_LOCK},
            )
            curated_version = await _oracle_fetch_scalar(cursor)
            await _call(cursor.execute, "SELECT MAX(synced_at) FROM model_registry_sync_log")
            last_sync = await _oracle_fetch_scalar(cursor)
        total = int((counters or {}).get("total") or 0)
        priced_count = int((counters or {}).get("priced") or 0)
        return ModelRegistryHealth(
            backend=self.backend_name,
            model_count=total,
            priced_count=priced_count,
            # unpriced + priced == model_count: a free (0.0) model is priced.
            unpriced_count=total - priced_count,
            curated_version=int(curated_version or 0),
            last_sync_at=_oracle_iso(last_sync),
        )

    async def health_write(self, tx: Transaction, health: ModelRegistryHealth) -> None:
        """Record a health snapshot (the sync worker's liveness probe)."""
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "MERGE INTO model_registry_health tgt "
                "USING (SELECT :b AS backend FROM dual) src "
                "ON (tgt.backend = src.backend) "
                "WHEN MATCHED THEN UPDATE SET "
                "tgt.model_count = :mc, tgt.priced_count = :pc, "
                "tgt.unpriced_count = :uc, tgt.curated_version = :cv, "
                "tgt.last_sync_at = :ls, tgt.recorded_at = SYSTIMESTAMP "
                "WHEN NOT MATCHED THEN "
                "INSERT (backend, model_count, priced_count, unpriced_count, "
                "curated_version, last_sync_at, recorded_at) "
                "VALUES (:b, :mc, :pc, :uc, :cv, :ls, SYSTIMESTAMP)",
                {
                    "b": health.backend,
                    "mc": health.model_count,
                    "pc": health.priced_count,
                    "uc": health.unpriced_count,
                    "cv": health.curated_version,
                    "ls": _oracle_timestamp(health.last_sync_at),
                },
            )

    # ── deterministic export ─────────────────────────────────────────────────

    async def export_snapshot(self, tx: Transaction) -> dict[str, Any]:
        """Canonical export document, the same shape as the SQLite reference.

        * ``models`` — every non-alias row, sorted by ``(provider, model_id)``;
        * ``prices`` — the ``model_prices`` rows, sorted by
          ``(provider, model_id, pricing_model, band)``; a model priced only
          through the legacy row columns falls back to those, so a registry
          priced before the band table existed never exports empty;
        * ``benchmarks`` — the ``model_benchmarks`` rows, sorted by
          ``(provider, model_id, benchmark)``; a model with no benchmark row
          falls back to its legacy ``arena_score`` column;
        * ``curated_version`` — newest curated version, ``0`` when never set.

        Price and score scalars use the shared canonical form, so ``NULL``
        (unpriced) exports as ``null`` and ``0`` (free) as ``"0"``. Alias rows
        are pointers, not models, and are excluded — registering an alias
        never changes the export.
        """
        async with _CursorScope(tx) as cursor:
            await _call(
                cursor.execute,
                "SELECT provider, model_id, display_name, family, context_window, "
                "max_output_tokens, capabilities, price_in, price_out, price_cached, "
                "pricing_model, band, available, deprecated, arena_score "
                "FROM model_registry WHERE alias_of IS NULL "
                "ORDER BY provider ASC, model_id ASC",
            )
            model_rows = await _fetch_all_dicts(cursor)
            await _call(
                cursor.execute,
                "SELECT provider, model_id, pricing_model, band, price_in, price_out, price_cached "
                "FROM model_prices ORDER BY provider ASC, model_id ASC, pricing_model ASC, band ASC",
            )
            price_rows = await _fetch_all_dicts(cursor)
            await _call(
                cursor.execute,
                "SELECT provider, model_id, benchmark, score FROM model_benchmarks "
                "ORDER BY provider ASC, model_id ASC, benchmark ASC",
            )
            bench_rows = await _fetch_all_dicts(cursor)
            await _call(
                cursor.execute,
                "SELECT MAX(version) FROM curated_routing WHERE version < :version_lock",
                {"version_lock": self._CURATED_VERSION_LOCK},
            )
            curated_version = await _oracle_fetch_scalar(cursor)

        canonical_models: list[dict[str, Any]] = []
        for row in model_rows:
            canonical_models.append(
                {
                    "provider": str(row["provider"]),
                    "model_id": str(row["model_id"]),
                    "display_name": row.get("display_name"),
                    "family": row.get("family"),
                    "context_window": row.get("context_window"),
                    "max_output_tokens": row.get("max_output_tokens"),
                    "capabilities": sorted(_oracle_capabilities(row.get("capabilities"))),
                    "price_in": canonical_registry_number(row.get("price_in")),
                    "price_out": canonical_registry_number(row.get("price_out")),
                    "price_cached": canonical_registry_number(row.get("price_cached")),
                    "pricing_model": row.get("pricing_model") or "unknown",
                    "band": row.get("band") or "standard",
                    "available": bool(row.get("available", 1)),
                    "deprecated": bool(row.get("deprecated", 0)),
                    "alias_of": row.get("alias_of"),
                }
            )
        canonical_prices = [
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "pricing_model": str(row["pricing_model"]),
                "band": str(row["band"]),
                "price_in": canonical_registry_number(row.get("price_in")),
                "price_out": canonical_registry_number(row.get("price_out")),
                "price_cached": canonical_registry_number(row.get("price_cached")),
            }
            for row in price_rows
        ]
        canonical_benchmarks = [
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "benchmark": str(row["benchmark"]),
                "score": canonical_registry_number(row.get("score")),
            }
            for row in bench_rows
        ]

        # Legacy fallbacks: the band table and the benchmark table stay
        # authoritative; the fallback applies only when neither holds a row for
        # that model.
        priced_keys = {(str(row["provider"]), str(row["model_id"])) for row in price_rows}
        benchmark_keys = {(str(row["provider"]), str(row["model_id"])) for row in bench_rows}
        canonical_prices.extend(
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "pricing_model": "unknown",
                "band": "standard",
                "price_in": canonical_registry_number(row.get("price_in")),
                "price_out": canonical_registry_number(row.get("price_out")),
                "price_cached": canonical_registry_number(row.get("price_cached")),
            }
            for row in model_rows
            if (str(row["provider"]), str(row["model_id"])) not in priced_keys
            and any(row.get(column) is not None for column in ("price_in", "price_out", "price_cached"))
        )
        canonical_benchmarks.extend(
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "benchmark": "arena_score",
                "score": canonical_registry_number(row.get("arena_score")),
            }
            for row in model_rows
            if (str(row["provider"]), str(row["model_id"])) not in benchmark_keys
            and row.get("arena_score") is not None
        )
        canonical_prices.sort(key=lambda p: (p["provider"], p["model_id"], p["pricing_model"], p["band"]))
        canonical_benchmarks.sort(key=lambda b: (b["provider"], b["model_id"], b["benchmark"]))
        return {
            "models": canonical_models,
            "prices": canonical_prices,
            "benchmarks": canonical_benchmarks,
            "curated_version": int(curated_version) if curated_version is not None else 0,
        }

    async def snapshot_digest(self, tx: Transaction) -> str:
        """Stable SHA-256 over :meth:`export_snapshot`'s canonical encoding."""
        return model_registry_snapshot_digest(await self.export_snapshot(tx))


__all__ = [
    "ORACLE_MODEL_FIELD_TYPES",
    "OracleModelRegistryRepository",
    "OracleRegistryWritePath",
]
