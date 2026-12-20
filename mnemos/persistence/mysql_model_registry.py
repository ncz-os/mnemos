"""MySQL / MariaDB end of the model-registry contract (phase 2).

``MysqlModelRegistryRepository`` implements every operation of
``mnemos.persistence.base.ModelRegistryRepository`` against the physical shape
added by ``migrations_mysql/0077_model_registry_phase2.sql`` and, for a
database that predates it, the startup provisioning helper
``_ensure_mysql_model_registry_schema`` in ``mnemos.persistence.mysql``.

Same semantics as the SQLite reference and the Postgres implementation:

* ``NULL`` means unpriced — an absent price reads as ``None`` and is stored as
  SQL ``NULL``; ``0`` is a demonstrably free model and a different fact;
* observations are per FIELD, so refreshing one upstream never restamps a
  sibling field;
* price rows are keyed by (provider, model_id, pricing_model, band);
* a model row mirrors its ``standard`` band only, ``payg`` is authoritative
  and any other pricing model only fills a row that carries no price yet;
* aliases are one hop and lookalikes (case/separator twins) are refused;
* the curated layer is versioned and append-only, and ``export_snapshot`` is
  the canonical, sorted document ``snapshot_digest`` hashes.

Engine notes: MySQL cannot validate a subquery that reads the table it is
writing, so ``upsert_model`` checks existence first and then INSERTs /
UPDATEs (the same order the SQLite reference uses; ``ON DUPLICATE KEY
UPDATE`` cannot tell an insert from an update and the caller needs that bit).
``INSERT ... SELECT`` cannot reference the target table either, so
``curated_routing_replace`` locks the ``version = 0`` sentinel row
(``SELECT ... LIMIT 1 FOR UPDATE`` — after ``LIMIT``, the order both engines
accept), allocates the version from a locking *current* read (the
``ORDER BY version DESC LIMIT 1`` scan over the primary key, which is what
``MAX(version)`` would return but as a current read rather than a REPEATABLE
READ snapshot) and inserts in the caller's transaction. Both the migration
and the startup provisioning insert the sentinel, so the row always exists
and the lock never depends on a curated layer having been written first.
MariaDB has no ``FOR UPDATE OF`` clause, so the lock is a plain row lock on
the primary key, which both engines accept.

MariaDB shares this SQL verbatim — the dialect differences between the two
engines live in the DDL (``rules`` is ``LONGTEXT`` there), not in the queries
— so it inherits the class and only overrides ``backend_name``. Neither engine
is covered by the shared contract suite against a live server in CI; the
statement shapes and the behaviours they encode are asserted through a
recording transaction in ``tests/persistence/test_model_registry_mysql.py``.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

from mnemos.persistence.base import (
    PRICE_BANDS,
    PRICING_MODELS,
    CuratedRouting,
    FieldObservation,
    ModelFilter,
    ModelRecord,
    ModelRegistryHealth,
    ModelRegistryRepository,
    PriceBand,
    SyncLogEntry,
    Transaction,
    canonical_registry_number,
    model_registry_snapshot_digest,
)

#: "Priced" predicate for the registry rows. Any of the three price columns
#: carrying a value (``0`` included) makes the model priced; all three
#: ``NULL`` means unknown. Kept textually identical to the SQLite reference
#: and the Postgres ``_PRICED_SQL`` so the three cannot drift.
_MODEL_PRICED_SQL = "(price_in IS NOT NULL OR price_out IS NOT NULL OR price_cached IS NOT NULL)"

#: Observation fields that project onto a ``model_registry`` column, with the
#: Python type the stored TEXT value is coerced to. Mirrors the SQLite
#: reference (``_MODEL_FIELD_TYPES``) and the Postgres projection set: every
#: other observation stays an observation and is never projected.
_MODEL_FIELD_TYPES: dict[str, str] = {
    "display_name": "text",
    "family": "text",
    "context_window": "int",
    "max_output_tokens": "int",
    "arena_score": "float",
    "arena_rank": "int",
    "graeae_weight": "float",
    "alias_of": "text",
}

_MODEL_SELECT_COLUMNS = (
    "provider, model_id, display_name, family, context_window, max_output_tokens, "
    "capabilities, price_in, price_out, price_cached, price_updated_at, "
    "COALESCE(pricing_model, 'unknown') AS pricing_model, "
    "COALESCE(band, 'standard') AS band, available, deprecated, alias_of"
)

_MODEL_ORDER = " ORDER BY provider ASC, model_id ASC"
_PRICE_ORDER = " ORDER BY provider ASC, model_id ASC, pricing_model ASC, band ASC"
_BENCH_ORDER = " ORDER BY provider ASC, model_id ASC, benchmark ASC"


def _decimal_overflows(value: Any, *, precision: int, scale: int) -> bool:
    """True when ``value`` does not fit ``DECIMAL(precision, scale)``.

    The stored value is the input rounded to ``scale`` decimals (MySQL and
    MariaDB round a fractional part on insert, and raise a warning rather
    than an error on overflow), so the range test is applied to the rounded
    value: the largest representable magnitude is
    ``10**(precision - scale) - 10**(-scale)``, and anything at or above
    ``10**(precision - scale)`` after rounding would carry one integer digit
    too many. Comparison goes through :class:`decimal.Decimal` so a boundary
    such as ``999999.9999995`` is decided by the exact decimal value and not
    by the binary float nearest to it.
    """
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return True
    if not number.is_finite():
        return True
    quantum = Decimal(1).scaleb(-scale)
    limit = Decimal(10) ** (precision - scale)
    if abs(number) >= limit:
        return True
    try:
        rounded = number.quantize(quantum, rounding=ROUND_HALF_UP)
    except InvalidOperation:
        # More digits than the working context can hold: far outside any
        # DECIMAL this schema declares.
        return True
    return abs(rounded) >= limit


class _UnprojectableField(Exception):
    """One observation's text cannot be coerced to its column type."""

    def __init__(self, field: str) -> None:
        super().__init__(field)
        self.field = field


def _mysql_boolean(value: Any) -> int:
    """Normalise any driver's boolean representation to 0/1.

    aiomysql hands ``TINYINT(1)`` back as ``int`` on one release line and as
    ``bool`` on another; the binding and the export must not depend on which.
    """
    if value is None:
        return 0
    if isinstance(value, str):
        return 1 if value.strip().lower() in {"1", "true", "yes", "on"} else 0
    return 1 if bool(value) else 0


def _mysql_capabilities(value: Any) -> tuple[str, ...]:
    """Decode the ``capabilities`` JSON column into a tuple of strings."""
    if value is None:
        return ()
    parsed: Any = value
    if isinstance(value, (bytes, bytearray)):
        parsed = value.decode("utf-8", "replace")
    if isinstance(parsed, str):
        try:
            parsed = json.loads(parsed)
        except (TypeError, ValueError):
            return ()
    if isinstance(parsed, (list, tuple)):
        return tuple(str(item) for item in parsed)
    return ()


class MysqlModelRegistryRepository(ModelRegistryRepository):
    """MySQL implementation of the model-registry contract (phase 2, complete).

    The connection is reached through ``_mysql_tx``, the same guard every
    other MySQL repository uses, so a repository instance can be constructed
    without a pool (the backend owns one) and only needs a real transaction
    when an operation runs.
    """

    backend_name = "mysql"

    # ── validation / row helpers ────────────────────────────────────────────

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
    def _normalise_alias_candidate(value: str) -> str:
        return re.sub(r"[^a-z0-9]", "", value.lower())

    @staticmethod
    def _validate_price_range(
        band_values: Sequence[Any] = (),
        mirror_values: Sequence[Any] = (),
    ) -> None:
        """Reject a price either target column cannot carry, before any write.

        Two columns receive a band price, and their ranges differ:

        * ``model_prices.price_*`` is ``DECIMAL(20,6)`` — at most 14 integer
          digits, and six decimals, so a seventh decimal rounds and a value
          within half of ``1e-6`` of ``10**14`` rounds up into an overflow;
        * the mirrored ``model_registry.price_*`` is ``DECIMAL(12,6)`` — at
          most six integer digits, the same six decimals and the same
          rounding at ``1e6``.

        Both are checked against the real range of *their own* column, with
        the server's rounding applied at the boundary first: a mirrored value
        of ``999999.9999996`` is stored as ``1000000.000000`` and therefore
        refused, while ``999999.9999994`` fits. Refusing here means a price
        is never stored in the band table and then lost — or truncated — when
        it is mirrored.
        """
        for value in band_values:
            if value is not None and _decimal_overflows(value, precision=20, scale=6):
                raise ValueError(
                    f"price {value!r} exceeds the supported range "
                    f"(|price| < 100000000000000) for model_prices.price_* DECIMAL(20,6)"
                )
        for value in mirror_values:
            if value is not None and _decimal_overflows(value, precision=12, scale=6):
                raise ValueError(
                    f"price {value!r} exceeds the supported range "
                    f"(|price| < 1000000) for the mirrored model_registry.price_* DECIMAL(12,6)"
                )

    @staticmethod
    def _canonical_model_key(row: Mapping[str, Any]) -> tuple[str, ...]:
        """Logical identity key of one exported model row: ``(provider, model_id)``."""
        return (str(row["provider"]), str(row["model_id"]))

    @staticmethod
    def _canonical_price_key(row: Mapping[str, Any]) -> tuple[str, ...]:
        """Logical identity key of one exported price row: the full band key."""
        return (
            str(row["provider"]),
            str(row["model_id"]),
            str(row["pricing_model"]),
            str(row["band"]),
        )

    @staticmethod
    def _canonical_benchmark_key(row: Mapping[str, Any]) -> tuple[str, ...]:
        """Logical identity key of one exported benchmark row."""
        return (str(row["provider"]), str(row["model_id"]), str(row["benchmark"]))

    @classmethod
    def _row_to_model(cls, row: Mapping[str, Any]) -> ModelRecord:
        def _price(column: str) -> float | None:
            # NULL stays None: ``0.0`` is a distinct, meaningful value.
            value = row.get(column)
            return None if value is None else float(value)

        price_updated = row.get("price_updated_at")
        return ModelRecord(
            provider=str(row["provider"]),
            model_id=str(row["model_id"]),
            display_name=row.get("display_name"),
            family=row.get("family"),
            context_window=None if row.get("context_window") is None else int(row["context_window"]),
            max_output_tokens=(None if row.get("max_output_tokens") is None else int(row["max_output_tokens"])),
            capabilities=_mysql_capabilities(row.get("capabilities")),
            price_in=_price("price_in"),
            price_out=_price("price_out"),
            price_cached=_price("price_cached"),
            pricing_model=row.get("pricing_model") or "unknown",
            band=row.get("band") or "standard",
            available=bool(_mysql_boolean(row.get("available"))),
            deprecated=bool(_mysql_boolean(row.get("deprecated"))),
            alias_of=row.get("alias_of"),
            price_updated_at=price_updated.isoformat() if hasattr(price_updated, "isoformat") else price_updated,
        )

    @staticmethod
    async def _fetch_all(cursor: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        await cursor.execute(sql, tuple(params))
        rows = await cursor.fetchall()
        if not rows:
            return []
        columns = [column[0].lower() for column in cursor.description]
        return [dict(zip(columns, row)) for row in rows]

    @staticmethod
    async def _fetch_one(cursor: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        await cursor.execute(sql, tuple(params))
        row = await cursor.fetchone()
        if row is None:
            return None
        columns = [column[0].lower() for column in cursor.description]
        return dict(zip(columns, row))

    @staticmethod
    async def _fetch_val(cursor: Any, sql: str, params: Sequence[Any] = ()) -> Any:
        await cursor.execute(sql, tuple(params))
        row = await cursor.fetchone()
        if row is None:
            return None
        return row[0]

    # ── models ─────────────────────────────────────────────────────────────

    async def upsert_model(self, tx: Transaction, model: ModelRecord) -> bool:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        capabilities = list(model.capabilities)
        async with conn.cursor() as cursor:
            existing = await self._fetch_one(
                cursor,
                "SELECT provider, alias_of FROM model_registry WHERE provider = %s AND model_id = %s",
                (model.provider, model.model_id),
            )
            if existing is None:
                # The legacy ``*_per_mtok`` columns are NOT listed: their
                # table default (0) must not be asserted by a registry write.
                # The ABC price columns stay NULL until ``upsert_price``.
                await cursor.execute(
                    "INSERT INTO model_registry "
                    "(provider, model_id, display_name, family, capabilities, "
                    "context_window, max_output_tokens, pricing_model, band, "
                    "available, deprecated, alias_of, last_seen, last_synced) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(6), NOW(6))",
                    (
                        model.provider,
                        model.model_id,
                        model.display_name,
                        model.family,
                        json.dumps(capabilities),
                        model.context_window,
                        model.max_output_tokens,
                        self._validate_pricing_model(model.pricing_model),
                        self._validate_band(model.band),
                        _mysql_boolean(model.available),
                        _mysql_boolean(model.deprecated),
                        model.alias_of,
                    ),
                )
                return True
            # Update: never overwrite alias_of with NULL, and never touch the
            # prices (upsert_price owns those). ``last_seen``/``last_synced``
            # move together here exactly as the SQLite reference does.
            await cursor.execute(
                "UPDATE model_registry SET display_name = %s, family = %s, capabilities = %s, "
                "context_window = COALESCE(%s, context_window), "
                "max_output_tokens = COALESCE(%s, max_output_tokens), "
                "available = %s, deprecated = %s, "
                "alias_of = COALESCE(%s, alias_of), "
                "last_seen = NOW(6), last_synced = NOW(6) "
                "WHERE provider = %s AND model_id = %s",
                (
                    model.display_name,
                    model.family,
                    json.dumps(capabilities),
                    model.context_window,
                    model.max_output_tokens,
                    _mysql_boolean(model.available),
                    _mysql_boolean(model.deprecated),
                    model.alias_of,
                    model.provider,
                    model.model_id,
                ),
            )
        return False

    async def list_models(self, tx: Transaction, filters: ModelFilter | None = None) -> list[ModelRecord]:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        # Alias rows are registry rows too, but they are not "models" for
        # catalog purposes — list_models never surfaces them.
        clauses: list[str] = ["alias_of IS NULL"]
        params: list[Any] = []
        if filters is not None:
            if filters.provider is not None:
                clauses.append("provider = %s")
                params.append(filters.provider)
            if filters.family is not None:
                clauses.append("family = %s")
                params.append(filters.family)
            if filters.available is not None:
                clauses.append("available = %s")
                params.append(_mysql_boolean(filters.available))
            if filters.deprecated is not None:
                clauses.append("deprecated = %s")
                params.append(_mysql_boolean(filters.deprecated))
            if filters.priced is not None:
                clauses.append(_MODEL_PRICED_SQL if filters.priced else f"NOT {_MODEL_PRICED_SQL}")
        sql = f"SELECT {_MODEL_SELECT_COLUMNS} FROM model_registry WHERE {' AND '.join(clauses)}{_MODEL_ORDER}"
        async with conn.cursor() as cursor:
            rows = await self._fetch_all(cursor, sql, params)
        models = [self._row_to_model(row) for row in rows]
        # Capability is stored as a JSON array; filtering in Python keeps the
        # semantics identical to the reference on any server grammar.
        if filters is not None and filters.capability is not None:
            models = [m for m in models if filters.capability in m.capabilities]
        return models

    async def get_model(self, tx: Transaction, provider: str, model_id: str) -> ModelRecord | None:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            row = await self._fetch_one(
                cursor,
                f"SELECT {_MODEL_SELECT_COLUMNS} FROM model_registry WHERE provider = %s AND model_id = %s",
                (provider, model_id),
            )
        return None if row is None else self._row_to_model(row)

    # ── aliases ────────────────────────────────────────────────────────────

    async def set_alias(self, tx: Transaction, provider: str, alias: str, target_model_id: str) -> None:
        from mnemos.persistence.mysql import _mysql_tx

        if alias == target_model_id:
            raise ValueError(f"alias {alias!r} may not point at itself")
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            target = await self._fetch_one(
                cursor,
                "SELECT model_id, alias_of FROM model_registry WHERE provider = %s AND model_id = %s",
                (provider, target_model_id),
            )
            if target is None:
                raise ValueError(
                    f"alias {alias!r}: target model {target_model_id!r} does not exist in provider {provider!r}"
                )
            if target.get("alias_of"):
                raise ValueError(
                    f"alias {alias!r}: target {target_model_id!r} is itself an alias "
                    f"(-> {target['alias_of']!r}); aliases resolve one hop only"
                )
            # Lookalike rejection: an alias that differs from a real id (or an
            # existing alias) only in case or separators is ambiguous. Locking
            # the provider's rows keeps a concurrent registrar from slipping a
            # twin in between the check and the write.
            wanted = self._normalise_alias_candidate(alias)
            siblings = await self._fetch_all(
                cursor,
                "SELECT model_id, alias_of FROM model_registry WHERE provider = %s FOR UPDATE",
                (provider,),
            )
            for row in siblings:
                if row["model_id"] == alias:
                    if row.get("alias_of") is None:
                        raise ValueError(f"alias {alias!r} collides with an existing model id")
                    # Re-pointing an existing alias is allowed.
                    continue
                for candidate in (row["model_id"], row.get("alias_of")):
                    if not candidate or candidate == alias:
                        continue
                    if self._normalise_alias_candidate(str(candidate)) == wanted:
                        raise ValueError(
                            f"alias {alias!r} is a lookalike of existing id {candidate!r} "
                            f"(same after case/separator normalisation)"
                        )
            # An alias is a registry row whose model_id is the alias and whose
            # alias_of names the target. The (provider, model_id) primary key
            # makes a duplicate alias impossible.
            await cursor.execute(
                "INSERT INTO model_registry "
                "(provider, model_id, display_name, capabilities, pricing_model, band, "
                "available, deprecated, alias_of, last_seen, last_synced) "
                "VALUES (%s, %s, %s, %s, 'unknown', 'standard', 1, 0, %s, NOW(6), NOW(6)) "
                "ON DUPLICATE KEY UPDATE alias_of = VALUES(alias_of)",
                (provider, alias, alias, json.dumps([]), target_model_id),
            )

    async def resolve_alias(self, tx: Transaction, provider: str, alias: str) -> ModelRecord | None:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            row = await self._fetch_one(
                cursor,
                f"SELECT {_MODEL_SELECT_COLUMNS} FROM model_registry WHERE provider = %s AND model_id = %s",
                (provider, alias),
            )
            if row is None:
                return None
            target_id = row.get("alias_of")
            if target_id is None:
                # Not an alias: a real id resolves to itself.
                return self._row_to_model(row)
            target = await self._fetch_one(
                cursor,
                f"SELECT {_MODEL_SELECT_COLUMNS} FROM model_registry WHERE provider = %s AND model_id = %s",
                (provider, target_id),
            )
        return None if target is None else self._row_to_model(target)

    # ── prices ─────────────────────────────────────────────────────────────

    async def upsert_price(self, tx: Transaction, band: PriceBand) -> None:
        from mnemos.persistence.mysql import _mysql_tx

        self._validate_pricing_model(band.pricing_model)
        self._validate_band(band.band)
        # The band columns are ``DECIMAL(20,6)`` and the mirrored
        # ``model_registry`` columns are ``DECIMAL(12,6)``; reject a price
        # either one cannot carry before any write happens, so a huge value is
        # never stored in ``model_prices`` and then lost or truncated on
        # mirror.
        band_prices = (band.price_in, band.price_out, band.price_cached)
        # Only a ``standard`` band is mirrored, so only it must also fit the
        # narrower mirror column; peak and off-peak prices need fit just the
        # band table.
        self._validate_price_range(band_prices, band_prices if band.band == "standard" else ())
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "INSERT INTO model_prices "
                "(provider, model_id, pricing_model, band, price_in, price_out, price_cached, observed_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, COALESCE(%s, NOW(6))) "
                "ON DUPLICATE KEY UPDATE "
                "price_in = VALUES(price_in), price_out = VALUES(price_out), "
                "price_cached = VALUES(price_cached), observed_at = VALUES(observed_at)",
                (
                    band.provider,
                    band.model_id,
                    band.pricing_model,
                    band.band,
                    band.price_in,
                    band.price_out,
                    band.price_cached,
                    band.observed_at,
                ),
            )
            # The model row mirrors its ``standard`` band, and the mirror is
            # recomputed whenever a standard band row changes — update or
            # removal alike. A guard that only filled an empty model row
            # left a stale headline price behind: updating an already-priced
            # row was blocked by the all-NULL predicate, and replacing a
            # priced row with all-NULLs never ran the mirror at all.
            #
            # The precedence rules are preserved on the band table, not on
            # the mirror UPDATE:
            #
            # * ``payg`` is authoritative and always wins the headline;
            # * of the remaining pricing models (subscription, free_tier,
            #   local, unknown) the one that wrote its standard row last
            #   (``observed_at``; the pricing model name breaks exact ties)
            #   supplies the headline price;
            # * a row with no prices mirrors ``NULL`` — the model is
            #   unpriced, and it never converges with the free ``0``.
            #
            # Only ``standard`` reaches this point, so peak/off-peak writes
            # never touch the headline.
            if band.band == "standard":
                rows = await self._fetch_all(
                    cursor,
                    "SELECT pricing_model, band, price_in, price_out, price_cached, observed_at "
                    "FROM model_prices WHERE provider = %s AND model_id = %s",
                    (band.provider, band.model_id),
                )
                mirror = self._select_standard_mirror(rows)
                if mirror is None:
                    mirror_values = (None, None, None, band.observed_at, "unknown", band.band)
                else:
                    mirror_values = (
                        mirror["price_in"],
                        mirror["price_out"],
                        mirror["price_cached"],
                        band.observed_at,
                        mirror["pricing_model"],
                        band.band,
                    )
                await cursor.execute(
                    "UPDATE model_registry SET price_in = %s, price_out = %s, price_cached = %s, "
                    "price_updated_at = COALESCE(%s, NOW(6)), "
                    "pricing_model = %s, band = %s "
                    "WHERE provider = %s AND model_id = %s",
                    mirror_values + (band.provider, band.model_id),
                )

    @staticmethod
    def _select_standard_mirror(rows: Sequence[Mapping[str, Any]]) -> Mapping[str, Any] | None:
        """Choose the standard-band row that owns the mirrored headline price.

        ``payg`` is authoritative; otherwise the newest non-payg standard row
        by ``(observed_at, pricing_model)`` supplies the price. Returns the
        winning row, or ``None`` when no standard row exists — the mirror then
        writes ``NULL`` (unpriced, never ``0``).
        """
        standard = [row for row in rows if row.get("band") == "standard"]
        if not standard:
            return None
        payg = [row for row in standard if row.get("pricing_model") == "payg"]
        if payg:
            return max(payg, key=lambda row: (str(row.get("observed_at") or ""), str(row.get("pricing_model") or "")))
        others = [row for row in standard if row.get("pricing_model") != "payg"]
        if not others:
            return None
        return max(others, key=lambda row: (str(row.get("observed_at") or ""), str(row.get("pricing_model") or "")))

    # ── observations and benchmarks ────────────────────────────────────────

    async def record_field_obs(self, tx: Transaction, obs: FieldObservation) -> None:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "INSERT INTO model_registry_field_obs "
                "(provider, model_id, `field`, value, source, fetched_at) "
                "VALUES (%s, %s, %s, %s, %s, %s) "
                "ON DUPLICATE KEY UPDATE "
                "value = VALUES(value), source = VALUES(source), fetched_at = VALUES(fetched_at)",
                (obs.provider, obs.model_id, obs.field, obs.value, obs.source, obs.fetched_at),
            )

    @staticmethod
    def _coerce_field_value(field: str, value: str | None) -> Any:
        """Coerce a stored observation to the column's Python type.

        ``None`` (a known-unknown observation) stays ``None``; it never becomes
        0. A malformed value for a numeric column is reported to the caller as
        :class:`_UnprojectableField` so the projection can skip that one field
        instead of aborting every other field for the model.
        """
        if value is None:
            return None
        kind = _MODEL_FIELD_TYPES.get(field)
        try:
            if kind == "int":
                return int(float(value))
            if kind == "float":
                return float(value)
        except (TypeError, ValueError):
            raise _UnprojectableField(field) from None
        return value

    async def merge_fields(
        self,
        tx: Transaction,
        provider: str,
        model_id: str,
        *,
        authoritative_source: str | None = None,
    ) -> ModelRecord | None:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            exists = await self._fetch_one(
                cursor,
                "SELECT provider, alias_of FROM model_registry WHERE provider = %s AND model_id = %s",
                (provider, model_id),
            )
            if exists is None:
                return None
            sql = (
                "SELECT `field`, value, source, fetched_at FROM model_registry_field_obs "
                "WHERE provider = %s AND model_id = %s"
            )
            params: list[Any] = [provider, model_id]
            if authoritative_source is not None:
                sql += " AND source = %s"
                params.append(authoritative_source)
            observations = await self._fetch_all(cursor, sql, params)

            updates: dict[str, Any] = {}
            for obs in observations:
                field_name = obs["field"]
                if field_name not in _MODEL_FIELD_TYPES:
                    continue
                try:
                    updates[field_name] = self._coerce_field_value(field_name, obs.get("value"))
                except _UnprojectableField:
                    continue
            if updates:
                assignments = ", ".join(f"{column} = %s" for column in updates)
                await cursor.execute(
                    f"UPDATE model_registry SET {assignments} WHERE provider = %s AND model_id = %s",
                    (*updates.values(), provider, model_id),
                )
            merged = await self._fetch_one(
                cursor,
                f"SELECT {_MODEL_SELECT_COLUMNS} FROM model_registry WHERE provider = %s AND model_id = %s",
                (provider, model_id),
            )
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
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "INSERT INTO model_benchmarks (provider, model_id, benchmark, score, source, fetched_at) "
                "VALUES (%s, %s, %s, %s, %s, %s) "
                "ON DUPLICATE KEY UPDATE "
                "score = VALUES(score), source = VALUES(source), fetched_at = VALUES(fetched_at)",
                (provider, model_id, benchmark, score, source, fetched_at),
            )

    # ── curated routing ────────────────────────────────────────────────────

    @staticmethod
    def _curated_routing_payload(rules: Sequence[Mapping[str, Any]]) -> str:
        """Canonical JSON text for one curated layer version.

        ``rules`` becomes a JSON **array** so the reader replays it as a tuple
        of rules, and numeric fields keep their JSON number type.
        """
        payload: list[dict[str, Any]] = []
        for rule in rules:
            if not isinstance(rule, Mapping):
                raise ValueError(f"curated routing rules must be mappings; got {type(rule).__name__}")
            payload.append(dict(rule))
        return json.dumps(payload, sort_keys=True, separators=(",", ":"))

    @staticmethod
    def _parse_curated_row(row: Mapping[str, Any]) -> CuratedRouting:
        rules_raw = row.get("rules")
        if isinstance(rules_raw, (bytes, bytearray)):
            rules_raw = rules_raw.decode("utf-8", "replace")
        try:
            parsed = json.loads(rules_raw) if isinstance(rules_raw, str) else (rules_raw or [])
        except (TypeError, ValueError):
            parsed = []
        rules = tuple(dict(rule) for rule in parsed if isinstance(rule, Mapping))
        created = row.get("created_at")
        return CuratedRouting(
            version=int(row["version"]),
            rules=rules,
            created_at=created.isoformat() if hasattr(created, "isoformat") else str(created),
            note=row.get("note"),
        )

    async def curated_routing_get(self, tx: Transaction) -> CuratedRouting | None:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            # ``version >= 1`` excludes the sentinel lock row (``version = 0``):
            # it is a serialization token, not a curated layer.
            row = await self._fetch_one(
                cursor,
                "SELECT version, rules, note, created_at FROM curated_routing "
                "WHERE version >= 1 ORDER BY version DESC LIMIT 1",
            )
        return None if row is None else self._parse_curated_row(row)

    async def curated_routing_replace(
        self,
        tx: Transaction,
        *,
        rules: Sequence[Mapping[str, Any]],
        note: str | None = None,
    ) -> CuratedRouting:
        from mnemos.persistence.mysql import _mysql_tx

        payload = self._curated_routing_payload(rules)
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            # Serialise on the ``version = 0`` sentinel row: the migration and
            # the startup provisioning both insert it (idempotently), so the
            # row a writer needs is always there -- a fresh table included --
            # and a second writer waits for this one's lock. The LIMIT must
            # precede FOR UPDATE, the order both engines parse; MariaDB has no
            # ``FOR UPDATE OF``, so the lock is a plain row lock on the primary
            # key. Under REPEATABLE READ the following plain ``MAX`` read could
            # be answered from the writer's older snapshot, so the version is
            # allocated from a *locking* (current) read, which sees the version
            # the previous lock holder just committed (the ``MAX`` itself may
            # not carry ``FOR UPDATE``: MySQL rejects a locking read over an
            # aggregate, so the current read is the range scan over the
            # descending primary key -- ``ORDER BY version DESC LIMIT 1`` --
            # and ``MAX`` is only the numeric fallback).
            sentinel = await self._fetch_one(
                cursor,
                "SELECT version FROM curated_routing WHERE version = 0 LIMIT 1 FOR UPDATE",
            )
            if sentinel is None:
                # Only reachable on a database provisioned before the sentinel
                # existed and not yet re-provisioned; the insert below is
                # ``ON DUPLICATE KEY`` so a concurrent provisioner cannot make
                # this fail.
                await cursor.execute(
                    "INSERT INTO curated_routing (version, rules, note, created_at) "
                    "VALUES (0, '[]', NULL, NOW(6)) ON DUPLICATE KEY UPDATE version = version",
                )
                await self._fetch_one(
                    cursor,
                    "SELECT version FROM curated_routing WHERE version = 0 LIMIT 1 FOR UPDATE",
                )
            newest = await self._fetch_one(
                cursor,
                "SELECT version FROM curated_routing ORDER BY version DESC LIMIT 1 FOR UPDATE",
            )
            if newest is None:
                # A table with no sentinel and no curated layer at all: the
                # aggregate is over an empty table, so its snapshot cannot be
                # stale. Otherwise the locking read above is authoritative.
                current = await self._fetch_val(cursor, "SELECT MAX(version) FROM curated_routing")
            else:
                current = newest["version"]
            next_version = (int(current) if current is not None else 0) + 1
            await cursor.execute(
                "INSERT INTO curated_routing (version, rules, note, created_at) VALUES (%s, %s, %s, NOW(6))",
                (next_version, payload, note),
            )
            row = await self._fetch_one(
                cursor,
                "SELECT version, rules, note, created_at FROM curated_routing WHERE version = %s",
                (next_version,),
            )
        assert row is not None
        return self._parse_curated_row(row)

    # ── sync log, export, health ───────────────────────────────────────────

    async def sync_log_append(self, tx: Transaction, entry: SyncLogEntry) -> None:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "INSERT INTO model_registry_sync_log "
                "(provider, synced_at, models_found, models_added, models_updated, "
                "models_deprecated, error, duration_ms) "
                "VALUES (%s, COALESCE(%s, NOW(6)), %s, %s, %s, %s, %s, %s)",
                (
                    entry.provider,
                    entry.synced_at,
                    entry.models_found,
                    entry.models_added,
                    entry.models_updated,
                    entry.models_deprecated,
                    entry.error,
                    entry.duration_ms,
                ),
            )

    async def export_snapshot(self, tx: Transaction) -> dict[str, Any]:
        """Canonical export document for the registry's logical contents.

        Alias rows are pointers, not models, so they are excluded from
        ``models``; price and score scalars use the shared canonical numeric
        form so an identical value encodes identically on every backend and
        ``None`` (unpriced) never converges with ``"0"`` (free).

        Every collection is ordered in Python by its backend-independent
        logical key (``provider, model_id``; plus ``pricing_model, band`` for
        prices and ``benchmark`` for scores). The export SELECTs carry no
        ``ORDER BY``: these tables are ``utf8mb4_unicode_ci``, and under that
        collation upper/lower case and accents compare equal while the tie is
        broken by an implementation detail -- so a mixed-case or non-ASCII
        identifier could come back in an order that differs from the
        SQLite/Postgres reference and change the digest. Python tuple
        comparison on ``str`` is code-point order on every backend, which is
        the reference order; the database order is therefore neither issued
        nor depended on.
        """
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            models = await self._fetch_all(
                cursor,
                "SELECT provider, model_id, display_name, family, context_window, "
                "max_output_tokens, capabilities, price_in, price_out, price_cached, "
                "pricing_model, band, available, deprecated FROM model_registry "
                "WHERE alias_of IS NULL",
            )
            prices = await self._fetch_all(
                cursor,
                "SELECT provider, model_id, pricing_model, band, price_in, price_out, price_cached FROM model_prices",
            )
            benchmarks = await self._fetch_all(
                cursor,
                "SELECT provider, model_id, benchmark, score FROM model_benchmarks",
            )
            curated_version = await self._fetch_val(cursor, "SELECT MAX(version) FROM curated_routing")

        canonical_models = [
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "display_name": row.get("display_name"),
                "family": row.get("family"),
                "context_window": row.get("context_window"),
                "max_output_tokens": row.get("max_output_tokens"),
                "capabilities": sorted(_mysql_capabilities(row.get("capabilities"))),
                "price_in": canonical_registry_number(row.get("price_in")),
                "price_out": canonical_registry_number(row.get("price_out")),
                "price_cached": canonical_registry_number(row.get("price_cached")),
                "pricing_model": row.get("pricing_model") or "unknown",
                "band": row.get("band") or "standard",
                "available": bool(_mysql_boolean(row.get("available"))),
                "deprecated": bool(_mysql_boolean(row.get("deprecated"))),
                "alias_of": None,
            }
            for row in models
        ]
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
            for row in prices
        ]
        canonical_benchmarks = [
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "benchmark": str(row["benchmark"]),
                "score": canonical_registry_number(row.get("score")),
            }
            for row in benchmarks
        ]
        # Sort in Python, not in the database: see the docstring. The keys
        # are taken from the canonical row dicts, so the exported document
        # and its order can never disagree.
        canonical_models.sort(key=self._canonical_model_key)
        canonical_prices.sort(key=self._canonical_price_key)
        canonical_benchmarks.sort(key=self._canonical_benchmark_key)
        return {
            "models": canonical_models,
            "prices": canonical_prices,
            "benchmarks": canonical_benchmarks,
            "curated_version": int(curated_version) if curated_version is not None else 0,
        }

    async def snapshot_digest(self, tx: Transaction) -> str:
        """Stable SHA-256 over :meth:`export_snapshot`'s canonical encoding."""
        return model_registry_snapshot_digest(await self.export_snapshot(tx))

    async def health_read(self, tx: Transaction) -> ModelRegistryHealth:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            # Count models, not alias rows.
            model_count = int(
                await self._fetch_val(cursor, "SELECT COUNT(*) FROM model_registry WHERE alias_of IS NULL") or 0
            )
            priced_count = int(
                await self._fetch_val(
                    cursor,
                    f"SELECT COUNT(*) FROM model_registry WHERE alias_of IS NULL AND {_MODEL_PRICED_SQL}",
                )
                or 0
            )
            curated_version = int(await self._fetch_val(cursor, "SELECT MAX(version) FROM curated_routing") or 0)
            last_sync_at = await self._fetch_val(cursor, "SELECT MAX(synced_at) FROM model_registry_sync_log")
        return ModelRegistryHealth(
            backend=self.backend_name,
            model_count=model_count,
            priced_count=priced_count,
            # unpriced + priced == model_count: NULL and 0 are distinct, so a
            # free (0.0) model counts as priced.
            unpriced_count=model_count - priced_count,
            curated_version=curated_version,
            last_sync_at=last_sync_at.isoformat() if hasattr(last_sync_at, "isoformat") else last_sync_at,
        )

    async def health_write(self, tx: Transaction, health: ModelRegistryHealth) -> None:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "INSERT INTO model_registry_health "
                "(backend, model_count, priced_count, unpriced_count, curated_version, last_sync_at, recorded_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, NOW(6)) "
                "ON DUPLICATE KEY UPDATE "
                "model_count = VALUES(model_count), priced_count = VALUES(priced_count), "
                "unpriced_count = VALUES(unpriced_count), curated_version = VALUES(curated_version), "
                "last_sync_at = VALUES(last_sync_at), recorded_at = NOW(6)",
                (
                    health.backend,
                    health.model_count,
                    health.priced_count,
                    health.unpriced_count,
                    health.curated_version,
                    health.last_sync_at,
                ),
            )


class MariadbModelRegistryRepository(MysqlModelRegistryRepository):
    """MariaDB end of the model-registry contract.

    MariaDB is wire-compatible with MySQL and the phase-2 SQL is identical on
    both engines, so the whole implementation is inherited and the only
    difference is ``backend_name`` (which the contract suite and the health
    snapshot report). Dialect differences stay in the DDL
    (``migrations_mariadb/0077`` declares ``curated_routing.rules`` as
    ``LONGTEXT``) rather than in duplicated code.
    """

    backend_name = "mariadb"


__all__ = [
    "MariadbModelRegistryRepository",
    "MysqlModelRegistryRepository",
]
