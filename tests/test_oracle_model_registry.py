from types import SimpleNamespace

import pytest

from mnemos.persistence.oracle import OracleConsultationAuditRepository


@pytest.mark.asyncio
async def test_oracle_fetch_model_provider_queries_active_registry_row() -> None:
    calls = []

    class Cursor:
        description = (("PROVIDER",),)

        async def execute(self, sql, params):
            calls.append((sql, params))

        async def fetchone(self):
            return ("provider-a",)

        async def close(self):
            return None

    class Conn:
        def cursor(self):
            return Cursor()

    provider = await OracleConsultationAuditRepository().fetch_model_provider(
        SimpleNamespace(conn=Conn()), "model-a"
    )

    assert provider == "provider-a"
    assert "available = 1" in calls[0][0]
    assert "deprecated = 0" in calls[0][0]
    assert "ROWNUM = 1" in calls[0][0]
    assert calls[0][1] == {"m": "model-a"}


@pytest.mark.asyncio
async def test_merge_fields_binds_each_placeholder_to_its_own_column() -> None:
    """``merge_fields`` maps each UPDATE placeholder to its own column's value.

    Guards the bind contract the reviewer flagged as suspicious: the SQL assigns
    ``<column> = :uN`` in ``sorted(column)`` order, and the placeholder map
    binds values in that same sorted order, so ``:uN`` always carries the value
    of the column it was assigned to. Three fields whose sorted column order
    (context_window, display_name, family) differs from the observation order
    keep the mapping from silently drifting.
    """
    from mnemos.persistence.oracle_model_registry import OracleModelRegistryRepository

    update_params: dict[str, object] = {}
    update_sql: list[str] = []

    class Cursor:
        description = (("DISPLAY_NAME",),)

        def __init__(self) -> None:
            self._row = None
            self._rows = []

        async def execute(self, sql, params=None):
            self._row = None
            self._rows = []
            stripped = sql.strip()
            if stripped.startswith("UPDATE model_registry SET "):
                update_sql.append(stripped)
                update_params.update(params or {})
                return
            if stripped.startswith("SELECT provider FROM model_registry"):
                self.description = (("PROVIDER",),)
                self._row = ("provider-a",)
                return
            if stripped.startswith("SELECT field, value FROM model_registry_field_obs"):
                self.description = (("FIELD",), ("VALUE",))
                # Deliberately NOT in sorted-column order.
                self._rows = [
                    ("family", "shiny"),
                    ("display_name", "Shiny Model"),
                    ("context_window", "128000"),
                ]
                return
            if stripped.startswith("SELECT provider, model_id, display_name"):
                self.description = tuple((name,) for name in (
                    "PROVIDER", "MODEL_ID", "DISPLAY_NAME", "FAMILY",
                    "CONTEXT_WINDOW", "MAX_OUTPUT_TOKENS", "CAPABILITIES",
                    "PRICE_IN", "PRICE_OUT", "PRICE_CACHED", "PRICING_MODEL",
                    "BAND", "AVAILABLE", "DEPRECATED", "ALIAS_OF",
                ))
                self._row = (
                    "provider-a", "model-a", "Shiny Model", "shiny",
                    128000, None, None, None, None, None, "unknown",
                    "standard", 1, 0, None,
                )
                return
            raise AssertionError(f"unexpected execute: {stripped[:80]}")

        async def fetchone(self):
            return self._row

        async def fetchall(self):
            return self._rows

        async def close(self):
            return None

    class Conn:
        def cursor(self):
            return Cursor()

    tx = SimpleNamespace(conn=Conn())
    model = await OracleModelRegistryRepository().merge_fields(tx, "provider-a", "model-a")

    assert model is not None
    assert model.display_name == "Shiny Model"
    assert model.family == "shiny"
    assert model.context_window == 128000
    # sorted(columns) == (context_window, display_name, family) -> u0..u2
    assert update_params["u0"] == 128000
    assert update_params["u1"] == "Shiny Model"
    assert update_params["u2"] == "shiny"
    # The binding is only correct if the SQL pairs each column with the
    # placeholder that carries *its own* value -- a swapped assignment would
    # still leave the values above intact but write the wrong columns.
    assert len(update_sql) == 1
    set_clause = update_sql[0].split(" SET ", 1)[1].split(" WHERE ", 1)[0]
    column_to_placeholder = {
        column.strip(): placeholder.strip()
        for column, placeholder in (
            assignment.split(" = ", 1) for assignment in set_clause.split(", ")
        )
    }
    assert column_to_placeholder == {
        "context_window": ":u0",
        "display_name": ":u1",
        "family": ":u2",
    }
