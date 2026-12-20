"""Functional proof that ``_open_backend("postgres")`` resolves the DSN env var.

The re-review claimed that ``os.environ[DSN_ENVS['postgres'][0]]`` returns only
the first *character* of the env var name (i.e. that ``DSN_ENVS['postgres']``
is a string). That is false: ``DSN_ENVS`` maps each backend to a 1-element
*tuple*. This test drives the real ``_open_backend`` code path with a mocked
``asyncpg.create_pool`` and asserts the pool is created against the FULL DSN
string read from the environment — which is exactly what the original review
finding (#1) said was crashing with ``TypeError: str expected, not tuple``.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

pytest.importorskip("pytest_asyncio")


@pytest.mark.asyncio
async def test_open_backend_postgres_reads_full_dsn_from_env(monkeypatch) -> None:
    """The postgres arm looks up ``DSN_ENVS['postgres'][0]`` (a tuple element,
    a full string) — never a one-character slice of it."""
    from tests.persistence import test_compiled_records_contract as crc

    fake_dsn = "postgres://user:pass@localhost:5432/mnemos_test"
    monkeypatch.setenv("MNEMOS_TEST_POSTGRES_DSN", fake_dsn)

    captured: dict = {}

    async def fake_create_pool(dsn, **kwargs):
        captured["dsn"] = dsn
        # Abort before any real connection is attempted.
        raise RuntimeError("dsn-captured")

    with patch("asyncpg.create_pool", side_effect=fake_create_pool):
        with patch("mnemos.persistence.postgres.PostgresBackend") as MockBE:
            MockBE.return_value.open = AsyncMock()
            with pytest.raises(RuntimeError):
                await crc._open_backend("postgres")

    assert captured.get("dsn") == fake_dsn, (
        f"_open_backend resolved the wrong DSN: {captured.get('dsn')!r} != {fake_dsn!r}"
    )


def test_dsn_envs_values_are_tuples_not_strings() -> None:
    """Guard against the exact misreading the re-review made: the values are
    1-element tuples, so ``[0]`` yields the full string, not a character."""
    from tests.persistence import test_compiled_records_contract as crc

    for name, value in crc.DSN_ENVS.items():
        assert isinstance(value, tuple), f"{name} DSN env is {type(value).__name__}, not tuple"
        assert len(value) == 1, f"{name} DSN env tuple is not 1 element"
        assert isinstance(value[0], str), f"{name} DSN env [0] is not a string"
        # The full name must be many characters, proving [0] did not slice it.
        assert len(value[0]) > 3, f"{name} DSN env [0] looks like a single char: {value[0]!r}"
