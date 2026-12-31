"""Model registry sync writes on a live PostgreSQL (``MNEMOS_TEST_DB``)."""

from __future__ import annotations

import os
import uuid

import pytest
import pytest_asyncio

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def postgres_registry(monkeypatch):
    dsn = os.environ.get("MNEMOS_TEST_DB")
    if not dsn:
        pytest.skip("set MNEMOS_TEST_DB for live PostgreSQL model-registry tests")
    from mnemos.core.config import _reset_settings_for_tests, get_settings
    from mnemos.core.lifecycle import build_configured_persistence_backend
    from tests.persistence._embedding_dim import no_embedder

    monkeypatch.setenv("MNEMOS_DATABASE_DSN", dsn)
    with no_embedder():
        _reset_settings_for_tests()
        backend_type, backend = await build_configured_persistence_backend(get_settings())
    assert backend_type == "postgres"
    provider = f"t-{uuid.uuid4().hex[:12]}"
    yield backend, provider
    async with backend.transactional() as tx:
        await tx.conn.execute("DELETE FROM model_registry WHERE provider = $1", provider)
        await tx.conn.execute("DELETE FROM model_registry_sync_log WHERE provider = $1", provider)
    await backend.close()
    _reset_settings_for_tests()


def _model(provider: str, model_id: str, **extra) -> dict:
    return {"provider": provider, "model_id": model_id, "family": "fam-1", "capabilities": ["chat"], **extra}


async def test_postgres_sync_writes_round_trip(postgres_registry) -> None:
    backend, provider = postgres_registry
    repo = backend.consultations_audit
    async with backend.transactional() as tx:
        assert await repo.upsert_model(tx, _model(provider, "a", input_cost_per_mtok=1.5)) is True
        assert await repo.upsert_model(tx, _model(provider, "b")) is True
        # A later payload without a price keeps the stored one.
        assert await repo.upsert_model(tx, _model(provider, "a", raw={"id": "a"})) is False
        assert await repo.mark_models_unavailable(tx, provider, ["a"]) == 1
        await repo.write_model_sync_log(
            tx, provider=provider, models_found=2, added=2, updated=1, deprecated=1, error=None, duration_ms=5
        )
        score = {"provider": provider, "arena_score": 1400.0, "arena_rank": 3, "graeae_weight": 0.9}
        assert await repo.update_arena_score(tx, model_id="a", family="fam-1", **score) == 1
        assert await repo.update_arena_score(tx, model_id="missing", family="fam-1", **score) == 2

        rows = await tx.conn.fetch(
            "SELECT model_id, available, input_cost_per_mtok FROM model_registry WHERE provider = $1 ORDER BY model_id",
            provider,
        )
        assert [(r["model_id"], r["available"]) for r in rows] == [("a", True), ("b", False)]
        assert float(rows[0]["input_cost_per_mtok"]) == 1.5
        logged = await tx.conn.fetchval("SELECT count(*) FROM model_registry_sync_log WHERE provider = $1", provider)
        assert logged == 1
