"""Federation metrics refresh without a status request.

The per-peer gauges used to be updated only by ``GET /v1/federation/status``.
A scrape therefore showed the previous sync's numbers until somebody called
the status route, and a deleted peer kept its labelled series forever.

These tests pin the new behaviour:

1. A sync refreshes the gauges from the persisted peer rows, so a scrape
   right after a sync shows the new lag/row counts — no status request in
   between.
2. A deleted peer's labelled series disappears.
3. A peer that is no longer configured has its series pruned on the next
   publish, so the label cardinality stays bounded by the configured peers.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from tests.test_federation_replica_features import (
    FakePeerFeed,
    FakeReplicaBackend,
    _install_local_fingerprint,
    _install_transport,
    _remote_row,
    _schema,
)

prometheus_client = pytest.importorskip("prometheus_client")

from prometheus_client import REGISTRY, generate_latest  # noqa: E402

PEER_NAME = "metrics-peer"
PEER_ID = "11111111-1111-1111-1111-111111111111"


def _scrape() -> str:
    """The text a Prometheus scraper would receive."""
    return generate_latest().decode("utf-8")


def _series(name: str, peer: str) -> list[float]:
    out = []
    for metric in REGISTRY.collect():
        if metric.name != name:
            continue
        for sample in metric.samples:
            if sample.name == name and sample.labels.get("peer") == peer:
                out.append(sample.value)
    return out


@pytest.fixture(autouse=True)
def _clean_series():
    from mnemos.core.observability import remove_federation_peer_metrics

    remove_federation_peer_metrics([PEER_NAME, "live-peer", "gone-peer"])
    yield
    remove_federation_peer_metrics([PEER_NAME, "live-peer", "gone-peer"])


@pytest.mark.asyncio
async def test_sync_refreshes_the_gauges_without_a_status_request(monkeypatch):
    """A scrape after a sync shows the new numbers — no GET /status needed."""
    from mnemos.domain import federation

    t0 = datetime(2026, 10, 31, 10, 0, 0, tzinfo=timezone.utc)
    feed = FakePeerFeed(
        [_remote_row("mem-1", t0), _remote_row("mem-2", t0 + timedelta(seconds=5))],
        schema=_schema(embed_model="bge-m3", embed_dim=1024),
    )
    backend = FakeReplicaBackend()
    backend.federation.peer["name"] = PEER_NAME
    _install_transport(monkeypatch, feed)
    _install_local_fingerprint(monkeypatch, embed_model="bge-m3", embed_dim=1024)
    monkeypatch.setattr(federation, "_utcnow", lambda: t0 + timedelta(seconds=125))

    await federation.sync_peer(backend, backend.federation.peer["id"])

    # No status route call anywhere in this test: the scrape alone must show
    # the result the sync just persisted.
    assert _series("mnemos_federation_peer_lag_seconds", PEER_NAME) == [120.0]
    assert _series("mnemos_federation_peer_rows_last_sync", PEER_NAME) == [2.0]
    assert _series("mnemos_federation_peer_consecutive_failures_total", PEER_NAME) == [0.0]
    assert f'peer="{PEER_NAME}"' in _scrape()


@pytest.mark.asyncio
async def test_a_deleted_peer_stops_being_reported(monkeypatch):
    """Deleting a peer removes its labelled series from the metric surface."""
    import mnemos.core.lifecycle as lc
    from mnemos.api.routes import federation as handler

    from mnemos.core.observability import publish_federation_peer_metrics

    # Publish a series for the peer first, the way a prior sync would.
    publish_federation_peer_metrics([(PEER_NAME, {"lag_seconds": 5.0})])
    assert _series("mnemos_federation_peer_lag_seconds", PEER_NAME) == [5.0]

    backend = FakeReplicaBackend()
    backend.federation.peer["name"] = PEER_NAME

    async def _delete_peer(tx, peer_id):
        backend.federation.peer = {}
        return True

    backend.federation.delete_peer = _delete_peer
    monkeypatch.setattr(lc, "_persistence_backend", backend)

    await handler.delete_peer(PEER_ID)

    assert _series("mnemos_federation_peer_lag_seconds", PEER_NAME) == []
    assert f'peer="{PEER_NAME}"' not in _scrape()


@pytest.mark.asyncio
async def test_stale_peer_labels_are_pruned_on_publish():
    """A peer that is no longer configured loses its series on the next publish."""
    from mnemos.core.observability import publish_federation_peer_metrics

    publish_federation_peer_metrics(
        [
            ("live-peer", {"lag_seconds": 1.0}),
            ("gone-peer", {"lag_seconds": 2.0}),
        ]
    )
    assert _series("mnemos_federation_peer_lag_seconds", "gone-peer") == [2.0]

    publish_federation_peer_metrics([("live-peer", {"lag_seconds": 3.0})], prune_missing=True)

    assert _series("mnemos_federation_peer_lag_seconds", "gone-peer") == []
    assert _series("mnemos_federation_peer_lag_seconds", "live-peer") == [3.0]


@pytest.mark.asyncio
async def test_null_value_removes_series():
    """When a metric value goes to null, the labelled series is removed."""
    from mnemos.core.observability import publish_federation_peer_metrics

    publish_federation_peer_metrics([("null-peer", {"lag_seconds": 10.0})])
    assert _series("mnemos_federation_peer_lag_seconds", "null-peer") == [10.0]

    # Publish with null value -> series should be removed
    publish_federation_peer_metrics([("null-peer", {"lag_seconds": None})])
    assert _series("mnemos_federation_peer_lag_seconds", "null-peer") == []


@pytest.mark.asyncio
async def test_metrics_publication_failure_does_not_affect_sync_outcome(monkeypatch):
    """Publication errors are logged but do not change sync result."""
    from mnemos.domain import federation

    t0 = datetime(2026, 10, 31, 10, 0, 0, tzinfo=timezone.utc)
    feed = FakePeerFeed(
        [_remote_row("mem-1", t0)],
        schema=_schema(embed_model="bge-m3", embed_dim=1024),
    )
    backend = FakeReplicaBackend()
    backend.federation.peer["name"] = PEER_NAME
    _install_transport(monkeypatch, feed)
    _install_local_fingerprint(monkeypatch, embed_model="bge-m3", embed_dim=1024)
    monkeypatch.setattr(federation, "_utcnow", lambda: t0 + timedelta(seconds=100))

    # Force publication to raise
    import mnemos.core.observability as obs

    def failing_publish(*args, **kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(obs, "publish_federation_peer_metrics", failing_publish)

    # Sync should still succeed and return counts
    pulled, new, updated = await federation.sync_peer(backend, backend.federation.peer["id"])
    assert pulled == 1
    # The sync outcome is unchanged despite publication failure

