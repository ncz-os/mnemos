"""Regression tests for the HTTP embedder's half-open circuit breaker."""

from __future__ import annotations

import asyncio
import json
import time

import httpx
import pytest

from mnemos.runtime.embedder import _HttpBackend


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0

    def monotonic(self) -> float:
        return self.now


def _make_response(status_code: int = 200) -> httpx.Response:
    """A real streamed response: the clients read bodies through the bounded reader."""
    body = json.dumps({"data": [{"embedding": [0.1, 0.2]}]}).encode()
    return httpx.Response(status_code, stream=httpx.ByteStream(body))


class _Streamed:
    def __init__(self, client: "FakeClient") -> None:
        self._client = client

    async def __aenter__(self) -> httpx.Response:
        self._client.calls += 1
        self._client.started.set()
        await self._client.release.wait()
        return self._client.response_factory()

    async def __aexit__(self, *_exc: object) -> bool:
        return False


class FakeClient:
    def __init__(self, response_factory) -> None:
        self.response_factory = response_factory
        self.calls = 0
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    def stream(self, *_args: object, **_kwargs: object) -> _Streamed:
        return _Streamed(self)


@pytest.fixture
def breaker(monkeypatch: pytest.MonkeyPatch) -> tuple[_HttpBackend, FakeClock]:
    clock = FakeClock()
    monkeypatch.setattr(time, "monotonic", clock.monotonic)
    embedder = _HttpBackend("http://embed.test", "model", 1.0, 100, cb_threshold=2, cb_cooldown=10.0)
    return embedder, clock


@pytest.mark.asyncio
async def test_only_one_concurrent_caller_probes_half_open(breaker: tuple[_HttpBackend, FakeClock]) -> None:
    embedder, clock = breaker
    client = FakeClient(_make_response)
    embedder._client = client
    embedder._record_failure()
    embedder._record_failure()
    clock.now += 10.0

    calls = [asyncio.create_task(embedder.embed_async(f"request-{i}")) for i in range(8)]
    await client.started.wait()
    await asyncio.sleep(0)
    assert client.calls == 1
    assert embedder._breaker_opened_at is not None
    client.release.set()
    results = await asyncio.gather(*calls)

    assert results.count([0.1, 0.2]) == 1
    assert client.calls == 1
    assert embedder._breaker_open() is False


def test_probe_failure_reopens_immediately_with_fresh_cooldown(
    breaker: tuple[_HttpBackend, FakeClock],
) -> None:
    embedder, clock = breaker
    embedder._record_failure()
    embedder._record_failure()
    clock.now += 10.0

    assert embedder._breaker_open() is False
    assert embedder._breaker_open() is True
    embedder._record_failure()

    assert embedder._breaker_opened_at == clock.now
    assert embedder._breaker_open() is True
    clock.now += 9.9
    assert embedder._breaker_open() is True
    clock.now += 0.1
    assert embedder._breaker_open() is False


@pytest.mark.asyncio
async def test_probe_success_closes_breaker(breaker: tuple[_HttpBackend, FakeClock]) -> None:
    embedder, clock = breaker
    client = FakeClient(_make_response)
    client.release.set()
    embedder._client = client
    embedder._record_failure()
    embedder._record_failure()
    clock.now += 10.0

    assert await embedder.embed_async("probe") == [0.1, 0.2]
    assert embedder._breaker_opened_at is None
    assert embedder._consecutive_failures == 0
    assert embedder._breaker_open() is False


def test_closed_breaker_failure_threshold_is_unchanged(breaker: tuple[_HttpBackend, FakeClock]) -> None:
    embedder, clock = breaker

    assert embedder._breaker_open() is False
    embedder._record_failure()
    assert embedder._consecutive_failures == 1
    assert embedder._breaker_opened_at is None
    embedder._record_failure()

    assert embedder._consecutive_failures == 2
    assert embedder._breaker_opened_at == clock.now
    assert embedder._breaker_open() is True


def test_breaker_lock_prevents_double_probe_claim_from_threads(
    breaker: tuple[_HttpBackend, FakeClock],
) -> None:
    """The half-open claim must be atomic under real thread contention.

    After the cooldown elapses, a flood of concurrent callers must produce
    exactly one probe claim (``_breaker_open()`` returning False) and block
    every other caller; the breaker remains open (probe in flight) for the
    rest.
    """
    import threading

    embedder, clock = breaker
    embedder._record_failure()
    embedder._record_failure()
    clock.now += 10.0

    results: list[bool] = []
    results_lock = threading.Lock()

    def check() -> None:
        open_state = embedder._breaker_open()
        with results_lock:
            results.append(open_state)

    threads = [threading.Thread(target=check) for _ in range(50)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    # Exactly one caller claimed the probe slot; the other 49 were blocked.
    assert results.count(False) == 1
    assert results.count(True) == 49
    # The probe is in flight, so the breaker is still open for everyone else.
    assert embedder._breaker_open() is True


@pytest.mark.asyncio
@pytest.mark.parametrize("batch", [False, True])
async def test_cancel_probe(breaker, batch):
    backend, clock = breaker
    backend._client = client = FakeClient(_make_response)
    backend._record_failure()
    backend._record_failure()
    clock.now += 10
    task = asyncio.create_task(backend.embed_batch_async(["a"]) if batch else backend.embed_async("a"))
    await client.started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not backend._breaker_probe_in_flight
    clock.now += 10
    client.release.set()
    assert await backend.embed_async("a") == [0.1, 0.2]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "indices", [(1, 0), (None, None), (0,), (0, 0), (0, 2), (-1, 0), (0, None), (True, 0), (0, 1, 2)]
)
async def test_batch_positions(breaker, indices):
    backend, _ = breaker
    items = [{"embedding": [i + 1], **({"index": idx} if idx is not None else {})} for i, idx in enumerate(indices)]
    body = json.dumps({"data": items}).encode()
    backend._client = client = FakeClient(lambda: httpx.Response(200, stream=httpx.ByteStream(body)))
    client.release.set()
    result = await backend.embed_batch_async(["a", "b"])
    if indices == (None, None):
        assert result == [[1], [2]]
    elif indices == (1, 0) and type(indices[0]) is int:
        assert result == [[2], [1]]
    else:
        assert result == [[], []]
        assert backend._consecutive_failures == 1


def test_endpoint_logs(breaker, caplog):
    backend, clock = breaker
    backend.url = "https://user@example.org:8123/private?q=value#section"
    with caplog.at_level("INFO"):
        backend._record_failure()
        backend._record_failure()
        clock.now += 10
        assert not backend._breaker_open()
    assert "https://example.org:8123" in caplog.text
    for part in ("user@", "private", "q=value", "#section"):
        assert part not in caplog.text
