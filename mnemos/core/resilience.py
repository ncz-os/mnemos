from __future__ import annotations

"""GRAEAE resilience primitives with in-process, Redis, and NATS backends."""

import asyncio
import collections
import concurrent.futures
import hashlib
import hmac
import inspect
import json
import logging
import threading
import time
import uuid
from collections import defaultdict
from concurrent.futures import Future
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from enum import Enum
from typing import Any

logger = logging.getLogger(__name__)

_PROVIDER_RPM: dict[str, int] = {
    "perplexity": 50,
    "groq": 60,
    "claude_opus": 40,
    "xai": 30,
    "openai": 60,
    "gemini": 60,
    "nvidia": 50,
    "together": 60,
}
_DEFAULT_RPM = 50

_PROVIDER_SLOTS: dict[str, int] = {
    "perplexity": 3,
    "groq": 4,
    "claude_opus": 3,
    "xai": 3,
    "openai": 3,
    "gemini": 3,
    "nvidia": 3,
    "together": 3,
}
_DEFAULT_SLOTS = 3

_OPEN_CACHE_SECONDS = 0.25


async def maybe_await(value: Any) -> Any:
    """Await coroutine-like values while leaving synchronous fakes compatible."""
    if inspect.isawaitable(value):
        return await value
    return value


async def call_maybe_async(func: Any, *args: Any, **kwargs: Any) -> Any:
    return await maybe_await(func(*args, **kwargs))


class CircuitState(Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class InProcessCircuitBreaker:
    """Tracks failures for a single provider within one Python process."""

    def __init__(
        self,
        provider: str,
        failure_threshold: int = 5,
        cooldown_seconds: int = 300,
        success_threshold: int = 2,
    ):
        self.provider = provider
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self.success_threshold = success_threshold
        self.state = CircuitState.CLOSED
        self._failures = 0
        self._probe_successes = 0
        self._opened_at: datetime | None = None
        self._lock = threading.Lock()

    def is_allowed(self) -> bool:
        with self._lock:
            if self.state == CircuitState.CLOSED:
                return True
            if self.state == CircuitState.OPEN:
                if self._opened_at is None:
                    return False
                elapsed = (datetime.now(timezone.utc) - self._opened_at).total_seconds()
                if elapsed >= self.cooldown_seconds:
                    self.state = CircuitState.HALF_OPEN
                    self._probe_successes = 0
                    logger.info("[CB] %s: OPEN -> HALF_OPEN", self.provider)
                    return True
                return False
            return True

    def check_open(self) -> bool:
        return not self.is_allowed()

    def record_success(self) -> None:
        with self._lock:
            if self.state == CircuitState.HALF_OPEN:
                self._probe_successes += 1
                if self._probe_successes >= self.success_threshold:
                    self.state = CircuitState.CLOSED
                    self._failures = 0
                    self._opened_at = None
                    logger.info("[CB] %s: HALF_OPEN -> CLOSED", self.provider)
            elif self.state == CircuitState.CLOSED:
                self._failures = max(0, self._failures - 1)

    def record_failure(self) -> None:
        with self._lock:
            self._failures += 1
            if self.state in (CircuitState.CLOSED, CircuitState.HALF_OPEN):
                if self._failures >= self.failure_threshold:
                    self.state = CircuitState.OPEN
                    self._opened_at = datetime.now(timezone.utc)
                    logger.warning(
                        "[CB] %s: TRIPPED after %d failures",
                        self.provider,
                        self._failures,
                    )

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {"state": self.state.value, "failures": self._failures}


class InProcessCircuitBreakerPool:
    """Pool of in-process circuit breakers, one per provider."""

    def __init__(self, failure_threshold: int = 5, cooldown_seconds: int = 300):
        self._failure_threshold = failure_threshold
        self._cooldown_seconds = cooldown_seconds
        self._breakers: dict[str, InProcessCircuitBreaker] = {}

    def _get(self, provider: str) -> InProcessCircuitBreaker:
        if provider not in self._breakers:
            self._breakers[provider] = InProcessCircuitBreaker(
                provider,
                self._failure_threshold,
                self._cooldown_seconds,
            )
        return self._breakers[provider]

    def is_allowed(self, provider: str) -> bool:
        return self._get(provider).is_allowed()

    def record_success(self, provider: str) -> None:
        self._get(provider).record_success()

    def record_failure(self, provider: str) -> None:
        self._get(provider).record_failure()

    def status(self) -> dict[str, dict[str, Any]]:
        return {provider: breaker.status() for provider, breaker in self._breakers.items()}


_NATS_CB_BUCKET = "MNEMOS_PANTHEON_DISPATCH"
_NATS_CB_PREFIX = "circuit."
_NATS_CB_DECAY_SECONDS = 300
_NATS_SYNC_TIMEOUT_SECONDS = 0.25
_NATS_CAS_ATTEMPTS = 16
_NATS_STABLE_FALLBACK_SECRET = b"mnemos-nats-circuit-breaker-key-v1"


def _nats_missing_key(exc: BaseException) -> bool:
    name = exc.__class__.__name__.lower()
    msg = str(exc).lower()
    return "notfound" in name or "not found" in msg or "no keys" in msg


def _nats_wrong_revision(exc: BaseException) -> bool:
    name = exc.__class__.__name__.lower()
    msg = str(exc).lower()
    return "wronglast" in name or "wrong last" in msg or "wrong last sequence" in msg


def _nats_entry_value(entry: Any) -> bytes:
    value = getattr(entry, "value", entry)
    if isinstance(value, bytes):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    return str(value).encode("utf-8")


def _nats_entry_revision(entry: Any) -> int | None:
    revision = getattr(entry, "revision", None)
    if revision is None:
        revision = getattr(entry, "rev", None)
    return int(revision) if revision is not None else None


def _nats_json(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")


async def _nats_maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


async def _nats_kv_put(kv: Any, key: str, value: bytes) -> Any:
    # nats-py KV operations do not accept per-key TTL. Expiry is configured
    # on the bucket via KeyValueConfig(ttl=...).
    return await _nats_maybe_await(kv.put(key, value))


async def _nats_kv_create(kv: Any, key: str, value: bytes) -> Any:
    return await _nats_maybe_await(kv.create(key, value))


async def _nats_kv_update(kv: Any, key: str, value: bytes, revision: int) -> Any:
    return await _nats_maybe_await(kv.update(key, value, last=revision))


class _NatsLoopThread:
    """Owns the asyncio loop and any NATS connections created by NATS resilience."""

    def __init__(self, *, name: str = "mnemos-nats-resilience") -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)
        self._owned_connections: list[Any] = []
        self._lock = threading.Lock()
        self._closed = False
        self._thread.start()

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def submit(self, coro: Any) -> Future:
        with self._lock:
            if self._closed:
                close = getattr(coro, "close", None)
                if close is not None:
                    close()
                raise RuntimeError("NATS resilience loop is closed")
        return asyncio.run_coroutine_threadsafe(coro, self._loop)

    def add_connection(self, nc: Any) -> None:
        with self._lock:
            self._owned_connections.append(nc)

    async def _shutdown(self) -> None:
        tasks = [task for task in asyncio.all_tasks(self._loop) if task is not asyncio.current_task(self._loop)]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        with self._lock:
            connections = list(self._owned_connections)
            self._owned_connections.clear()
        for nc in connections:
            try:
                aclose = getattr(nc, "aclose", None)
                if aclose is not None:
                    await _nats_maybe_await(aclose())
                    continue
                drain = getattr(nc, "drain", None)
                if drain is not None:
                    await _nats_maybe_await(drain())
                close = getattr(nc, "close", None)
                if close is not None:
                    await _nats_maybe_await(close())
            except Exception:
                logger.exception("NATS resilience connection close failed")

    def close(self, timeout: float = 2.0) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        try:
            asyncio.run_coroutine_threadsafe(self._shutdown(), self._loop).result(timeout=timeout)
        except Exception as exc:
            logger.debug("NATS resilience loop shutdown did not finish cleanly: %s", exc)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=timeout)
        if self._thread.is_alive():
            logger.warning("NATS resilience loop did not stop within %.1fs", timeout)
            return
        self._loop.close()


class NatsCircuitBreaker:
    """JetStream KV-backed circuit breaker shared across gateway workers."""

    def __init__(
        self,
        kv_or_js: Any | None,
        key_prefix: str,
        failure_threshold: int,
        cooldown_seconds: int,
        *,
        bucket: str = _NATS_CB_BUCKET,
        settings: Any | None = None,
        sync_timeout: float = _NATS_SYNC_TIMEOUT_SECONDS,
    ):
        self.key_prefix = key_prefix
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self.bucket = bucket
        self._settings = settings
        self._sync_timeout = sync_timeout
        self._loop = _NatsLoopThread()
        self._kv_future = self._loop.submit(self._ensure_kv(kv_or_js))
        self._open_cache: dict[str, float] = {}
        self._last_status: dict[str, dict[str, Any]] = {}
        self._local_failures: dict[str, int] = defaultdict(int)
        self._local_fallback = InProcessCircuitBreakerPool(
            failure_threshold=failure_threshold,
            cooldown_seconds=cooldown_seconds,
        )
        self._state_lock = threading.Lock()

    async def _ensure_kv(self, source: Any | None) -> Any | None:
        if source is None:
            source = await self._connect_jetstream()
        if source is None:
            return None
        if all(hasattr(source, name) for name in ("get", "put")):
            return source
        try:
            return await _nats_maybe_await(source.key_value(self.bucket))
        except Exception as exc:
            if not _nats_missing_key(exc):
                logger.debug("NATS KV lookup for %s failed; attempting create: %s", self.bucket, exc)
        bucket_ttl = max(int(self.cooldown_seconds), _NATS_CB_DECAY_SECONDS)
        try:
            from nats.js.api import KeyValueConfig  # type: ignore[import-not-found]

            return await _nats_maybe_await(
                source.create_key_value(config=KeyValueConfig(bucket=self.bucket, history=1, ttl=bucket_ttl))
            )
        except ImportError:
            return await _nats_maybe_await(source.create_key_value(bucket=self.bucket, ttl=bucket_ttl))
        except TypeError:
            return await _nats_maybe_await(source.create_key_value(self.bucket))
        except Exception as exc:
            if _nats_missing_key(exc):
                raise
            return await _nats_maybe_await(source.key_value(self.bucket))

    async def _connect_jetstream(self) -> Any | None:
        if self._settings is not None:
            settings = self._settings
        else:
            from mnemos.core.config import get_settings

            settings = get_settings()
        nats_settings = getattr(settings, "nats", None)
        url = getattr(nats_settings, "url", None)
        if not url:
            return None
        try:
            import nats  # type: ignore[import-not-found]
        except ImportError:
            logger.warning("nats-py not installed; NATS resilience backend unavailable")
            return None
        try:
            kwargs: dict[str, Any] = {"servers": [url]}
            token = getattr(nats_settings, "token", None)
            if token:
                kwargs["token"] = token
            nc = await nats.connect(**kwargs)
            self._loop.add_connection(nc)
            return nc.jetstream()
        except Exception as exc:
            logger.warning("NATS resilience backend connect failed: %s", exc)
            return None

    async def _kv(self) -> Any | None:
        try:
            return await asyncio.wrap_future(self._kv_future)
        except Exception:
            return None

    def _key_secret(self) -> bytes:
        if self._settings is not None:
            settings = self._settings
        else:
            try:
                from mnemos.core.config import get_settings

                settings = get_settings()
            except Exception:
                settings = None
        configured = getattr(getattr(settings, "pantheon", None), "nats_key_secret", "") if settings else ""
        if configured:
            return str(configured).encode("utf-8")
        token = getattr(getattr(settings, "nats", None), "token", None) if settings else None
        if token:
            return str(token).encode("utf-8")
        return _NATS_STABLE_FALLBACK_SECRET

    def _key(self, provider: str) -> str:
        digest = hmac.new(self._key_secret(), provider.encode("utf-8"), hashlib.sha256).hexdigest()
        return f"{self.key_prefix}{_NATS_CB_PREFIX}{digest}"

    def _cache_open(self, provider: str) -> None:
        with self._state_lock:
            self._open_cache[provider] = time.monotonic() + min(_OPEN_CACHE_SECONDS, float(self.cooldown_seconds))

    def _clear_cache(self, provider: str) -> None:
        with self._state_lock:
            self._open_cache.pop(provider, None)

    def _set_status(self, provider: str, status: dict[str, Any]) -> None:
        with self._state_lock:
            self._last_status[provider] = status

    def cached_open(self, provider: str) -> bool:
        with self._state_lock:
            expires_at = self._open_cache.get(provider)
            if expires_at is None:
                return False
            if expires_at <= time.monotonic():
                self._open_cache.pop(provider, None)
                return False
            return True

    async def _read(self, provider: str) -> tuple[dict[str, Any] | None, int | None]:
        kv = await self._kv()
        if kv is None:
            return None, None
        try:
            entry = await _nats_maybe_await(kv.get(self._key(provider)))
        except Exception as exc:
            if _nats_missing_key(exc):
                return None, None
            raise
        return json.loads(_nats_entry_value(entry).decode("utf-8")), _nats_entry_revision(entry)

    async def _run_on_loop(self, coro: Any) -> Any:
        return await asyncio.wrap_future(self._loop.submit(coro))

    async def _run_bounded(self, coro: Any, fallback: Any = None) -> Any:
        fut = self._loop.submit(coro)
        try:
            return await asyncio.wait_for(asyncio.wrap_future(fut), timeout=self._sync_timeout)
        except (TimeoutError, asyncio.TimeoutError):
            fut.cancel()
            logger.warning("NATS circuit breaker operation timed out; using local fallback")
            return fallback

    async def check_open(self, provider: str) -> bool:
        if self.cached_open(provider):
            self._set_status(provider, {"state": CircuitState.OPEN.value, "failures": None})
            return True
        result = await self._run_bounded(self._check_open(provider), fallback=None)
        if result is None:
            return not self._local_fallback.is_allowed(provider)
        return bool(result)

    async def _check_open(self, provider: str) -> bool:
        kv = await self._kv()
        if kv is None:
            return None
        payload, _revision = await self._read(provider)
        now = time.time()
        if payload and payload.get("state") == CircuitState.OPEN.value:
            opened_at = float(payload.get("opened_at_epoch", 0.0))
            if opened_at + self.cooldown_seconds > now:
                self._cache_open(provider)
                self._set_status(
                    provider,
                    {"state": CircuitState.OPEN.value, "failures": int(payload.get("failures", 0))},
                )
                return True
            self._set_status(
                provider,
                {"state": CircuitState.HALF_OPEN.value, "failures": int(payload.get("failures", 0))},
            )
            self._clear_cache(provider)
            return False
        self._set_status(
            provider,
            {"state": CircuitState.CLOSED.value, "failures": int(payload.get("failures", 0)) if payload else 0},
        )
        self._clear_cache(provider)
        return False

    async def record_failure(self, provider: str) -> None:
        with self._state_lock:
            self._local_failures[provider] += 1
        self._local_fallback.record_failure(provider)
        await self._run_bounded(self._record_failure(provider), fallback=None)

    async def _record_failure(self, provider: str) -> None:
        key = self._key(provider)
        kv = await self._kv()
        if kv is None:
            return
        now = time.time()
        for _attempt in range(_NATS_CAS_ATTEMPTS):
            payload, revision = await self._read(provider)
            if payload and payload.get("state") == CircuitState.OPEN.value:
                opened_at = float(payload.get("opened_at_epoch", 0.0))
                if opened_at + self.cooldown_seconds > now:
                    self._cache_open(provider)
                    self._set_status(
                        provider,
                        {"state": CircuitState.OPEN.value, "failures": int(payload.get("failures", 0))},
                    )
                    return
            failures = int(payload.get("failures", 0)) + 1 if payload else 1
            opened = failures >= self.failure_threshold
            new_payload: dict[str, Any] = {
                "state": CircuitState.OPEN.value if opened else CircuitState.CLOSED.value,
                "failures": failures,
                "updated_at_epoch": now,
            }
            if opened:
                new_payload["opened_at_epoch"] = now
                new_payload["opened_at"] = datetime.now(timezone.utc).isoformat()
            try:
                if revision is None:
                    try:
                        await _nats_kv_create(kv, key, _nats_json(new_payload))
                    except AttributeError:
                        await _nats_kv_put(kv, key, _nats_json(new_payload))
                else:
                    await _nats_kv_update(kv, key, _nats_json(new_payload), revision)
                self._set_status(provider, {"state": new_payload["state"], "failures": failures})
                if opened:
                    self._cache_open(provider)
                    logger.warning("[CB] %s: TRIPPED in NATS", provider)
                else:
                    self._clear_cache(provider)
                return
            except Exception as exc:
                if not _nats_wrong_revision(exc):
                    raise
        raise RuntimeError(f"NATS circuit breaker CAS failed for {provider}")

    async def record_success(self, provider: str) -> None:
        await self._run_bounded(self._record_success(provider), fallback=None)
        self._local_fallback.record_success(provider)

    async def _record_success(self, provider: str) -> None:
        key = self._key(provider)
        kv = await self._kv()
        if kv is None:
            return
        now = time.time()
        for _attempt in range(_NATS_CAS_ATTEMPTS):
            payload, revision = await self._read(provider)
            if payload and payload.get("state") == CircuitState.OPEN.value:
                opened_at = float(payload.get("opened_at_epoch", 0.0))
                if opened_at + self.cooldown_seconds > now:
                    self._cache_open(provider)
                    self._set_status(
                        provider,
                        {"state": CircuitState.OPEN.value, "failures": int(payload.get("failures", 0))},
                    )
                    return
            failures = max(0, int(payload.get("failures", 0)) - 1) if payload else 0
            new_payload = {"state": CircuitState.CLOSED.value, "failures": failures, "updated_at_epoch": now}
            try:
                if revision is None:
                    try:
                        await _nats_kv_create(kv, key, _nats_json(new_payload))
                    except AttributeError:
                        await _nats_kv_put(kv, key, _nats_json(new_payload))
                else:
                    await _nats_kv_update(kv, key, _nats_json(new_payload), revision)
                self._clear_cache(provider)
                self._set_status(provider, {"state": CircuitState.CLOSED.value, "failures": failures})
                return
            except Exception as exc:
                if not _nats_wrong_revision(exc):
                    raise
        raise RuntimeError(f"NATS circuit breaker success CAS failed for {provider}")

    def status(self, provider: str) -> dict[str, Any]:
        with self._state_lock:
            status = self._last_status.get(provider)
            failures = self._local_failures.get(provider)
        if status is not None:
            return dict(status)
        return {
            "state": CircuitState.OPEN.value if self.cached_open(provider) else CircuitState.CLOSED.value,
            "failures": failures,
        }

    def close(self) -> None:
        self._loop.close()


class NatsCircuitBreakerPool:
    """Circuit breaker pool backed by NATS JetStream KV state."""

    def __init__(
        self,
        kv_or_js: Any | None,
        key_prefix: str = "cb.",
        failure_threshold: int = 5,
        cooldown_seconds: int = 300,
        *,
        bucket: str = _NATS_CB_BUCKET,
        settings: Any | None = None,
    ):
        self._breaker = NatsCircuitBreaker(
            kv_or_js,
            key_prefix,
            failure_threshold,
            cooldown_seconds,
            bucket=bucket,
            settings=settings,
        )
        self._providers: set[str] = set()
        self._providers_lock = threading.Lock()

    def _remember(self, provider: str) -> None:
        with self._providers_lock:
            self._providers.add(provider)

    async def is_allowed(self, provider: str) -> bool:
        self._remember(provider)
        return not await self._breaker.check_open(provider)

    async def record_success(self, provider: str) -> None:
        self._remember(provider)
        await self._breaker.record_success(provider)

    async def record_failure(self, provider: str) -> None:
        self._remember(provider)
        await self._breaker.record_failure(provider)

    def status(self) -> dict[str, dict[str, Any]]:
        with self._providers_lock:
            providers = sorted(self._providers)
        return {provider: self._breaker.status(provider) for provider in providers}

    def close(self) -> None:
        self._breaker.close()


_REDIS_CB_FAILURE_SCRIPT = """
local failures = redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], ARGV[2])
redis.call('HSET', KEYS[3], 'state', 'closed', 'failures', failures)
redis.call('EXPIRE', KEYS[3], ARGV[2])
if failures >= tonumber(ARGV[1]) then
  redis.call('SET', KEYS[2], 'open', 'EX', ARGV[2])
  redis.call('HSET', KEYS[3], 'state', 'open', 'failures', failures, 'opened_at', ARGV[3])
  redis.call('EXPIRE', KEYS[3], ARGV[2])
  return {1, failures}
end
return {0, failures}
"""

_REDIS_CB_SUCCESS_SCRIPT = """
if redis.call('GET', KEYS[2]) == 'open' then
  return 0
end
redis.call('DEL', KEYS[1])
redis.call('DEL', KEYS[2])
redis.call('DEL', KEYS[3])
return 1
"""

_REDIS_RATE_SCRIPT = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end
if count <= tonumber(ARGV[1]) then return 1 end
return 0
"""

_REDIS_CONCURRENCY_ACQUIRE_SCRIPT = """
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) then return 0 end
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[4])
redis.call('EXPIRE', KEYS[1], math.ceil(tonumber(ARGV[2]) - tonumber(ARGV[1])))
return 1
"""

_REDIS_CONCURRENCY_RENEW_SCRIPT = """
local score = redis.call('ZSCORE', KEYS[1], ARGV[3])
if not score or tonumber(score) <= tonumber(ARGV[1]) then
  redis.call('ZREM', KEYS[1], ARGV[3])
  return 0
end
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[3])
redis.call('EXPIRE', KEYS[1], math.ceil(tonumber(ARGV[2]) - tonumber(ARGV[1])))
return 1
"""


class _SharedInitialization:
    """Share one attempt on the owning loop and retry on demand after a cooldown."""

    def __init__(self, loop: _NatsLoopThread, factory: Any) -> None:
        self._loop = loop
        self._factory = factory
        self._retry_at: float | None = None
        self._future = loop.submit(self._initialize())

    async def _initialize(self) -> Any:
        result = None
        try:
            result = await self._factory()
            return result
        finally:
            if result is None:
                self._retry_at = time.monotonic() + 1.0

    async def get(self) -> Any:
        # All callers run on the owning loop. Replace the future before yielding.
        if self._future.done() and self._retry_at is not None and time.monotonic() >= self._retry_at:
            self._retry_at = None
            self._future = self._loop.submit(self._initialize())
        return await asyncio.shield(asyncio.wrap_future(self._future))


class _RedisPoolBase:
    """Own a Redis asyncio client on a dedicated loop for sync/async callers."""

    def __init__(self, storage_uri: str, *, redis_client: Any | None, allow_fallback: bool) -> None:
        self._storage_uri = storage_uri
        self._injected_client = redis_client
        self._allow_fallback = allow_fallback
        self._loop = _NatsLoopThread(name="mnemos-redis-resilience")
        self._client = _SharedInitialization(self._loop, self._connect)

    async def _connect(self) -> Any:
        if self._injected_client is not None:
            return self._injected_client
        import redis.asyncio as redis

        client = redis.from_url(self._storage_uri, decode_responses=True)
        try:
            await client.ping()
        except BaseException:
            await client.aclose()
            raise
        self._loop.add_connection(client)
        return client

    async def _run(self, coro_factory: Any) -> Any:
        async def operation() -> Any:
            client = await self._client.get()
            return await coro_factory(client)

        return await asyncio.wrap_future(self._loop.submit(operation()))

    def close(self) -> None:
        self._loop.close()


class RedisCircuitBreakerPool(_RedisPoolBase):
    """Atomic Redis circuit breaker shared by all API workers."""

    def __init__(
        self,
        storage_uri: str,
        key_prefix: str,
        *,
        failure_threshold: int = 5,
        cooldown_seconds: int = 300,
        redis_client: Any | None = None,
        allow_fallback: bool = False,
    ) -> None:
        super().__init__(storage_uri, redis_client=redis_client, allow_fallback=allow_fallback)
        self.key_prefix = key_prefix
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self._fallback = InProcessCircuitBreakerPool(failure_threshold, cooldown_seconds)
        self._providers: set[str] = set()
        self._last_status: dict[str, dict[str, Any]] = {}

    def _keys(self, provider: str) -> tuple[str, str, str]:
        digest = hashlib.sha256(provider.encode()).hexdigest()
        base = f"{self.key_prefix}{digest}"
        return f"{base}:failures", f"{base}:state", f"{base}:status"

    async def is_allowed(self, provider: str) -> bool:
        self._providers.add(provider)
        try:
            state = await self._run(lambda client: client.get(self._keys(provider)[1]))
            allowed = state != "open"
            self._last_status[provider] = {
                "state": CircuitState.CLOSED.value if allowed else CircuitState.OPEN.value,
                "failures": None,
            }
            return allowed
        except Exception as exc:
            logger.error("[CB] %s: Redis unavailable: %s", provider, exc, exc_info=True)
            return self._fallback.is_allowed(provider) if self._allow_fallback else False

    async def record_failure(self, provider: str) -> None:
        self._providers.add(provider)
        self._fallback.record_failure(provider)
        try:
            keys = self._keys(provider)
            result = await self._run(
                lambda client: client.eval(
                    _REDIS_CB_FAILURE_SCRIPT,
                    3,
                    *keys,
                    self.failure_threshold,
                    self.cooldown_seconds,
                    time.time(),
                )
            )
            opened, failures = int(result[0]), int(result[1])
            self._last_status[provider] = {
                "state": CircuitState.OPEN.value if opened else CircuitState.CLOSED.value,
                "failures": failures,
            }
        except Exception as exc:
            logger.error("[CB] %s: Redis failure record failed: %s", provider, exc, exc_info=True)

    async def record_success(self, provider: str) -> None:
        self._providers.add(provider)
        self._fallback.record_success(provider)
        try:
            closed = int(
                await self._run(lambda client: client.eval(_REDIS_CB_SUCCESS_SCRIPT, 3, *self._keys(provider)))
            )
            if closed:
                self._last_status[provider] = {"state": CircuitState.CLOSED.value, "failures": 0}
            else:
                self._last_status[provider] = {"state": CircuitState.OPEN.value, "failures": None}
        except Exception as exc:
            logger.error("[CB] %s: Redis success record failed: %s", provider, exc, exc_info=True)

    def status(self) -> dict[str, dict[str, Any]]:
        return {
            provider: self._last_status.get(provider, {"state": "unknown", "failures": None})
            for provider in self._providers
        }


class _RateStatus:
    """Count admissions by this pool over the last minute."""

    def __init__(self) -> None:
        self._timestamps: dict[str, collections.deque[float]] = defaultdict(collections.deque)
        self._lock = threading.Lock()

    @staticmethod
    def _expire(stamps: collections.deque[float], now: float) -> None:
        while stamps and stamps[0] <= now - 60:
            stamps.popleft()

    def record(self, provider: str, allowed: bool) -> bool:
        with self._lock:
            now = time.monotonic()
            stamps = self._timestamps[provider]
            self._expire(stamps, now)
            if allowed:
                stamps.append(now)
        return allowed

    def status(self) -> dict[str, int]:
        with self._lock:
            now = time.monotonic()
            for stamps in self._timestamps.values():
                self._expire(stamps, now)
            return {provider: len(stamps) for provider, stamps in self._timestamps.items()}


class RedisRateLimiterPool(_RedisPoolBase):
    """Atomic fixed-window Redis provider rate limiter."""

    def __init__(
        self,
        storage_uri: str,
        key_prefix: str,
        *,
        overrides: dict[str, int] | None = None,
        redis_client: Any | None = None,
        allow_fallback: bool = False,
    ) -> None:
        super().__init__(storage_uri, redis_client=redis_client, allow_fallback=allow_fallback)
        self.key_prefix = key_prefix
        self._overrides = overrides or {}
        self._fallback = InProcessRateLimiterPool(self._overrides)
        self._status = _RateStatus()

    def _limit(self, provider: str) -> int:
        return self._overrides.get(provider, _PROVIDER_RPM.get(provider, _DEFAULT_RPM))

    async def is_allowed(self, provider: str) -> bool:
        window = int(time.time() // 60)
        key = f"{self.key_prefix}{provider}:{window}"
        try:
            result = await self._run(lambda client: client.eval(_REDIS_RATE_SCRIPT, 1, key, self._limit(provider), 60))
            allowed = bool(int(result))
        except Exception as exc:
            logger.error("[RL] %s: Redis unavailable: %s", provider, exc, exc_info=True)
            allowed = self._fallback.is_allowed(provider) if self._allow_fallback else False
        return self._status.record(provider, allowed)

    acquire = is_allowed

    def status(self) -> dict[str, int]:
        return self._status.status()


class RedisConcurrencyLimiterPool(_RedisPoolBase):
    """Redis sorted-set reservation ledger with atomic expiring leases."""

    def __init__(
        self,
        storage_uri: str,
        key_prefix: str,
        *,
        overrides: dict[str, int] | None = None,
        lease_seconds: int = 300,
        redis_client: Any | None = None,
        allow_fallback: bool = False,
    ) -> None:
        super().__init__(storage_uri, redis_client=redis_client, allow_fallback=allow_fallback)
        self.key_prefix = key_prefix
        self._overrides = overrides or {}
        self._lease_seconds = lease_seconds
        self._fallback = InProcessConcurrencyLimiterPool(self._overrides)
        self._tokens: dict[str, list[str]] = defaultdict(list)
        self._reserved: collections.Counter[str] = collections.Counter()
        self._heartbeats: dict[str, asyncio.Task[None]] = {}

    async def _acquire_token(self, provider: str) -> str | None:
        """Acquire and return the exact reservation owned by this caller."""
        token = uuid.uuid4().hex
        now = time.time()
        result = await self._run(
            lambda client: client.eval(
                _REDIS_CONCURRENCY_ACQUIRE_SCRIPT,
                1,
                f"{self.key_prefix}{provider}",
                now,
                now + self._lease_seconds,
                self._limit(provider),
                token,
            )
        )
        return token if int(result) else None

    async def _renew_token(self, provider: str, token: str) -> bool:
        now = time.time()
        renewed = await self._run(
            lambda client: client.eval(
                _REDIS_CONCURRENCY_RENEW_SCRIPT,
                1,
                f"{self.key_prefix}{provider}",
                now,
                now + self._lease_seconds,
                token,
            )
        )
        return bool(int(renewed))

    async def _heartbeat(self, provider: str, token: str) -> None:
        interval = max(0.1, self._lease_seconds / 3)
        try:
            while True:
                await asyncio.sleep(interval)
                if not await self._renew_token(provider, token):
                    logger.error("[CONC] %s: Redis reservation lease was lost", provider)
                    return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("[CONC] %s: Redis reservation renewal failed: %s", provider, exc, exc_info=True)

    def _limit(self, provider: str) -> int:
        return self._overrides.get(provider, _PROVIDER_SLOTS.get(provider, _DEFAULT_SLOTS))

    async def acquire(self, provider: str) -> bool:
        try:
            token = await self._acquire_token(provider)
            if token is None:
                return False
            self._tokens[provider].append(token)
            self._heartbeats[token] = asyncio.create_task(self._heartbeat(provider, token))
            return True
        except Exception as exc:
            logger.error("[CONC] %s: Redis unavailable: %s", provider, exc, exc_info=True)
            if not self._allow_fallback:
                return False
            if await self._fallback.acquire(provider):
                self._tokens[provider].append("local:" + uuid.uuid4().hex)
                return True
            return False

    async def release(self, provider: str) -> None:
        if not self._tokens.get(provider):
            return
        token = self._tokens[provider].pop()
        if token.startswith("local:"):
            self._fallback.release(provider)
            return
        heartbeat = self._heartbeats.pop(token, None)
        if heartbeat is not None:
            heartbeat.cancel()
            try:
                await heartbeat
            except asyncio.CancelledError:
                pass
        try:
            await self._run(lambda client: client.zrem(f"{self.key_prefix}{provider}", token))
        except Exception as exc:
            logger.error(
                "[CONC] %s: Redis release failed; lease will expire: %s",
                provider,
                exc,
                exc_info=True,
            )

    def is_available(self, provider: str) -> bool:
        return True

    @asynccontextmanager
    async def reserve(self, provider: str):
        token: str | None = None
        local = False
        heartbeat: asyncio.Task[None] | None = None
        try:
            token = await self._acquire_token(provider)
        except Exception as exc:
            logger.error("[CONC] %s: Redis unavailable: %s", provider, exc, exc_info=True)
            if self._allow_fallback and await self._fallback.acquire(provider):
                local = True
                token = "local:" + uuid.uuid4().hex
        acquired = token is not None
        if token is not None:
            self._reserved[provider] += 1
            if not local:
                heartbeat = asyncio.create_task(self._heartbeat(provider, token))
                self._heartbeats[token] = heartbeat
        try:
            yield acquired
        finally:
            if heartbeat is not None:
                heartbeat.cancel()
                try:
                    await heartbeat
                except asyncio.CancelledError:
                    pass
                self._heartbeats.pop(token, None)
            if token is not None:
                self._reserved[provider] -= 1
                if local:
                    self._fallback.release(provider)
                else:
                    try:
                        await self._run(lambda client: client.zrem(f"{self.key_prefix}{provider}", token))
                    except Exception as exc:
                        logger.error(
                            "[CONC] %s: Redis release failed; lease will expire: %s",
                            provider,
                            exc,
                            exc_info=True,
                        )

    def status(self) -> dict[str, dict[str, int]]:
        return {
            provider: {
                "in_flight": len(self._tokens.get(provider, ())) + self._reserved[provider],
                "max": self._limit(provider),
            }
            for provider in self._tokens.keys() | self._reserved.keys()
        }


class InProcessRateLimiter:
    """Sliding-window rate limiter for a single provider in one process."""

    def __init__(self, provider: str, rpm: int):
        self.provider = provider
        self.rpm = rpm
        self._window = 60.0
        # Stamps are appended in monotonic order, so the expired ones are
        # always a prefix: drop them with a cursor/compact instead of
        # rebuilding the whole list on every call.
        self._timestamps: collections.deque[float] = collections.deque()
        self._expired = 0  # leading stamps known to be past the cutoff
        self._lock = threading.Lock()

    def _drop_expired(self, cutoff: float) -> None:
        stamps = self._timestamps
        expired = self._expired
        while expired < len(stamps) and stamps[expired] <= cutoff:
            expired += 1
        if expired and expired * 2 >= len(stamps):
            for _ in range(expired):
                stamps.popleft()
            expired = 0
        self._expired = expired

    def is_allowed(self) -> bool:
        with self._lock:
            now = time.monotonic()
            self._drop_expired(now - self._window)
            if len(self._timestamps) - self._expired >= self.rpm:
                logger.warning("[RL] %s: rate limit reached (%d rpm)", self.provider, self.rpm)
                return False
            self._timestamps.append(now)
            return True

    def current_rpm(self) -> int:
        with self._lock:
            self._drop_expired(time.monotonic() - self._window)
            return len(self._timestamps) - self._expired


class InProcessRateLimiterPool:
    """Pool of in-process rate limiters, one per provider."""

    def __init__(self, overrides: dict[str, int] | None = None):
        limits = {**_PROVIDER_RPM, **(overrides or {})}
        self._limiters: dict[str, InProcessRateLimiter] = {
            provider: InProcessRateLimiter(provider, rpm) for provider, rpm in limits.items()
        }

    def _get(self, provider: str) -> InProcessRateLimiter:
        if provider not in self._limiters:
            self._limiters[provider] = InProcessRateLimiter(provider, _DEFAULT_RPM)
        return self._limiters[provider]

    def is_allowed(self, provider: str) -> bool:
        return self._get(provider).is_allowed()

    def status(self) -> dict[str, int]:
        return {provider: limiter.current_rpm() for provider, limiter in self._limiters.items()}


# NATS rate-limiter constants
_NATS_RATE_LIMITER_BUCKET = "MNEMOS_GRAEAE_RATE_LIMIT"
_NATS_RATE_LIMITER_PREFIX = "rl."
_NATS_RATE_LIMITER_RETRIES = 8
_NATS_RATE_LIMITER_WINDOW_SECONDS = 60.0


_NATS_VIS_EPOCH_BUCKET = "mnemos_vis_epoch"
_VIS_EPOCH_KEY = "vis:epoch"

# How coarse the degraded epoch is when the shared store is unreachable.
# Bounds how long a stale entry can survive; see NatsVisibilityEpoch.
_VIS_EPOCH_DEGRADED_BUCKET_SECS = 5


class VisibilityEpochBumpFailed(RuntimeError):
    """Raised when a visibility-narrowing mutation could not advance the epoch.

    Callers must treat this as "the cache may still serve pre-revocation
    results" -- it is a security-relevant failure, not a cache miss.
    """


class NatsVisibilityEpoch:
    """Monotonic visibility/ACL epoch shared across workers, backed by NATS KV.

    Every visibility-narrowing mutation (delete, archive, permission tighten,
    ACL revoke) bumps this counter, and search-cache keys embed the value read
    at request start. An in-flight write that lands after a bump is stored under
    the old epoch -- orphaned, never read -- which is what closes the
    write-after-invalidate window.

    Replaces a Redis INCR. Redis gives an atomic counter for free; JetStream KV
    does not, so the bump is a compare-and-swap retry loop against the entry
    revision, the same shape the other NATS primitives here use.

    DEGRADATION IS NOT `return 0`. The counter is a revocation-freshness
    control: if it stops moving, narrowed permissions keep being served from
    cache for the full TTL (300s) and the bug this exists to fix is silently
    back. A fixed fallback fails OPEN, which is the wrong direction for a
    security control.

    So when the shared store is unreachable we fall back to a coarse time
    bucket. Cache keys then rotate every few seconds regardless of any bump,
    which costs some hit rate and bounds staleness at
    ``_VIS_EPOCH_DEGRADED_BUCKET_SECS`` instead of the TTL. Degraded mode is
    strictly worse for performance and strictly safer for correctness, which is
    the correct trade for this particular counter.
    """

    def __init__(
        self,
        kv_or_js: Any | None,
        *,
        bucket: str = _NATS_VIS_EPOCH_BUCKET,
        settings: Any | None = None,
    ):
        self.bucket = bucket
        self._settings = settings
        self._loop = _NatsLoopThread(name="mnemos-nats-epoch")
        self._kv_future = self._loop.submit(self._ensure_kv(kv_or_js))
        # High-water mark across BOTH substrates, so neither a degraded->live
        # transition nor a live->degraded one can move the epoch backward.
        self._floor = 0
        self._floor_lock = threading.Lock()

    def _degraded(self) -> int:
        # Derived from the clock so every worker agrees without coordinating.
        #
        # OFFSET so a degraded value can never collide with, or fall below, a
        # persisted counter. Without this, recovery moves the epoch BACKWARD:
        # degraded returns ~3.5e8 (a time bucket) while the persisted counter is
        # a small integer, so the first successful read after NATS returns hands
        # out a LOWER epoch than callers already saw -- and cache entries written
        # under the higher degraded epoch become readable again. Monotonicity is
        # the whole contract of this counter.
        bucket = int(time.time()) // _VIS_EPOCH_DEGRADED_BUCKET_SECS
        with self._floor_lock:
            self._floor = max(self._floor, bucket)
            return self._floor

    def _observe(self, value: int) -> int:
        """Record a persisted epoch and return a never-decreasing view of it.

        A persisted counter that is lower than a degraded value already handed
        out would otherwise un-orphan cache entries written during the outage.
        """
        with self._floor_lock:
            self._floor = max(self._floor, value)
            return self._floor

    async def _kv(self) -> Any | None:
        try:
            return await asyncio.wrap_future(self._kv_future)
        except Exception:
            return None

    async def _ensure_kv(self, source: Any | None) -> Any | None:
        if source is None:
            source = await self._connect_jetstream()
        if source is None:
            return None
        try:
            return await _nats_maybe_await(source.key_value(self.bucket))
        except Exception:
            pass
        try:
            return await _nats_maybe_await(source.create_key_value(bucket=self.bucket, history=1))
        except Exception:
            pass
        try:
            return await _nats_maybe_await(source.key_value(self.bucket))
        except Exception:
            return None

    async def _connect_jetstream(self) -> Any | None:
        if not _nats_configured(self._settings):
            return None
        try:
            import nats  # noqa: PLC0415

            url = getattr(getattr(self._settings, "nats", None), "url", None)
            conn = await nats.connect(url) if url else await nats.connect()
            return conn.jetstream()
        except Exception:
            return None

    def observed_epoch(self) -> int:
        """High-water epoch this process has seen, with no I/O.

        Synchronous by design: the epoch is already published after every
        bump, and this is the value a cheap cache key embeds. Never reads
        the shared store, so it cannot block or fail.
        """
        with self._floor_lock:
            return self._floor

    async def current(self) -> int:
        """Read the epoch without bumping it."""
        kv = await self._kv()
        if kv is None:
            return self._degraded()
        try:
            entry = await _nats_maybe_await(kv.get(_VIS_EPOCH_KEY))
            return self._observe(int(json.loads(_nats_entry_value(entry).decode("utf-8"))["epoch"]))
        except Exception as exc:
            if _nats_missing_key(exc):
                return 0
            return self._degraded()

    async def bump(self, *, attempts: int = 8) -> int:
        """Increment the epoch and return the new value.

        CAS-with-retry: read entry + revision, write back only if the revision
        still matches. A concurrent bump loses the race and retries, so two
        workers revoking at once cannot both write the same new value.
        """
        kv = await self._kv()
        if kv is None:
            return self._degraded()
        try:
            start_epoch = await self.current()
        except Exception:
            start_epoch = -1
        for _ in range(attempts):
            try:
                entry = await _nats_maybe_await(kv.get(_VIS_EPOCH_KEY))
            except Exception as exc:
                if not _nats_missing_key(exc):
                    return self._degraded()
                try:
                    await _nats_kv_create(kv, _VIS_EPOCH_KEY, _nats_json({"epoch": 1}))
                    return self._observe(1)
                except Exception:
                    continue  # lost the create race; re-read and CAS
            revision = _nats_entry_revision(entry)
            try:
                nxt = int(json.loads(_nats_entry_value(entry).decode("utf-8"))["epoch"]) + 1
            except Exception:
                nxt = 1
            if revision is None:
                try:
                    await _nats_kv_put(kv, _VIS_EPOCH_KEY, _nats_json({"epoch": nxt}))
                    return nxt
                except Exception:
                    return self._degraded()
            try:
                await _nats_kv_update(kv, _VIS_EPOCH_KEY, _nats_json({"epoch": nxt}), revision)
                return self._observe(nxt)
            except Exception as exc:
                if _nats_wrong_revision(exc):
                    continue
                return self._degraded()
        # Retry budget exhausted while KV is otherwise HEALTHY. This is the
        # dangerous case, and returning a degraded value silently was wrong:
        # the caller discards the return, later reads call current() which
        # succeeds against the still-healthy store, and they get the OLD
        # persisted epoch -- so a stale search result written before the
        # revocation stays readable. That is the exact TOCTOU bug this class
        # exists to close, reappearing under contention.
        #
        # Re-read and only accept advancement. If the epoch moved (a competing
        # bump won the race), the invalidation we wanted has effectively
        # happened and we can return it. If it did NOT move, we could not
        # invalidate, and the caller must not be told everything is fine.
        try:
            observed = await self.current()
        except Exception:
            observed = None
        if observed is not None and observed > start_epoch:
            return observed
        raise VisibilityEpochBumpFailed(
            "could not advance the visibility epoch after "
            f"{attempts} attempts; caches may still serve pre-revocation results"
        )


class NatsRateLimiter:
    """Sliding-window rate limiter backed by NATS JetStream KV.

    JetStream KV has no sorted-set equivalent to Redis' range pruning, so each
    provider stores a JSON timestamp log in one KV value. Every CAS mutation
    drops timestamps outside the rolling minute before admitting a request.
    Only admitted requests are stored, which bounds the value to the configured
    RPM while preserving exact sliding-window semantics.

    When NATS KV is unavailable, use a bounded per-process limiter if
    fallback is enabled. Otherwise deny admission.
    """

    def __init__(
        self,
        kv_or_js: Any | None,
        key_prefix: str,
        rpm: int,
        *,
        bucket: str = _NATS_RATE_LIMITER_BUCKET,
        settings: Any | None = None,
        allow_fallback: bool = True,
    ):
        self.key_prefix = key_prefix
        self.rpm = rpm
        self.bucket = bucket
        self._settings = settings
        self._allow_fallback = allow_fallback
        self._loop = _NatsLoopThread(name="mnemos-nats-rl")
        self._source = kv_or_js
        self._initialization = _SharedInitialization(self._loop, self._ensure_kv)
        self._status = _RateStatus()
        self._lock = threading.Lock()
        self._local_fallback = InProcessRateLimiterPool(overrides={})

    async def _ensure_kv(self) -> Any | None:
        if self._source is None:
            self._source = await self._connect_jetstream()
        source = self._source
        if source is None:
            return None
        if all(hasattr(source, name) for name in ("get", "put")):
            return source
        try:
            return await _nats_maybe_await(source.key_value(self.bucket))
        except Exception as exc:
            if not _nats_missing_key(exc):
                logger.debug("NATS KV lookup for %s failed; attempting create: %s", self.bucket, exc)
        try:
            from nats.js.api import KeyValueConfig  # type: ignore[import-not-found]

            return await _nats_maybe_await(
                source.create_key_value(config=KeyValueConfig(bucket=self.bucket, history=1, ttl=120))
            )
        except ImportError:
            return await _nats_maybe_await(source.create_key_value(bucket=self.bucket, ttl=120))
        except TypeError:
            return await _nats_maybe_await(source.create_key_value(self.bucket))
        except Exception as exc:
            if _nats_missing_key(exc):
                raise
            return await _nats_maybe_await(source.key_value(self.bucket))

    async def _connect_jetstream(self) -> Any | None:
        if self._settings is not None:
            settings = self._settings
        else:
            from mnemos.core.config import get_settings

            settings = get_settings()
        nats_settings = getattr(settings, "nats", None)
        url = getattr(nats_settings, "url", None)
        if not url:
            return None
        try:
            import nats  # type: ignore[import-not-found]
        except ImportError:
            logger.warning("nats-py not installed; NATS rate-limiter backend unavailable")
            return None
        try:
            kwargs: dict[str, Any] = {"servers": [url]}
            token = getattr(nats_settings, "token", None)
            if token:
                kwargs["token"] = token
            nc = await nats.connect(**kwargs)
            self._loop.add_connection(nc)
            return nc.jetstream()
        except Exception as exc:
            logger.warning("NATS rate-limiter backend connect failed: %s", exc)
            return None

    async def _kv(self) -> Any | None:
        try:
            return await self._initialization.get()
        except Exception:
            return None

    def _key(self, provider: str) -> str:
        return f"{self.key_prefix}{provider}"

    async def _run_bounded(self, coro: Any, fallback: Any = None) -> Any:
        future = self._loop.submit(coro)
        try:
            return await asyncio.wait_for(asyncio.wrap_future(future), timeout=_NATS_SYNC_TIMEOUT_SECONDS)
        except (TimeoutError, asyncio.TimeoutError):
            future.cancel()
            logger.warning("NATS rate-limiter operation timed out")
            return fallback

    def _fallback_allowed(self, provider: str, rpm: int) -> bool:
        with self._lock:
            fallback = self._local_fallback._get(provider)
            if fallback.rpm != rpm:
                fallback = InProcessRateLimiter(provider, rpm)
                self._local_fallback._limiters[provider] = fallback
            return fallback.is_allowed()

    async def acquire(self, provider: str) -> bool:
        return await self._acquire_for_limit(provider, self.rpm)

    async def _acquire_for_limit(self, provider: str, rpm: int) -> bool:
        try:
            result = await self._run_bounded(self._acquire_shared(provider, rpm), fallback=None)
        except Exception as exc:
            logger.warning("[RL] %s: NATS operation failed: %s", provider, exc)
            result = None
        if result is None:
            result = self._allow_fallback and self._fallback_allowed(provider, rpm)
        return self._status.record(provider, bool(result))

    async def _acquire_shared(self, provider: str, rpm: int) -> bool | None:
        kv = await self._kv()
        if kv is None:
            return None
        return await self._acquire_with_retry(kv, self._key(provider), provider, rpm)

    async def _acquire_with_retry(self, kv: Any, key: str, provider: str, rpm: int | None = None) -> bool:
        effective_rpm = self.rpm if rpm is None else rpm
        for _attempt in range(_NATS_RATE_LIMITER_RETRIES):
            try:
                entry = await _nats_maybe_await(kv.get(key))
            except Exception as exc:
                if not _nats_missing_key(exc):
                    raise
                entry = None

            now = time.time()
            cutoff = now - _NATS_RATE_LIMITER_WINDOW_SECONDS
            if entry is None:
                timestamps: list[float] = []
                changed = False
                revision = None
            else:
                payload = json.loads(_nats_entry_value(entry).decode("utf-8"))
                revision = _nats_entry_revision(entry)
                raw_timestamps = payload.get("timestamps", [])
                if not isinstance(raw_timestamps, list):
                    raise ValueError("NATS rate-limiter timestamps must be a list")
                timestamps = [float(timestamp) for timestamp in raw_timestamps if float(timestamp) > cutoff]
                changed = len(timestamps) != len(raw_timestamps)

            allowed = len(timestamps) < effective_rpm
            if allowed:
                timestamps.append(now)
                changed = True
            elif not changed:
                logger.warning("[RL] %s: NATS rate limit reached (%d rpm)", provider, effective_rpm)
                return False

            new_payload = {"timestamps": timestamps}

            try:
                if revision is None:
                    try:
                        await _nats_kv_create(kv, key, _nats_json(new_payload))
                    except AttributeError:
                        await _nats_kv_put(kv, key, _nats_json(new_payload))
                else:
                    await _nats_kv_update(kv, key, _nats_json(new_payload), revision)
            except Exception as exc:
                if not _nats_wrong_revision(exc):
                    raise
                continue
            if not allowed:
                logger.warning("[RL] %s: NATS rate limit reached (%d rpm)", provider, effective_rpm)
            return allowed
        logger.warning("[RL] %s: CAS retries exhausted; denying request", provider)
        return False

    def status(self) -> dict[str, int]:
        return self._status.status()

    def close(self) -> None:
        self._loop.close()


class NatsRateLimiterPool:
    """Rate limiter pool backed by NATS JetStream KV state.

    Shares a single NatsRateLimiter instance so that all pool methods
    atomically read/write the same KV key.
    """

    def __init__(
        self,
        kv_or_js: Any | None,
        key_prefix: str = _NATS_RATE_LIMITER_PREFIX,
        overrides: dict[str, int] | None = None,
        *,
        bucket: str = _NATS_RATE_LIMITER_BUCKET,
        settings: Any | None = None,
        allow_fallback: bool = True,
    ):
        self._limiter = NatsRateLimiter(
            kv_or_js,
            key_prefix,
            _DEFAULT_RPM,
            bucket=bucket,
            settings=settings,
            allow_fallback=allow_fallback,
        )
        self._providers: set[str] = set()
        self._providers_lock = threading.Lock()
        self._overrides = overrides or {}
        self._fallback = InProcessRateLimiterPool(overrides=self._overrides)

    def _remember(self, provider: str) -> None:
        with self._providers_lock:
            self._providers.add(provider)

    async def is_allowed(self, provider: str) -> bool:
        self._remember(provider)
        return await self._limiter._acquire_for_limit(provider, self._get_rpm(provider))

    def _get_rpm(self, provider: str) -> int:
        return self._overrides.get(provider, _PROVIDER_RPM.get(provider, _DEFAULT_RPM))

    async def acquire(self, provider: str) -> bool:
        return await self.is_allowed(provider)

    def status(self) -> dict[str, int]:
        return self._limiter.status()

    def close(self) -> None:
        self._limiter.close()


class InProcessProviderConcurrencyLimiter:
    """asyncio.Semaphore-backed slot limiter for one provider."""

    def __init__(self, provider: str, max_concurrent: int):
        self.provider = provider
        self.max_concurrent = max_concurrent
        self._sem = asyncio.Semaphore(max_concurrent)
        self._in_flight = 0

    def is_available(self) -> bool:
        return self._sem._value > 0  # type: ignore[attr-defined]

    async def acquire(self) -> bool:
        if self.is_available():
            await self._sem.acquire()
            self._in_flight += 1
            return True
        logger.info("[CONC] %s: all %d slots occupied; skipping", self.provider, self.max_concurrent)
        return False

    def release(self) -> None:
        self._sem.release()
        self._in_flight = max(0, self._in_flight - 1)

    def status(self) -> dict[str, int]:
        return {"in_flight": self._in_flight, "max": self.max_concurrent}


class InProcessConcurrencyLimiterPool:
    """Pool of in-process concurrency limiters, one per provider."""

    def __init__(self, overrides: dict[str, int] | None = None):
        slots = {**_PROVIDER_SLOTS, **(overrides or {})}
        self._limiters: dict[str, InProcessProviderConcurrencyLimiter] = {
            provider: InProcessProviderConcurrencyLimiter(provider, max_concurrent)
            for provider, max_concurrent in slots.items()
        }

    def _get(self, provider: str) -> InProcessProviderConcurrencyLimiter:
        if provider not in self._limiters:
            self._limiters[provider] = InProcessProviderConcurrencyLimiter(provider, _DEFAULT_SLOTS)
        return self._limiters[provider]

    def is_available(self, provider: str) -> bool:
        return self._get(provider).is_available()

    async def acquire(self, provider: str) -> bool:
        return await self._get(provider).acquire()

    def release(self, provider: str) -> None:
        self._get(provider).release()

    @asynccontextmanager
    async def reserve(self, provider: str):
        acquired = await self.acquire(provider)
        try:
            yield acquired
        finally:
            if acquired:
                self.release(provider)

    def status(self) -> dict[str, dict[str, int]]:
        return {provider: limiter.status() for provider, limiter in self._limiters.items()}


# NATS concurrency-limiter constants
_NATS_CONCURRENCY_LIMITER_BUCKET = "MNEMOS_GRAEAE_CONCURRENCY"
_NATS_CONCURRENCY_LIMITER_PREFIX = "conc."
_NATS_CONCURRENCY_LIMITER_RETRIES = 8


# NATS concurrency slot lease. The KV bucket carries a TTL so a worker that
# dies mid-call cannot pin a slot forever. A live caller therefore has to renew
# its record from a heartbeat well inside that TTL -- otherwise the record
# expires under a still-running call, the capacity is silently handed back, and
# the limiter over-admits. The interval must stay comfortably below the TTL.
_NATS_CONCURRENCY_LEASE_TTL_SECONDS = 300
_NATS_CONCURRENCY_HEARTBEAT_SECONDS = 30.0
_NATS_BACKEND_UNAVAILABLE = object()


class NatsConcurrencyLimiter:
    """Lease-based concurrency limiter backed by NATS JetStream KV.

    A provider's single JSON value contains exact ``token -> expires_at``
    leases. CAS serializes pruning, acquisition, renewal, and release. The
    ledger is bounded by the provider's concurrency limit and, unlike an
    aggregate counter whose bucket TTL is refreshed by any live caller, a dead
    caller's individual lease expires even while peer leases are renewed.

    When NATS KV is unavailable, use bounded per-process capacity if
    fallback is enabled. Otherwise deny admission.
    """

    def __init__(
        self,
        kv_or_js: Any | None,
        key_prefix: str,
        max_concurrent: int,
        *,
        lease_seconds: int = _NATS_CONCURRENCY_LEASE_TTL_SECONDS,
        bucket: str = _NATS_CONCURRENCY_LIMITER_BUCKET,
        settings: Any | None = None,
        allow_fallback: bool = True,
    ):
        self.key_prefix = key_prefix
        self.max_concurrent = max_concurrent
        self.lease_seconds = max(1, int(lease_seconds))
        self._heartbeat_seconds = max(0.1, self.lease_seconds / 3)
        self.bucket = bucket
        self._settings = settings
        self._allow_fallback = allow_fallback
        self._loop = _NatsLoopThread(name="mnemos-nats-conc")
        self._source = kv_or_js
        self._initialization = _SharedInitialization(self._loop, self._ensure_kv)
        self._lock = threading.Lock()
        self._in_flight: dict[str, int] = defaultdict(int)
        self._local_tokens: set[str] = set()
        self._local_in_flight: dict[str, int] = defaultdict(int)
        # token -> heartbeat future renewing that token's slot-record TTL.
        self._heartbeats: dict[str, Any] = {}
        self._token_limits: dict[str, tuple[str, int]] = {}

    async def _ensure_kv(self) -> Any | None:
        if self._source is None:
            self._source = await self._connect_jetstream()
        source = self._source
        if source is None:
            return None
        if all(hasattr(source, name) for name in ("get", "put")):
            return source
        try:
            return await _nats_maybe_await(source.key_value(self.bucket))
        except Exception as exc:
            if not _nats_missing_key(exc):
                logger.debug("NATS KV lookup for %s failed; attempting create: %s", self.bucket, exc)
        try:
            from nats.js.api import KeyValueConfig  # type: ignore[import-not-found]

            return await _nats_maybe_await(
                source.create_key_value(config=KeyValueConfig(bucket=self.bucket, history=1, ttl=self.lease_seconds))
            )
        except ImportError:
            return await _nats_maybe_await(source.create_key_value(bucket=self.bucket, ttl=self.lease_seconds))
        except TypeError:
            return await _nats_maybe_await(source.create_key_value(self.bucket))
        except Exception as exc:
            if _nats_missing_key(exc):
                raise
            return await _nats_maybe_await(source.key_value(self.bucket))

    async def _connect_jetstream(self) -> Any | None:
        if self._settings is not None:
            settings = self._settings
        else:
            from mnemos.core.config import get_settings

            settings = get_settings()
        nats_settings = getattr(settings, "nats", None)
        url = getattr(nats_settings, "url", None)
        if not url:
            return None
        try:
            import nats  # type: ignore[import-not-found]
        except ImportError:
            logger.warning("nats-py not installed; NATS concurrency-limiter backend unavailable")
            return None
        try:
            kwargs: dict[str, Any] = {"servers": [url]}
            token = getattr(nats_settings, "token", None)
            if token:
                kwargs["token"] = token
            nc = await nats.connect(**kwargs)
            self._loop.add_connection(nc)
            return nc.jetstream()
        except Exception as exc:
            logger.warning("NATS concurrency-limiter backend connect failed: %s", exc)
            return None

    async def _kv(self) -> Any | None:
        try:
            return await self._initialization.get()
        except Exception:
            return None

    def _key(self, provider: str) -> str:
        return f"{self.key_prefix}{provider}"

    async def _run_bounded(self, coro: Any, fallback: Any = _NATS_BACKEND_UNAVAILABLE) -> Any:
        future = self._loop.submit(coro)
        try:
            return await asyncio.wait_for(asyncio.wrap_future(future), timeout=_NATS_SYNC_TIMEOUT_SECONDS)
        except (TimeoutError, asyncio.TimeoutError):
            future.cancel()
            logger.warning("NATS concurrency-limiter operation timed out")
            return fallback

    def _active_leases(self, payload: dict[str, Any], now: float, max_concurrent: int) -> dict[str, float]:
        raw_leases = payload.get("leases")
        if isinstance(raw_leases, dict):
            return {
                str(token): float(expires_at) for token, expires_at in raw_leases.items() if float(expires_at) > now
            }

        # Compatibility with the earlier aggregate-counter prototype. Preserve
        # its occupied slots conservatively until one lease interval elapses;
        # the next CAS write upgrades the record to the exact-token format.
        available = max(0, min(max_concurrent, int(payload.get("available", max_concurrent))))
        occupied = max_concurrent - available
        expires_at = now + self.lease_seconds
        return {f"legacy:{index}": expires_at for index in range(occupied)}

    async def _read_leases(
        self,
        kv: Any,
        key: str,
        max_concurrent: int,
    ) -> tuple[dict[str, float], int | None, bool]:
        try:
            entry = await _nats_maybe_await(kv.get(key))
        except Exception as exc:
            if _nats_missing_key(exc):
                return {}, None, False
            raise
        payload = json.loads(_nats_entry_value(entry).decode("utf-8"))
        raw_leases = payload.get("leases")
        leases = self._active_leases(payload, time.time(), max_concurrent)
        changed = not isinstance(raw_leases, dict) or len(leases) != len(raw_leases)
        return leases, _nats_entry_revision(entry), changed

    async def acquire(self, provider: str, max_concurrent: int | None = None) -> str | None:
        effective_max = self.max_concurrent if max_concurrent is None else max_concurrent
        token = uuid.uuid4().hex
        try:
            result = await self._run_bounded(self._acquire_shared(provider, token, effective_max))
        except Exception as exc:
            logger.warning("[CONC] %s: NATS operation failed: %s", provider, exc)
            result = _NATS_BACKEND_UNAVAILABLE

        if result is _NATS_BACKEND_UNAVAILABLE:
            if not self._allow_fallback:
                return None
            with self._lock:
                if self._local_in_flight[provider] >= effective_max:
                    logger.info(
                        "[CONC] %s: all %d local fallback slots occupied; skipping",
                        provider,
                        effective_max,
                    )
                    return None
                self._local_in_flight[provider] += 1
                self._local_tokens.add(token)
                self._in_flight[provider] += 1
            return token

        if result is None:
            return None
        with self._lock:
            self._in_flight[provider] += 1
        try:
            self._start_heartbeat(provider, token, effective_max)
        except Exception as exc:
            logger.warning("[CONC] %s: NATS heartbeat start failed: %s", provider, exc)
            with self._lock:
                self._in_flight[provider] = max(0, self._in_flight.get(provider, 0) - 1)
            try:
                await self._run_bounded(
                    self._release_shared(provider, token, effective_max),
                    fallback=None,
                )
            except Exception:
                logger.error(
                    "[CONC] %s: release after failed heartbeat start failed; lease will expire",
                    provider,
                    exc_info=True,
                )
            return None
        return token

    async def _acquire_shared(self, provider: str, token: str, max_concurrent: int) -> str | None | object:
        kv = await self._kv()
        if kv is None:
            return _NATS_BACKEND_UNAVAILABLE
        key = self._key(provider)
        for _attempt in range(_NATS_CONCURRENCY_LIMITER_RETRIES):
            leases, revision, changed = await self._read_leases(kv, key, max_concurrent)
            if len(leases) >= max_concurrent and not changed:
                logger.info(
                    "[CONC] %s: all %d NATS slots occupied; skipping",
                    provider,
                    max_concurrent,
                )
                return None

            allowed = len(leases) < max_concurrent
            if allowed:
                leases[token] = time.time() + self.lease_seconds
            new_payload = {"leases": leases}
            try:
                if revision is None:
                    try:
                        await _nats_kv_create(kv, key, _nats_json(new_payload))
                    except AttributeError:
                        await _nats_kv_put(kv, key, _nats_json(new_payload))
                else:
                    await _nats_kv_update(kv, key, _nats_json(new_payload), revision)
                if not allowed:
                    logger.info(
                        "[CONC] %s: all %d NATS slots occupied; skipping",
                        provider,
                        max_concurrent,
                    )
                    return None
                return token
            except Exception as exc:
                if not _nats_wrong_revision(exc):
                    raise
                continue
        logger.warning("[CONC] %s: CAS retries exhausted; denying request", provider)
        return None

    async def _refresh_slot_record(
        self,
        provider: str,
        token: str | None = None,
        max_concurrent: int | None = None,
    ) -> bool:
        """Renew one exact lease, or all locally held leases for ``provider``."""
        if token is None:
            with self._lock:
                owned = [
                    (owned_token, limit)
                    for owned_token, (owned_provider, limit) in self._token_limits.items()
                    if owned_provider == provider
                ]
            results = [await self._refresh_slot_record(provider, owned_token, limit) for owned_token, limit in owned]
            return all(results)

        effective_max = self.max_concurrent if max_concurrent is None else max_concurrent
        kv = await self._kv()
        if kv is None:
            raise RuntimeError("NATS concurrency-limiter KV became unavailable")
        key = self._key(provider)
        for _attempt in range(_NATS_CONCURRENCY_LIMITER_RETRIES):
            leases, revision, _changed = await self._read_leases(kv, key, effective_max)
            if token not in leases:
                logger.error("[CONC] %s: NATS reservation lease was lost", provider)
                return False
            now = time.time()
            leases[token] = now + self.lease_seconds
            try:
                await _nats_kv_update(kv, key, _nats_json({"leases": leases}), revision)
                return True
            except Exception as exc:
                if not _nats_wrong_revision(exc):
                    raise
                continue
        logger.error("[CONC] %s: NATS reservation renewal CAS retries exhausted", provider)
        return False

    async def _heartbeat(self, provider: str, token: str, max_concurrent: int) -> None:
        while True:
            try:
                await asyncio.sleep(self._heartbeat_seconds)
                if not await self._refresh_slot_record(provider, token, max_concurrent):
                    return
            except asyncio.CancelledError:
                raise
            except Exception:
                # Transient renewal errors are retried. If the lease expires
                # before recovery, the next iteration observes the loss and
                # stops instead of resurrecting an expired reservation.
                logger.exception(
                    "NATS concurrency heartbeat failed for %s token %s",
                    provider,
                    token,
                )

    def _start_heartbeat(self, provider: str, token: str, max_concurrent: int) -> None:
        heartbeat = self._loop.submit(self._heartbeat(provider, token, max_concurrent))
        with self._lock:
            self._heartbeats[token] = heartbeat
            self._token_limits[token] = (provider, max_concurrent)

    async def _stop_heartbeat(self, token: str) -> int | None:
        with self._lock:
            heartbeat = self._heartbeats.pop(token, None)
            ownership = self._token_limits.pop(token, None)
        if heartbeat is None:
            return None
        heartbeat.cancel()
        try:
            await asyncio.wrap_future(heartbeat)
        except (asyncio.CancelledError, TimeoutError, concurrent.futures.CancelledError):
            pass
        except Exception:
            logger.debug("NATS concurrency heartbeat teardown raised", exc_info=True)
        return ownership[1] if ownership is not None else self.max_concurrent

    async def release(self, provider: str, token: str) -> None:
        shared_limit = await self._stop_heartbeat(token)
        with self._lock:
            local_token = token in self._local_tokens
            if local_token:
                self._local_tokens.remove(token)
                self._local_in_flight[provider] = max(
                    0,
                    self._local_in_flight.get(provider, 0) - 1,
                )
                self._in_flight[provider] = max(0, self._in_flight.get(provider, 0) - 1)
                return
        if shared_limit is None:
            return
        with self._lock:
            self._in_flight[provider] = max(0, self._in_flight.get(provider, 0) - 1)
        try:
            await self._run_bounded(self._release_shared(provider, token, shared_limit), fallback=None)
        except Exception as exc:
            logger.error(
                "[CONC] %s: NATS release failed; lease will expire: %s",
                provider,
                exc,
                exc_info=True,
            )

    async def _release_shared(self, provider: str, token: str, max_concurrent: int) -> None:
        kv = await self._kv()
        if kv is None:
            return
        key = self._key(provider)
        for _attempt in range(_NATS_CONCURRENCY_LIMITER_RETRIES):
            leases, revision, changed = await self._read_leases(kv, key, max_concurrent)
            if revision is None:
                return
            removed = leases.pop(token, None) is not None
            if not removed and not changed:
                return
            try:
                await _nats_kv_update(kv, key, _nats_json({"leases": leases}), revision)
                return
            except Exception as exc:
                if not _nats_wrong_revision(exc):
                    raise
        logger.warning("[CONC] %s: release CAS retries exhausted; lease will expire", provider)

    @asynccontextmanager
    async def reserve(self, provider: str):
        token = await self.acquire(provider)
        try:
            yield token is not None
        finally:
            if token is not None:
                await self.release(provider, token)

    def close(self) -> None:
        # Cancel outstanding slot heartbeats before the loop thread goes away,
        # so shutdown never leaves renewal tasks running against a closed loop.
        with self._lock:
            heartbeats = list(self._heartbeats.values())
            self._heartbeats.clear()
            self._token_limits.clear()
        for heartbeat in heartbeats:
            heartbeat.cancel()
        self._loop.close()


class NatsConcurrencyLimiterPool:
    """Concurrency limiter pool backed by NATS JetStream KV state.

    Delegates all acquire/release/status calls to the shared limiter
    instance so that KV state is read consistently across all pool
    instances.
    """

    def __init__(
        self,
        kv_or_js: Any | None,
        key_prefix: str = _NATS_CONCURRENCY_LIMITER_PREFIX,
        overrides: dict[str, int] | None = None,
        *,
        lease_seconds: int = _NATS_CONCURRENCY_LEASE_TTL_SECONDS,
        bucket: str = _NATS_CONCURRENCY_LIMITER_BUCKET,
        settings: Any | None = None,
        allow_fallback: bool = True,
    ):
        self._limiter = NatsConcurrencyLimiter(
            kv_or_js,
            key_prefix,
            _DEFAULT_SLOTS,
            lease_seconds=lease_seconds,
            bucket=bucket,
            settings=settings,
            allow_fallback=allow_fallback,
        )
        self._providers: set[str] = set()
        self._providers_lock = threading.Lock()
        # provider -> outstanding acquire tokens, so release() gives back the
        # slot it actually took.
        self._tokens: dict[str, list[str]] = {}
        self._token_lock = threading.Lock()
        self._overrides = overrides or {}

    def _max_concurrent(self, provider: str) -> int:
        return self._overrides.get(provider, _PROVIDER_SLOTS.get(provider, _DEFAULT_SLOTS))

    def _remember(self, provider: str) -> None:
        with self._providers_lock:
            self._providers.add(provider)

    def is_available(self, provider: str) -> bool:
        self._remember(provider)
        # Like Redis, availability can only be decided atomically by acquire().
        # A synchronous preflight read would race and cannot safely drive the
        # async NATS client (especially from inside a running event loop).
        return True

    async def acquire(self, provider: str) -> bool:
        self._remember(provider)
        token = await self._limiter.acquire(provider, self._max_concurrent(provider))
        if token is None:
            return False
        # The underlying limiter is TOKEN-based: release(provider, token) is how
        # a slot is given back. Collapsing the token to a bool here and then
        # releasing with "" meant every release incremented the available-slot
        # count whether or not it matched an acquire, so a double release -- or
        # a release on a path that never acquired -- raised capacity above max
        # and quietly disabled the limiter.
        with self._token_lock:
            self._tokens.setdefault(provider, []).append(token)
        return True

    async def release(self, provider: str) -> None:
        self._remember(provider)
        with self._token_lock:
            token = self._tokens.get(provider, []).pop() if self._tokens.get(provider) else None
        if token is None:
            # Nothing outstanding for this provider. Releasing anyway would
            # inflate the slot count past max. Stay silent-but-safe: the caller
            # double-released, which is a bug in the caller, not a reason to
            # corrupt the limiter for everyone else.
            return
        await self._limiter.release(provider, token)

    @asynccontextmanager
    async def reserve(self, provider: str):
        self._remember(provider)
        token = await self._limiter.acquire(provider, self._max_concurrent(provider))
        try:
            yield token is not None
        finally:
            if token is not None:
                await self._limiter.release(provider, token)

    def status(self) -> dict[str, dict[str, int]]:
        with self._providers_lock:
            providers = sorted(self._providers)
        with self._limiter._lock:
            in_flight = dict(self._limiter._in_flight)
        return {
            provider: {"in_flight": in_flight.get(provider, 0), "max": self._max_concurrent(provider)}
            for provider in providers
        }

    def close(self) -> None:
        self._limiter.close()


def _nats_configured(settings: Any) -> bool:
    return bool(getattr(getattr(settings, "nats", None), "url", None))


def _redis_storage_uri(settings: Any) -> str | None:
    uri = str(getattr(getattr(settings, "rate_limit", None), "storage_uri", "") or "")
    return uri if uri.startswith(("redis://", "rediss://")) else None


def _allow_in_process_fallback(settings: Any) -> bool:
    return bool(getattr(getattr(settings, "resilience", None), "allow_in_process_fallback", False))


def _fallback_warning_enabled(settings: Any) -> bool:
    resilience = getattr(settings, "resilience", None)
    return bool(getattr(resilience, "fallback_warning", True))


def _warn_fallback(settings: Any, reason: str) -> None:
    if _fallback_warning_enabled(settings):
        logger.warning(
            "%s; falling back to in-process resilience primitives.",
            reason,
        )


def make_circuit_breaker_pool(
    settings: Any,
    *,
    failure_threshold: int = 5,
    cooldown_seconds: int = 300,
    nats_kv: Any | None = None,
) -> InProcessCircuitBreakerPool | NatsCircuitBreakerPool | RedisCircuitBreakerPool:
    redis_uri = _redis_storage_uri(settings)
    if redis_uri:
        return RedisCircuitBreakerPool(
            redis_uri,
            getattr(settings.resilience, "circuit_breaker_redis_prefix", "mnemos:cb:"),
            failure_threshold=failure_threshold,
            cooldown_seconds=cooldown_seconds,
            allow_fallback=_allow_in_process_fallback(settings),
        )
    if _nats_configured(settings):
        return NatsCircuitBreakerPool(
            nats_kv,
            getattr(settings.resilience, "circuit_breaker_nats_prefix", "cb."),
            failure_threshold=failure_threshold,
            cooldown_seconds=cooldown_seconds,
            settings=settings,
        )
    _warn_fallback(settings, "NATS not configured and no Redis resilience backend configured")
    return InProcessCircuitBreakerPool(
        failure_threshold=failure_threshold,
        cooldown_seconds=cooldown_seconds,
    )


def make_rate_limiter_pool(
    settings: Any,
    *,
    overrides: dict[str, int] | None = None,
    nats_kv: Any | None = None,
) -> InProcessRateLimiterPool | NatsRateLimiterPool | RedisRateLimiterPool:
    redis_uri = _redis_storage_uri(settings)
    if redis_uri:
        return RedisRateLimiterPool(
            redis_uri,
            getattr(settings.resilience, "rate_limiter_redis_prefix", "mnemos:rl:"),
            overrides=overrides,
            allow_fallback=_allow_in_process_fallback(settings),
        )
    if _nats_configured(settings):
        prefix = getattr(settings.resilience, "rate_limiter_nats_prefix", _NATS_RATE_LIMITER_PREFIX)
        return NatsRateLimiterPool(
            nats_kv,
            prefix,
            overrides=overrides,
            settings=settings,
            allow_fallback=_allow_in_process_fallback(settings),
        )
    _warn_fallback(settings, "NATS not configured and no Redis resilience backend configured")
    return InProcessRateLimiterPool(overrides=overrides)


def make_concurrency_limiter(
    settings: Any,
    *,
    overrides: dict[str, int] | None = None,
    nats_kv: Any | None = None,
) -> InProcessConcurrencyLimiterPool | NatsConcurrencyLimiterPool | RedisConcurrencyLimiterPool:
    redis_uri = _redis_storage_uri(settings)
    if redis_uri:
        return RedisConcurrencyLimiterPool(
            redis_uri,
            getattr(settings.resilience, "concurrency_redis_prefix", "mnemos:conc:"),
            overrides=overrides,
            lease_seconds=int(getattr(settings.resilience, "concurrency_lease_seconds", 300)),
            allow_fallback=_allow_in_process_fallback(settings),
        )
    if _nats_configured(settings):
        prefix = getattr(settings.resilience, "concurrency_nats_prefix", _NATS_CONCURRENCY_LIMITER_PREFIX)
        return NatsConcurrencyLimiterPool(
            nats_kv,
            prefix,
            overrides=overrides,
            lease_seconds=int(getattr(settings.resilience, "concurrency_lease_seconds", 300)),
            settings=settings,
            allow_fallback=_allow_in_process_fallback(settings),
        )
    _warn_fallback(settings, "NATS not configured and no Redis resilience backend configured")
    return InProcessConcurrencyLimiterPool(overrides=overrides)


CircuitBreaker = InProcessCircuitBreaker
CircuitBreakerPool = InProcessCircuitBreakerPool
RateLimiter = InProcessRateLimiter
RateLimiterPool = InProcessRateLimiterPool
ProviderConcurrencyLimiter = InProcessProviderConcurrencyLimiter
ConcurrencyLimiterPool = InProcessConcurrencyLimiterPool
