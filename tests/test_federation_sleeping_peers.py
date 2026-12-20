"""Sleeping-peer federation runtime — the engine-neutral contract.

``docs/federation-sleeping-peers.md`` describes the behaviour this module
pins down:

* an unreachable peer is **not a fault** — no ERROR log, no failure streak, no
  ``last_error``;
* retries are **bounded** — exponential with jitter, capped, and floored at the
  peer's own interval;
* MNEMOS **never sends a wake packet** — there is no wake mechanism, and this
  file asserts none appears;
* the ``power_managed`` flag changes **wording and level only**.

Everything here runs everywhere: the classification and backoff arithmetic are
pure, and the sync-path cases run against a recording fake of the federation
repository. The per-engine SQL half of the contract lives in
``tests/persistence/test_federation_sleeping_peers_contract.py``.
"""

from __future__ import annotations

import errno
import logging
import random
import socket
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from mnemos.domain import federation as fed
from mnemos.domain.federation_peer_state import (
    BACKOFF_CAP_SECS,
    REPLICA_STALENESS_SECS,
    UNREACHABLE_ERROR_PREFIX,
    _UNREACHABLE_REASON_MARKERS,
    PeerClassification,
    SleepingPeerBackoff,
    classify_contact_failure,
    consecutive_unreachable_count,
    describe_state_change,
    is_marked_unreachable,
    peer_is_sleeping,
    peer_power_managed,
    peer_status,
    replica_read_allowed,
    stale_replica_reason,
)

# ── Classification ───────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError("connect refused"),
        ConnectionResetError("reset by peer"),
        TimeoutError("timed out"),
        socket.gaierror("name or service not known"),
        OSError(errno.EHOSTUNREACH, "No route to host"),
        OSError(errno.ENETUNREACH, "Network is unreachable"),
        OSError(errno.EHOSTDOWN, "Host is down"),
        OSError(errno.ECONNREFUSED, "connect refused"),
        OSError(errno.ECONNRESET, "reset by peer"),
        OSError(errno.ETIMEDOUT, "timed out"),
        OSError(errno.ECONNABORTED, "aborted"),
    ],
)
def test_transport_failures_are_unreachable(error):
    assert classify_contact_failure(error).unreachable


@pytest.mark.parametrize(
    "reason",
    [
        "connect refused",
        "connection timeout",
        "no route to host",
        "Network is unreachable",
        "httpx.ConnectTimeout: timed out",
        "url-rejected: httpx.connecterror",
        "ConnectError: All connection attempts failed",
    ],
)
def test_every_unreachable_reason_text_is_recognized(reason):
    assert classify_contact_failure(reason).unreachable


@pytest.mark.parametrize("reason", sorted(_UNREACHABLE_REASON_MARKERS))
def test_every_reason_marker_is_unreachable(reason):
    """Every entry in _UNREACHABLE_REASON_MARKERS classifies as unreachable."""
    assert classify_contact_failure(reason).unreachable


@pytest.mark.parametrize(
    "reason",
    [
        "http 503",
        "unparseable schema response: Expecting value",
        "schema mismatch: peer=7.0 local=8.0",
        "peer responded 401",
    ],
)
def test_answered_peer_failures_are_faults(reason):
    """A peer that answered is not asleep — its answer was wrong."""
    assert not classify_contact_failure(reason).unreachable


@pytest.mark.parametrize(
    "error",
    [
        httpx.ConnectError("connect refused"),
        httpx.ConnectTimeout("timed out"),
        httpx.ReadTimeout("peer read timed out"),
        httpx.WriteTimeout("write timed out"),
        httpx.PoolTimeout("pool timed out"),
        httpx.NetworkError("network is unreachable"),
        httpx.ProxyError("proxy rejected"),
    ],
)
def test_httpx_transport_exceptions_are_unreachable(error):
    """httpx wraps low-level failures in its own hierarchy — refused, timed out."""
    assert classify_contact_failure(error).unreachable


@pytest.mark.parametrize(
    "error",
    [
        httpx.InvalidURL("bad url"),
        httpx.UnsupportedProtocol("no protocol"),
        httpx.LocalProtocolError("local protocol error"),
        httpx.RemoteProtocolError("malformed response"),
    ],
)
def test_httpx_local_config_exceptions_are_faults(error):
    """A misconfigured peer URL or a malformed answer is our config or a fault."""
    assert not classify_contact_failure(error).unreachable


def test_unmarked_oserror_is_a_fault():
    """A bare OSError with no transport errno is not evidence of sleep."""
    assert not classify_contact_failure(OSError(errno.EACCES, "Permission denied")).unreachable


def test_marker_round_trips():
    marked = PeerClassification("unreachable", "connect refused").marked()
    assert marked.startswith(UNREACHABLE_ERROR_PREFIX)
    assert is_marked_unreachable(marked)
    assert classify_contact_failure(marked).unreachable


def test_marker_prefix_without_space_still_parses():
    """The prefix check uses the stripped form, but slicing must match it."""
    classification = classify_contact_failure("unreachable:connect refused")
    assert classification.unreachable
    assert classification.reason == "connect refused"


def test_bare_connect_word_does_not_make_a_fault_unreachable():
    """A TLS or proxy error containing 'connect' is still a fault."""
    assert not classify_contact_failure("certificate verify failed: connect handshake error").unreachable
    assert not classify_contact_failure("proxy rejected connect: 403 forbidden").unreachable


def test_connect_refused_and_timeout_markers_are_unreachable():
    assert classify_contact_failure("connect refused").unreachable
    assert classify_contact_failure("connect timeout").unreachable


def test_fault_is_never_marked():
    marked = PeerClassification("error", "http 503").marked()
    assert not is_marked_unreachable(marked)


def test_classify_schema_abort_with_none_schema_resp():
    """_classify_schema_abort must not crash when schema_resp is None."""
    # This tests the guard added to _sync_peer_locked to prevent
    # TypeError when schema_resp is None before subscripting.
    from mnemos.domain.federation import _classify_schema_abort

    # With abort_kind="transient" and schema_resp=None, should return None
    # (not a transient failure, so not unreachable)
    result = _classify_schema_abort("transient", None)
    assert result is None

    # With abort_kind="permanent" and schema_resp=None, should return None
    result = _classify_schema_abort("permanent", None)
    assert result is None


# ── Bounded backoff ──────────────────────────────────────────────────────────


def _backoff(seed: int = 1234) -> SleepingPeerBackoff:
    return SleepingPeerBackoff(rng=random.Random(seed))


def test_backoff_is_capped():
    """No peer is ever left alone longer than the cap (plus the jitter band)."""
    backoff = _backoff()
    floor = 300 * 0.75  # the peer's own interval, jittered down
    for streak in range(1, 40):
        delay = backoff.delay_for(streak)
        assert floor - 1e-6 <= delay <= BACKOFF_CAP_SECS * 1.25 + 1e-6, streak


def test_backoff_is_floored_at_the_peer_interval():
    """A healthy peer's cadence is never shortened by the gate."""
    backoff = _backoff()
    delay = backoff.delay_for(0, sync_interval_secs=600)
    assert delay >= 600 * (1 - 0.25) - 1e-6


def test_backoff_grows_with_the_streak():
    """The delay grows until the cap or the peer's own interval binds."""
    # No floor and no cap: the pure 2 ** n curve is what has to grow.
    backoff = SleepingPeerBackoff(jitter=0.0, cap_secs=BACKOFF_CAP_SECS)
    assert backoff.delay_for(0, sync_interval_secs=1) == 1.0
    assert backoff.delay_for(1, sync_interval_secs=1) == 2.0
    assert backoff.delay_for(3, sync_interval_secs=1) == 8.0
    # With the real settings the growth is visible well before the cap binds.
    real = SleepingPeerBackoff(jitter=0.0)
    assert real.delay_for(2, sync_interval_secs=1) < real.delay_for(6, sync_interval_secs=1)


def test_backoff_jitter_is_bounded():
    backoff = SleepingPeerBackoff(jitter=0.25, rng=random.Random(9))
    for _ in range(200):
        delay = backoff.delay_for(0, sync_interval_secs=8)
        assert 8 * 0.75 - 1e-6 <= delay <= 8 * 1.25 + 1e-6


def test_gate_is_open_without_a_reachability_sample():
    """A peer that has never been unreachable is probed on its own schedule."""
    backoff = _backoff()
    assert backoff.seconds_until_next_probe(consecutive_unreachable=0, last_unreachable_at=None) == 0.0


def test_gate_closes_after_an_unreachable_pass():
    backoff = _backoff()
    now = datetime.now(timezone.utc)
    remaining = backoff.seconds_until_next_probe(
        consecutive_unreachable=1,
        last_unreachable_at=now - timedelta(seconds=1),
        sync_interval_secs=300,
    )
    assert remaining > 0


def test_gate_opens_once_the_delay_has_elapsed():
    backoff = SleepingPeerBackoff(jitter=0.0, cap_secs=BACKOFF_CAP_SECS)
    now = datetime.now(timezone.utc)
    assert (
        backoff.seconds_until_next_probe(
            consecutive_unreachable=1,
            last_unreachable_at=now - timedelta(seconds=BACKOFF_CAP_SECS + 60),
            sync_interval_secs=300,
        )
        == 0.0
    )


def test_gate_survives_a_restart():
    """The gate reads the durable sample, so a restarted node does not re-probe."""
    backoff = _backoff()
    stale = (datetime.now(timezone.utc) - timedelta(seconds=BACKOFF_CAP_SECS + 60)).isoformat()
    assert backoff.seconds_until_next_probe(consecutive_unreachable=1, last_unreachable_at=stale) == 0.0
    fresh = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
    assert backoff.seconds_until_next_probe(consecutive_unreachable=1, last_unreachable_at=fresh) > 0


def test_unreadable_timestamp_does_not_gate_forever():
    backoff = _backoff()
    assert backoff.seconds_until_next_probe(consecutive_unreachable=3, last_unreachable_at="not a timestamp") == 0.0


def test_consecutive_count_grows_from_last_successful_sync():
    """The durable count uses last_sync_at, not the difference of two ages.

    The previous formula subtracted age-of-last-success from age-of-last-unreachable,
    which was always <= 0 and therefore always returned 1. The corrected formula
    measures how many intervals have elapsed since the last successful sync.
    """
    now = datetime.now(timezone.utc)
    # 10 minutes without a successful sync, interval 300s -> 3 probes missed.
    peer = {
        "last_sync_at": now - timedelta(seconds=600),
        "last_unreachable_at": now - timedelta(seconds=60),
        "sync_interval_secs": 300,
    }
    assert consecutive_unreachable_count(peer) == 3
    # A peer that just synced successfully has no missed probes.
    peer["last_sync_at"] = now - timedelta(seconds=10)
    assert consecutive_unreachable_count(peer) == 1


def test_consecutive_count_without_last_sync_uses_marker_age():
    """When last_sync_at is missing, fall back to the marker's age."""
    now = datetime.now(timezone.utc)
    peer = {
        "last_sync_at": None,
        "last_unreachable_at": now - timedelta(seconds=900),
        "sync_interval_secs": 300,
    }
    assert consecutive_unreachable_count(peer) == 4


def test_consecutive_count_is_zero_without_a_marker():
    assert consecutive_unreachable_count({"last_unreachable_at": None}) == 0


@pytest.mark.asyncio
async def test_worker_gate_survives_a_restart(monkeypatch):
    """Run one real worker tick: an empty in-process map plus a durable outage sample skips the probe."""
    import asyncio

    from mnemos.domain import federation as fed

    now = datetime.now(timezone.utc)
    sample = {
        "id": "peer-1",
        "name": "sleepy",
        "last_unreachable_at": now - timedelta(seconds=60),
        "last_sync_at": now - timedelta(seconds=600),
        "sync_interval_secs": 300,
    }

    class _Repo:
        async def list_due_peers(self, tx, *, limit=10):
            return [{"id": "peer-1", "name": "sleepy", "sync_interval_secs": 300}]

        async def list_peer_reachability(self, tx):
            return [sample]

    class _Backend:
        federation = _Repo()

        @asynccontextmanager
        async def transactional(self):
            yield object()

    async def boom(*args, **kwargs):
        raise AssertionError("sync_peer must not run while the gate is closed")

    async def cancelled_sleep(_seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr(fed, "sync_peer", boom)
    with monkeypatch.context() as ctx:
        ctx.setattr(asyncio, "sleep", cancelled_sleep)
        with pytest.raises(asyncio.CancelledError):
            await fed.federation_worker_loop(_Backend())


# ── Wording and status ───────────────────────────────────────────────────────


def test_power_managed_reads_every_storage_type():
    for value in (1, True, "1", "true", b"\x01"):
        assert peer_power_managed({"power_managed": value}) is True
    for value in (0, False, None, "0", "false", "", b"\x00"):
        assert peer_power_managed({"power_managed": value}) is False


def test_power_managed_defaults_false_on_an_old_row():
    assert peer_power_managed({"name": "old"}) is False


def test_status_says_sleeping_only_for_a_power_managed_unreachable_peer():
    sleeping = {"name": "p", "power_managed": 1, "last_unreachable_at": "2026-12-09T01:00:00+00:00"}
    assert peer_status(sleeping) == "sleeping"
    assert peer_is_sleeping(sleeping)


def test_an_arbitrary_outage_is_not_called_sleeping():
    """Calling an unknown outage "asleep" would be a guess."""
    outage = {"name": "p", "power_managed": 0, "last_unreachable_at": "2026-12-09T01:00:00+00:00"}
    assert peer_status(outage) != "sleeping"


def test_status_is_degraded_only_when_a_fault_is_recorded():
    assert peer_status({"name": "p", "last_error": "boom"}) == "degraded"
    assert peer_status({"name": "p"}) == "healthy"


def test_state_change_wording_names_the_suspension():
    peer = {"name": "host-9", "power_managed": 1}
    line = describe_state_change(peer, PeerClassification("unreachable", "connect refused"))
    assert "most likely asleep" in line
    assert "no wake is sent" in line


def test_state_change_wording_for_an_ordinary_peer():
    line = describe_state_change({"name": "host-9"}, PeerClassification("unreachable", "connect refused"))
    assert "unreachable" in line
    assert "most likely asleep" not in line


# ── Read-side staleness guard ────────────────────────────────────────────────


def test_reads_are_allowed_from_a_fresh_replica():
    now = datetime.now(timezone.utc)
    peer = {
        "name": "p",
        "last_sync_at": now - timedelta(seconds=10),
        "last_sync_cursor": "cursor",
        "last_unreachable_at": None,
    }
    assert replica_read_allowed(peer)
    assert stale_replica_reason(peer) is None


def test_reads_are_refused_from_a_stale_replica():
    now = datetime.now(timezone.utc)
    peer = {"name": "p", "last_sync_at": now - timedelta(seconds=7200), "last_sync_cursor": "cursor"}
    assert not replica_read_allowed(peer)
    assert "old" in (stale_replica_reason(peer) or "")


def test_reads_are_refused_without_a_successful_sync():
    peer = {"name": "p", "last_sync_at": None, "last_unreachable_at": "2026-12-09T01:00:00+00:00"}
    assert not replica_read_allowed(peer)
    assert stale_replica_reason(peer)


def test_zero_staleness_bound_falls_back_to_the_default():
    now = datetime.now(timezone.utc)
    peer = {"name": "p", "last_sync_at": now - timedelta(seconds=60), "last_sync_cursor": "c"}
    assert replica_read_allowed(peer, max_age_secs=0)


# ── The sync path, against a recording fake ──────────────────────────────────


class _RecordingRepo:
    """The federation repository surface ``_sync_peer_locked`` actually calls."""

    def __init__(self, *, peer_overrides: dict | None = None) -> None:
        self.peer = {
            "id": "peer-1",
            "name": "sleepy",
            "enabled": True,
            "last_sync_cursor": None,
            "base_url": "https://peer.example",
            "auth_token": "token",
            "namespace_filter": None,
            "category_filter": None,
            "compat_mode": "strict",
            "copy_embeddings": False,
            "power_managed": True,
            "sync_interval_secs": 300,
            **(peer_overrides or {}),
        }
        self.unreachable: list[str] = []
        self.errors: list[str] = []
        self.failures: list[int] = []
        self.finished: list[dict] = []

    async def get_sync_peer(self, tx, peer_id):
        return dict(self.peer)

    async def get_peer(self, tx, peer_id):
        return dict(self.peer)

    async def list_peers(self, tx):
        return [dict(self.peer)]

    async def count_federated_rows_without_embedding_per_peer(self, tx):
        return {}

    async def update_peer_schema_check(self, tx, peer_id, peer_version, embed_model=None, embed_dim=None):
        return None

    async def create_sync_log(self, tx, peer_id, cursor_before):
        return "log-1"

    async def finish_sync_log(self, tx, **kwargs):
        self.finished.append(kwargs)

    async def record_schema_abort(self, tx, *, peer_id, peer_version, cursor_before, error, is_transient):
        self.errors.append(error)
        self.finished.append({"error": error})

    async def record_sync_error(self, tx, peer_id, error):
        self.errors.append(error)

    async def record_consecutive_failures(self, tx, peer_id, value):
        self.failures.append(value)

    async def record_unreachable_peer(self, tx, peer_id, *, reason):
        self.unreachable.append(reason)

    async def record_sync_success(self, tx, peer_id, cursor, total_pulled):
        return None

    async def record_sync_lag(self, tx, peer_id, **fields):
        return None


class _Backend:
    def __init__(self, repo: _RecordingRepo) -> None:
        self.federation = repo

    @asynccontextmanager
    async def transactional(self):
        yield object()


def _patch_sync(monkeypatch, *, schema_ok: bool, pull_error: Exception | None):
    from mnemos._version import __version__

    signature = ".".join(__version__.split(".")[:2])

    async def schema(*args, **kwargs):
        if schema_ok:
            return {
                "ok": True,
                "mnemos_version": __version__,
                "schema_signature": signature,
                "migrations_fingerprint": None,
            }
        return {"ok": False, "transient": True, "reason": "connect refused"}

    async def pull(*args, **kwargs):
        if pull_error is not None:
            raise pull_error
        return [], None, False

    class _Client:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc):
            return False

    async def safe_client(*args, **kwargs):
        return _Client(), object()

    monkeypatch.setattr(fed, "_local_migrations_fingerprint", lambda: "")
    monkeypatch.setattr(fed, "_check_peer_schema", schema)
    monkeypatch.setattr(fed, "make_safe_client", safe_client)
    monkeypatch.setattr(fed, "_pull_batch", pull)


@pytest.mark.asyncio
async def test_pull_never_reaching_the_peer_is_not_a_fault(monkeypatch, caplog):
    repo = _RecordingRepo()
    _patch_sync(monkeypatch, schema_ok=True, pull_error=ConnectionRefusedError("connect refused"))

    with caplog.at_level(logging.DEBUG, logger="mnemos.domain.federation"):
        assert await fed.sync_peer(_Backend(repo), "peer-1") == (0, 0, 0)

    # Recorded as unreachable, and the fault surface is untouched.
    assert repo.unreachable == ["ConnectionRefusedError: connect refused"]
    assert repo.errors == []
    assert repo.failures == []
    # The pass is still auditable.
    assert repo.finished and repo.finished[0]["error"].startswith(UNREACHABLE_ERROR_PREFIX)
    # No ERROR-level log at all.
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


@pytest.mark.asyncio
async def test_state_change_is_logged_at_info_once(monkeypatch, caplog):
    repo = _RecordingRepo()
    _patch_sync(monkeypatch, schema_ok=True, pull_error=ConnectionRefusedError("connect refused"))

    with caplog.at_level(logging.INFO, logger="mnemos.domain.federation"):
        await fed.sync_peer(_Backend(repo), "peer-1")

    infos = [r for r in caplog.records if r.levelno == logging.INFO and "sleeping-peers" not in r.getMessage()]
    lines = [r.getMessage() for r in infos if "most likely asleep" in r.getMessage()]
    assert len(lines) == 1
    assert "no wake is sent" in lines[0]


@pytest.mark.asyncio
async def test_a_real_fault_still_raises_and_still_bumps_the_streak(monkeypatch):
    repo = _RecordingRepo(peer_overrides={"power_managed": False})
    _patch_sync(monkeypatch, schema_ok=True, pull_error=RuntimeError("malformed page"))

    with pytest.raises(fed.FederationSyncError, match="malformed page"):
        await fed.sync_peer(_Backend(repo), "peer-1")

    assert repo.unreachable == []
    assert repo.errors == ["RuntimeError: malformed page"]
    assert repo.failures == [1]


@pytest.mark.asyncio
async def test_schema_probe_unreachable_is_not_a_fault(monkeypatch, caplog):
    """A strict peer whose probe never answered is asleep, not incompatible."""
    repo = _RecordingRepo()
    _patch_sync(monkeypatch, schema_ok=False, pull_error=None)

    with caplog.at_level(logging.DEBUG, logger="mnemos.domain.federation"):
        assert await fed.sync_peer(_Backend(repo), "peer-1") == (0, 0, 0)

    assert repo.unreachable == ["connect refused"]
    assert repo.errors == []
    assert repo.failures == []
    # The pass is still auditable: one sync-log row with the marker.
    assert repo.finished and repo.finished[0]["error"].startswith(UNREACHABLE_ERROR_PREFIX)
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


@pytest.mark.asyncio
async def test_schema_probe_5xx_is_still_a_fault(monkeypatch):
    """A peer that answered 503 is not asleep."""
    repo = _RecordingRepo()

    async def schema(*args, **kwargs):
        return {"ok": False, "transient": True, "reason": "http 503"}

    class _Client:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc):
            return False

    async def safe_client(*args, **kwargs):
        return _Client(), object()

    monkeypatch.setattr(fed, "_local_migrations_fingerprint", lambda: "")
    monkeypatch.setattr(fed, "_check_peer_schema", schema)
    monkeypatch.setattr(fed, "make_safe_client", safe_client)

    with pytest.raises(fed.FederationSchemaTransient):
        await fed.sync_peer(_Backend(repo), "peer-1")

    assert repo.unreachable == []
    assert repo.errors != []


@pytest.mark.asyncio
async def test_manual_trigger_still_hears_about_an_unreachable_peer(monkeypatch):
    repo = _RecordingRepo()
    _patch_sync(monkeypatch, schema_ok=True, pull_error=ConnectionRefusedError("connect refused"))

    with pytest.raises(fed.FederationPeerUnreachable, match="connect refused"):
        await fed.sync_peer(_Backend(repo), "peer-1", raise_on_unreachable=True)

    # Even the raising path records the reachability sample, not a fault.
    assert repo.unreachable == ["ConnectionRefusedError: connect refused"]
    assert repo.errors == []


@pytest.mark.asyncio
async def test_no_wake_mechanism_exists(monkeypatch):
    """MNEMOS never sends a wake packet: nothing in the sync path writes to a peer.

    The only outbound contact a sync pass makes is the ordinary probe (GET
    /v1/federation/schema) and the feed pull. This asserts the sleeping-peer
    path adds no second one — no POST, no PUT, no wake-shaped URL.
    """
    seen: list[str] = []
    repo = _RecordingRepo()
    _patch_sync(monkeypatch, schema_ok=True, pull_error=ConnectionRefusedError("connect refused"))

    real_pull = fed._pull_batch

    async def pull(base_url, *args, **kwargs):
        seen.append(f"pull {base_url}")
        return await real_pull(base_url, *args, **kwargs)

    monkeypatch.setattr(fed, "_pull_batch", pull)

    class _Client:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc):
            return False

    async def safe_client(url, *args, **kwargs):
        seen.append(f"client {url}")
        return _Client(), object()

    monkeypatch.setattr(fed, "make_safe_client", safe_client)

    await fed.sync_peer(_Backend(repo), "peer-1")

    assert seen, "the probe must still happen — that is the ordinary cadence"
    for entry in seen:
        assert "/wake" not in entry
        assert entry.count(" ") == 1  # "<verb> <url>" — no method/body smuggled in


# ── The configured bounds and the documented return contract ─────────────────


def test_backoff_cap_setting_is_read_by_the_worker(monkeypatch):
    """MNEMOS_FEDERATION_BACKOFF_CAP_SECS feeds SleepingPeerBackoff's cap.

    The worker builds its gate once, at loop start, from the configured cap —
    the documented setting is what binds, not only the module constant.
    """
    from mnemos.core import config as config_mod

    # The default is the module constant, and a non-positive hand-built
    # value falls back to it instead of collapsing every delay.
    monkeypatch.setattr(config_mod, "_settings", None)
    assert fed._backoff_cap_secs() == float(BACKOFF_CAP_SECS)

    monkeypatch.setenv("MNEMOS_FEDERATION_BACKOFF_CAP_SECS", "60")
    monkeypatch.setattr(config_mod, "_settings", None)
    try:
        assert fed._backoff_cap_secs() == 60.0
    finally:
        monkeypatch.setenv("MNEMOS_FEDERATION_BACKOFF_CAP_SECS", "")
        monkeypatch.delenv("MNEMOS_FEDERATION_BACKOFF_CAP_SECS", raising=False)
        monkeypatch.setattr(config_mod, "_settings", None)
    assert fed._backoff_cap_secs() == float(BACKOFF_CAP_SECS)


def test_staleness_bound_setting_is_read_by_the_guard_helper(monkeypatch):
    """MNEMOS_FEDERATION_REPLICA_STALENESS_SECS feeds the read-side guard.

    The guard takes its bound as an argument; this is the configured value a
    future per-peer read routing would pass. ``0`` falls back to the module
    default, exactly as the guard itself does.
    """
    from mnemos.core import config as config_mod

    monkeypatch.setattr(config_mod, "_settings", None)
    assert fed._replica_staleness_bound_secs() == float(REPLICA_STALENESS_SECS)

    monkeypatch.setenv("MNEMOS_FEDERATION_REPLICA_STALENESS_SECS", "120")
    monkeypatch.setattr(config_mod, "_settings", None)
    try:
        assert fed._replica_staleness_bound_secs() == 120.0
    finally:
        monkeypatch.delenv("MNEMOS_FEDERATION_REPLICA_STALENESS_SECS", raising=False)
        monkeypatch.setattr(config_mod, "_settings", None)

    monkeypatch.setenv("MNEMOS_FEDERATION_REPLICA_STALENESS_SECS", "0")
    monkeypatch.setattr(config_mod, "_settings", None)
    try:
        # The setting itself reads 0; the guard's own ``max_age_secs=0``
        # fallback to the module default is what keeps 0 meaningful.
        assert fed._replica_staleness_bound_secs() == 0.0
    finally:
        monkeypatch.delenv("MNEMOS_FEDERATION_REPLICA_STALENESS_SECS", raising=False)
        monkeypatch.setattr(config_mod, "_settings", None)


@pytest.mark.asyncio
async def test_sync_peer_returns_a_tuple_not_a_result_object(monkeypatch):
    """The documented return contract: (pulled, new, updated), never a result object.

    docs/federation-sleeping-peers.md says an unreachable pass returns
    ``(0, 0, 0)`` — there is no ``FederationSyncResult`` class in this
    codebase, and the trigger route unpacks the tuple.
    """
    repo = _RecordingRepo()
    _patch_sync(monkeypatch, schema_ok=True, pull_error=ConnectionRefusedError("connect refused"))

    result = await fed.sync_peer(_Backend(repo), "peer-1")
    assert isinstance(result, tuple)
    assert result == (0, 0, 0)
    assert not hasattr(fed, "FederationSyncResult")


@pytest.mark.asyncio
async def test_worker_builds_its_backoff_gate_from_the_configured_cap(monkeypatch):
    """The worker loop reads MNEMOS_FEDERATION_BACKOFF_CAP_SECS once, at start.

    The gate is built when the loop starts (the same way the anti-entropy
    interval is), so this drives exactly one iteration with a cancelled sleep
    and asserts the constructed ``SleepingPeerBackoff`` carries the cap. The
    worker imports the class inside the function body, so the capture patches
    the source module the import resolves through.
    """
    import asyncio

    from mnemos.core import config as config_mod
    from mnemos.domain import federation_peer_state as peer_state_mod

    monkeypatch.setenv("MNEMOS_FEDERATION_BACKOFF_CAP_SECS", "45")
    monkeypatch.setattr(config_mod, "_settings", None)

    built: list[SleepingPeerBackoff] = []
    real_cls = peer_state_mod.SleepingPeerBackoff

    def _capture(**kwargs):
        instance = real_cls(**kwargs)
        built.append(instance)
        return instance

    monkeypatch.setattr(peer_state_mod, "SleepingPeerBackoff", _capture)

    async def _cancel(_secs):
        raise asyncio.CancelledError

    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", _cancel)

    class _EmptyBackend:
        @asynccontextmanager
        async def transactional(self):
            yield object()

        class federation:
            @staticmethod
            async def list_due_peers(tx):
                return []

            @staticmethod
            async def list_peer_reachability(tx):
                return []

    try:
        with pytest.raises(asyncio.CancelledError):
            await fed.federation_worker_loop(_EmptyBackend())
    finally:
        monkeypatch.setattr(asyncio, "sleep", real_sleep)
        monkeypatch.delenv("MNEMOS_FEDERATION_BACKOFF_CAP_SECS", raising=False)
        monkeypatch.setattr(config_mod, "_settings", None)

    assert built, "the worker must build its gate at loop start"
    assert built[0].cap_secs == 45.0
