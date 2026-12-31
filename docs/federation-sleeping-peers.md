# Federation with power-managed (sleeping) peers

Some fleet hosts are suspended by a power keeper when they are idle and woken
on demand. MNEMOS must never wake them and must not treat "asleep" as a fault.
This document records where federation contacts a peer today (step 1 of the
change), and the behaviour that landed afterwards (step 2).

Nothing here sends a network packet to a sleeping host beyond the ordinary
federation probe cadence described below, and MNEMOS has no wake mechanism of
any kind: a peer that is asleep stays asleep.

## Step 1 — where federation touches a peer

### Outbound contact points (one sync pass, one peer)

`mnemos/domain/federation.py`, `_sync_peer_locked()` — the pull worker's body:

| Order | Call | Effect on an asleep peer |
| --- | --- | --- |
| 1 | `_check_peer_schema()` → `GET /v1/federation/schema` (10 s timeout) | connect refused / timeout / no-route → `{"ok": False, "transient": True}` |
| 2 | strict-abort branch (`compat_mode == "strict"`) | logs `logger.error(...)`, `record_schema_abort(is_transient=True)`, raises `FederationSchemaTransient` |
| 3 | `post_peer_fingerprint()` → `POST /v1/federation/fingerprint` | only for a peer with `copy_embeddings`, and only reached when the schema probe answered |
| 4 | `_pull_batch()` → `GET /v1/federation/feed` (pages) | an asleep peer never gets here: step 2/3 already raised |
| 5 | failure tail | `finish_sync_log(error=...)`, `record_sync_error()`, `record_consecutive_failures(n+1)`, `logger.exception(...)`, raises `FederationSyncError` |

The worker (`federation_worker_loop()`, below the sync body) then logs
`logger.exception("federation: sync failed for peer %s")` for every peer that
raised, and skips the anti-entropy pass for it.

### How a failed contact is recorded, logged and alerted

* **Recorded** — `federation_sync_log` gets a row with `error` set (one per
  attempted pass), `federation_peers.last_error` / `last_error_at` are set, and
  `federation_peers.consecutive_failures` is incremented (migration 0067/0071).
  `total_pulled`/`rows_last_sync`/`lag_seconds` are left at their previous
  sample — stale lag is deliberately the signal.
* **Logged** — at ERROR (`"strict abort (transient)"`) inside the sync body and
  again at ERROR (with traceback) from the worker loop; the schema probe itself
  logs a WARNING.
* **Alerted** — there is no alert dispatcher in federation; alerting is built
  on the observability surface: `mnemos_federation_peer_consecutive_failures_total`
  (a Gauge, despite the `_total` suffix), `mnemos_federation_peer_lag_seconds`,
  and `/v1/federation/status`'s `error_count` / `last_error` fields. A
  consecutive-failure streak is what an operator rule fires on, and an "asleep
  for the night" peer drove that gauge up every 60 s worker tick.
* **Dashboard status** — `/v1/federation/status` derives `degraded` from
  `last_error` being set: `error_count = sum(1 for p in peers if p.last_error)`.

> Read-side rule (step 2d), stated precisely because MNEMOS has no per-peer
> read routing today: the guard `replica_read_allowed()` /
> `stale_replica_reason()` is the contract a federated read must satisfy — a
> peer that is unreachable, or whose last successful sync is older than the
> configured bound, is never a source of federated reads. No shipped read path
> consults it yet: federated rows are replicated into the local database and
> served from it like any local row, so there is no per-peer read routing to
> skip. The guard is available and tested at library level; wiring it into a
> future routing layer is the follow-up, and this document does not claim the
> wiring exists.

### How reads choose a replica

They do not, today. MNEMOS reads from whichever database the process is
configured with (`MNEMOS_DATABASE_DSN`), or from a local Postgres hot standby
(`mnemos/core/replica_mode.py`), which fails over to primary behaviour via
`check_and_set_replica_mode()` on promotion (`pg_is_in_recovery()` turning
false). Federated data is a **replica of remote rows** held locally, so a
"replica that is unreachable" is a replica whose sync cursor has stopped
advancing — there is no per-peer read routing to skip. What exists:

* `mnemos/core/replica_mode.py` — local standby detection, replay lag, and the
  switch to primary behaviour. No peer is consulted, so nothing here can be
  routed at an asleep peer.
* `mnemos/api/routes/federation.py` — `/status` reports `lag_seconds`,
  `last_cursor_ts`, `last_error`, `consecutive_failures` per peer.
* `federation_peer_cursors` / `federation_changes` — the durable, ordered
  cursor a replica resumes from: a source journal sequence
  (`CURSOR_PREFIX`, `load_peer_cursor()` / `save_peer_cursor()`).
* `federation_receive_state` — the per-row `(peer_name, remote_id)` fence
  written by `accept_event()`; a replayed sequence `<= last_sequence` is
  dropped, which is what makes a re-delivered page idempotent.

So the only read-side effect of a sleeping peer today is a stale replica with
an inflated failure gauge. The read-side rule that this change adds is the
guard: **federated reads must never be served from a peer whose last
successful sync is older than a configurable bound, and never while that peer
is unreachable**. The guard is the contract a future per-peer read routing
would enforce; no shipped read path consults it yet (see the note above).

### Where writes destined for an unreachable peer live

They are never buffered locally. A source keeps its own `federation_changes`
journal; each peer's position in that journal is the durable cursor in
`federation_peer_cursors`. An asleep peer stops advancing its cursor, its
backlog therefore grows in the source journal (visible as the peer's lag), and
the first successful contact resumes at exactly that cursor and replays in
`seq` order. Idempotency on replay comes from `accept_event()`'s receive-state
fence plus the insert-or-update path in `_store_memories()`. The change below
keeps that mechanism untouched; the backlog stays observable through the
peer's `lag_seconds` on `/v1/federation/status` and the per-pass rows in
`federation_sync_log` — no separate queue-depth counter is added.

## Step 2 — behaviour once a peer is classified as unreachable

`mnemos/domain/federation_peer_state.py` classifies a contact failure:

| Classification | Meaning |
| --- | --- |
| `unreachable` | connect refused / connect timeout / no route / DNS failure — the exact failure set of a host that is asleep |
| `error` | everything else: HTTP status failures, auth, schema mismatch, malformed responses |

Only the transport failure classes are treated as "not a fault"; an unreachable
peer is classified on the error type (`httpx.ConnectError`,
`httpx.ConnectTimeout`, `httpx.ReadTimeout`, `httpx.WriteTimeout`,
`httpx.PoolTimeout`, `httpx.NetworkError`, `httpx.ProxyError`,
`socket.gaierror`, Python `ConnectionError` or `TimeoutError`, or `OSError`
carrying `EHOSTUNREACH`, `ENETUNREACH`, `EHOSTDOWN`, `ECONNREFUSED`,
`ECONNRESET`, `ECONNABORTED` or `ETIMEDOUT`) *or* on the reason text recorded
by `_check_peer_schema()` (`connect refused`, `timeout`, `no route`,
`network is unreachable`, `all connection attempts failed`, ...). httpx wraps
every low-level failure in its own exception hierarchy instead of Python's
builtins, so its transport types are checked explicitly. Local-config httpx
failures (`InvalidURL`, `UnsupportedProtocol`, `LocalProtocolError`) stay
faults: a misconfigured peer URL is ours, not the peer's.

The failure is a classification, not a policy: nothing in the worker or the
routes blocks a pass that is waiting for a wake-up or a retry. An unreachable
peer is skipped by the backoff gate, never by refusing the work.

Once classified `unreachable`:

1. **No fault surface.** The pass is not logged above INFO (one line per
   state change, not one per tick), raises no alert, does not increment
   `consecutive_failures`, and `sync_peer()` does not raise: it returns
   `(0, 0, 0)` — the same `(pulled, new, updated)` tuple every non-raising
   return uses. A caller that needs to tell "the peer never answered" apart
   from "nothing to pull" sets `raise_on_unreachable=True`, and the pass then
   raises `FederationPeerUnreachable` (the manual trigger route maps that to
   504; the background worker catches it to grow its backoff streak). Every
   attempted pass still gets its own `federation_sync_log` row with the
   recorded reason (unreachable rows carry the marker prefix), so the pass is
   auditable; `last_error` keeps whatever the last recorded *fault* was -- an
   unreachable pass neither sets nor clears it. The marker
   `UNREACHABLE_ERROR_PREFIX` is what lets the sync body translate a transport
   failure into that raise without guessing from an arbitrary error string;
   every other failure still raises, so the 503 the manual trigger route
   returns is unchanged.
2. **Backoff.** `SleepingPeerBackoff` gives each peer an exponential delay with
   jitter, capped at 15 minutes (`2^n` seconds, ±25 % jitter) and a floor equal
   to the peer's own `sync_interval_secs` so a healthy peer's cadence is never
   shortened. The cap comes from `MNEMOS_FEDERATION_BACKOFF_CAP_SECS`. While the
   delay has not elapsed the peer is skipped without any probe — a sleeping
   host is contacted rarely, never in a tight loop. The gate survives a restart:
   `federation_worker_loop` takes the larger of its in-process streak and
   `consecutive_unreachable_count(sample)` — derived from the durable
   reachability sample — so a node that comes back up does not immediately
   re-probe every host that was asleep when it went down (pinned by
   `test_worker_gate_survives_a_restart`).
3. **Writes stay queued.** The existing journal cursor is untouched: the first
   successful contact resumes at the saved cursor, delivers the whole backlog
   in `seq` order, and re-delivery is dropped by the receive-state fence. A
   successful pass also clears `last_unreachable_at` / `last_unreachable_reason`
   in the same transaction, so the peer stops reading as `sleeping` the moment
   it answers. The worker itself does not report a queue depth; the backlog is
   observable through the existing surfaces — the peer's `lag_seconds` on
   `/v1/federation/status` (the age of the cursor this replica has applied)
   and `federation_sync_log` (one auditable row per attempted pass, including
   the unreachable ones).
4. **The read-side guard exists; no read path routes through it yet.**
   `replica_read_allowed()` returns `False` while the peer is unreachable or
   while its last successful sync is older than
   `MNEMOS_FEDERATION_REPLICA_STALENESS_SECS` (default 900 s), and
   `stale_replica_reason()` names why. MNEMOS has no per-peer read routing —
   federated rows are replicated into the local database and served from it
   like any local row — so no shipped read path consults the guard today; it
   is the contract a future per-peer read routing would enforce, and the
   tests pin it at library level. Readers fall back to the primary (live)
   rows in the sense that matters today: a stale replica simply stops being
   refreshed, and its rows age in place until the peer answers again.
5. **`power_managed` (default `false`).** The per-peer flag only changes
   wording and level: the dashboard status becomes `sleeping` instead of
   `degraded`, and the state-change line says the peer is most likely asleep.
   It does not change transport, timing policy, or anything that could reach a
   sleeping host. It is settable through the API — `power_managed` on
   `POST /v1/federation/peers` and `PATCH /v1/federation/peers/{id}` — and
   through `create_peer(..., power_managed=...)` at the repository layer.

### Configuration

| Setting | Default | Meaning |
| --- | --- | --- |
| `MNEMOS_FEDERATION_REPLICA_STALENESS_SECS` | `900` | Newest allowed last-successful-sync age for reads from a peer; `0` falls back to the default |
| `MNEMOS_FEDERATION_BACKOFF_CAP_SECS` | `900` | Upper bound for the per-peer retry delay (never more than 15 minutes); read by the worker when it builds its `SleepingPeerBackoff` |

### Schema

One migration, `0081_federation_peer_power_managed`, named the same way in
every dialect directory (`migrations/`, `migrations_sqlite/`,
`migrations_mysql/`, `migrations_mariadb/`, `migrations_oracle/`,
`migrations_db2/`), so the numbering guard collects all six. The SQLite
baseline in `migrations.sql` does *not* carry the column: `migrations.sql` is
the first entry of the SQLite migration list and runs immediately before
`0081`, so both a fresh and an upgraded SQLite database get `power_managed`
from the same `ALTER TABLE`. The other dialects also add the column to their
`0001`/DDL baseline. `0075` (and up through `0080`) were already taken in at
least one dialect directory on the base branch — MySQL/MariaDB carry
`0075_memory_audit_chain`, several dialects carry `0075_pinakes_review_lifecycle`
or `0080_pinakes_source_metadata` — so this one takes the next number that was
free in *every* dialect directory. No other table changes: the read-side staleness
bound and the backoff live in configuration, and the backlog stays observable
through the peer's `lag_seconds` and the per-pass `federation_sync_log` rows.
A peer created by any code path that does not pass the flag gets `false`, which
is the previous behaviour.

Migration numbers are unique per dialect directory: two files sharing a
number in the same directory have no defined order between them, and a
column one of them adds can reach the other out of sequence. That is how a
number came to be taken twice — MySQL/MariaDB already carried
`0075_memory_audit_chain` on the base branch while another line took `0075`
for a different migration. `tests/test_migration_numbering.py`
now fails when a directory gains a second file for a number, so the next
step branch that takes a number from a stale snapshot is caught at test
time instead of at deploy time.
