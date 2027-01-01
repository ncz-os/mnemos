# Durable federation changes

Migration `0062_federation_journal.sql` adds a content-free journal to PostgreSQL, SQLite, MySQL/MariaDB, Oracle and Db2. Memory triggers record old/new namespace, category and eligibility in an identity-keyed outbox. A feed publisher assigns the source sequence after the mutation commits. They cover ordinary writes, raw lifecycle updates, archive, consolidation and physical deletion. Journal rows have no foreign key to memories and survive deletion.

A short publisher transaction locks the source clock and assigns sequences to a bounded batch of committed outbox rows. Source mutation transactions do not acquire this lock, so slow provider work in one transaction cannot block unrelated writes through the journal. A transaction that commits late receives a later published sequence even if its identity was allocated earlier. Rolled-back mutations leave no outbox event. Feed/get-by-ID publication and reading happen in the same transaction. Each publisher pass assigns at most 256 events. A sparse filtered page can be empty while unpublished events remain: its content-free checkpoint cursor advances and `has_more` remains true, so consumers must follow that cursor even without memory payloads.

The existing opaque cursor format now carries `journal:<sequence>` in its ID component. Its timestamp remains diagnostic. Old timestamp cursors bootstrap by replaying current state; new peers persist the full opaque cursor with the page transaction. Do not implement a new consumer by saving only the timestamp.

Each page resolves current memory data and its latest published source sequence in one statement snapshot, after selecting a bounded page of matching events. Old scopes receive a withdrawal when current authorization no longer matches. A subscriber allowed both the old and new scopes receives the current memory. A current snapshot may already include a newer committed mutation whose outbox row will be published in the next batch; that later publication emits the state again with a higher sequence. A source change can therefore produce repeated current-state payloads; consumers use `federation_sequence` to reject replay and stale transport delivery.

Receivers persist last-seen versions, including withdrawals, separately from memories. A delayed delete cannot remove a newer replica; a delayed upsert cannot resurrect a withdrawn one. Changes sharing a timestamp are ordered by sequence. NATS notifications are nudges: the production consumer fetches the current authorized item or retained withdrawal over HTTP before applying it. Existing unsequenced peers retain timestamp ordering; unsequenced events cannot overwrite a replica after it has accepted a source sequence.

Direct PostgreSQL NATS publishers send the final upsert and a content-free
scope notice when a published memory changes namespace or category. The
notice goes to the old namespace. A direct subscriber keeps its replica when
its subjects and filters include the destination, and withdraws it otherwise.
Direct delivery uses the source update timestamp. A withdrawal takes
precedence at the same timestamp and a later upsert can restore the copy.
See [NATS Operations](NATS_OPERATIONS.md#upgrading-direct-federation) for the
broker and worker upgrade order.

Deployment considerations:

- Apply migrations before serving the new feed. SQLite/PostgreSQL/MySQL/MariaDB migration and mutation behavior have live integration tests (`test:journal-sql` runs `test_federation_journal.py` against real MySQL 9.1 and MariaDB 12.3 containers on every branch). Oracle/Db2 definitions require their own live engine validation before deployment — no standing CI job covers them yet.
- Bootstrap covers rows present at migration. Deletions that happened before journaling cannot be reconstructed from missing rows. Rebuild an old replica once if it may already contain historical stale copies.
- `mnemos db compact-federation-journal` and scheduled compaction preserve unpublished events, the newest published event per memory and transitions from exportable to ineligible. These transitions retain the audience for consolidations and withdrawals. Other published events qualify for removal once both the event and a published successor for the same memory are older than the cutoff. Receiver tombstones have no expiration.
- Treat changes to the private-export posture, peer scope filters, source identity, or restoration of an older source database as replication reconfiguration. Rebuild affected replicas and reset their cursor/version state; ordinary incremental polling is not a safe full-membership reconciliation for these changes.
- The journal retains identifiers and scope metadata, never deleted content or credentials. It is a replication mechanism, separate from the signed audit chain.

PostgreSQL migration `0063_version_recreation.sql` allows a stable federated ID to be withdrawn and re-created without colliding with its retained version history. New incarnations extend the previous version counter and predecessor.

## Upgrading existing replicas

NCZ MNEMOS migration `0105` queues withdrawals for metadata-designated vault
memories with a sequenced publication audience. Poll through the last page,
including empty pages with `has_more`. Direct subscribers to
`mnemos.federation.memory.>` receive live events only. An older source that
already compacted away the last eligible scope also needs a receiver check.
Perform this one-time reconciliation for each affected peer.

1. Pause source writes and receiver access. Drain pending deliveries through
   the last pre-upgrade message and record the durable consumer's acknowledged
   position. Stop ingestion, upgrade both nodes and keep the receiver offline
   to clients while checking its copies.
2. Inventory existing receiver rows with the exact `federation_source` peer
   name and matching `fed:<peer>:` ID prefix. Include archived, deleted and
   consolidated rows. Remove the prefix once to obtain the remote ID.
3. Check those IDs on the source with the peer's authorized
   `GET /v1/federation/memory/{memory_id}` and its normal `namespace` and
   `category` filters. Keep current content and confirmed consolidations.
   Record withdrawals. For a 404, have the source operator confirm the
   identity and retirement or vault designation. Resolve connection,
   authorization and identity errors before continuing.
4. For each confirmed obsolete copy still present after polling, use the
   receiver's maintenance process with its normal audit configuration.
   Pass the remote ID to the repository inside a transaction.

   ```python
   async with backend.transactional() as tx:
       removed = await backend.federation.confirm_replica_withdrawal(tx, peer_name, remote_id)
   ```

   Expect one removal or zero for an already absent replica. Check any
   mismatch against the inventory. The operation includes archive cleanup,
   reference updates and the configured audit chain. It records the withdrawal
   in the same transaction and preserves the existing receive sequence or
   timestamp.
5. Verify each retired local ID and archive is absent, each retired remote ID
   has `withdrawn = 1` in receive state, and the retained inventory matches
   the source. Resume the same durable consumer after
   its recorded position, then resume source writes and client access.
   Keep the existing receive sequences and peer cursors.

### MySQL and MariaDB receivers

Stop all earlier writers and federation workers before converting the keys.
Back up the database and allow space for a second copy of the receive state
during the upgrade. The receiver moves each case-insensitive group and its
checkpoint into `federation_receive_legacy`, retaining the original peer name
and ID. The first pull checks the source clock against
the previous checkpoint and recorded sequences before replaying from the
beginning. Replay refreshes the exact replica and retires copies the source
has withdrawn. An interrupted pull can repeat pages until it reaches the
saved position.

If startup reports a tagged receive group from an earlier release candidate
with a matching peer name, restore the matching pre-conversion backup
and upgrade it with the current build. Preserve the database from the
interrupted upgrade and account for later writes before restoring.

The receiver keeps each group until replay identifies the checkpoint's
exact ID and establishes receive state for the old key's spelling. The feed
carries the original journal position in `federation_event_sequence` and the
current revision in `federation_sequence`. This lets replay identify a
checkpoint after the source has published a later revision. Replay records
withdrawals under their own IDs, even when they precede another spelling's
checkpoint. Trusted imports wait for exact receive state before
restoring an ID covered by a pending group. Records with known literal
identities outside the groups can be imported during replay. Opaque concepts
whose source IDs are unavailable require the groups to be resolved.

After polling through the final page, check for pending groups.

```sql
SELECT peer_name, remote_id, last_sequence, remote_updated
  FROM federation_receive_legacy
 ORDER BY peer_name, remote_id;
```

If a source reports an earlier checkpoint, stop synchronization and verify
the source database and its journal. Restore the matching source backup or
rebuild the replica from verified current state as a new replication setup.
Keep the receive records throughout ordinary retries. To finish a group
whose saved event was superseded, compacted or unsequenced:

1. Use the inventory procedure above with the source operator. Account for
   all source spellings in the group, including retired IDs and the saved
   spelling in `federation_receive_legacy`. Establish the exact ID the saved
   revision belongs to from the source inventory and available history.
   For a group verified to have had only one ID, use that ID as the checkpoint ID.
2. Pull the current publication for every active ID and confirm each absent
   ID's withdrawal using the repository call above. These operations establish
   exact receive records. If an active spelling has a revision below the
   saved group position and still has no exact record, redispatch it on
   the source and pull again. For a locally deleted replica, replay or the
   verified command below can restore its saved checkpoint without applying
   a later publication. A logged local deletion stays in effect when the
   same revision is replayed. A soft-deleted copy with a different verified
   spelling keeps no sequence until a publication is applied to it.
3. From the receiver's configured maintenance environment, reconcile the
   verified group. Repeat `--remote-id` for any other spellings from the inventory.

   ```sh
   mnemos db reconcile-federation-receive-group PEER SAVED_ID CHECKPOINT_ID --remote-id OTHER_ID
   ```

   The command checks the exact receive records and transfers the saved
   revision fence to the checkpoint ID when that ID is retired. It removes
   the group in the same transaction. If the source history and inventory
   cannot establish which ID owns the revision, retain the group until the
   source operator can verify it from a matching backup or rebuild the peer
   as a new replication setup.

## Replica parity and reconcile (F-15)

A replica can lag or lose rows without the journal ever noticing: the cursor
fenced past them, someone deleted a `fed:<peer>:*` row locally, or a row was
pulled without its vector. `mnemos.domain.federation.parity` compares a
replica with its source and offers a dry-run-first repair.

Both sides are read by keyset page — `fetch_source_export_keyset_page` on the
source and `fetch_parity_page` on the replica — so the sweep is bounded in
memory and never loads the whole table. Every id is classified exactly once:

| population | meaning |
| --- | --- |
| `missing` | exportable on the source, absent from the replica |
| `extra` | `fed:<peer>:*` on the replica, no longer exportable upstream |
| `stale` | present on both sides with a different content hash |
| `null_embedding` | present on the replica without a stored vector |
| `unreachable` | exportable by the source but never on its feed (see below) |

`sample_truncated` is computed against the same cap that bounds `sample`, so a
truncated sample never reports as complete.

### The eligibility gap behind the by-id 404

CHARON's export predicate (`eligible_for_federation_export`) and the feed's
(`eligible_for_federation`) are deliberately not identical:

- The export counts any live, in-scope, non-vault row. It has **no**
  `federation_source` term.
- The feed also excludes rows with `federation_source` / `archived_at` /
  `consolidated_into` set, and the journal triggers only fire for rows whose
  `federation_source` is NULL.

For archived and consolidated rows the difference is correct: those are
revocations, not live content. For a row that itself arrived by federation
there is no publishable event at all, so a replica of a replica can never
receive it. `replica_parity` reports such ids as `unreachable` rather than as a
permanent `missing` deficit, because the two have different fixes.
`tests/test_federation_parity_reconcile.py` pins the gap with
`test_export_definition_is_a_superset_of_the_feed`, and closing it for the
`federation_source` case would need a trigger change on all six backends.

### Reconcile

`reconcile_peer(..., apply=False)` is the default and touches neither side.
With `apply=True` it asks the **source** to re-advertise the missing ids
(`POST /v1/federation/redispatch`) and then runs an ordinary pull. Only the
source can do this: the journal is its own, and the receiver's durable
sequence fence means the original event can never be re-applied. The
redispatch endpoint publishes a new event per still-exportable id and
reserves its sequence immediately, so the event lands strictly after every
sequence already handed out; an event that reused a cursor position would be
invisible to the replica. Reconcile never deletes or overwrites a replica
row.

### Repair rows fenced before the replica fence existed (`repair`, MN-24)

A replica row damaged by a *local* lifecycle sweep (soft-delete, archival, a
local consolidation) **before** the replica fence shipped can never heal: the
receiver's durable sequence fence drops the source's replay before any write,
so the row stays wrong forever and the only fallback is a full re-seed of the
peer. `repair_fenced_replicas(backend, peer_id, dry_run=True)` is the one-off
cleanup; `POST /v1/federation/peers/{id}/repair?dry_run=true`
(`mnemos federation repair <peer> [--apply]`) exposes it. Dry run is the
default and changes nothing: it lists each candidate's `remote_id` and what
is wrong with it (`deleted` / `archived` / `consolidated`).

With `dry_run=false`, per row: same-peer consolidation pointers targeting
the row are detached first (counted in `detached_pointers`, so the blast
radius is visible in the result), then the archive blob is deleted first
(the archive table references the row with `ON DELETE RESTRICT`), then the
local copy, then the row's `federation_receive_state` fence; an audit
`delete` entry is written when the audit chain is on. The detach is scoped
to replicas of the same peer (`federation_source = <peer>`): a LOCAL row
(`federation_source IS NULL`) or another peer's replica that points at the
target keeps its pointer, and if that still blocks the DELETE the row is
reported in `failed` rather than silently detached. After all rows the
peer's journal cursors are cleared, so the next ordinary sync replays from
the source and re-pulls every repaired row as a fresh insert through the
normal write path. Per-row failures are collected in `failed`, never
raised: one bad id does not stop the run.

Two populations are never touched. Rows the source withdrew (the fence says
`withdrawn`) are counted in `skipped_withdrawn`: a revocation must never come
back as live data. Rows whose `metadata` carries the
`federation_consolidation` marker are counted in `skipped_consolidated`: that
marker is what the peer-consolidation tombstone path writes, so it is the
peer's own consolidation applied here, not damage a local sweep did. A dry run
taken after an apply therefore shows an empty candidate list unless new damage
appears.

Test coverage: `tests/test_federation_repair_fenced_replicas.py` (real
SQLite, including a full source→replica→damage→repair→re-sync round trip
that asserts the rows come back with the source's content).

## Locally soft-deleted replicas (`skipped_deleted`, F-2)

A replica an operator has soft-deleted on the receiving node is a lifecycle
decision, not a stale copy. A sync must not quietly overwrite it, and must not
quietly drop the event either: before migration 0069 the write was a no-op on
every backend and the sync still reported a clean run, so the divergence had no
number anywhere in the system.

The receiver now accounts for it:

- `fetch_federated_memory_marker` returns the row **including** `deleted_at`
  on all six backends (previously the Postgres-family lookups filtered
  `deleted_at IS NULL`, so a deleted replica read as *absent*: the
  insert-or-ignore wrote nothing because the row still existed, and nothing was
  counted — SQLite, which had no such filter, behaved differently).
- `_store_memories` inspects that field, increments `skipped_deleted`, and
  skips the write. It does **not** undelete: reviving a replica is a policy
  decision. Same rule on the journaled path (after the versioned-update
  prepare, which clears `deleted_at`) and the unjournaled one.
- Migration `0069_federation_sync_skipped_deleted.sql` adds the
  `skipped_deleted` column to `federation_sync_log` on all five dialect
  directories; `finish_sync_log` takes it as a per-sync **delta** and
  `fetch_sync_log` / `GET /v1/federation/peers/{peer_id}/log` return it.
- One capped WARNING per sync carries the count, not one per row.

`skipped_deleted` is a delta for that sync; `rows_without_embedding` next to it
is the per-peer total. Both are reported in the same summary line.

Test coverage: `tests/test_federation_soft_deleted_marker.py` (real SQLite,
including that the skip count accumulates across pages of a single sync),
`tests/test_federation_marker_postgres_live.py` (a live Postgres, gated on
`MNEMOS_TEST_DB`), and `tests/test_federation_counter_backend_parity.py`
(pins the SQL and the `finish_sync_log` bind count for all six dialects).

**The report this work came from cites `mnemos/persistence/postgres.py:5976-5991`
against commit `0073bb4`; on current master those lookups live at `:5980` and
`:5986` and no longer carry the filter.** File:line leads from that report are
against a 48-commit-older tree — re-read before trusting them.

## What writes journal events, and what is metadata-only (0072)

Measured 2026-11-06 on the production source: **2,382,263** journal events for **31,730** live
memories — **75 events per memory**. A fresh replica replaying that journal in
pages of 100 at ~0.25 s per page needs ~1.6 hours to catch up, spends most of
it re-delivering rows it already has (visible as "no growth for long
stretches"), and the replica pulled 3,959,950 rows for a 29k corpus.

Causes, in order of contribution:

| Cause | Write | Content change? |
|---|---|---|
| Recall bookkeeping | `UPDATE memories SET recall_count = recall_count + 1, last_recalled_at = ...` in `bump_recall_and_get_memory` / `bump_recall_counts` (every dialect) | **no** |
| Embedding / compression touch | `UPDATE memories SET embedding = ...`, distill/compress rewrites | yes (embedding) |
| Lifecycle | soft-delete, archive, consolidate, restore | yes |
| Real edit | `content` / `metadata` / `verbatim_content` / `namespace` / `category` / `permission_mode` | yes |

Recall bookkeeping dominates: it is the highest-frequency write in the system
(every search hit that binds a memory), it does not touch any column the export
predicate `eligible_for_federation` reads, and the current-state resolver does
not put `recall_count` / `last_recalled_at` on the wire. An event appended for
it can therefore only tell a peer *again* about content the peer already has.

Migration `0072_federation_journal_metadata_only` (all five dialect families)
splits the change predicate column-by-column:

* **CONTENT** — `federation_source`, `content`, `category`, `namespace`,
  `owner_id`, `permission_mode`, `deleted_at`, `archived_at`,
  `consolidated_into`, `embedding`, `metadata`, `verbatim_content` → one
  journal event, as before.
* **METADATA-ONLY** — `recall_count`, `last_recalled_at` → **no event**.

The outbox row records which kind it is in `federation_changes.event_kind`
(`content` / `metadata`). A metadata-only write first absorbs any pending
metadata-only rows already queued for that memory and then does nothing else,
so N recalls between publisher passes leave zero extra rows, and a recall
followed by a real edit leaves exactly one content event carrying current
state.

**`seq` is a nullable watermark, not the identity.** `event_id` is the
primary key on every dialect; `seq` is assigned by the publisher, so a queued
row has `seq IS NULL` and a published one does not. The publisher's own
pending selector is `WHERE seq IS NULL`. That is why the absorption predicate
keys on it — it selects *unpublished* rows.

**`event_kind` defaults to `'content'`.** The `ADD COLUMN` default backfills
every pre-existing row (Postgres sets it via a following `ALTER COLUMN …
SET DEFAULT`). Rows written by the publisher's re-advertise path, which names
neither `seq` nor `event_kind`, also inherit `'content'`. So no row can be
left with a NULL kind and escape both branches.

**Absorption is strictly per-memory.** Every absorption `DELETE` is keyed on
`memory_id = NEW.id` (SQLite, Postgres, MySQL, MariaDB), `memory_id = n.id`
(Db2) or `memory_id = :NEW.id` (Oracle), *and* on `seq IS NULL` *and*
`event_kind = 'metadata'`. Dropping the memory key would make one recall wipe
every other memory's pending metadata row — a defect every single-memory test
would still pass.

**Both branches absorb.** The content branch deletes any pending metadata-only
row for the memory *before* appending its content event, because that event
already carries the current state — leaving both queued would deliver the same
row twice. This matters on the single-trigger dialects (Postgres, MySQL,
MariaDB, Db2, Oracle), where one statement can change a content column and
`recall_count` together. SQLite splits the two into disjoint `AFTER UPDATE OF`
triggers, so a single statement cannot reach both branches and its content
trigger needs no delete.

Sequenced rows are never deleted by either branch: a published event is
journal history, and rewriting it would move a peer's cursor semantics.
Immutable published history is the point; only *pending* rows coalesce.

**The trigger never inserts an `event_kind='metadata'` row.** That is the
whole point: the counter may not be journaled. The absorption `DELETE
(federation_changes … WHERE memory_id = ? AND seq IS NULL AND event_kind =
'metadata')` therefore targets rows this trigger did not create — rows left
pending by a node still on pre-0072 code, by a restored backup, or by a
replica that has not applied this migration yet. On a clean 0072 node it
matches nothing and costs one indexed lookup; on a fleet mid-upgrade it
reclaims the stale rows. It is deliberately restricted to
`seq IS NULL` *and* `event_kind='metadata'` *and* one `memory_id`, so it can
never delete a published event or a queued content event. Both properties are
pinned in `tests/test_federation_journal_metadata_only_static.py`, and the
absorption itself is driven against a real SQLite database in
`tests/test_federation_journal_metadata_only.py`.

Already-queued rows are left untouched; the publisher coalesces pending rows per
memory on its own (one event per memory per pass, current state attached), so a
node that has not applied 0072 yet is still not a correctness problem.

### Per-dialect notes

* **PostgreSQL / MySQL / MariaDB / Db2 / Oracle** — the content/metadata
  decision is an explicit value comparison, not `UPDATING()` (0068: `UPDATING()`
  is true even for a same-value write, so it cannot be used to decide whether
  anything changed).
* **SQLite `IS NOT` is intentional, not a bug.** `IS NOT` is SQLite's
  null-safe inequality: it is true for `a='x' b='y'`, true for `a=NULL b='z'`,
  and false for `a=NULL b=NULL`. `<>` would be the wrong operator here —
  `NULL <> 'keep this'` evaluates to NULL, so every change *to* or *from* NULL
  (`verbatim_content` clearing, a nullable `owner_id`) would silently stop
  being journalled. `IS NOT` is also the convention the pre-existing 0062 /
  0064 / v7_2 SQLite triggers already use. Replacing it with `<>` breaks
  absorption and drops null-transition events; both are pinned by tests.
* **SQLite** — two disjoint `AFTER UPDATE OF` triggers with disjoint column
  lists: `fed_journal_update` enumerates the content columns only (so a recall
  bump can never match it) and `fed_journal_update_metadata` names exactly the
  two bookkeeping columns. Disjoint by construction, so the unspecified firing
  order of overlapping triggers does not matter.
* **Column scoping everywhere** — every dialect except Postgres fires only for
  statements whose `SET` list names a journaled column. That is not an
  optimisation, it is what makes the METADATA-ONLY branch *absorb* rather than
  merely stay silent: a statement that touches nothing but
  `recall_count`/`last_recalled_at` must still delete the pending metadata-only
  rows for that memory, and a trigger that never fires cannot do that. Postgres
  fires per row for any UPDATE, so it branches on values alone.
* **Oracle** — `content` / `metadata` / `verbatim_content` are CLOBs, compared
  with `DBMS_LOB.COMPARE`; the vector column with `VECTOR_DISTANCE`.
* **Db2** — no `ELSIF`; the split is computed into INTEGER flags and branched
  with `IF` / `ELSEIF`.

## Removing a peer (`DELETE /v1/federation/peers/{peer_id}`)

A peer is not one row. The node keeps durable state *about* a peer: the
journal cursor that says where the last pull stopped, the sync-log rows of
every pull attempt, the receive fence that rejects a replayed inbound event
and — on the engines that keep them — the consolidation tombstones. The
removal takes all of it, in one transaction, and it covers **both keys** of
the peer:

| state | key | removed with the peer |
| --- | --- | --- |
| `federation_peer_cursors` | peer ID | yes |
| `federation_sync_log` | peer ID | yes |
| `federation_receive_state` | peer NAME | yes |
| `federation_consolidation_tombstones` | peer NAME | yes on Oracle/Db2; `0` on SQLite/Postgres/MySQL/MariaDB |

Every engine returns the same four state kinds, so the engines stay
parity-equivalent: Oracle and Db2 keep the tombstones in a side table and
delete the rows; the other four record consolidation in-place on the row
(`memories.consolidated_into`, which is content, not sync state) and report
`0` rather than omitting the kind.

The receive fence and the consolidation tombstones are keyed by peer NAME,
so they outlive the row that named them. A peer registered again under the
same name would inherit that fence, and the inherited fence is not merely
stale — it is permanent: it holds the highest sequence this node ever
accepted from that name, so every event of the new incarnation is rejected
as a replay and the peer never syncs at all. Removing the fence with the
peer is what lets the re-created peer receive its first event.

**Retention policy.** No row scoped to a deleted peer is retained. The sync
log is peer-scoped, so it goes with the peer — which is what the
`ON DELETE CASCADE` foreign key already does on the engines that declare
one (SQLite, PostgreSQL, MySQL, MariaDB); the explicit delete keeps the
engines that declare no foreign key (Oracle, Db2) at parity. A retained
peer-scoped row could be misread as belonging to a future peer that reuses
the same name, so the audit trail of a removal is the operator's own access
log, not a leftover row in the database.

Only the peer's *sync state* is removed. The replica content rows
(`memories.federation_source` = peer name) are content this node holds,
not sync state: they stay, and a peer registered again under the same name
re-pulls and updates them.

**Concurrent sync.** A sync reads the peer, checks its schema and pulls a
page before it writes anything, so a removal can land in that window. The
sync takes the peer's row lock in the same transaction as its replica
writes and its cursor write, so the outcome is one of two: the removal
committed first and the sync sees no peer and writes nothing, or the sync
holds the lock and the removal waits for it and then purges what the sync
wrote. Neither leaves an orphaned cursor, log row or fence behind.
