# MPF v0.3 resumable cross-request export snapshots

Status: accepted. Gating flag: `mpf_version=0.3` (plus `mpf_version=0.3.x`).
Legacy `0.1.x`/`0.2.x` behaviour is untouched.

## Problem

`stream_export` holds ONE `repeatable_read` readonly transaction open and
emits every page over a single HTTP response. A client that fetches pages as
independent HTTP requests (page 1, disconnect, page 2 later) has no stable
snapshot: memory rows are keyset-paginated, but the deletion-log sidecar only
carries a best-effort `export_as_of` cap. Rows committed between page 1 and
page 2 can sort below the keyset and be skipped, and nothing binds page 2 to
page 1's scope, window, or sidecars.

## Design

A resumable export is a short-lived server-side snapshot record plus an
opaque cursor the client round-trips:

1. `POST /v1/export/snapshots` opens one `repeatable_read` readonly
   transaction, stamps `export_as_of` from `fetch_server_now`, walks the
   export keyset to collect the ordered memory-id list and the deletion-log
   id list (ids only, bounded by `MNEMOS_EXPORT_SNAPSHOT_MAX_IDS`, default
   200000), builds the sidecars for page 0 via `_build_export_sidecars`,
   stores that document under a random snapshot id in the existing `state`
   table (`owner_id='export'`, `namespace='snapshots'`, JSON value with
   `expires_at` inside the value, since `state` has no TTL column), and
   returns `{snapshot_id, cursor, expires_at}`.
2. `GET /v1/export/snapshots/{id}/records?cursor=...` serves one page per
   request from the stored id list: it re-reads each row by id
   (`fetch_memory_by_id`), serializes with the same `_memory_to_record`
   helper the live path uses (and scopes `wasInfluencedBy` provenance
   through `_scope_record_provenance`, like the live 0.2/0.3 path), and
   returns the next cursor when more records remain. Page 0 carries the
   revalidated sidecars for the entire export. The
   snapshot also stores EVERY deletion-log id drained at open time, and
   page 0 reports the full `tombstone_count`, so a capped `deletion_log`
   sidecar cannot make the client think tombstones beyond the cap are
   absent.
3. `DELETE /v1/export/snapshots/{id}` removes the record early; a sweeper
   (`purge_expired_export_snapshots`) deletes expired records.

## Cursor identity, expiry, foreign-cursor rejection

- Cursor = `base64url(JSON({v:3, sid, page, offset, scope_hash}))`, where `scope_hash`
  is the sha256 of the snapshot's scope (owner, namespace, category, flags,
  mpf_version) and `offset` is the absolute start of the slice the cursor
  opens. The server compares the cursor `sid` to the URL id, checks
  `v == 3`, verifies the scope hash matches the stored snapshot, and rejects
  anything else with 400/404. There is no cross-snapshot cursor reuse.
- `limit`/`offset` on the page route are per-request windows, not snapshot
  state. The page-0 cursor binds the opening offset (an `offset` passed to
  `POST /v1/export/snapshots` is carried into it), and every following
  cursor carries the absolute start of its own slice, so changing `limit`
  — or omitting it so it defaults to 1000 — between requests never skips
  or duplicates a record.
- Cursors carry no authority by themselves: scope is re-authorized against
  the caller on every page (`_resolve_export_scope`), and a non-root caller
  may only read snapshots whose owner/namespace match their own identity.
  A snapshot opened with `include_secrets` (root-only at open time) is
  root-only to READ as well: a leaked snapshot id does not downgrade the
  gate, `_authorize_snapshot` re-checks it on every page and delete.
- Expiry: `MNEMOS_EXPORT_SNAPSHOT_TTL_SECONDS` (default 3600, minimum 60).
  Expired snapshots read as 410 with a "re-open" hint; the sweeper removes
  them. Retention is bounded twice: a per-snapshot id-list cap and a
  `purge_expired_export_snapshots` pass that keeps at most
  `MNEMOS_EXPORT_SNAPSHOT_MAX_LIVE` (default 100) newest live records.

## Consistency

Opening the snapshot fixes the list of candidate IDs. Each page checks
eligibility again and reads current content. Page 0 marks a missing or
superseded main head so a restore can complete the history from the live
record. Later pages cannot revise the sidecars. If a later record's main
head has changed since opening and its original history was complete,
the server returns HTTP 409. Discard the partial export and open a new
snapshot. Exports without history continue to serve current content.

## Rollback

Remove the three snapshot routes and the `0.3` branch in
`_resolve_export_version`; `stream_export` and the `0.1`/`0.2` envelope path
are unchanged and keep working.
