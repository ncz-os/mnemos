# Memory supersession

Status: design, 2026-12-21. Not implemented.

## Problem

A memory can be replaced by a later decision without being edited. Search then
returns the old memory with nothing on it to say it no longer holds, and an old
note that reads as certain is worse than no note. The fix is to let an agent
mark the old memory as superseded by a newer one, on a given day, for a given
reason, while keeping the old memory and its history for the "why".

Editing a memory in place (`update_memory`) already handles the single-memory
case: search reads only the current version, and older versions stay in the
version DAG. Supersession covers the two-memory case: memory B replaces memory A.

## What exists today

- Every backend has `memories.consolidated_into` and `memories.consolidated_at`
  (migration 0045 and the 0061d MORPHEUS parity migrations).
- Oracle and Db2 migration `0107` widens the consolidation target to the full 100-character
  memory ID width.
- MORPHEUS consolidation and content-hash dedup set them; nothing else does.
- The domain model exposes `superseded_by` (from `superseded_by` or
  `consolidated_into`, `mnemos/domain/models.py`).
- REST list and search accept `exclude_superseded` and `current_only`.
  Postgres filters `consolidated_into IS NULL`. `mnemos/domain/search/decay.py`
  ranks superseded rows behind current ones.
- The MCP surface exposes none of this. `search_memories` and `list_memories`
  have no filter argument, and their output does not show that a memory was
  superseded.

## Design

Reuse `consolidated_into` / `consolidated_at` as the supersession pointer. Do
not add a second pointer column, so dedup, consolidation and agent supersession
stay one concept with one filter.

### Write path

`POST /v1/memories/{id}/supersede` with body
`{"superseded_by": "<memory id>", "reason": "<text, optional, max 1000>"}`:

- Both memories must exist, not be deleted, and be visible and writable to the
  caller (same ACL and namespace checks as `update_memory`).
- Self-supersession and cycles are refused: walk the `consolidated_into` chain
  from the new memory; if it reaches the old one, return 409.
- Sets `consolidated_into = new_id`, `consolidated_at = now()` on the old
  memory and records the reason and actor in the old memory's metadata under
  `supersession`: `{"by": new_id, "at": iso8601, "reason": text, "actor": principal}`.
- Writes a version commit on the old memory (message `superseded by <new_id>`),
  so the DAG records when and by whom the change was made. It also appends an
  audit-chain entry and emits a `memory.superseded` webhook/NATS event.
- Idempotent: superseding with the same target again returns 200 and changes
  nothing.

`DELETE /v1/memories/{id}/supersede` clears the pointer, with a version commit
`supersession withdrawn`. It also clears pointers that consolidation set, so
an agent can undo a wrong dedup.

### Read path

- Search and list results carry `superseded_by`, `superseded_at` and
  `superseded_reason` (null when current).
- Default behavior is unchanged: superseded memories are still returned,
  ranked behind current ones. `exclude_superseded=true` (or `current_only`)
  removes them. This keeps the "why" reachable without hiding it.
- `get_memory` on a superseded memory returns it with the same fields.

### MCP

- New tool `supersede_memory(memory_id, superseded_by, reason?)` and
  `unsupersede_memory(memory_id)`.
- `search_memories` and `list_memories` gain `exclude_superseded` (default
  false).
- Text output puts one line above a superseded memory's content:
  `SUPERSEDED on <date> by <new id>: <reason>`. An agent reading the result
  cannot miss it.
- `docs/MCP_TOOLS.md` and the tool-count test move with the new tools.

### Backends

Postgres, MySQL/MariaDB, SQLite, Oracle and DB2 each implement the write path
in their repository, behind a new ABC method
`supersede_memory(old_id, new_id, reason, actor)` /
`clear_supersession(old_id, actor)` in `mnemos/persistence/base.py`. A contract
test runs against every engine arm (the factory pattern the other contract
suites use). Check that every backend applies the `exclude_superseded` filter
in search as well as list; fix any that only filter in Python.

## Tests

- Contract suite, every engine: supersede, idempotent repeat, self and cycle
  refused (409), cross-namespace and no-write-access refused, unsupersede,
  filter on and off in search and list, fields present, version commit
  written, metadata `supersession` set and cleared.
- MCP: tool schemas, banner line in text output, `exclude_superseded` passes
  through.
- Route tests for 404 (missing either memory), 403, 409.

## Out of scope

- Automatic contradiction detection (finding that B contradicts A without an
  agent saying so). Possible later as a MORPHEUS proposal that an agent or
  operator accepts.
- Superseding knowledge-graph triples: they already carry `valid_until`.
