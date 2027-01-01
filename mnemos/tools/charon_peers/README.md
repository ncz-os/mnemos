# CHARON Peer Adapters

Pure-Python converters between MPF v0.1.x envelopes and the native
record shapes of five other agent-memory systems. **No runtime
dependency on the peer SDKs** — these are shape-converters that work
on plain dicts, so they can ship in the MNEMOS tree without dragging
in mem0 / letta / graphiti / cognee / mempalace as install-time deps.

The full bidirectional test rig (which does install each peer in its
own venv and runs round-trips end-to-end) lives outside this repo.
See the announcement matrix for results.

## Contract

The shipped peer adapters live under `mnemos/tools/adapters/` (one module per
system) and expose a uniform CLI + Python surface:

- `iter_records(...)` — stream native records from the peer's export or store
- `build_envelope(...)` — assemble a versioned MPF envelope (with sidecars where
  supported)
- `main(argv=None)` — CLI entry point (also invoked by `mnemos import --from <peer>`)

## Five adapters

| System | Adapter file | Native record | Sidecar fit |
|---|---|---|---|
| Mem0 | `mnemos/tools/adapters/mem0.py` | `Memory` (id + memory + user_id + agent_id + metadata + categories) | kg_triples ↔ Graph Memory mode; memory_versions ↔ history() endpoint |
| Letta | `mnemos/tools/adapters/letta.py` | `Passage` (id + text + archive_id + organization_id + tags) | None native — passages have no version model. Map archive_id ↔ namespace |
| Graphiti | `mnemos/tools/adapters/graphiti.py` | `EpisodicNode` + `EntityNode` + `EntityEdge` (graph-native) | kg_triples ↔ EntityEdge with valid_at/valid_until match 1:1 |
| Cognee | `mnemos/tools/adapters/cognee.py` | `DataPoint` subclass + extracted graph | kg_triples ↔ post-cognify graph nodes/edges |
| MemPalace | `mnemos/tools/adapters/mempalace.py` | drawer entry (text + wing + room + drawer) + diary | kg_triples ↔ temporal entity-relationship graph (SQLite-backed) |

## Field-loss policy

Adapters preserve everything they can; everything they can't goes to
metadata under a namespaced key. Field-loss is documented per-adapter
in the docstring (which fields survive, which go to metadata, which
are dropped because the peer has no equivalent slot).

The CHARON design assumes `additionalProperties: true` everywhere in
MPF, so a producer-side field that doesn't fit one peer can still
round-trip through MNEMOS unchanged.

## Status

All five adapters are shipped under `mnemos/tools/adapters/` and wired into
`mnemos import --from {mem0,letta,graphiti,cognee,mempalace}`.
