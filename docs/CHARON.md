# CHARON — memory portability

CHARON is MNEMOS's memory portability subsystem. It exports memories from one
MNEMOS deployment and imports them into another, in a directory format that is
readable as plain files and validated against a published schema.

CHARON ships inside `mnemos-core`. There is no separate distribution and no
extra to install for import, export, or migrate-in.

Code:

| Path | Role |
|---|---|
| `mnemos/portability/charon.py` | Bundle export/import, backend-aware export/import, sidecars |
| `mnemos/portability/mif.py` | Memory row ↔ MIF concept mapping, Markdown↔JSON-LD, schema validation |
| `mnemos/tools/memory_export.py` | `mnemos export` tool; `mif` subcommand writes a bundle |
| `mnemos/tools/memory_import.py` | `mnemos import` tool; `mif` subcommand reads a bundle |
| `mnemos/tools/adapters/` | Migrate-in adapters for other memory systems |
| `mnemos/tools/styx/source.py` | STYX backup uses the backend-aware export |

## What it is

CHARON reads and writes a **MIF 1.0 bundle**. A bundle is a directory, not a
single file:

```
<bundle>/
  mif-manifest.json              # spec version, schema $id, concept index
  semantic/<uuid>.md             # one concept file per memory
  episodic/<uuid>.md
  procedural/<uuid>.md
  _sidecars/                     # optional, backend-aware exports only
    memories.jsonl
    kg_triples.jsonl
    memory_versions.jsonl
    compression.jsonl
```

Concept files are [MIF 1.0](https://mif-spec.dev) Markdown documents: YAML
frontmatter plus a body. The frontmatter is authoritative on import. The
directory layout follows MIF's path-style relationship targets
(`/semantic/other-concept.md`), and `mnemos/portability/charon.py` is the
file-tree layer on top of the row→concept mapping in
`mnemos/portability/mif.py`.

The manifest (`mif-manifest.json`, written as `charon.MANIFEST_NAME`) records
`mif_version` (`1.0.0`), the schema `$id`
(`https://mif-spec.dev/schema/mif.schema.json`), the MIF `@context`, the
generator name, the concept `count`, and a `concepts` array of
`{"@id", "conceptType", "path", "mnemos_id"}` entries. Backend-aware exports
add `backend`, `sidecars_included`, an optional `sidecars` block, and vault
flags.

## MIF and MPF

**MIF 1.0 is the native portability format.** `@id` is `urn:mif:<uuid>`, where
the UUID is a deterministic UUIDv5 of the MNEMOS id (`mnemos_id_to_uuid`), so
the same memory always produces the same `@id`. The original id is kept in
`properties["mnemos:id"]` and the manifest entry's `mnemos_id`.

The concept base type (`conceptType`) is `semantic`, `episodic`, or
`procedural`. It resolves in this order:

1. a native `mif_type` on the row,
2. `metadata.mif_type`,
3. a category-based fallback map (`category_to_mif_type`; unknown categories
   resolve to `semantic`).

**MPF is the legacy envelope.** It is still emitted with `--format mpf` and
still read on import, but it is not what CHARON writes by default. Existing MPF
dumps convert offline with `mnemos.tools.mpf_to_mif`. The MPF specification
remains in `docs/MEMORY_EXPORT_FORMAT.md`.

Field mapping (MNEMOS row → MIF concept), from `docs/mif-native-adoption.md`:

| MNEMOS | MIF JSON-LD | Markdown frontmatter |
|---|---|---|
| `id` | `@id` (`urn:mif:` + UUIDv5) + `properties["mnemos:id"]` | `id` (UUID) |
| `mif_type` / category map | `conceptType` | `type` |
| `content` | `content` | body |
| `created` / `updated` | `created` / `modified` | `created` / `modified` |
| `namespace` | `namespace` | `namespace` |
| `category`, `subcategory` | `tags` + `properties["mnemos:*"]` | `tags`, `extensions` |
| `source_agent` / `source_provider` / `source_model` / `source_session`, `quality_rating` | `provenance.*` | `provenance.*` |
| `embedding_model`, `embedding_dim` | `embedding.*` | `embedding.*` |
| `compressed_content` | `summary` | `summary` |

## Universal ingest

Two commands cover ingest from files and other systems:

- `mnemos import <path> --from <source>` selects the reader. Valid
  `--from` values are `mpf`, `mif`, `mem0`, `letta`, `graphiti`, `cognee`,
  `mempalace`, and `docling`. Without `--from`, a `.mpf`, `.json`, or
  `.jsonl` suffix is read as MPF.
- `mnemos import-doc`, `mnemos import-project`, and
  `POST /v1/documents/import` handle documents (see
  [DOCLING.md](DOCLING.md)).

Common options on the tool subcommands (`--endpoint`, `--api-key`,
`--dry-run`, `--preserve-metadata`, `--owner-id`, `--namespace`) are in
`mnemos/tools/memory_import.py::_add_common_args`. `--endpoint` defaults to
`http://localhost:5002`.

## Migrate-in adapters

The adapters in `mnemos/tools/adapters/` convert another system's records into
the MPF envelope, which is then imported through the normal import path:

| System | Module | Reads |
|---|---|---|
| Mem0 | `mnemos/tools/adapters/mem0.py` | Qdrant collection (offline) or the hosted Mem0 Platform |
| Letta | `mnemos/tools/adapters/letta.py` | Letta SQLite archive or server |
| Graphiti | `mnemos/tools/adapters/graphiti.py` | Kuzu database or Neo4j |
| Cognee | `mnemos/tools/adapters/cognee.py` | A Cognee dataset |
| MemPalace | `mnemos/tools/adapters/mempalace.py` | A MemPalace palace |

`mnemos import` maps a locator to the adapter's own arguments
(`_adapter_source_args` in `mnemos/cli/main.py`): for Mem0 a URL selects
`--qdrant-url` and a path selects `--qdrant-path`; for Letta a URL selects
`--mode server --base` and a path selects `--mode sqlite --db`; for Graphiti a
directory selects `--backend kuzu --kuzu-db` and anything else selects
`--neo4j`; Cognee uses `--dataset`; MemPalace uses `--palace`.

The adapters are shape-converters over plain dicts and do not import the peer
SDKs at runtime. Field-loss policy and the per-adapter contract are documented
in `mnemos/tools/charon_peers/README.md`.

## Bundle format and identity mapping

Export writes one Markdown file per memory at
`<conceptType>/<uuid>.md` and an entry in the manifest. Import:

1. reads the manifest's `concepts` list and resolves each `path` inside the
   bundle root (absolute paths and paths that escape the root are rejected by
   `_resolve_bundle_path`);
2. if there is no manifest, walks `*.md` under the directory recursively, so a
   hand-authored MIF directory imports too;
3. parses each file with `markdown_to_concept` and maps it back with
   `concept_to_memory`.

Identity:

- **Export** — `id` → `@id = urn:mif:<uuid5(id)>`, with `properties["mnemos:id"]`
  carrying the original id.
- **Import (tool path)** — `MifImporter` posts each memory to `POST /v1/memories`;
  `--preserve-metadata` routes through `POST /v1/import` with
  `preserve_owner=true`, which keeps `id`, `owner_id`, `namespace`, timestamps,
  and provenance. `preserve_owner=true` requires a root bearer token (403 for
  any other caller); the token is passed with `--api-key`, which the tool does
  not read from the environment.
- **Import (backend path)** — `import_bundle_to_backend(preserve_ids=True)`
  re-creates the original `mem_…` ids from `properties["mnemos:id"]`. With
  `preserve_ids=False` a fresh UUID4-hex `mem_…` id is minted, because the
  backend insert contract requires a caller-supplied id.

### Sidecars

KG triples, memory versions, and compressed variants have no clean home in MIF
1.0: a MIF `Relationship` needs a bundle-relative concept path or a `urn:mif:`
identifier as its target, memory versions carry commit-graph fields, and
compression rows are pipeline audit rows. CHARON therefore writes them to
`_sidecars/*.jsonl`, one JSON object per row, and records presence and counts
in the manifest. An importer that finds `sidecars_included: true` replays each
sidecar through the matching repository.

### Vault memories

The `vault` namespace is handled explicitly by
`export_bundle_from_backend(include_vault=..., redact_vault=...)`:

| `include_vault` | `redact_vault` | Result for a vault memory |
|---|---|---|
| `False` (default) | any | Absent from the bundle entirely |
| `True` | `True` | Present with body `[CONTENT ENCRYPTED]`, provenance ref `redacted`, version/compression/KG sidecar rows dropped |
| `True` | `False` | Present in full, secrets included — the complete backup |

`include_vault=True, redact_vault=False` writes live secrets to the bundle in
cleartext. Encrypt that directory at rest, or restrict access to it.

## Entry points

### CLI

| Command | What it does |
|---|---|
| `mnemos export --format mif --out DIR` | Writes a MIF bundle by reading `GET /v1/export` |
| `mnemos export --format mpf --out FILE` | Writes the legacy MPF envelope |
| `mnemos import DIR --from mif` | Imports a MIF bundle |
| `mnemos import FILE --from mpf` | Imports an MPF envelope or JSONL |
| `mnemos import <locator> --from mem0\|letta\|graphiti\|cognee\|mempalace` | Runs the matching adapter |
| `mnemos import FILE --from docling` | Document ingest (see [DOCLING.md](DOCLING.md)) |
| `mnemos validate-mpf FILE` | Validates an MPF envelope |

`mnemos export --format mif` accepts `--format`, `--out`, `--owner-id`, and
`--namespace` — and nothing else. In particular it has **no `--limit` and no
`--category`**: the CLI forwards only those four to
`mnemos.tools.memory_export`. `--limit` and `--category` exist on the tool
only, so use the direct invocation below when you need them.

An export contains only what the caller's token can read. Unless the token is a
root token, a bundle can be limited to the caller's own owner and namespace, so
omitting `--namespace` does not by itself produce a complete deployment export.
Check the scope of the token before treating a bundle as a full migration.

`mnemos import DIR --from mif` accepts `--owner-id` and `--namespace` (both
appended to the tool call). `--preserve-owner` is accepted by the command but
is an MPF-only switch — `mnemos import` appends `--preserve-metadata` only for
`--from mpf`, so `mnemos import ... --from mif --preserve-owner` imports
without preserving ids or ownership; use the direct tool invocation for the
metadata-preserving MIF import.

The underlying tools can be called directly:

```bash
python -m mnemos.tools.memory_export mif --out ./bundle --endpoint http://localhost:5002
python -m mnemos.tools.memory_import mif --source ./bundle --endpoint http://localhost:5002
```

`memory_export mif` takes `--out`, `--endpoint`, `--api-key`, `--category`,
`--owner-id`, `--namespace`, `--limit`, and `--mpf-version`.
`memory_import mif` takes `--source`, `--endpoint`, `--api-key`, `--dry-run`,
`--preserve-metadata`, `--owner-id`, and `--namespace`.

### Python

```python
from mnemos.portability import charon

# In-memory list of memory dicts -> bundle directory
manifest = charon.export_bundle(memories, "./bundle")

# Bundle directory -> list of memory dicts
memories = charon.import_bundle("./bundle")
```

Backend-aware, with sidecars and a single transaction on import:

```python
manifest = await charon.export_bundle_from_backend(backend, "./bundle")
report = await charon.import_bundle_to_backend(backend, "./bundle")
```

`export_bundle_from_backend` walks memory rows page by page (default page size
200), applies the vault and archive policy, writes the concept layer and the
full-row sidecar one row at a time, and records the backend class name in the
manifest. `import_bundle_to_backend` returns
`{"memories_inserted", "memories_skipped", "kg_triples_inserted",
"memory_versions_inserted", "compressed_variants_inserted"}` and treats a
duplicate memory id as an idempotent skip, so a bundle can be re-applied.

### HTTP

The REST surface in `mnemos/api/routes/portability.py` carries the MPF
envelope: `GET /v1/export` and `POST /v1/import`. A MIF bundle is written and
read by the CLI tools, which call `GET /v1/export` for their source rows.

For the exact flags of each export and import command, see the CLI flag
reference in [Entry points](#entry-points) above.

A single memory round-trips as one file. A memory with id
`mem_1782675392144_3ba026`, category `decisions`, subcategory `architecture`,
and `source_agent` `claude` is written to
`semantic/f177b1b2-0b02-5fbc-9bcb-efbb871b89e9.md` as:

```markdown
---
id: f177b1b2-0b02-5fbc-9bcb-efbb871b89e9
type: semantic
created: '2026-06-28T20:00:00+00:00'
modified: '2026-06-28T20:00:00+00:00'
namespace: default
tags:
- decisions
- architecture
provenance:
  '@type': Provenance
  agent: claude
  confidence: 0.85
extensions:
  mnemos:id: mem_1782675392144_3ba026
  mnemos:category: decisions
  mnemos:subcategory: architecture
---

MNEMOS adopts MIF natively.
```

The id in `extensions["mnemos:id"]` is the MNEMOS row id; the frontmatter `id`
is the UUID that id hashes to, and the manifest entry records both. Importing
this directory without a manifest works because import falls back to a `*.md`
walk.

## Limits

- **Bundle, not single file.** MIF export requires a directory. A file path
  fails.
- **Concept layer carries memories only.** KG triples, memory versions, and
  compressed variants travel in `_sidecars/` and only on the backend-aware path.
  The CLI tools write the concept layer only.
- **Sidecar cap.** Each sidecar is capped at 1,000,000 rows
  (`SIDECAR_HARD_LIMIT`). When the cap is reached the manifest marks the
  sidecar `truncated` rather than dropping rows silently.
- **Export page size.** A single `GET /v1/export` request returns at most
  `_EXPORT_HARD_LIMIT` = 10,000 rows; `limit` must be `1..10000` or the server
  answers 422. `--limit` (tool default 10000) sets that per-page size and is
  not a cap on the total export — `memory_export` pages to exhaustion, so a
  corpus larger than 10,000 memories exports with the default. `mnemos export`
  has no `--limit` flag at all and always uses the tool default.
- **Preserving ids and ownership needs a root token.** Without
  `--preserve-metadata` the destination assigns ownership and fresh ids.
- **`preserve_ids=False` mints new ids.** The backend insert contract requires a
  caller-supplied id, so this mode generates a fresh `mem_…` UUID4-hex id rather
  than leaving it to the backend.
- **Embeddings are not interpreted across models.** Changing embedding model
  between export and import means embeddings are regenerated, not converted.
- **No vault content by default.** Vault-namespace memories are excluded unless
  `include_vault=True` is passed to the backend-aware export.
- **Manifest paths are constrained.** Absolute paths and paths outside the
  bundle root are rejected on import.
- **Generated files are owner-only.** Bundle files are created mode `0600`
  without following symlinks (`_private_export_open`).

## See also

- [docs/MEMORY_EXPORT_FORMAT.md](MEMORY_EXPORT_FORMAT.md) — MIF 1.0 overview and
  the legacy MPF specification.
- [docs/mif-native-adoption.md](mif-native-adoption.md) — mapping decisions,
  phase status, and module/test inventory.
- [docs/DOCLING.md](DOCLING.md) — document conversion into memory.
- [docs/STYX.md](STYX.md) — scheduled encrypted backups built on the
  backend-aware export.
- `mnemos/tools/charon_peers/README.md` — peer adapter contract.
