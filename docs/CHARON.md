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
| `mnemos/portability/container.py` | MIF Container Profile (`*.corpus.json`) pack and unpack |
| `mnemos/tools/memory_export.py` | `mnemos export` tool; `mif` subcommand writes a bundle |
| `mnemos/tools/memory_import.py` | `mnemos import` tool; `mif` subcommand reads a bundle |
| `mnemos/tools/adapters/` | Migrate-in adapters for other memory systems |
| `mnemos/tools/styx/source.py` | STYX backup uses the backend-aware export |

## What it is

CHARON reads and writes a **MIF v1.5.0 bundle**. A bundle is a directory, not a
single file:

```
<bundle>/
  .mif/config.yaml               # conformance statement (MIF spec 13.4)
  mif-manifest.json              # spec version, schema $id, concept index
  semantic/<uuid>.md             # one concept file per memory
  episodic/<uuid>.md
  procedural/<uuid>.md
  _sidecars/                     # optional, backend-aware exports only
    memories.jsonl
    kg_triples.jsonl
    memory_versions.jsonl
    compression.jsonl
    memory_branches.jsonl
    tombstones.jsonl
```

Concept files are [MIF](https://mif-spec.dev) Markdown documents: YAML
frontmatter plus a body. The frontmatter is authoritative on import. The
directory layout follows MIF's path-style relationship targets
(`/semantic/other-concept.md`), and `mnemos/portability/charon.py` is the
file-tree layer on top of the row→concept mapping in
`mnemos/portability/mif.py`.

The manifest (`mif-manifest.json`, written as `charon.MANIFEST_NAME`) records
`mif_version` (`1.5.0`), the schema `$id`
(`https://mif-spec.dev/schema/mif.schema.json`), the MIF `@context`, the
generator name, the concept `count`, and a `concepts` array of
`{"@id", "conceptType", "path", "mnemos_id"}` entries. Backend-aware exports
add `backend`, `sidecars_included`, an optional `sidecars` block, and vault
flags.

An import holds each concept file to its manifest entry. A file that no
longer states the `mnemos_id` the entry records (`properties["mnemos:id"]`),
or states another, is refused, and so is a concept that carries the `@id` of a memory row in the bundle without stating that row's id.
The rows a bundle keeps for a memory, its vault designation among them, follow
the memory by these ids; put the property back or export the bundle again.

## Conformance

CHARON writes **MIF v1.5.0, conformance level 3 (Full)** in `.mif/config.yaml`
when validation is enabled, the body links match the frontmatter relationships
and every custom relationship type can be declared. Otherwise it keeps the
relationships and omits the conformance statement.

```yaml
mif_version: 1.5.0
conformance_level: 3
extensions:
- mnemos
```

Level 2 adds four things to Level 1 (MIF specification 13.2), each filled only
from data the store holds:

| Level 2 item | Source in MNEMOS |
| --- | --- |
| Namespace support | the memory's namespace |
| Entity references | typed subjects and objects of the knowledge-graph rows stored for the memory |
| Relationship types | replacement and lineage links, and graph rows whose subject and object are both memories; types outside the MIF list are written as `mnemos:<predicate>` and declared in `.mif/config.yaml` |
| Temporal metadata | `created`, `modified`, and `temporal` (`recordedAt`, validity dates when the memory has them) |

A memory with no typed graph rows has no entity references: none are made up.
`tests/test_mif_level2_cross_backend.py` exports a store filled through the
ordinary write paths and, when `MNEMOS_MIF_CHECKOUT` names a checkout of the
MIF repository at v1.5.0, runs the official checks on the result
(`okf_validate.py`, `mif_convert.py roundtrip`, `validate_container.py`). MIF
publishes no separate per-level checker; these three are its checks.

Level 3 adds seven items (MIF specification 13.3). Every Level 3 field is
optional in MIF; each one is written only when the store holds the data:

| Level 3 item | Source in MNEMOS | Not stated |
| --- | --- | --- |
| Bi-temporal model | valid time from the memory's validity record (`validFrom`, `validUntil`; a replaced memory stops being valid when it was replaced), transaction time from when the row was written (`recordedAt`) | validity dates for a memory that has none |
| Decay functions | the per-category decay policy, as `temporal.decay` (`exponential` with its half-life, or `none`) | a `sigmoid` policy and the floor have no MIF model; they travel only in `extensions["mnemos:decay"]` |
| W3C-PROV-aligned provenance | `wasDerivedFrom` from recorded source memories, plus `wasAttributedTo`, `wasGeneratedBy` and preserved foreign provenance in a full bundle | session references, attribution and foreign lineage in a shareable bundle |
| Embedding references | `dimensions` from the stored vector; `model`, `modelVersion` and `normalized` from the record written with the vector (below) | the model of a vector that has no record; `sourceText` and `vectorUri` |
| Citations | the memory's `citations` (below) | citations are never built from other fields |
| Compression | `summary` and `compressedAt` from the memory's stored compressed text | a compressed text over 500 characters is not cut to fit `summary`; it travels whole in `_sidecars/compression.jsonl` and only `compressedAt` is written |
| Extensions | MNEMOS data with no MIF field, under `mnemos:` keys in `extensions` and `properties`; other producers' extensions are kept as written | |

`tests/test_mif_level3_cross_backend.py` checks each item on a store filled
through the create and update routes, and runs the same official checks on
every exported bundle.

### Vector spaces

Vectors of two models cannot be compared, even at the same width. MNEMOS
reduces a model name to its space (`BAAI/bge-m3`, `bge-m3` and
`bge-m3-Q8_0.gguf` are one; another model, model version or NPU build is
another) and stores it with the record, together with the dimension and how
the name is known: `recorded` by the embedder, `stated` by a peer or bundle,
or `declared` by the operator.

- **Writing.** One process produces vectors of one space, that of its primary
  embedder or of `MNEMOS_EMBED_SPACE_MODEL` when set. A fallback or NPU
  sidecar with another model is not used, and an endpoint that answers with
  another known model is treated as failed. The row is stored without a
  vector and the backfill embeds it later.
- **Searching.** Rows recorded in another space than the query's are left out
  of semantic search, and the server logs that they exist. Lexical search
  still finds them.
- **Vectors with no record.** They are searched as before and counted in a
  warning at start. Set `MNEMOS_EMBED_UNATTRIBUTED_ROWS=exclude` to leave
  them out.

`mnemos db embedding-models` counts the stored vectors by model. When you
know which model produced the vectors without a record, state it:

    mnemos db attribute-embeddings --model bge-m3           # counts only
    mnemos db attribute-embeddings --model bge-m3 --apply

Existing records are never changed, and a vector whose width the model cannot
produce is refused. To have rows of other models embedded again, run
`mnemos db release-embeddings --keep-model bge-m3 --apply`, then the backfill.

### Which model produced a vector

When a vector is written, the embedder that produced it names its model, and
that name is stored with the vector in `memory_embedding_models` (one row per
memory, in the same transaction, on every backend): the model, its version
where the model file states one, whether the vector is unit length (measured,
not assumed), and a short fingerprint of the vector. Export names the model
only when the fingerprint still matches the vector the row holds, so a vector
replaced by a tool that does not write the record is never credited to the
earlier model.

No value is made up:

- Rows embedded before this record existed have no record and export their
  dimensions alone. Re-embedding a row writes the record.
- A vector copied from a federation peer is recorded only when the peer had
  the model stored with it (`embedding_model_source: recorded`). A peer that
  only knows its current embedder proves nothing about an older vector.
- A model record includes the version when known. An HTTP response can
  complete the configured model name with a publisher, tag or revision.
- `mnemos db backfill-embeddings` (and `scripts/backfill_embeddings*.py`,
  which run it) writes the record with each vector.
- A vector replaced or cleared by a writer that keeps no record loses the
  record of the vector it replaced.

A full bundle carries vectors and their recorded models
(`embedding_identity` in `_sidecars/memories.jsonl`). Import checks named
vectors against the store's claim, the running producer and any configured
pin. Import omits vectors with no recorded model. If an endpoint can still
complete its name, import waits for a producer identity or an existing
claim before accepting vectors. It keeps the text and counts omitted
vectors in `embeddings_left_out`. Once the model is available, run
`mnemos db backfill-embeddings --apply` for memories with text. A shareable
bundle carries no vectors.

### Citations

A memory can carry citations: MIF `Citation` objects given in the `citations`
field of `POST /v1/memories`, `POST /v1/memories/bulk`, `PATCH
/v1/memories/{id}` and the MCP tools `create_memory`, `bulk_create_memories`
and `update_memory`. `citationType`, `citationRole`, `title` and `url` are
required and are never filled in: a citation without one of them is refused
(HTTP 422; one row's error in a bulk request). Optional members are `author`
(text, an entity reference, or a list of entity references), `date`,
`accessed`, `relevance` and `note`. Types and roles are the MIF lists or a
`namespace:term` of your own. No other member is accepted.

On update, leaving `citations` out keeps the stored list, a list replaces it,
and an empty list removes it. Citations are stored in the memory's metadata
under `citations`, so they are part of version snapshots and the audit record.
Export writes them to the concept's `citations`; import stores a concept's
citations the same way, whoever wrote the bundle. Outside the `vault`
namespace, MIF citations exceeding native limits, such as a title over 1,024
characters, travel in the preserved fields. An unredacted concept in the
`vault` namespace has no such storage. Shorten or revise its citation list
to meet the native limits before restoring it. A restore that skips the
vault also skips that list.

Level 1 means every concept has a UUID `id`, a `type`, a `created` time and a
non-empty body, the bundle is a directory of `.md` concepts, and every
relationship appears both in frontmatter and as a link under
`## Relationships`. The complete knowledge-graph rows also travel in
`_sidecars/kg_triples.jsonl`.

Export rules that keep the output valid:

- A namespace with characters MIF does not allow (for example `.` or `:`) is
  written as a safe slug; the original is in `properties["mnemos:namespace"]`
  and is restored on import.
- A summary over 500 characters is cut in `summary`; the full text is in
  `extensions["mnemos:summary_full"]`.
- A memory with an empty body is skipped and counted (`skipped_empty` in the
  manifest).
- Preserved relationships get a matching body link, and hand-written body
  links get a frontmatter entry.
- Custom (`prefix:name`) relationship types are declared in the config file.
  If one cannot be expressed as a declaration, the config file is not written.
- Preserved fields that no longer validate (for example after a hand edit of
  `metadata`) are moved to `extensions["mnemos:unexported"]`.

Import validates every concept against the MIF schema and rejects the bundle,
naming the file, if one is invalid. Without a manifest, `index.md` and
`log.md` are skipped.

### Preserved fields

MIF fields with no MNEMOS column are stored in `metadata.mif` and written back
on export: `title`, `relationships`, `temporal`, `citations`, `documents`,
`ontology`, `aliases`, `entities`, `entity`, `compressedAt`, foreign
`properties` and `extensions`. Unknown frontmatter keys are kept, but are
written under `extensions["mnemos:frontmatter"]`, because the official MIF
converter does not carry unknown top-level keys. For a concept written
by another producer, its `id`, `created`, `modified`, `summary`, `tags`,
`provenance`, `embedding` and file path are kept too. When the row holds a
vector, `embedding` describes that vector. The original reference travels in
`extensions["mnemos:derived"].authored_embedding` and returns to the preserved
fields on import. If the body is edited inside
MNEMOS, the stored `modified`, `summary`, `embedding` and `compressedAt` are
treated as stale and replaced by what the memory itself says. A full export
keeps the author's provenance. Shareable exports keep only the type, source
type, agent, agent version, confidence and trust level from preserved
provenance, including in `mnemos:unexported`.
`metadata.mif` is maintained by import: a memory update (`PATCH
/v1/memories/{id}`, the MCP update tool) keeps it as stored, whether or not
the update carries metadata, and does not write it from the caller's metadata.
Redacted vault concepts omit preserved fields. An unredacted backup can
carry the original metadata in its memory sidecar.

Validity dates and graph rows that MNEMOS holds for an imported concept are
written on export as well (`temporal.validFrom`/`validUntil`, `entities`),
unless the concept's author wrote those fields. On an ordinary import the
graph rows of a memory get ids derived from the memory the import created, so
importing the same bundle again finds the same rows.

The preserved fields live in the memory's `metadata`. API metadata updates
retain the stored MIF envelope. When the caller changes the citations, the
updated list replaces the preserved list on export.

Limits: a frontmatter `id` that is not a UUID is invalid under MIF v1.5.0 and
is rejected. YAML formatting, key order and comments are not preserved, and
native YAML timestamps are written back as strings. A bundle-level
`.mif/config.yaml` from another producer (declarations, namespaces) is not
kept.

## Export modes, history and deletions

`export_bundle_from_backend` writes one of two forms, named by `mode` in the
manifest:

- **shareable** (default) leaves out native ids, ownership, access modes,
  session references, internal provenance (lineage, attribution and
  replacement actors) and vault secrets. Agent and model names are kept.
- **full** keeps them, for an authorized restore. It is the default when the
  caller asks for unredacted vault content.

Revision history and branches are written only with `include_history=True`.
Export needs an output directory that does not exist or is empty.

In a shareable bundle, tags are redacted like the body, and a branch whose
name holds a secret is written under a stand-in name (`redacted-` and 16 hex
digits). The stand-in is the same for one branch throughout an export and
differs between branches.

Recorded spans also apply to identical copies of the body in compressed
text, preserved summaries and embedding source text. When those coordinates
cannot be mapped, the export withholds the derived text.

A concept states only graph rows and tags that the export's own owner,
namespace and vault filters select, the same rows its sidecars hold.

Sidecar rows of a shareable bundle carry no row metadata, and a graph row that
names a memory outside the bundle names it by its derived `@id`, not by its
row id.

A concept file holds the body without the whitespace around it and with plain
newlines. Whitespace that opens a body is kept under
`extensions["mnemos:derived"]` and put back on import; a full restore writes
the exact exported text whenever the body in the file was not edited. A body
may break lines with characters other than a newline (a form feed, a Unicode
line separator); relationship links are read and mirrored with the same line
rules the official validator applies.

Preserved MIF fields are stored in row metadata, which a caller can write. On
export they supply only what the row has no column for: `mnemos:` properties
and the extension keys the row mapping writes always come from the row, a
preserved `@id` is used only in the `urn:mif:<uuid>` form, and a memory with a
preserved `@id` or path is named after every memory whose name this store
derives. A graph predicate becomes a `mnemos:` relationship type whose words
each open with a letter (`released_in_2024` is written
`mnemos:released-in2024`), so every type can be declared in
`.mif/config.yaml`.

Every read of one export runs in a single read-only snapshot, so concept
files and sidecars describe the same state of the store even while it is
being written to. The manifest records this as `consistent_snapshot`. It also
names, under `projected`, the row fields the concept files state in full
(`citations`), so that a restore can tell a removed value from one the
exporting release did not write. Db2 uses repeatable read (`RR`) and treats
the read-only option as a hint. With `consistent_snapshot=False` the export
reads page by page and the manifest says `false`. On SQLite the snapshot holds the
backend's one connection, so run large exports from their own process (as
STYX does) rather than inside a serving process.

The export report accounts for the rows it leaves out: `skipped_empty`,
`skipped_invalid`, `skipped_archived`, `archives_missing` and
`vault_memories_omitted`. The vault
count is returned to the caller in both modes but is written into the
manifest file only in `full` mode; a shareable bundle says nothing about the
vault.

Importing a bundle never grants rights by itself: ownership comes from the
caller unless `preserve_owner=True`, and vault memories need restore consent.
A restore applies a replacement that an author wrote as a relationship only
between two memories of one owner and one namespace; the rest are counted in
`supersessions_unapplied`. Replacements the source store recorded itself are
restored as recorded.
Memories recorded in the deletion log are not imported. A backup made before a
deletion cannot know about it, so restoring an old backup into a new
installation needs the current deletion records as well. A federated replica
that its peer withdrew is treated the same way until the peer publishes it
again. A file that names a memory only by its concept id is matched to the
memory in this store that the id was derived from, live or deleted.

Every importer gives a concept of another author the same id in this store, so
a file imported again through another path finds the memory, or its deletion,
that the first import left.

When a shareable concept keeps an author's name distinct from its
`mnemos:canonicalConcept`, new copies keep a key for both names in their
local id. Earlier copies may carry only the published name. For those
copies, retain the original bundle to preserve the link between the names.

A record that brings an id of its own, in a bundle or an MPF file, is stored
by an ordinary import under an id that names its concept and carries a short
key of the owner and that source id. The key does not depend on the record's
text or on the concept it states, so a deletion of the stored memory holds for
a later file that brings the same id with a revised text, another concept or
none. The key is part of the id, and travels with the deletion record.

The deletion records a bundle brings are read like the ones already in the
store: a record under any id a concept may be stored as, the ids of copies
made from it included, keeps that concept out. The one exception is a restore
that keeps owners and ids (`preserve_owner=True` with `preserve_ids=True`)
from a bundle that also holds the memory's own row: the store the bundle was
taken from held the memory after its copy was removed, and the restore puts
both back as they were. The same deletion record already present in the
target, without the memory's own row there, keeps the memory out.

With `include_archived=True`, the row of an archived memory carries the
archived text under `archive`, and a trusted restore puts the archive back, so
the memory can be unarchived. An ordinary import stores the archived text as a
live memory. `archives_missing` counts archived memories whose text is not in
the bundle.

A trusted restore into a store that already has one of the ids compares the
rows. Dependent rows are written only when the stored memory is the one in the
bundle (content, owner, namespace, access mode, group); others are counted in
`memories_conflicting`. A stored version that differs, and the versions that
follow it in the bundle, are counted in `memory_versions_conflicting`; a
version deleted in the target counts as different. A branch that is ahead of
the bundle keeps its head, and one whose history has diverged from the
bundle's keeps it and is counted in `memory_branches_conflicting`.

If a bundle vector cannot be admitted and the memory has no usable text,
the import rolls back. To accept the omission, pass
`discard_unreproducible=True` to `import_bundle_to_backend`. The report
counts these omissions in both `unreproducible_embeddings_left_out` and
`embeddings_left_out`. Keep the original bundle to retain the vectors.

### Compiled records

A `full` export that is not narrowed to one owner also writes the compiled
records of the exported namespaces (`_sidecars/compiled_records.jsonl`:
header, claims and provenance) and the signed history the store kept for each
(`_sidecars/compiled_audit.jsonl`). The history is read after the export's
snapshot and stops at the exported state of each record. Pass
`include_compiled=False` to leave both out. A shareable bundle never carries
them; the redacted, shareable form of compiled records is the agent pack.

Restoring them is an operator action: `import_bundle_to_backend(...,
preserve_owner=True, restore_compiled=True)`. A record is written only when

- the history in the bundle verifies (signatures, links, payload digests) from
  its first entry on, and its newest entry names this record: namespace, slug,
  revision, content hash and provenance,
- the record's text, claims (in their stated order) and citations produce that
  content hash,
- that history was signed with this deployment's own compiled-record key, and
- every memory the record cites is live in the target and not deleted.

The lifecycle state is taken from the signed history. A record whose history
does not state one, or states another, is written as `candidate` and counted
in `compiled_records_restored_unserved`. The exporter separately signs the
stale marker, record identity, revision, state, timestamps, content hash and
source digest and the source IDs protected at export in `freshness_signature`.
A stale record, a record with changed
sources or one without verified freshness (including an older backup) stays
unserved until it is compiled again. The report counts these records in
`compiled_records_restored_stale`. A history that the exporter
declared cut on its own line is counted in `compiled_audit_chains_partial` and
vouches for no more than an absent one. A source recorded as sealed stays
sealed. Records compiled from vault memories require an unredacted vault
export and vault restore consent. This also covers a source outside the
exported namespace. Without consent, a backup that includes unredacted vault
data or lacks a cited memory row must have a locally verified export-time
designation for the record. Otherwise the importer skips that record.
Before committing, restore verifies the stored text, claims, citations and
provenance. A destination that changes verified content during insertion
causes the restore to roll back.

`accept_unattested_compiled=True` also accepts a record whose fields do not
produce its content hash, or whose history is
absent or was signed under another key (a restore after the signing secret
changed, or into another deployment); a history that is present but does not
verify is never accepted. The report counts each outcome
(`compiled_records_restored`, `_existing`, `_unverified`, `_unattested`, `_content_unmatched`,
`_sources_missing`, `_malformed`, `compiled_audit_chains_verified`,
`_failed`). Without the option the report states
`compiled_records_not_restored`.

The restored record is written through the ordinary compiled-record write
path: it starts at revision 1 and the target's own signed history records the
restore. The history carried in the bundle is evidence that is checked and
kept in the bundle; it is not written into the target's history. Records
deleted before the export, and the store-wide sealing data of the signed
history, are not part of a bundle.

### What other MIF tools understand

| Carried as | Content | Other MIF tools |
|---|---|---|
| native MIF fields | body, type, times, tags, relationships (including `supersedes`), temporal validity, documents, citations, provenance | read it |
| `properties["mnemos:*"]` | category, ids, ownership, quality rating, source model | keep it, do not act on it |
| `extensions["mnemos:*"]` | supersession reason and actor, lineage, preserved fields | keep it, do not act on it |
| `_sidecars/*.jsonl` | rows, graph triples, version history, branches, derived artifacts, deletion records | ignore it |

### Container Profile

`pack_container` writes a bundle as one `*.corpus.json` file and
`unpack_container` reverses it; import accepts the file directly. Sidecars
travel in `mnemos:versionDag`, `mnemos:compressionManifest`,
`mnemos:kgTriples`, `mnemos:memories` and `mnemos:tombstones`. Document records
from another producer are kept in the unpacked bundle but are not stored in
MNEMOS; the import report counts them under `documents_not_stored`.
`python -m mnemos.tools.memory_export mif --out DIR --corpus FILE.corpus.json` writes one.

`unpack_container` needs a new or empty directory. A container has to hold the
memories, sidecars and row counts that its bundle declared; a memory record is
checked as a MIF concept before anything is written. The memory id the
manifest records for each concept travels in the container (`native_ids` in
`mnemos:bundle`) and is written back into the unpacked manifest; a container
written before this was kept takes the id each record states.

### Bounds on imports

Sizes are checked before content is parsed. Each bound is an environment
setting:

| Setting | Default | Applies to |
|---|---|---|
| `MNEMOS_IMPORT_MAX_FILE_BYTES` | 1 GiB | one container, manifest or MPF file |
| `MNEMOS_IMPORT_MAX_TOTAL_BYTES` | 16 GiB | the manifest, declared sidecars and concept files together, counting expanded concepts when larger |
| `MNEMOS_IMPORT_MAX_RECORD_BYTES` | 64 MiB | one concept file, sidecar row or JSONL line, including a trailer |
| `MNEMOS_IMPORT_MAX_RECORDS` | 5,000,000 | concepts in a bundle, records in a container |
| `MNEMOS_IMPORT_MAX_SIDECAR_ROWS` | 10,000,000 | rows of one sidecar |
| `MNEMOS_IMPORT_MAX_DEPTH` | 100 | nesting of JSON values and YAML frontmatter, subject to the YAML parser's own limit |
| `MNEMOS_IMPORT_REQUEST_BYTES` | 4 MiB | one MPF request sent by `memory_import`, with or without sidecars |

Bundle JSON and YAML frontmatter require unique keys and finite numbers.
Frontmatter accepts JSON values and YAML timestamps.

## MIF and MPF

**MIF is the native portability format.** The canonical `urn:mif:<uuid>`
uses a deterministic UUIDv5 of the memory id (`mnemos_id_to_uuid`). The
published `@id` can retain its author's name or change to distinguish two
concepts. A full bundle keeps the original id in `properties["mnemos:id"]`
and the manifest entry's `mnemos_id`.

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

Offline conversion writes a single concept tag list. It requires
`--drop-unsupported-sidecars` when metadata tags, missing categories or
overlapping labels would change the distinction between taxonomy and
independent tags. It maps native derivation to `mnemos:lineage` and reports
unsupported derivation fields, replica timestamps and inline vectors or
vector identities before conversion. A first-class MPF origin takes
precedence over the origin in metadata.

Field mapping (MNEMOS row → MIF concept), from `docs/mif-native-adoption.md`:

| MNEMOS | MIF JSON-LD | Markdown frontmatter |
|---|---|---|
| `id` | `@id` (`urn:mif:` + UUIDv5) + `properties["mnemos:id"]` | `id` (UUID) |
| `mif_type` / category map | `conceptType` | `type` |
| `content` | `content` | body |
| `created` / `updated` | `created` / `modified` | `created` / `modified` |
| `namespace` | `namespace` | `namespace` |
| `category`, `subcategory` | `tags` + `properties["mnemos:*"]` | `tags`, `properties` |
| `source_agent` / `source_provider` / `source_model` / `source_session`, `quality_rating` | `provenance.*` | `provenance.*` |
| stored vector and its model record | `embedding.dimensions`, `embedding.model`, `embedding.modelVersion`, `embedding.normalized` | `embedding.*` |
| `metadata.citations` | `citations` | `citations` |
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
- **Import (tool path)** — `MifImporter` and the `json` importer send every
  record that carries a source id to `POST /v1/import`, so the server applies
  its deletion, ownership and classification rules under that identity; the
  record lands in the caller's own scope with the default access mode. Data
  without an id is created through `POST /v1/memories`.
  `--preserve-metadata` routes through `POST /v1/import` with
  `preserve_owner=true`, which keeps `id`, `owner_id`, `namespace`, timestamps,
  and provenance. `preserve_owner=true` requires a root bearer token (403 for
  any other caller); the token is passed with `--api-key`, which the tool does
  not read from the environment. `mif` leaves vault concepts out unless
  `--restore-vault` is given with `--preserve-metadata` and the manifest
  records `vault_included: true` and `vault_redacted: false`.
- **Import (backend path)** — `import_bundle_to_backend(preserve_ids=True)`
  re-creates the original `mem_…` ids from `properties["mnemos:id"]`. With
  `preserve_ids=False` a fresh UUID4-hex `mem_…` id is minted, because the
  backend insert contract requires a caller-supplied id.

### Sidecars

KG triples, memory versions, and compressed variants have no clean home in MIF:
 a MIF `Relationship` needs a bundle-relative concept path or a `urn:mif:`
identifier as its target, memory versions carry commit-graph fields, and
compression rows are pipeline audit rows. CHARON therefore writes them to
`_sidecars/*.jsonl`, one JSON object per row, and records presence and counts
in the manifest. An importer that finds `sidecars_included: true` replays each
sidecar through the matching repository.

### Vault memories

A memory belongs to the vault when its namespace is `vault` or its metadata
holds `secret_vaulted: true`. Every export, import and conversion uses that
one test; a concept of a memory marked in its metadata carries
`mnemos:vaulted`. Vault memories are handled explicitly by
`export_bundle_from_backend(include_vault=..., redact_vault=...)`:

| `include_vault` | `redact_vault` | Result for a vault memory |
|---|---|---|
| `False` (default) | any | Absent from the bundle entirely |
| `True` | `True` | Present with body `[CONTENT ENCRYPTED]` and its ids, ownership, access mode, times and rating only; no metadata, tags or source labels; version/compression/KG sidecar rows dropped; deletion records without their reason |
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
`--owner-id`, `--namespace`, `--limit`, `--mpf-version`, `--full` (keep ids,
ownership and internal provenance; the default is shareable) and `--corpus`.
`memory_import mif` takes `--source`, `--endpoint`, `--api-key`, `--dry-run`,
`--preserve-metadata`, `--restore-vault`, `--owner-id`, and `--namespace`.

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

Policy defaults:

- Export applies the same redaction as MPF export in `shareable` mode (the
  default). `mode="full"` writes the complete copy; the bundle writer
  `export_bundle` also takes `include_secrets=False` to keep the full layout
  with redacted text.
- Revision history in a bundle is replayed only by a trusted restore. An
  ordinary import starts each memory's history fresh and reports the rows it
  left out in `memory_versions_not_replayed`.
- Import takes ownership from the caller (`owner_id`, default `"default"`).
  Pass `preserve_owner=True` for a restore that keeps the recorded owners.
- An ordinary import (no `preserve_owner`) also assigns the namespace
  (`namespace`, default `"default"`), the access mode (600) and the group
  (none) itself, runs the stored text through the same classification as a
  normal write, does not replay the bundle's version history (the store
  writes its own), and skips graph rows that belong to no memory unless
  `import_unattached_kg=True`. The report counts what was left out in
  `memory_versions_not_replayed` and `kg_triples_unattached_skipped`.
- Vault memories are imported only by a consenting restore
  (`preserve_owner=True, redact_vault=False` and a manifest that records the
  vault as included and unredacted); otherwise they are counted in
  `vault_memories_skipped`. A bundle written before the manifest carried
  vault flags can be restored with `legacy_vault_bundle=True`, which checks
  the bundle before trusting it.
- Import honors deletions: memories listed in the deletion log are skipped,
  and an import that overlaps a deletion of the same memory fails with
  `BundleImportConflict` instead of writing it back.

The MPF import endpoint follows the same rules. Since this release an ordinary
`POST /v1/import` stores every record with access mode 600 whatever the file
says, attaches graph and compression rows only to records the same envelope
carries, and reports records that were deleted here earlier in
`deleted_skipped` / `sidecars_deleted_skipped`. Callers that relied on the
file's `permission_mode` or on attaching rows to memories already in the store
need the trusted restore (`preserve_owner=true`, root). A `deletion_log`
sidecar is accepted only by that trusted restore and is reconciled into the
target's deletion log; any other import carrying one is refused (415).

Three more rules are shared by both formats:

- Records the file marks as vault data (namespace `vault`, or metadata
  `secret_vaulted: true`) are imported only by the trusted restore. An
  ordinary MPF import leaves them out and counts them in `vault_skipped`, with
  their dependent rows in `sidecars_vault_skipped`. The import CLI does the
  same before it sends anything and prints the number excluded.
- Graph rows that belong to no memory are imported by the trusted restore, or
  when the caller asks (`import_unattached_kg=true` on `POST /v1/import`).
  Otherwise they are counted in `kg_triples_unattached_skipped`.
- Group ownership and compressed variants are storage state. The trusted
  restore reproduces a memory's `group_id`, each version's group (including a
  version that had none) and the stored variant text exactly. An ordinary
  import assigns no group and classifies variant text like any other write.

An MPF record's identity is the `id` on the record. The offline tools
(`memory_import`, `mpf_to_mif`) refuse a record whose payload names a
different id.

Imports, deletion-record restores and deletes of the same memory id run one
at a time. On MySQL, MariaDB, Oracle and Db2 this uses the
`memory_identity_locks` table, which the backend creates when it opens.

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
properties:
  mnemos:id: mem_1782675392144_3ba026
  mnemos:category: decisions
  mnemos:subcategory: architecture
---

MNEMOS adopts MIF natively.
```

The id in `properties["mnemos:id"]` is the MNEMOS row id; the frontmatter `id`
is the UUID that id hashes to, and the manifest entry records both. Importing
this directory without a manifest works because import falls back to a `*.md`
walk.

## Limits

- **Bundle, not single file.** MIF export requires a directory. A file path
  fails.
- **Not stored natively.** Entities, document records and another producer's
  bundle configuration have no MNEMOS store.
- **Oracle and Db2** restore paths share the portable SQL of the other backends
  but have not been run against live servers.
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
- **Embeddings are model-specific.** Backfill can regenerate omitted vectors
  only for memories with text.
- **No vault content by default.** Vault-namespace memories are excluded unless
  `include_vault=True` is passed to the backend-aware export.
- **Manifest paths are constrained.** Absolute paths and paths outside the
  bundle root are rejected on import.
- **Generated files are owner-only.** Bundle files are created mode `0600`
  without following symlinks (`_private_export_open`).

## See also

- [docs/MEMORY_EXPORT_FORMAT.md](MEMORY_EXPORT_FORMAT.md) — MIF overview and
  the legacy MPF specification.
- [docs/mif-native-adoption.md](mif-native-adoption.md) — mapping decisions,
  phase status, and module/test inventory.
- [docs/DOCLING.md](DOCLING.md) — document conversion into memory.
- [docs/STYX.md](STYX.md) — scheduled encrypted backups built on the
  backend-aware export.
- `mnemos/tools/charon_peers/README.md` — peer adapter contract.
