# Docling document conversion into memory

MNEMOS converts documents into memories with [IBM Docling](https://www.ibm.com/products/docling).
Docling parses a document into a structured document tree; MNEMOS then splits
that structure into memory-sized records and stores them through its normal
memory API or a MIF bundle.

Docling is the only optional dependency on this path. Everything else — the
importer, the formatters, and the MIF writer — is in `mnemos-core`.

Code:

| Path | Role |
|---|---|
| `mnemos/tools/docling_import.py` | Document → chunks → memories (or a MIF bundle) |
| `mnemos/tools/export_memories_for_docling.py` | Format a memory list as Markdown, HTML, or plain text |
| `mnemos/api/routes/document_import.py` | `POST /v1/documents/import`, `POST /v1/documents/batch-import` |

## Install

```bash
python -m pip install -e '.[docling]'  # from the MNEMOS checkout
```

The extra (`pyproject.toml`) pulls `docling>=2.5.0`, `docling-core>=2.0.0`, and
`pillow>=13.0.0`. Docling is a large dependency tree: it brings its own layout
and table-recognition models, and the first conversion downloads models to the
local cache, so the first run is slower than later ones. Install it on the host
that does the conversion, not necessarily on every MNEMOS instance.

`mnemos doctor` reports its own extras and bundles; `docling` is not among them,
so check it directly with `python -c "import docling"` or by running the importer
against one file.

Without the extra, `mnemos/tools/docling_import.py` stops with:

```
Docling is not installed.
Install docling: pip install docling
For OCR support: pip install docling[ocr]
```

The server-side document routes stay mounted; when Docling is missing they return
HTTP 501 with the install instruction (see `DOCUMENT_IMPORT_GUIDE.md`).

## What it converts

`DoclingImporter.SUPPORTED_EXTENSIONS` in `mnemos/tools/docling_import.py`:

```
.pdf  .docx  .doc  .html  .htm  .md  .pptx  .txt
```

`mnemos import --from docling` and the CLI forward to the same importer, and
`mnemos import-project` scans for a wider document extension set
(`DOC_IMPORT_EXTENSIONS` in `mnemos/cli/main.py`).

Docling returns a `DoclingDocument`. The importer reads `export_to_dict()`,
walks `body`, and turns each `section_header` / `title` into the current section
title and each `paragraph`, `text`, `list_item`, or `table` item into a section
carrying `text`, `page`, `section`, and `title`. If that structured walk fails,
it falls back to `export_to_markdown()`, then to the document's plain text items.

## How converted documents become memories

`mnemos/tools/docling_import.py` — `import_file` then `_chunk`:

1. **Chunking.** Each extracted section is split on blank-line paragraph
   boundaries. A paragraph longer than the target is split further on sentence
   boundaries (`". "`). Consecutive chunks overlap by the configured amount.
   Sizes are token approximations: `chunk_size` and `overlap` are converted with
   `1 token ≈ 0.75 words`. Defaults are `--chunk-size 800` and `--overlap 100`.
2. **Chunk numbering.** `chunk_index` and `total_chunks` are renumbered across
   the whole file, so they are file-wide rather than per section.
3. **Metadata** on every memory:

   | Key | Value |
   |---|---|
   | `source_file` | File name |
   | `source_path` | Absolute path of the source file |
   | `page` | Page number when Docling provides one |
   | `section` | Nearest section heading |
   | `title` | Document title |
   | `import_tool` | `docling_import` |
   | `import_date` | UTC ISO timestamp |
   | `chunk_index` | Zero-based chunk number in the file |
   | `total_chunks` | Chunk count for the file |

4. **Category, tags, namespace.** `--category` (default `documents`) sets the
   memory category. `--tags` adds extra tags, and the file extension is appended
   as a tag. `--owner-id` and `--namespace` are attached to each memory when
   given; when omitted, the stored record takes the caller's ownership from the
   API token.
5. **Delivery.** By default each chunk is posted to `POST /v1/memories` on
   `--endpoint`. With `--dry-run` nothing is posted and each chunk is printed.
   With `--emit-mif DIR` the chunks are not posted at all: they are collected
   with a stable id derived from the source path and chunk index, then written
   as one validated MIF bundle ([CHARON.md](CHARON.md)).

The HTTP document routes (`POST /v1/documents/import`,
`POST /v1/documents/batch-import`) do the same conversion server-side, with
`category`, `subcategory`, `permission_mode`, and `project_tag` form fields.
They return `source_file`, `memories_created`, `memory_ids`,
`chunks_processed`, `errors`, `metadata`, and `total_text_length`; see
`DOCUMENT_IMPORT_GUIDE.md`.

### Chunking the importer uses

`mnemos/tools/docling_import.py` converts each document through Docling's
structured document tree (see "How converted documents become memories" above)
and chunks the extracted sections on blank-line paragraph boundaries, with
sentence-boundary splitting for oversized paragraphs and a configurable
overlap. Section headings from Docling (`section_header` / `title` items)
become the `section` and `title` metadata on every chunk, so section context
is preserved per memory.

## Example commands

Single file through the API:

```bash
python -m mnemos.tools.docling_import \
  --file report.pdf \
  --endpoint http://localhost:5002
```

Directory to the API, with auth and tags:

```bash
python -m mnemos.tools.docling_import \
  --source ./docs --recursive \
  --category reference --tags "project,q1" \
  --endpoint http://localhost:5002 --api-key "$MNEMOS_API_KEY"
```

Preview without posting:

```bash
python -m mnemos.tools.docling_import --source ./docs --recursive --dry-run
```

Write a MIF bundle instead of posting, then import it:

```bash
python -m mnemos.tools.docling_import --source ./docs --recursive \
  --emit-mif ./doc-bundle
MNEMOS_BASE=http://localhost:5002 mnemos import ./doc-bundle --from mif
```

`--emit-mif` refuses an empty path and checks that the MIF writer
(`mnemos.portability.charon.export_bundle`) is importable before it extracts
anything. It also fails loudly if two staged chunks would produce the same MIF
id — a re-imported document or a symlink plus its target.

Through the unified CLI:

```bash
mnemos import ./report.pdf --from docling
mnemos import ./docs --from docling --namespace team-a
```

The CLI passes `--source` when the argument is a directory and `--file` when it
is not, then forwards `--owner-id`, `--namespace`, and the `MNEMOS_BASE`
endpoint (to pass `--category`, call `python -m mnemos.tools.docling_import`
directly).

## Exporting memories back in Docling-ready form

`mnemos/tools/export_memories_for_docling.py` is a formatter library, not a
client. It renders a list of memory dicts as:

- `export_memories_markdown(memories, path)` — one `##` section per memory with
  id, category, subcategory, created, and content.
- `export_memories_plaintext(memories, path)` — the same fields as labelled
  plain text.
- `export_memories_html(memories, path)` — the same fields as an escaped HTML
  document. Every dynamic value is HTML-escaped before insertion.

Reach them through the export tool, which flattens the server's export into
memory dicts first:

```bash
python -m mnemos.tools.memory_export markdown --out memories.md --endpoint http://localhost:5002
python -m mnemos.tools.memory_export html --out memories.html --endpoint http://localhost:5002
python -m mnemos.tools.memory_export text --out memories.txt --endpoint http://localhost:5002
```

The module makes no network calls itself and carries no default host or key.
Its `print_usage()` notes the `MNEMOS_BASE` and `MNEMOS_API_KEY` variables used
by the surrounding scripts; the module does not read them.

## Requirements and limits

- **Heavy dependency.** Docling installs its own models and inference stack.
  Budget disk for the model cache and time for the first conversion.
- **One error source per file.** A file whose text extraction fails is counted
  as an extraction failure and does not stop the rest of a directory run; the
  process exits non-zero when any chunk post or extraction fails.
- **No deduplication.** Re-ingesting the same file through the API creates a new
  set of memories. The `--emit-mif` path is the exception: it derives a stable
  id per source file and chunk index, so re-emitting yields the same concept
  identities, and duplicate ids within one run are rejected.
- **Chunk sizes are approximations.** Sizes are word counts scaled by 0.75;
  actual token counts depend on the embedding model in use.
- **Extraction quality follows Docling.** The importer copies what Docling
  extracts. Scanned pages without OCR produce no text, so OCR support has to be
  installed where needed.
- **MIF mode is all-or-nothing.** `--emit-mif` writes the bundle once, at the end
  of the run, and only if at least one chunk was collected.

## See also

- [docs/CHARON.md](CHARON.md) — the MIF bundle format and import/export.
- [DOCUMENT_IMPORT_GUIDE.md](../DOCUMENT_IMPORT_GUIDE.md) — the HTTP document
  import routes in detail.
- [docs/INSTALL.md](INSTALL.md) — extras and bundles.
