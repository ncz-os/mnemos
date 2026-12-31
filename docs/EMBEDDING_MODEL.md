# The embedding model

MNEMOS turns each memory into a vector for semantic search. The model that does
this is chosen once per store, because vectors of different models cannot be
compared and a store holds one width.

## Choices

Set `MNEMOS_EMBED_MODEL` before the first start.

| Value | Dimensions | Download | License | Notes |
|---|---|---|---|---|
| `bge-m3` (default) | 1024 | 635 MB | MIT | Multilingual, 8192-token context |
| `nomic-embed-text-v1.5` | 768 | 146 MB | Apache-2.0 | English, faster on a CPU, 25% fewer vector components |
| `endpoint` | the model's | none here | the model's | A model served over HTTP |

The embedder takes the first 8000 characters of each input by default
(`MNEMOS_EMBED_MAX_CHARS`). The model's token limit also applies.

An unknown value, or one that contradicts another setting or a populated store,
stops the server at startup. No other model is used in its place. The settings
that explicitly select a producer are checked against `MNEMOS_EMBED_SPACE_MODEL`
and `MNEMOS_EMBEDDING_DIM` before the database is opened. When llama.cpp selects
a model automatically, it reads the existing store's width and space first.
Leave `MNEMOS_EMBED_MODEL_PATH` unset to use a local preset. An empty path
disables the local file for deployments that embed over HTTP.
The settings of a backend that is not in use, such as
`MNEMOS_EMBED_HTTP_MODEL` on a local GGUF backend, are ignored.

The same settings can be written in the `[providers]` section of `config.toml`
(`embed_model`, `embed_model_path`, `embed_model_dir`, `embed_model_autofetch`,
`embed_model_url`, `embed_model_sha256`). An environment variable wins.

Two optional backends keep the models they always had, because they do not run
GGUF files: the OpenVINO extra (`bge-base-en-v1.5`, 768) and the CIX NPU
(`bge-small-zh-v1.5`, 512). Setting `MNEMOS_EMBED_MODEL` to one of the two
downloadable models selects the llama.cpp backend instead.

## The download

The model file is not part of the package or the image. When the server starts
and the file is missing, it is downloaded in the background from a pinned
revision on Hugging Face into `MNEMOS_EMBED_MODEL_DIR` (`~/.mnemos/models`; in
the images `/data/models`, so keep `/data` on a volume).

- The file is used only after its SHA-256 matches. One that does not match is
  removed and the server stops trying until its next start.
- An interrupted download continues where it stopped. Failures are retried
  after 5 seconds, then at growing intervals of up to 10 minutes. If the
  source reports the end of a file shorter than the pinned length, the
  server removes the partial file. Check the mirror and restart the server.
- The server checks a cached GGUF file's measured width before provisioning
  the store. It also checks a newly downloaded file before embedding pending
  memories. A mismatch leaves the memories pending and reports an error.
- The API serves meanwhile. New memories are stored without a vector, searches
  are lexical, and the waiting memories are embedded when the model is ready.
  The server makes up to five immediate recovery passes, then checks for
  pending memories with nonblank text in bounded sweeps while it runs. This
  includes memories committed after the immediate passes.
- Multiple workers or stores can share a model directory on a filesystem
  that supports `flock` across those processes. The workers use lock files
  there to coordinate downloads and recovery. If locking fails, `/health`
  reports `error` and the log identifies the model directory.
- `/health` shows `embedding_model_state`: `ready`, `downloading`, `error`,
  `missing`, or `disabled` when the file is missing and downloads are off. It
  is null when another backend embeds. The log has the reason for an `error`.

The root Compose file starts Ollama only with `docker compose --profile ollama up`.
Provision its models separately. `MNEMOS_EMBED_MODEL_AUTOFETCH` controls the
NCZ MNEMOS in-process model only. Independent model servers manage their own downloads.

`MNEMOS_EMBED_MODEL_URL` names a mirror; the pinned checksum still applies, and
a different `MNEMOS_EMBED_MODEL_SHA256` for a built-in file name stops the
download. For a file of your own, set `MNEMOS_EMBED_MODEL_PATH`, and `MNEMOS_EMBEDDING_DIM` to
its width. It is downloaded only when both `MNEMOS_EMBED_MODEL_URL` and
`MNEMOS_EMBED_MODEL_SHA256` are set.

### Offline

Download the file elsewhere, check it, and place it in `MNEMOS_EMBED_MODEL_DIR`
under the same name before the first start. `MNEMOS_EMBED_MODEL_AUTOFETCH=false`
turns downloads off. A file placed by hand is used as it is.

| Model | File | SHA-256 |
|---|---|---|
| `bge-m3` | [`bge-m3-Q8_0.gguf`](https://huggingface.co/gpustack/bge-m3-GGUF/resolve/2d48f1737679ad900d5c26c5aad5410e9c70fdca/bge-m3-Q8_0.gguf) | `950f4a8e5e19477a6d3c26d2f162233c20002c601f75e4b002e3239997821167` |
| `nomic-embed-text-v1.5` | [`nomic-embed-text-v1.5.Q8_0.gguf`](https://huggingface.co/nomic-ai/nomic-embed-text-v1.5-GGUF/resolve/0188c9bf409793f810680a5a431e7b899c46104c/nomic-embed-text-v1.5.Q8_0.gguf) | `3e24342164b3d94991ba9692fdc0dd08e3fd7362e0aacc396a9a5c54a544c3b7` |

## Using an endpoint

```bash
MNEMOS_EMBED_MODEL=endpoint
MNEMOS_EMBED_HTTP_URL=http://127.0.0.1:8080/v1/embeddings
MNEMOS_EMBED_HTTP_MODEL=bge-m3
MNEMOS_EMBEDDING_DIM=1024   # optional for bge-m3 at its standard width
```

Set the width for an unknown model or a new store using shortened vectors.
Configure the endpoint itself to return that width. The server and installer
keep an existing store's compatible width when the width setting is absent.
Every vector must contain finite numbers and match the store's width.
When the configured name leaves out the version and the endpoint states one,
NCZ MNEMOS checks the width against that version before recording it.
Fallback endpoints must serve the same version.

If the endpoint reports a known model under an unrelated serving alias,
configure `MNEMOS_EMBED_HTTP_MODEL` with the published model name. For a
store already claimed under the alias, follow [Moving to another model](#moving-to-another-model).
An untagged setting can reopen a store whose endpoint supplied a tag.
Adding a tag to the setting for an untagged store changes the model.

When an endpoint outage leaves ordinary memories without vectors, run
`mnemos db backfill-embeddings --apply` after service returns. When the
endpoint can still supply a publisher, tag or revision, federation and
full bundle imports wait for a producer identity or an existing claim
before accepting vectors. Content synchronization continues meanwhile.

## One store, one model

Semantic search includes older vectors without model records by default.
Set `MNEMOS_EMBED_UNATTRIBUTED_ROWS=exclude` to leave these rows to lexical
search until their model is known. If you know which model produced them,
preview with `mnemos db attribute-embeddings --model NAME`. Add `--apply` to
write records. The command exits 1 if it refuses any vectors. Check the
`declared` and `refused` counts before continuing.

A vector is stored only when the model that produced it and its width are
established and agree with the store. The first recorded vector of a new store
claims its model; a vector of any other model, another version of the same
model included, is not stored: the memory is kept without a vector and the log
says why. A store whose vectors are recorded without a version takes no vectors
from a server that now states one; move it with `mnemos db reembed`.

The store keeps the claim in the one-row table `embedding_store_claim`. It
stays when the last memory with a vector is archived or deleted. Restoring
a memory with text clears a vector recorded under another model. Run
`mnemos db backfill-embeddings --apply` to compute its replacement. A memory
without text keeps its vector and record in the original space.
Use `mnemos db reembed --apply` to change the claim.
`mnemos db release-embeddings --apply` can also move it when there are vectors
to clear. A preview reports `requires_attribution` if the change needs the
model of unidentified vectors, including archived and deleted ones.
The claim ends by itself only
once the store holds no model record at all, for example after every memory
with a vector was purged. On PostgreSQL, a `REPEATABLE READ` or `SERIALIZABLE`
transaction that stores a vector after the claim changed fails with a
serialization error and can be run again.

Any server with an OpenAI-compatible `/v1/embeddings` works. Two that run on
one machine:

**llama.cpp** runs GGUF files on a CPU or GPU:

```bash
llama-server -hf gpustack/bge-m3-GGUF:Q8_0 --embeddings --host 127.0.0.1 --port 8080
```

**hanzo server** ([hanzo-engine](https://github.com/hanzoai/engine), MIT) runs
the original model files. Support for `bge-m3` came after release 1.7.116, so
use a later release or build from `main`:

```bash
hanzo-engine serve --host 127.0.0.1 -p 8080 --no-advertise --no-ui \
  --served-model-name bge-m3 embedding -m BAAI/bge-m3
```

Keep the server on the loopback address or a trusted network: neither asks for
a credential by default. Do not switch a store between servers with different
quantizations of a model without comparing results first.

## Upgrades

An existing store keeps its width and its model. Before it opens the store, the
server reads the width of all stored vectors and the models recorded with them:

- With no model configured, a store of one of the two downloadable models stays
  on it.
- A 768-dimension store without recorded models stays on
  `nomic-embed-text-v1.5`, the local model earlier versions used by default,
  when no setting names a model and this host runs the in-process GGUF model. A
  host whose automatic selection finds an accelerator (OpenVINO or a CIX NPU)
  would use another model there, so the server stops and asks: set
  `MNEMOS_EMBED_MODEL=nomic-embed-text-v1.5`, or the backend and model that
  wrote the store (`MNEMOS_EMBED_BACKEND` with `MNEMOS_EMBED_OV_MODEL_ID` or
  `MNEMOS_EMBED_CIX_MODEL_PATH`). The local default for a new store is
  `bge-m3`.
- Any other store without recorded models does not say which model it needs,
  whatever its width. The server stops with "this store holds 1024-dimensional
  vectors that do not say which model produced them". Set `MNEMOS_EMBED_MODEL=bge-m3` for a
  1024-dimension store that was built with `bge-m3`. For another model, set
  what was in use: `MNEMOS_EMBED_MODEL_PATH` for a file, or for an endpoint
  `MNEMOS_EMBED_MODEL=endpoint` with `MNEMOS_EMBED_HTTP_URL` and
  `MNEMOS_EMBED_HTTP_MODEL` (the URL and model alone
  do not select the endpoint; add `MNEMOS_EMBEDDING_DIM` for a model MNEMOS does
  not know). Keep the settings of a custom model, at 768 dimensions too. Then
  start the server again. The other steps of an upgrade are listed at the top of
  `CHANGELOG.md`.
- The model in use, named or default, must be able to produce the store's
  width. A local model produces one width; only an endpoint can return
  shortened vectors.
- A configured model or width that is not the store's is refused, and so is a
  store whose vectors have several widths or cannot be read. The store's model
  is the claimed one, also while no memory in use holds a vector.
- A store from a version without `embedding_store_claim` gets the table empty.
  The first vector write, restore or `attribute-embeddings` run sets the claim
  to the space of the recorded vectors in use, or to the writer's when there
  are none.

An upgrade keeps existing vectors. Normal schema migrations and recovery of
missing vectors can still run. The images used to contain the Nomic file.
The first start now downloads it when the store needs it.

## Moving to another model

**Same width.** If the target is a built-in local model, prepare its GGUF
file before stopping the current server. Follow [Offline](#offline) to
download the pinned file, verify its SHA-256 and place it under the listed
name in `MNEMOS_EMBED_MODEL_DIR`. Make sure the account running the command
can read that same file. Only server startup schedules a download.
`mnemos db reembed` needs the file even with automatic downloads enabled.

Stop the server, configure the target model for the command and the next
server start, then run both commands with the target model name.

```bash
mnemos db reembed --model NAME            # counts only
mnemos db reembed --model NAME --apply
```

Use `--exact-target` in both commands when the target name is intentionally
unversioned and the store already records a version of that name. The same
option applies to the preview and apply forms of `db release-embeddings`.

It checks the model, the width and one real embedding before it clears
anything. A vector its record no longer describes is embedded again as well,
and the command fails while any live vector is not of the named model. Vectors
without a record, on deleted memories too, have to be attributed first. If it is interrupted, run it again; do not start the server on the
new model before it has finished. If the store has vectors of several versions
of a model, name one as `NAME@VERSION`. Archived memories keep their old vector. Vectors stored by an old version
may have no recorded model; name it first with `mnemos db attribute-embeddings`.

**Another width**, for example from nomic to `bge-m3`. A store cannot change its
width in place, and `reembed` refuses. Export it and restore the export into a
new store. Both steps work on the database itself, on every backend, so run
them on the server's host with the server stopped and its settings in the
environment. The bundle holds everything in clear text, the vault included:
write it to a directory only you can read, and delete it afterwards.

The export does not apply migrations, so the store it reads must already be
upgraded: start this version once on the store, or on an isolated copy restored
from a backup, with the model settings it was built with, and stop it again.
An export of a store that was not upgraded fails, or carries the version groups
that migration `0101` removes.

1. With the settings of the old store:

   ```python
   import asyncio

   from mnemos.core.lifecycle import open_existing_persistence_backend
   from mnemos.portability import charon


   async def main():
       _, backend = await open_existing_persistence_backend()
       try:
           return await charon.export_bundle_from_backend(
               backend,
               "./bundle",
               mode="full",
               include_vault=True,
               redact_vault=False,
               include_archived=True,
               include_history=True,
           )
       finally:
           await backend.close()


   manifest = asyncio.run(main())
   expected_memories = manifest["sidecars"]["memories"]["count"]
   print("memories", expected_memories)
   print("concepts", manifest["count"])
   print("sidecar_only", len(manifest.get("sidecar_only", [])))
   print("archives_missing", manifest.get("archives_missing", 0))
   print("archives_without_entry", manifest.get("archives_without_entry", 0))
   print({name: (part.get("count"), part.get("truncated")) for name, part in manifest["sidecars"].items()})
   ```

   Stop if a part is `truncated` or `archives_missing` is positive. Those
   missing archives need their original text recovered from a backup.
   `archives_without_entry` counts memories whose text is present but whose
   archive entry is absent. They cannot be unarchived until that entry is
   recovered. Keep the source backup. The memory count includes rows stored
   only in the sidecar because they have no concept file.
2. With the settings of a new, empty database, `MNEMOS_EMBED_MODEL=bge-m3` and
   no width: unset `MNEMOS_EMBEDDING_DIM` and `PG_EMBEDDING_DIM`, and remove
   `embedding_dim` from the `[database]` section of `config.toml`:

   ```python
   import asyncio

   from mnemos.core.lifecycle import build_configured_persistence_backend
   from mnemos.portability import charon


   async def main():
       _, backend = await build_configured_persistence_backend()
       try:
           return await charon.import_bundle_to_backend(
               backend, "./bundle", preserve_owner=True, redact_vault=False, restore_compiled=True
           )
       finally:
           await backend.close()


   report = asyncio.run(main())
   print(report)
   ```

   `preserve_owner=True` keeps owners, groups, namespaces, access modes and
   history; without it every memory becomes the caller's.
   `memories_inserted` must equal `expected_memories` from step 1, and the
   `*_skipped`, `*_conflicting` and `*_missing` counts must be 0.
   `embeddings_left_out` counts the vectors of the old model.
3. Start the server on the new database and wait until `/health` reports the
   model as `ready`, then run `mnemos db backfill-embeddings --apply`.

The bundle holds memories with their tags, history, graph rows, compressed
variants and compiled records. It also holds deletion tombstones, a partial
copy of the deletion log that the import restores by itself; some of the
original fields are not carried. It does not hold user
accounts, API keys, access lists, sessions, journal and state entries,
webhooks or federation peers: create those that you use again. Keep the old
database until you have compared the two, for example the number of memories of
each owner and namespace.

`mnemos export` followed by `mnemos import` is not a store migration. It gives
every memory to the account that imports it and leaves out history, graph rows,
tags and the vault, so use it only to copy one person's memories.
