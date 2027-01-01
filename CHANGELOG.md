# Changelog

All notable changes to MNEMOS are documented here.

## Unreleased

## 8.1.1 — 2027-01-01

- A new install with authentication on registers `MNEMOS_API_KEY` (32 characters
  or more) as the first root API key. It does nothing once any key exists.
- The import layering contracts pass again. Origin validation and transfer
  redaction moved to `mnemos.core`; the old import paths still work.
- The documentation, and the generated configuration and backend parity
  references, match the code.

## 8.1.0 — 2026-12-31

Before upgrading:

- **Db2 is effectively new in this release.** Version 8.0.6 and earlier cannot
  initialize a Db2 store.
- **Older shareable exports** that carry only a substitute ID cannot be matched
  to a later deletion.
- **Direct NATS federation:** upgrade subscribers before publishers.
- **MySQL, MariaDB, Oracle and Db2:** the first start scans once for memories
  without version history, so it can take longer on a large store. Upgrade all
  replicas together.

- Memory commit logs, branch listings, and commit reads use the persistence layer on all six backends.
- REST branch creation and merging use the persistence layer on all six
  backends. Merging into main records version history, configured audit
  entries, and memory update webhooks.
- REST branch creation no longer fails on PostgreSQL databases whose
  `memory_versions` table has no `created_at` column.
- PostgreSQL commit logs stop walking when the requested number of visible
  commits has been found.
- Oracle and Db2 migration 0107 widens `memories.consolidated_into` to 100 characters.
- MySQL, MariaDB, Oracle, and Db2 add an initial snapshot at schema upgrade
  for memories without stored versions. The snapshot records the current row
  and preserves the deletion state.
- Namespace-scoped deletion removes the API keys in scope and preserves
  account-wide OAuth sessions, linked identities, and group memberships.
  Full account deletion continues to remove those records and all API keys.
- Knowledge graph triple creation, filtered lists, and subject timelines use the persistence layer on all six backends.
- Triple edits and deletes use the persistence layer on all six backends.
- Memory reverts use the persistence layer on all six backends. Main reverts record version changes and configured audit entries in the write transaction. Feature branch reverts update their own branch.

- MCP tool calls persist redacted audit records on all six backends.
- SQLite, MySQL and MariaDB order substring fallback results by creation time, with ties ordered by memory ID.
- Version history on all six backends honors explicit namespace exclusions on pinned root reads.

- **Direct NATS federation.** PostgreSQL publishes content-free notices
  when memories move between namespaces or categories. Filtered subscribers
  retire copies that leave their scope and accept later revisions that return.
  Scope notices and withdrawals use a separate JetStream subject family.
  Upgrade subscribers before publishers as described in NATS Operations.

- **MIF bundle verification.** Compiled backups sign the vault designations
  of cited sources at export. Restore checks stored content and provenance
  before commit. Container expansion accounts for the reader's expanded
  concept sizes, and YAML frontmatter requires unique keys. Edits to extended
  citation lists survive a full round trip outside the vault namespace.
  Unredacted concepts in that namespace require native citation limits.

- **Embedding.** Endpoint identity keeps explicit publishers, and local
  compatibility checks use the identity each backend can produce. Federation
  and full bundle imports use the loaded GGUF identity for vector admission
  and can use an existing store claim while the model is unavailable.
  New stores use the producer's width when a space pin leaves it unspecified.
  Recognized model tags and endpoint answers inherit the named version's
  width rules. Workers follow the model recorded by the first writer.
  Startup resolves implicit presets from the store before checking its space
  pin. Cached and newly downloaded GGUF files are checked for the store's
  width even before the first vector is recorded. The installer preserves
  compatible shortened endpoint widths. `attribute-embeddings --apply`
  exits 1 if any declarations were refused. Periodic recovery
  reuses the validated width and pages nonblank memories. Health reports
  model directory lock failures. Federation advances past failed rows and caps
  its retry delay. Recall receipts bind the retrieval mode used. Same-width
  maintenance supports exact targets. All quickstart profiles use the current
  enterprise image and require a REST bearer key.

- **Deletion, export and restore.**
  - Deletion records carry the vault designation of their memory, erasure and
    run rollback records included, and a default export selects by it.
  - A direct delete takes the memory's graph rows with it, and on SQLite
    leaves a soft-deleted memory in place.
  - MySQL and MariaDB soft delete reaches archived memories.
  - MariaDB stores a vector again under the id of a removed memory, so a
    restore of that id keeps the memory and its vector.
  - Streamed exports send unattached graph rows once.
  - A bundle export writes deletion records a page at a time.
  - New copies of shareable MIF concepts retain both published and canonical
    names for deletion checks. A trusted restore skips a deletion record
    when the destination memory is still in its grace period.
  - An export snapshot that cannot hold every deletion record is refused with
    413; narrow the slice and open it again.
  - A merge or revert into `main` writes an audit entry.
  - `memory_import --preserve-metadata` keeps archive, consolidation, tag,
    lineage, replica and origin fields, and splits unattached rows across
    requests.
  - MIF containers check that native memory IDs are unique and agree with
    the IDs declared by their concepts.
  - Repeating a full MIF restore recognizes the main history already restored
    for concepts with edited text or updated citations.
  - Consolidation and rollback record the resulting memory state in main
    history. MPF and full MIF exports declare a new main segment when the
    exported state differs from retained history. STYX checks HTTP backup
    history before publishing it.
  - Default MPF exports omit server classification markers. Re-importing
    one into its source store can report failures for version history while
    leaving stored data intact. Use `include_secrets=true` for backups that
    need to restore the same history on repeated imports.
  - Trusted native MPF restore preserves literal blank text and category
    values supported by the destination. A destination that requires a
    category uses `imported` for a missing value. MPF 0.2 keeps native version
    change types in a version field and preserves customer metadata as stored.
- **The store keeps the vector space it holds.**
  - A new one-row table, `embedding_store_claim`, names the space of the
    store's recorded vectors (migration `0104_embedding_store_claim` on all
    six backends). An upgraded store takes the claim from its recorded vectors
    in use at the first vector write, restore or attribution; nothing is
    embedded again.
  - The claim stays when no memory in use holds a vector, for example after
    the last one was archived or deleted. A vector of another model is then
    not stored: the memory is kept without a vector. Earlier, the next named
    vector decided the model of such a store.
  - The claim changes with `mnemos db reembed --apply` and
    `mnemos db release-embeddings --apply`, and ends by itself only once no
    model record is left in the store.
  - Restoring an archive uses its original text and metadata to decide
    whether a vector can be computed again. Restoring a deleted scope leaves
    its archives intact until each archive is opened.
  - Startup refuses a configured model that cannot share the claimed space,
    also when no memory in use holds a vector; `mnemos db reembed` moves the
    store.
  - PostgreSQL: a `REPEATABLE READ` or `SERIALIZABLE` transaction that stores
    a vector after another transaction claimed or moved the store fails with
    a serialization error; run it again.
  - Writers of the claimed space do not wait for each other. MySQL and MariaDB
    no longer take the MORPHEUS claim row for vector writes, and Oracle and
    Db2 no longer lock `memory_embedding_models` exclusively for them.
  - Federation and full bundle imports check the recorded space and the
    producer's exact identity, including a version established by a local
    fallback. When an endpoint can still supply a tag, publisher or revision,
    vector exchange waits for a producer response or a recorded claim.
    Bundle imports count vectors without a model in `embeddings_left_out`.
  - Endpoint checks compare version labels before trailing widths and
    require a known model in the response to match the configured model.
    A configured tag must be present on an existing claim.
  - SQLite: an embedding requested inside a store transaction no longer waits
    for that transaction to read the store's space, and the memory search
    route embeds the query before it opens the transaction.
  - A local tier starts from the exact space the store records. A configured
    name without a tag reopens the store its tagged answer recorded, and a
    stated tag or publisher is kept when an answer is joined to a configured
    alias. A model setting names the producer only for the backend it
    configures. A new store's stated width is checked against the model in
    use.
  - `mnemos db release-embeddings` requires attributed vectors before it
    moves a store to a space without records, even when no rows need clearing.
    Local archive and deletion recovery keep the vector and model record
    of a memory without text. Bundle imports check vector compatibility.
  - After a content PATCH, the response reports `pending` or `ready` for
    the committed revision even when the refresh failed. A newer revision
    or an unreadable state leaves the status unknown.
  - The installer checks stated and inherited widths before migration. The root
    Compose stack starts Ollama only with the `ollama` profile and leaves
    model downloads to the operator.
- **History, restore and vector bookkeeping.**
  - SQLite semantic search and memory context select live memories, and
    context selects memories that are not archived.
  - The first version recorded for an older memory keeps the group it had
    (MySQL, MariaDB, Oracle, Db2).
  - A new version or imported head puts the branch of a live memory back in
    use, and a PostgreSQL deletion version follows an undeleted version.
  - `GET /v1/memories/{id}?restore=true` restores in one transaction on every
    backend; restore takes its row lock in the form Oracle and Db2 accept.
  - A revert reads its source version under the locks it writes with. A revert
    or merge into main writes an audit entry, and a revert records its user.
  - Version previews and diffs mask by the snapshot's namespace and recorded
    spans, and a commit and its parent hash share one vault scope.
  - SQLite removes native vectors on hard deletion, replica withdrawal and
    bulk erasure. Incomplete cleanup marks the index for repair and logs a warning.
  - Archived memories are not embedded, a refused model ends the backfill,
    `db reembed` counts every live vector it cannot confirm, and returning
    memories decide the space of an empty store under the claim lock.
  - MySQL and MariaDB startup turns foreign key checks back on after a failed
    key change.
- **Import and export checks.**
  - Compiled records, provenance references and snapshots take a source's
    vault designation from its row, archive entry and metadata.
  - An ordinary MPF import stores a record under an id that names its concept
    (`mem_mif_…` instead of `mnemos_…`); a copy stored by an earlier release
    is still recognized. A later deletion holds for later imports of the
    concept in either format.
  - A trusted restore refuses a bundle whose concept body of an archived
    memory was edited, and compiled records when ids are not preserved. It
    reports deletion records that were restored, already present or in
    conflict with a live memory, and vault history that was left out.
  - A restore rejects history that descends from a deleted or refused
    version, and accepts its own versions when run again.
  - Container and MPF inputs have separate limits on file size, nesting,
    record count, rows per sidecar and UTF-8 bytes per entry. JSON keys must
    be unique. MPF JSONL accepts one final sidecar trailer within the same
    line size limit as a record. The trailer counts separately from records.
  - A bundle's total includes the manifest, each sidecar read and the larger
    of each concept's file size and expanded size. MIF output paths must
    omit parent components and links, except for system aliases on macOS.
  - An ordinary import keeps a record's own id only when that id names the
    record's concept; otherwise the memory gets an id derived from the
    concept. A trusted restore keeps ids as before.
  - A trusted restore applies the deletion records of the file before its
    memories, and restores history of which a version was left out.
  - Without vault consent, a restore keeps the identity of a vault deletion
    and not its text, and leaves out compiled records whose source the backup
    designates.
  - A trusted MPF restore applies tags, consolidation and replica state in
    the transaction that creates the memories. Full MIF backups preserve
    replica timestamps. Ordinary MIF imports start without internal lineage.
  - Default exports redact provenance, version change types and archive
    actors. A live memory whose text matches its archive marker keeps its text.
  - `memory_import` sends an envelope over the request limit in several
    requests, each memory with its own history, graph and compression rows.
    A deletion of a derived copy travels with its live original. Conflicting
    record identities in a file with deletions stop the import before submission.
  - `memory_import --restore-vault` exits non-zero when vault records were
    left out.
  - Edits of an archived memory are refused also when its row holds
    text.
  - The id an ordinary import derives for a record that brings its own id
    carries a key of the owner and that source id, in place of a key that
    covered the text. A deletion of the stored memory now holds for a later
    file that brings the same id with a revised text and another concept, or
    none, in either format. Ids written by a pre-release build are still read.
  - Imports check deletions under both native and concept names, including
    native ids that are URNs. Shareable MIF deletion records name related
    concepts in the bundle by their public ids. A trusted restore that keeps
    owners and ids can restore a live original alongside a newly restored
    deletion of its copy. Existing destination deletions still apply.
  - Trusted MPF and full MIF restores keep MORPHEUS run ids. A missing
    run gets a completed entry with phase `restored`. The file carries
    no execution history or scheduling information.
  - Full bundle exports reserve native ids and their generated URNs before
    assigning concept names and paths. Imports check that each reference
    names a single memory.
  - A bundle is refused when a concept file no longer states the memory id
    its manifest entry records, or carries the concept id of a memory row in
    the bundle without stating that row's id. A concept follows the vault
    designation of its row by its concept id as well.
  - A container keeps the memory id its bundle records for each concept, and
    the unpacked manifest states it again.
  - On MySQL, MariaDB and Oracle a direct delete reads the memory under its
    row lock, and on every backend that keeps the row the deletion record
    takes its namespace and vault designation from that image.
  - New citations in a metadata update replace the imported concept's list
    too. Citation addresses with a malformed percent escape are rejected.
  - A blank memory in a MIF 1.0 bundle of an earlier release is skipped and
    counted instead of refusing the bundle.

- **Deletion.** A memory that live memories are consolidated into is not
  deleted (HTTP 409). Deleting an archived memory removes its archive entry. A
  scope erasure releases consolidation pointers into the memories it removes.

- **Upgrade notes for the vector-space release.** Back up the database first;
  the steps below are the ones that can need an operator.
  - An existing store keeps its vector width and model without any setting. A
    configured width or model that disagrees with a populated store is refused
    at startup and nothing is changed. SQLite, Oracle and Db2 also check a
    fixed vector width before migration when the column is empty. The models
    recorded with the vectors are compared as well as the width.
  - **Set the model of a store that names none.** A store with vectors of
    another width than 768, no recorded model and no model setting does not
    start: the server stops with "this store holds 1024-dimensional vectors
    that do not say which model produced them" and changes nothing. Set
    `MNEMOS_EMBED_MODEL=bge-m3` if the vectors are from `bge-m3`. For another
    model, set what was in use: `MNEMOS_EMBED_MODEL_PATH` for a file, or
    `MNEMOS_EMBED_MODEL=endpoint` with `MNEMOS_EMBED_HTTP_URL` and
    `MNEMOS_EMBED_HTTP_MODEL` for an endpoint (the URL and model alone do not
    select it), with `MNEMOS_EMBEDDING_DIM` for a model MNEMOS does not know.
    Do this before the upgrade. A 768-dimension store built with
    `nomic-embed-text-v1.5` needs nothing on a host that runs the in-process
    GGUF model; where automatic selection finds OpenVINO or a CIX NPU, name the
    model (`MNEMOS_EMBED_MODEL=nomic-embed-text-v1.5`) or the backend and model
    that wrote the store. Keep the settings of any other model, and give the
    endpoint settings for a store an endpoint built.
  - The model in use, named or default, must be able to produce the store's
    width; a local model cannot return shortened vectors.
  - Stop every API server and deletion worker of the previous version before
    upgrading MySQL or MariaDB (migration `0099`).
  - The images no longer contain an embedding model. The first start downloads
    the one the store needs into `/data/models`: put `/data` on a volume, or
    place the file there first on a host without internet access. Until it is
    there, new memories wait for their vector and searches are lexical.
    Missing built-in files under `/opt/mnemos/models` resolve to the same
    preset in the download directory. Keep the configured path for a custom
    model and mount its file there.
  - Upgrade the primary before its read replicas: a replica checks for the
    `memory_embedding_models` columns of `0098` when it starts.
  - `mnemos-install --upgrade` gives the tables, views, sequences and
    functions it creates to the role that owns `memories`, so the server can
    replay the migrations as that role. It reports migration relations and
    function signatures the role lacks ownership rights to alter. For Oracle
    and Db2, use `mnemos db ensure-schema`.
  - On PostgreSQL, changing the width of an empty vector column takes an
    exclusive lock on `memories` for the check and the change together.
    Keep writers stopped until every provisioning process finishes successfully.
    The installer checks existing SQLite and PostgreSQL stores for width and
    model compatibility before applying migrations.
  - The root and staging Compose stacks require `MNEMOS_API_KEY` and start the
    authenticated server after PostgreSQL is healthy. For existing volumes, the
    server verifies embedding compatibility before applying migrations.
  - On PostgreSQL, `mnemos-install --upgrade` names objects of another owner
    that it did not create and leaves them alone. Give those that belong to
    MNEMOS to the role that owns `memories` yourself.
  - On MySQL and MariaDB, the first start changes the collation of the owner,
    namespace, group and principal columns (migration
    `0099_identifier_collation`), which rebuilds their tables. Plan time for
    it on a large store, and look for names that differ only in case: they are
    different names from then on. The server stops before conversion
    while an open deletion request (requested, confirmed,
    sweep_verifying, soft_deleted or hard_deleting) covers rows stored under
    another spelling, including rows an earlier sweep already deleted. Cancel,
    restore or complete the request with the previous version first. Check
    this yourself before running the migration by hand. Startup repeats the
    check after conversion and on recovery. If a request began during the
    conversion, stop all writers and restore the pre-upgrade backup.
  - MySQL and MariaDB also rebuild indexes on memory references, including
    deletion records, PINAKES sources, MORPHEUS runs and federation journal
    entries. Keep federation workers stopped during conversion. Startup
    seeds missing journal events by exact ID and preserves receive sequences.
    Allow space for the separate receive group table and time for each affected
    peer to replay. Use [receive group reconciliation](docs/FEDERATION_JOURNAL.md#mysql-and-mariadb-receivers)
    for pending groups after replay. Imports with known literal identities
    outside the groups can continue. If an earlier restore omitted deletion
    records, repeat the trusted restore from the original backup and verify
    the deletion log against the source for each spelling.
  - On Oracle and Db2, look in the server log for repeated version numbers
    after the first start. While there are any, the unique index of migration
    `0100` is missing; `docs/version_number_reconciliation.md` has the steps.
  - On PostgreSQL, SQLite, Oracle and Db2, versions from before the upgrade
    carry no group: migration `0101` clears it from every existing version
    once, so group members do not read those versions.
    `docs/version_group_reconciliation.md` tells how to set a verified group.
    The removed values are kept in `memory_version_groups_cleared`. A
    PostgreSQL standby now waits for that table before it serves. The
    installer allows each migration file 120 seconds; for a large version
    history set `MNEMOS_MIGRATION_TIMEOUT_SECONDS` and stop writers first.
  - On Db2, writing deletion records and selecting them by time require migration
    `0095` to change the columns of `deletion_log`. The change ends with a
    table reorganization, and an interrupted change is completed at the next
    start. SQLSTATE `42501` during the two date conversions, including the
    removal of the old default, can leave a date column in place. Startup
    then reports degraded deletion timestamps. Catalog reads, restoration
    of the timestamp default, `ADMIN_GET_TAB_INFO` and any required
    `ADMIN_CMD` reorganization must succeed. If one fails, have the table
    owner complete `0095` before restarting.
  - STYX no longer upgrades or repairs the store it backs up. It refuses a
    SQLite store that has not run this release's migrations; start the server
    on it once, or on a copy, before the first STYX backup.
  - Changing the text of an archived memory is answered with 409 until the
    memory is restored.
  - Coordinate federation upgrades across peers. This release changes the
    migrations fingerprint even where both builds report 8.0.6. Strict peers
    with the same major and minor version stop synchronization on a schema
    fingerprint mismatch (409), including content and withdrawals. Expect
    that interruption until the peers run matching migrations. After the
    schema check passes, a 412 for the embedding fingerprint allows content
    synchronization to continue without vectors.
  - Journal migration `0105` preserves sequenced withdrawal audiences and
    clears pending publication audiences for protected memories. Journal
    triggers stay in service through replacement. Allow time on every
    provisioning start for a scan of journal history with memory writes
    and publication paused. MySQL and MariaDB lock the memory ID range in
    pages within one transaction. Database maintenance such as repacking
    and journal compaction opens the existing schema.
  - Removed memories stay removed whichever id a file gives them: imports
    compare a record that brings its own id with the deletion log by its
    concept as well (the two import exceptions under Known issues apply). A restore is refused while any scope its version history
    belongs to is being deleted.
  - Restores report what they leave out. After a trusted restore, read
    `embeddings_left_out` (`mnemos db backfill-embeddings --apply` embeds those
    memories), `memories_conflicting`, `memory_versions_conflicting` and
    `memory_branches_conflicting`.
- **`bge-m3` is the embedding model of new stores, and the operator can choose.**
  `MNEMOS_EMBED_MODEL` takes `bge-m3` (1024 dimensions),
  `nomic-embed-text-v1.5` (768) or `endpoint`. The file is downloaded on the
  first start at a pinned revision, checked against its SHA-256, resumed after
  an interruption and reused; `/health` reports `embedding_model_state`. New
  settings `MNEMOS_EMBED_MODEL_DIR`, `MNEMOS_EMBED_MODEL_AUTOFETCH`,
  `MNEMOS_EMBED_MODEL_URL` and `MNEMOS_EMBED_MODEL_SHA256`. `mnemos db reembed`
  moves a store to another model of the same width. For a local target,
  [prepare and verify the model file](docs/EMBEDDING_MODEL.md#offline)
  before stopping the server.
- **A vector and the record of its model stay together.** A trigger on every
  backend removes the record when a vector is replaced or cleared, so a writer
  that keeps no records (an older version during a rolling upgrade) leaves the
  vector unattributed instead of described by the wrong model.
- **Model names and versions.** Another publisher's model of a known name, a
  version tag and a stated model version are spaces of their own. Vectors of
  an unexpected width are never stored or used for search. When
  `MNEMOS_EMBED_SPACE_MODEL` is set, an embedder that cannot name its model is
  not used.
- **Every new vector is checked the same way.** Answers of embedding endpoints,
  the backfills and `mnemos db reembed` accept only finite numbers of the
  store's width that name a model the store's vectors come from. Remote
  namespaces and revisions in model names are kept, and a version that the
  embedder states is recorded and used by `reembed` and `release-embeddings`.
  Archived memories keep their vector in both.
- **One choice of the embedding backend.** Startup, the model download, the
  embedder, `/health` and the federation fingerprint agree on it, and settings
  of an endpoint that is not in use are ignored. The embedding model settings
  in the `[providers]` section of `config.toml` take effect.
- The backfill after a model download is tracked for each store and tried again
  while memories are left without a vector.
- **One backfill for every backend.** `mnemos db backfill-embeddings` embeds
  the live memories without a vector (`--apply`; without it, it only counts).
  A vector is stored only while the memory still has none and its content is
  unchanged; content is redacted as on the write path. Both
  `scripts/backfill_embeddings*.py` now run it, and exit 1 when a memory could
  not be embedded. The embedding maintenance commands no longer create or
  upgrade the schema, and `mnemos db backfill-embeddings --apply` is refused,
  like a start of the server, when nothing says which model produced the
  stored vectors.
- `mnemos db release-embeddings` writes an audit entry for each vector it
  removes. It checks one embedding of the model to keep before it clears
  anything. A vector its record no longer describes is kept with the record.
- **One rule for storing a vector.** Every write path (create, bulk create,
  update, the backfills, import and federation) stores a vector only when its
  model and width are established and agree with the store. The first recorded
  vector claims the store's model, also when two processes start at once.
  Behavior changes:
  - A vector of another version of the recorded model, or a versioned one for a
    store recorded without a version, is not stored; the memory is kept and the
    log says why.
  - A vector without a model name is not stored once the store records models.
  - A store whose only unattributed vectors belong to archived or deleted
    memories asks for the model at startup, like one with live vectors, and
    `attribute-embeddings` covers deleted memories.
  - Startup refuses a store pin (`MNEMOS_EMBED_SPACE_MODEL`), a model revision
    or a model width that contradicts the store.
  - A replica copies a peer's vector only when the peer states the model stored
    with it (`embedding_model_source` `recorded`). Rows from compatible peers
    that omit this information are embedded locally.
  - A peer whose fingerprint does not match, or cannot be exchanged, has its
    vectors ignored.
  - `reembed` also replaces vectors their record no longer describes, and fails
    while a live vector is not of the named model.
  - `MNEMOS_EMBED_MODEL_SHA256` cannot replace the checksum of a built-in file.
  - `release-embeddings` checks one embedding before it clears anything, so it
    needs the embedder.
  - A peer's vectors are ignored when `copy_embeddings` is off for it, also if
    the peer sends them.
  - On MariaDB with `innodb_snapshot_isolation`, a transaction that stores a
    vector runs with that setting off and turns it back on when it ends.
- **Federation.** Content is synchronized whether or not the vectors of two
  nodes agree: a peer that refuses the embedding fingerprint is read without
  its vectors, and the fingerprint is compared only for a peer with
  `copy_embeddings`. A replica clears the vector of a memory whose content
  changed when the peer sends no usable one. A repeated event no longer
  replaces a newer local vector. A database error while a vector is copied
  ends the batch instead of being skipped. The node's fingerprint names the
  model that produces its vectors, with its version (`name@version`) when the
  embedder states one, and spellings of one model agree. Oracle
  and Db2 store the content hash of federated memories.
- Bundle import checks each vector's values, width and model before insertion.
  Omitting a vector when the memory lacks text for backfill requires
  `discard_unreproducible=True`.
- When a semantic search fails on PostgreSQL, the full-text fallback runs in
  the same request again.
- Every backend stores all digits of a 32-bit vector, and MySQL and MariaDB
  read the stored bytes for an audit entry, so the entry written when a memory
  is created verifies against the stored row. Entries signed by earlier
  versions from the shorter text form still verify.
- **Migrations.** Db2 `0095` reports a failed step and completes a run that
  stopped part-way. Oracle `0098` adds each object in a block of its own.
  MySQL and MariaDB servers that start together upgrade one after the other.
  Branch rows on Oracle and Db2 accept memory ids of the full column width.
- **Export scope and redaction.** Shareable bundles redact tags. Default
  exports in both formats replace a branch name that holds a secret with a
  stand-in. A concept file states only graph rows and tags that the export's
  own owner, namespace and vault filters select. A vault row exported in
  redacted form keeps its bookkeeping fields only, and deletion records follow
  the vault flags. Compiled records that rest on vault memories travel only in
  a complete backup.
- **Vault designation from metadata.** A memory whose metadata holds
  `secret_vaulted: true` is vault data for MIF export, bundle import, MPF
  import and export, snapshots, `mpf_to_mif` and the import CLI. MIF keeps the
  marking (`mnemos:vaulted`).
- A revert and a branch merge keep the vault designation of the memory and of
  the version they replace, also when the older text does not carry it.
- **Deletions and withdrawals hold on import.** A record named only by its
  concept id is matched to the memory it was derived from, live or deleted. A
  federated replica its peer withdrew is not restored from an older file until
  the peer publishes it again.
- **Behavior change for trusted restores.** Dependent rows are written to a
  memory that already exists only when it is the memory in the bundle; others
  are reported (`memories_conflicting`, `memory_versions_conflicting`). A
  memory whose group cannot be stored is not stored without it. A memory with
  text can be embedded again after its vector is omitted
  (`embeddings_left_out`). An export with graph
  confidences outside 0 to 1 can be restored.
- An ordinary import ignores the file's copy of this store's consolidation and
  supersession records, and a consolidation always records the access mode it
  replaces.
- **Compiled records.** The signed history now states a record's lifecycle
  state and a digest of its provenance, and a restore checks both together
  with namespace, slug, revision, claim order and sources. A record whose
  state is not vouched for is restored as `candidate`. Export signs the stale
  marker separately. Records without verified freshness, including those from
  older bundles, stay unserved until refreshed. A record with an empty text
  tier restores. Histories of namespaces
  that contain `/` use an escaped key; earlier ones are still found.
- **Archived memories travel with their text.** Full exports in both formats
  carry the archived text next to the placeholder, a trusted restore puts the
  archive back, and an ordinary import stores the text as a live memory. STYX
  refuses a backup that lacks the text of an archived memory
  (`archives_missing`).
- **One id for one concept.** MPF import, MIF bundle import and the import CLI
  give a concept of another author the same memory id, and still recognize the
  ids earlier releases gave it. A deletion or withdrawal seen by one importer
  holds for the others, also with fresh ids, apart from the two import
  exceptions under Known issues.
- **Behavior change for trusted restores: existing history.** A version that
  is deleted in the target, or has another access mode, no longer counts as
  restored. A restore moves a branch of an existing memory forward only;
  a diverged branch keeps its head and is reported
  (`memory_branches_conflicting`). A record matched by its concept id is
  compared like one matched by id. History that a memory gathered under an
  earlier owner or namespace is restored with it.
- **Graph confidence is a number.** Import refuses any other value, and export
  leaves out a stored one.
- **Behavior change for compiled records.** A restored record whose sources
  changed takes the state `stale`, so readers do not get it. A record whose
  text does not match its signed hash gets a hash of its own and the state
  `candidate`. A history without its beginning no longer vouches for a record.
  A source recorded as sealed stays sealed. Db2 signs the lifecycle state as
  the other backends do.
- MPF export pages (`offset`) count only the records the caller can receive.
- `mnemos import mif` reads vault markings from concept files and from the
  bundle's memory rows, and accepts `--restore-vault` for a container as for a
  directory. The JSON importer leaves out the sidecar rows of every record it
  refuses.
- **Containers and bundles.** Import checks file, record and row sizes
  (`MNEMOS_IMPORT_MAX_*`, see `docs/CHARON.md`), nesting and strict JSON.
  `unpack_container` needs a new or empty directory, accepts plain relative
  concept paths only, refuses a container that holds less than its bundle
  declared or rows it does not declare, and leaves nothing behind when it
  refuses one. `pack_container` writes record by record within the same
  bounds. The JSON-LD context and type of a concept are kept. Backend exports need a new or empty directory.
- Bodies with CRLF line breaks restore exactly. Citations that an older bundle
  carries only in its sidecar are kept. A citation list cleared by an update
  stays cleared on export. A redacted foreign concept keeps its times.
  Preserved summaries and embedding source text follow the body's recorded
  redactions. Concept files of earlier releases restore their quality rating.
- **Snapshot pages** read eligibility, records and dependent rows in one view
  and distinguish row IDs by case. Restart the export with a new snapshot
  on HTTP 409 when a record's main history has changed or the frozen
  sidecars use an earlier redaction policy.
- **Import CLI.** `--preserve-metadata` keeps group, verbatim text and exact
  content on every input form. `--owner-id`/`--namespace` with a source that
  carries sidecars is refused, a file with nothing but sidecars needs
  `--preserve-metadata`, and both exit non-zero. `mpf_to_mif` names record
  fields and vectors in JSONL input that MIF would lose.
- **STYX.** Backups include archived memories and, over HTTP, graph rows that
  belong to no memory. A bundle with truncated or missing sidecars is not
  uploaded. Filtered HTTP exports and exports without confirmation of
  secret inclusion carry a warning and leave older backups in place.
- **Docling.** `--emit-mif` into the vault namespace needs
  `--emit-mif-include-secrets`. A supported file that fails or yields no
  chunks stops bundle publication. The command reports a nonzero exit status.
- **Db2.** Deletion writes and time-based selection are refused while a deletion-log
  time column has day precision (migration 0095 not applied).

- **Upgrade guidance for HTTP embedding fallback.** The fallback must serve
  the primary's model and version. For example, `bge-m3` and
  `bge-large-en-v1.5` both produce 1024 dimensions, but a file of the latter
  cannot serve as a fallback for the former. Set `MNEMOS_EMBED_MODEL_PATH` to
  a matching GGUF or list a matching endpoint in `MNEMOS_EMBED_HTTP_URL_FALLBACK`.
  If no compatible producer is available, new memories wait without a vector.
  After the endpoint recovers, run `mnemos db backfill-embeddings --apply`.
  To move a 768-dimensional Nomic store to 1024-dimensional `bge-m3`, export
  it and import into a new store as described in [the model guide](docs/EMBEDDING_MODEL.md).
  In-place `mnemos db reembed` requires the same width.
- **Vectors of different models are kept apart.** Each vector's record now also
  holds its vector space, its dimension and how the model name is known
  (migration `0098_embedding_vector_space`, SQLite `0092`).
  - A fallback embedder or NPU sidecar must match the primary's model.
    Run `mnemos db backfill-embeddings --apply` after an HTTP outage to
    embed ordinary memories stored without vectors.
  - Semantic search leaves out rows recorded in another space than the
    query's. Vectors with no record are searched as before unless
    `MNEMOS_EMBED_UNATTRIBUTED_ROWS=exclude`.
  - MORPHEUS clusters each model's vectors on their own.
  - The federation feed names the model stored with a vector, not only the
    sender's current embedder (`embedding_model_source`).
  - New commands `mnemos db embedding-models`, `attribute-embeddings` and
    `release-embeddings`; new setting `MNEMOS_EMBED_SPACE_MODEL`.
- **Several fallback embedding endpoints.** `MNEMOS_EMBED_HTTP_URL_FALLBACK`
  takes a comma-separated list, tried in order; an entry may end in
  `;max_chars=N` and is skipped for longer text. With a fallback configured,
  connecting is limited to `MNEMOS_EMBED_HTTP_CONNECT_TIMEOUT` (2 s). Fallback
  requests carry at most `MNEMOS_EMBED_HTTP_FALLBACK_BATCH` texts (8). A
  primary endpoint without fallbacks behaves as before.
- The in-process fallback loads its model for a single text too, not only for
  a batch.

- **MIF v1.5.0 Level 3.** Validated exports write the conformance statement
  when relationship links match the frontmatter and all custom relationship
  types can be declared. Otherwise the bundle keeps
  those relationships and omits `.mif/config.yaml`.
  - **Citations.** `citations` on `POST /v1/memories`, bulk create, `PATCH
    /v1/memories/{id}` and the MCP `create_memory`, `bulk_create_memories` and
    `update_memory` tools. Each entry is a MIF `Citation`; `citationType`,
    `citationRole`, `title` and `url` are required and never filled in by the
    server. Citations are returned on reads, exported to MIF and kept on
    import.
  - **The model behind each vector.** When a vector is written, the model
    that produced it (and its version where known, and whether the vector is
    unit length) is stored with it in the new `memory_embedding_models` table
    on every backend (migration `0096_memory_embedding_models`, SQLite
    `0090`). MIF export describes the stored vector in `embedding` and keeps
    a foreign concept's original reference separately. Vectors written
    before this change have no record and export their dimensions alone, as
    before; nothing is filled in for them.
  - A compressed memory's stored text is exported as `summary` when it fits
    the 500-character limit, and `.mif/config.yaml` lists the `mnemos`
    extension prefix.

- **MIF bundle export and restore, edge cases.** Bodies that open with
  whitespace or break lines with a form feed, a lone carriage return or a
  Unicode line separator now export as conformant concept files, and a full
  restore writes back the exact exported text (line-break kind included) with
  its embedding and verbatim text. Graph predicates with a word that opens
  with a digit get a relationship type that `.mif/config.yaml` can declare.
  Preserved MIF fields in row metadata no longer supply `mnemos:` properties,
  row-written extension keys or a malformed `@id`, and a preserved `@id` or
  path is settled after the names the store derives. Shareable sidecar rows
  carry no row metadata and no row ids of memories outside the bundle. A
  restore applies an authored replacement relationship only within one owner.

- A memory update (`PATCH /v1/memories/{id}`, MCP `update_memory`) keeps the
  metadata keys the server maintains: `mif`, `origin`, `supersession`, the
  consolidation records and the MPF record fields. A `metadata` value still
  replaces the caller's own keys, and no longer writes the maintained ones
  (`origin` is set through the `origin` field). An update that changes text
  but carries no `metadata` now leaves the stored metadata in place instead of
  resetting it.

- **Behavior change on MySQL, MariaDB, Oracle and Db2.** Creating a memory
  and changing its content, category, subcategory, metadata, verbatim
  content, access mode or namespace now records a version in
  `memory_versions` and advances the `main` branch, in the same transaction
  as the write, as PostgreSQL and SQLite already did. A write that changes
  none of those values records nothing. A memory with no recorded version
  starts its history at version 1 on its next change; versions recorded
  earlier (by a restore or a supersession) remain.

- Callers other than root read versions (`GET /v1/memories/{id}/versions`, one
  version, and the diff) on MySQL, MariaDB and Oracle as on the other engines.
  On MySQL and MariaDB `memory_versions` has a `group_id` column (migration
  0097, applied on start): a version records the group its memory had when it
  was taken, and group members read group-readable versions. Versions that
  exist at the upgrade carry no group; their owner, granted principals and root
  read them. On PostgreSQL, SQLite, Oracle and Db2, migration `0101` clears the
  group of every existing version once (see the upgrade notes above and
  `docs/version_group_reconciliation.md`).

- **Deletion requests and replicas.** With the replica fence on (the default),
  the audit entries, the sweep of versions, branches and archive entries, and
  the verification counts leave replicated memories out, as the deletion
  itself does. A request that names the owner of replicated memories covers
  that owner's local rows, completes, and leaves the replicas to their source
  peer.

- Two refresh requests for the same MCP OAuth token at the same moment no longer
  end in a server error on MariaDB 11.6 and later: one is rotated and the other
  is refused as a replay, as on the other engines.

- A failed schema migration on PostgreSQL, MySQL or MariaDB reports its own
  error at startup, not the failure to release the schema lock that follows.

- **Version history is scoped to the caller.**
  - Grants in `memory_acl` apply to live and version reads on every engine
    that supports them. Commit reads and branch creation through MCP are
    scoped to the caller. A branch starts only from a version the caller can
    read.
  - Version reads apply vault access, and mask metadata and origin, by the
    rules of the live row.
  - MySQL and MariaDB distinguish names that differ only in case (migration
    `0099_identifier_collation`, also applied on start). History access checks
    on MySQL, MariaDB and Db2 preserve trailing spaces in owner, namespace,
    group and principal names.
  - Oracle and Db2 number versions one at a time per branch (migration
    `0100_memory_versions_branch_number`; the unique index is left out while a
    database still holds duplicate numbers).
  - PostgreSQL restores version ids that are not UUIDs under a stable mapped
    id. A trusted MPF restore accepts a file whose history covers only some
    of its records; the others start with an initial version.
  - A branch log starts at the branch head and follows the parents on every
    engine. It works for a new branch, and its limit counts the commits the
    caller can read.
  - Supersession, revert and merge take the next number no version holds,
    deleted ones included. A version that could not be stored is reported and
    never becomes the branch head. Oracle and Db2 report repeated version
    numbers at every start; `docs/version_number_reconciliation.md` says how
    to resolve them.
  - Oracle stores a restored version with long text, and creating a branch
    through the PostgreSQL route works again.

- **Upgrades change only what belongs to MNEMOS.** The collation change on
  MySQL and MariaDB covers the columns migration `0099` lists and keeps the
  rest of each definition. The PostgreSQL installer gives the schema owner
  only the objects that its own run created, and names the others it left.
  Replica readiness on PostgreSQL checks the tables the server reads, not
  tables of the same name in another schema.

- **Oracle timestamps.** Schema startup fills `created` and `updated` from the
  `created_at` and `updated_at` columns once, when it adds them; later starts
  keep the stored values. Times that an earlier release set back at startup are
  not recovered.

- A write is checked against active deletion requests for the namespace the
  row is stored under, in the transaction of the write: single and bulk
  create, update, session ingest, document import and source intake.

- Db2 selects deletion records by time only after the catalog has confirmed
  that `deletion_log` holds a time of day (migration `0095`). Records written
  before that change have a day only; an export from a moment within that day
  includes them.

- On MySQL and MariaDB, the note that an error ended a transaction and its
  savepoints is dropped with that transaction, so it cannot apply to a later one.

- Bulk create works on Db2. When the database ends the transaction, bulk
  create reports the batch as not stored (503) instead of listing items that
  were rolled back.

- Replacing the text of a memory removes its old vector in the same
  transaction, and so does restoring a replica, whose content hash is
  restored too.

- An update that puts a credential in `metadata`, `citations` or the verbatim
  text moves the memory to the vault namespace, as a content update does, and
  records the row's own namespace as the original. The federation feed masks
  metadata by the rules that apply to content; hash-like values are masked
  too, and metadata that is not a JSON object is left out.

- Creating a memory under an id that exists reports a conflict and leaves the
  stored row, its tags and its history alone.

- Vectors are written to MySQL, MariaDB, Oracle and Db2 without rounding, and
  lineage verification compares the exact stored vector. An audit write that
  fails because the server ended the transaction reports that error.

- A new Db2 database is set up without errors: migrations 0093 and 0094 no
  longer use statements Db2 rejects. Databases that already have these
  objects are left as they are.

- **Behavior change for MPF import.** An ordinary `POST /v1/import` leaves out
  records the file marks as vault data (`vault_skipped`) and graph rows that
  belong to no memory (`kg_triples_unattached_skipped`, opt in with
  `import_unattached_kg=true`), the same as CHARON bundle import. The trusted
  restore imports both.

- Trusted restores reproduce group ownership (memory and each version,
  including a version that had none) and compressed variant text in both
  formats. MPF memory payloads carry `group_id`. MySQL and MariaDB now store a
  group on version rows (`memory_versions.group_id`, migration 0097).

- Imports, deletion-record restores and deletes of one memory id are
  serialized on every backend (new `memory_identity_locks` table on MySQL,
  MariaDB, Oracle and Db2, created on open). Imports recheck source ids,
  stored ids and the parents of dependent rows before commit.

- Resumable export snapshots revalidate each dependent row, and default
  exports redact the free-text fields of compressed variants.

- SQLite removes a memory's graph rows with the memory on every delete path
  (migration `0091_memory_delete_graph_cleanup`). Direct deletion works on the
  synchronous `sqlite3` connection.

- The import CLI treats the MPF record id as authoritative, refuses a payload
  that names another id, reports deletion-log outcomes, and counts a failed
  envelope request as a failure even when the envelope has no memory records.

- Deletion-log continuation cursors always carry a UTC offset. Db2 writes
  rollback deletion times in UTC and reports at startup when its deletion-log
  columns still have day precision.

- **Behavior change for MPF import.** An ordinary `POST /v1/import` (no
  `preserve_owner`) stores every record with access mode 600 regardless of the
  file, attaches graph and compression rows only to records carried by the
  same envelope, and reports records deleted earlier in `deleted_skipped`.
  Integrations that depended on the file's `permission_mode`, or on attaching
  rows to memories already in the store, must use the trusted restore
  (`preserve_owner=true`, root).

- The import CLI sends records that carry a source id through `/v1/import`
  instead of creating new memories, and `mif` imports vault concepts only with
  `--restore-vault --preserve-metadata` and a manifest that records them as
  included and unredacted.

- Trusted MPF restore accepts the `deletion_log` sidecar and reconciles it
  into the target's deletion log; re-running a restore is idempotent on
  SQLite as on the other backends. STYX restore examples now pass
  `redact_vault=False`, and the import report counts vault memories left out.

- Resumable export snapshots serve only memories, and rows attached to them,
  that are still live and inside the scope the snapshot was opened for.

- Ordinary CHARON bundle import assigns namespace, access mode and group
  itself, classifies stored text, and does not replay version history from the
  file. Export applies one redaction policy on every writer.

- CHARON import writes dependent rows only for memories it created (or during
  an authorized restore), imports vault memories only with restore consent, and
  checks deletions inside the write transaction. Graph rows written by an
  ordinary import get ids derived from the memory the import created.

- Direct deletion is recorded in the deletion log on every backend, with an
  execution time. New deletion records keep no content digest, and MPF export
  no longer emits `tombstone_hash`. Existing records are not changed.

- CHARON backend export applies the MPF redaction policy by default; bundle
  import takes ownership from the caller unless `preserve_owner=True`; bundle
  and MPF import honor the deletion log.
- **MIF entity references and validity dates.** Entity references come
  from typed knowledge-graph rows in every export mode and for imported
  concepts, and validity dates held for an imported concept are written. The
  official MIF v1.5.0 checks run on exported bundles when
  `MNEMOS_MIF_CHECKOUT` is set.
- **Compiled records in complete bundles.** A `full` bundle export carries
  compiled records and their signed history; `restore_compiled=True` on a
  trusted restore writes back the records whose history verifies and whose
  cited memories are live. See `docs/CHARON.md`.
- **MIF bundle export** reads concept pages and sidecars from one read-only
  snapshot where the backend offers one (`consistent_snapshot` in the
  manifest; Db2 reads page by page), and its report counts archived and vault
  memories it left out.
- **MIF bundles** have `shareable` (default) and `full` modes, carry
  supersession as MIF relationships, opt-in version history, and pack to and
  from the MIF Container Profile. Export needs a fresh output directory.
- **MIF v1.5.0.** CHARON bundles use the v1.5.0 schema and context URL. Fields with no MNEMOS column (title, relationships, temporal, citations, documents and more) and a foreign concept `id` can survive import and re-export through preserved fields. MNEMOS properties are written under `properties` (older bundles that used `extensions` still import). Import validates each concept and rejects an invalid bundle. Export skips and counts empty memories and makes unsafe namespaces and long summaries valid. See `docs/CHARON.md`.

- **Stored values on reads.** A masked read classifies the stored metadata, in
  addition to applying the masking recorded at ingest. Version reads by
  callers other than root are scoped by the snapshot's namespace and vault
  metadata, PostgreSQL commit, branch, merge and revert reads included.
  History responses mask the category, source and author labels like the body.
  Live memory and federation responses represent a NULL category as an empty
  string. Native restores retain the stored NULL on Oracle and Db2.
- **Federation.** The feed and NATS publication select by vault designation
  from the namespace or the metadata. Upgrade queues feed withdrawals for
  retained publication audiences. Direct NATS subscribers and stores whose
  earlier compaction removed the audience need a
  [one-time replica check](docs/FEDERATION_JOURNAL.md#upgrading-existing-replicas). A
  rolled-back bulk item is not published over NATS. A vector a peer sends is
  used only when vectors were asked for. Replaying a consolidation or
  withdrawal no longer repairs a replica row.
  PostgreSQL orders direct NATS publications and withdrawals by timestamps
  that advance as each memory changes. MySQL and MariaDB reconcile
  case-insensitive receive checkpoints and replace mismatched replica
  payloads through authoritative replay or redispatch.
- **Version history.** A new version's parent is the branch head when it names
  a version that is not deleted, otherwise the latest such version. Unnumbered
  legacy rows are left out of version listings on Oracle and Db2, of MPF
  exports and of bundle imports (`unnumbered_versions_skipped`). On Oracle and
  Db2 a numbered read or diff returns HTTP 409 when more than one undeleted
  version is visible for a requested number. History lists can show each
  visible version with that number. A PostgreSQL
  trigger (migration `0102`) continues from undeleted history. SQLite updates
  skip soft-deleted memories. On Db2 a hard delete now removes the rows of
  `memory_version_groups_cleared` with the version.
- A content `PATCH` reports the state of the new vector in `embedding_status`,
  and a failed refresh no longer removes a vector stored meanwhile.
- The schedule audit `reason` is limited to 255 UTF-8 bytes on every backend.
- An archived memory refuses metadata, citation and origin edits (HTTP 409)
  until it is restored.
- MySQL and MariaDB: concurrent creates and first edits of different memories
  no longer deadlock on the branch head.
- SQLite, MySQL, MariaDB, Oracle and Db2: the first versioned edit of a memory
  with no main history records the earlier state as version 1 and the edit as
  version 2. Supersession, withdrawal of a supersession, MORPHEUS consolidation
  and rollback follow the same rule on all six backends.
  Each version carries its own source labels and group. On Oracle and Db2,
  versions with an unresolved owner or namespace remain restricted until
  the operator verifies the historical identity. See `KNOWN_LIMITATIONS.md`.
- MySQL and MariaDB: memory ids and branch names compare case-sensitively. The
  server converts the columns on start, taking down and restoring the foreign
  keys to `memories.id`; the database user needs `ALTER`, and `CREATE` and `DROP`
  for the short-lived table that records the keys.
- A duplicate-merge response, which returns an existing row, is masked like a
  read.
- A MySQL or MariaDB server refuses to start while a tenant or principal
  column still compares case-insensitively.
- The MCP `create_memory` tool keeps an explicit empty `citations` list.

### Known issues at this release

Embedding models and widths:

- A local revision or version that no model file or server states cannot be
  told apart: vectors of such a model share one name.
- `reembed` clears the vectors of other models before it embeds them again. An
  interrupted run leaves memories without a vector until it is run again.
  If a vector selected for removal belongs to a memory without text,
  `reembed` and `release-embeddings` stop unless the operator passes
  `--discard-unreproducible` to remove that vector permanently.
- Local archive and deletion recovery clear a vector recorded under another
  model when the memory has text.
  Run `mnemos db backfill-embeddings --apply` to embed it again. A vector
  without a model record or without reproducible text stays with its memory.
  A retained vector from another model remains outside the claimed space.
- Full MIF imports omit incompatible or unattributed vectors. If backfill
  has no usable text, import rolls back unless the operator explicitly
  accepts the omission with `discard_unreproducible=True`. The report counts
  these vectors in `unreproducible_embeddings_left_out` and includes them
  in `embeddings_left_out`.
- MariaDB can answer concurrent vector writes of different memories with error
  1213 (deadlock) from its vector index, as earlier versions could. The failed
  write is not stored.
- A custom endpoint model that states no version or publisher cannot be told
  from another one under the same name. A new store of such a node exchanges no
  vectors with federation peers until the endpoint has answered.

Version history and deletion records:

- On Db2, `/health` reports degraded status and `deletion_log_times_unverified`
  until both deletion timestamps are verified. Deletion writes and time-bounded
  reads, including automatically anchored MPF deletion exports, require both
  columns to hold timestamps. Apply migration `0095` and restart the server.
  Older records written to DATE columns retain day precision.
- On Oracle and Db2, migration `0100` requires unique numbers across all
  stored versions of each branch, including deleted rows and rows outside
  the caller's scope. A numbered read or diff can succeed with just one
  visible match per number. Verify uniqueness with the query in
  [version number reconciliation](docs/version_number_reconciliation.md).
- PostgreSQL checks imported numbers under the branch lock outside `main`.
  Earlier duplicate numbers on those branches remain ambiguous. Back up the
  store and reconcile them before relying on numbered reads. The duplicate
  query and renumbering steps in `docs/version_number_reconciliation.md`
  also apply to those PostgreSQL branches.

Installer:

- An existing systemd unit is not changed on upgrade. If it has no writable
  model directory, add `StateDirectory=mnemos` and set
  `MNEMOS_EMBED_MODEL_DIR=/var/lib/mnemos/models`.
- Keep manual schema changes paused during PostgreSQL upgrades. On retry,
  the installer lists objects that require ownership review before replay.
  Check their definitions against the selected migrations. Give verified
  migration objects to the owner of `memories` and resolve any naming
  conflicts before retrying. Keep `public.mnemos_upgrade_baseline` in place
  until the installer finishes.

Import:

- An archived memory that holds its text but has no archive entry (possible
  after an import from an earlier release) is exported and backed up with that
  text and counted as `archives_without_entry`, but cannot be unarchived.
- An export limited to a scope leaves earlier versions out, and a restore
  starts the history there (bundle restores report `version_parents_omitted`; MPF
  exports drop the reference). When a filtered export omits the latest
  main version, a restore keeps the included branches and starts a main
  segment from the exported memory.
- SQLite copies vectors stored only inline at the first start, in batches.
  Maintenance commands stop while the copy is incomplete. Start the server
  or run `mnemos db ensure-schema`, then retry the command.
  Allow space for the canonical copy, the native sqlite-vec index and the
  write-ahead log. Native repair holds the writer slot for up to 500 entries
  per batch. Search uses the canonical vectors until verification succeeds.
  If another connection writes during repair, restart with writers stopped
  to finish the index.
- A memory that an earlier release imported by ordinary MPF, under an id
  starting `mnemos_`, and that was then deleted is not recognized by a later
  import that names only the concept.
- The CLI checks the count and UTF-8 size of outer array entries and MPF
  embedding map entries before parsing a JSON document. Each embedding
  entry includes its key and vector. The CLI counts ordinary JSONL records
  after parsing each bounded line. It counts a mapping of memory records
  after parsing the object. Memory use still grows with the document size.
- Fresh copies made by earlier releases have random ids and are not recognized
  as copies.
- Resolving imported concept names and copies can read all memories and
  deletion records in scope. The time this takes on very large stores has
  not been measured.
- A deletion record is selected as vault data by its namespace and by the
  designation stored on it when it was written.

## 8.0.6 — 2026-12-22

- **Memory supersession.** `supersede_memory` and `unsupersede_memory` (REST and MCP) mark a memory as replaced by another. The original keeps its history, the replacement pointer appears in reads, and searches and lists can leave superseded memories out with `exclude_superseded=true`. The MCP registry now has 48 tools.
- **Compiled records keep an audit trail.** With lifecycle automation and the audit chain both on, record changes append signed audit entries in the same transaction, and a source change adds an event to each named source's chain. Source updates and deletions mark dependent records stale. Lifecycle automation stays off by default; see `docs/PINAKES.md`.
- **PINAKES schedules are stored in the database** on PostgreSQL, SQLite, Oracle, Db2, MariaDB and MySQL.
- **Secret classification** recognizes more package-registry, cloud and model-provider token prefixes.
- **Model registry sync.** `scripts/sync_provider_models.py` opens the configured backend instead of requiring Oracle, and PostgreSQL implements the registry sync writes.
- **Fixes.** Releasing expired queue claims no longer fails with a type error on PostgreSQL.
- **Upgrading.** This release adds database migrations for the schedule store and the audit payload table. Back up the database before upgrading.

## 8.0.5 — 2026-12-21

- **History reads are recorded.** Each `checkout_memory` or `get_memory_version` read, and the matching REST routes, writes a `memory.checkout` journal entry for the caller with the memory, commit, version, the head version at that moment and a `stale` flag (never the content). Read them with `GET /v1/journal?topic=memory.checkout`. Recording is best effort and never fails the read.
- **Agent memory prompts.** Connecting a client now ends with the step that makes the agent use memory. `AGENTS.md` has an "Agent memory" section that asks which agent the operator uses. New bundles: `integrations/codex/` (SessionStart and UserPromptSubmit hooks in `~/.codex/hooks.json`, installer and uninstaller, `AGENTS.md.snippet`), `integrations/chatgpt/` (paste-in instructions, since ChatGPT has no hooks) and `integrations/generic-mcp/` (stdio, header-token and TOML configs plus an instructions block). `mnemos remote connect-info codex` prints the Codex steps, and every client's output now ends with a pointer to its memory prompt.
- **Compiled records.** The source's vault state is recorded when a record is written, and tiered reads apply it.

## 8.0.3 — 2026-12-21

- **Connecting a client.** The remote connector now works on the first try. Protected-resource metadata is served at the path-suffixed URL clients derive from the connector URL, the consent page keeps the authorization request and says "Passphrase not accepted. This is the OAuth admin passphrase, not an access token." when the passphrase is wrong, and `MNEMOS_MCP_EXTRA_PATHS` serves the MCP endpoint at extra paths. Invalid entries are logged and ignored.
- **Guided setup.** `mnemos remote status` checks the local MCP edge and the configured public URL (health, discovery documents, issuer consistency, credential setup) and prints a fix for each failure; `--json` for machines, exit 0 only when every check passes. `mnemos remote connect-info <client>` prints copy-ready steps for Claude Code, claude.ai, ChatGPT, Cursor and generic clients. New settings: `MNEMOS_PUBLIC_URL`, `MNEMOS_MCP_PORT`.
- **Docs.** New `docs/CONNECT_AN_AI_CLIENT.md` step-by-step guide, `docs/design/REMOTE_APPROVAL.md` (pairing-code proposal) and `docs/BRAND.md`. `docs/CONFIGURATION.md` is now generated from the typed settings (`scripts/generate_configuration_reference.py`) and a test fails when it is stale. `AGENTS.md` gains Configuration and Connecting sections so an installing agent knows what to ask the operator.
- **MCP.** `compile_records` is registered as an MCP tool.
- **Naming.** User-facing text says NCZ MNEMOS (README, CLI banner and `mnemos --version` output, OAuth consent heading, package description). Machine names are unchanged.
- **CI.** The composition job runs as four shards, the image builds on GitLab's shared runners, and two flaky tests are fixed: an installer test leaked a profile override that hung a later SSE test, and the classify latency benchmark now uses best-of-five timing.
- **Behavior note.** `mnemos --version` and `mnemos version` now print `NCZ MNEMOS <version>` instead of the bare version number.

## 8.0.2 — 2026-12-20

- **Release image.** 8.0.1 built an image but its security gate refused it: the bundled cloudflared and rclone binaries were built with a Go standard library that has fixable High findings, and the gate crashed while reporting expired accepted risks. cloudflared is now 2026.12.2 and rclone 1.76.1. The remaining findings are in the latest upstream ngrok and rclone builds, which no newer release fixes; they are accepted until 2026-12-27 and re-checked on every release. 8.0.1 published no image and should not be used.
- **Parity matrix.** `scripts/generate_backend_parity_matrix.py` reads `base.py` as source instead of importing it, so the generated `docs/BACKEND_PARITY.md` is the same on every interpreter and with or without the package installed.
- **Gate.** `scripts/sbom_gate.py` prints expired accepted-risk entries that name no vulnerability id.

## 8.0.1 — 2026-12-20 (published no image)

- **Release image.** 8.0.0 was tagged but its image build failed before publishing anything, because the three add-on packages (pantheon, knemon, graeae) still required `mnemos-core` below 8. They now allow 8.x and the lock file pins the new commits. 8.0.0 published no image and should not be used.
- **PINAKES compile.** Compiles can rotate across several model endpoints with failover (`MNEMOS_PINAKES_COMPILE_ENDPOINTS`), and the rotation now carries across scheduler runs. The compile client is built through the outbound-policy factory, and scheduler failures log their message.
- **MORPHEUS.** Scheduled discovery uses an origin the runs table accepts, skips machine-generated memories when choosing what to compile, and no longer writes summaries of clusters that repeat one note. A blank cluster produces no summary.
- **Docs.** `AGENTS.md` now has a PINAKES compile setup section, so an agent installing MNEMOS asks the operator which model server to use.

## 8.0.0 — 2026-12-20 (published no image)

MNEMOS 8 brings every shipped storage engine (SQLite, PostgreSQL, MySQL, MariaDB, Oracle and Db2) to the same behavior behind one repository contract, and adds optional provenance features on top of it. The release date is set when the tag is cut.

Highlights:

- **Engine parity.** The access-control, session, consultation, model-registry, MORPHEUS lease queue, KRONOS recall series, retention worker, webhook delivery lifecycle, version and audit-key paths that used to answer only on PostgreSQL or SQLite now run on all six engines, each held to a shared contract suite that runs against live servers.
- **Provenance.** An optional `origin` on a memory, signed audit payloads that cover owner, namespace and permission mode, signed recall receipts, a verifiable lineage for one memory, optional signed agent identity next to API keys and OAuth, and a bounded, reversible, signed retrieval-weight ledger. New installs turn the audit chain on; existing installs are left as they were.
- **Portability.** Resumable cross-request export snapshots, deletion fences for the non-memory record kinds, and an agent-pack export and import round trip.
- **Operations.** A sleeping-peer federation runtime, bounded retention on every engine, and a connection layer for Oracle, Db2, MySQL and MariaDB.

### Upgrading from 7.3.x

- Migrations run in order on startup provisioning and in the installer. PostgreSQL gains `0074`, `0075`, `0080` to `0085` and `0090` to `0092`; the other engines gain their own numbered equivalents and the parity gate keeps the sets aligned. `0048_memory_versions_visibility` was rewritten to be safe to replay; databases that already applied it need no action.
- The audit chain, signed agent identity and the retention worker stay off unless you enable them (`MNEMOS_AUDIT_CHAIN`, `MNEMOS_AGENT_IDENTITY_ENABLED`, `MNEMOS_RETENTION_ENABLED`).
- Audit entries signed with payload version 3 (the acting agent) cannot be verified by peers or rollback builds older than 8.0; keep peers on one version while agent identity is in use.
- `mnemos/db/oracle.py` was removed; import the Oracle backend from `mnemos.persistence`.
- Rehearse the upgrade on a copy of your data first; take a database backup before the first start on 8.0.


### Added
- PINAKES compile with a real model: turn raw memories into cited records with any OpenAI-compatible endpoint (a local model or a hosted one). Root-only `POST /v1/pinakes/compile`, the `compile_records` MCP tool and `mnemos pinakes-compile`. Off until an endpoint and model are configured. A draft that cites a source it was not given, or quotes text that is not in the cited source, is refused and nothing is written. See docs/PINAKES.md.
- PINAKES compile can rotate across several local endpoints (`MNEMOS_PINAKES_COMPILE_ENDPOINTS`) with failover. The scheduler skips machine-generated memories and pages past cited ones, and MORPHEUS no longer writes summaries of near-duplicate clusters.
- Scheduled PINAKES upkeep: one scheduler that queues a MORPHEUS run per namespace ("auto MORPHEUS") and compiles memories no record cites yet, on timers you set, under a daily token budget and the lifecycle kill switch. Off by default. Refreshing records whose sources changed is planned for 8.1. See docs/PINAKES.md.

- **V8-O08 closeout** — document operator enrollment, key rotation and revocation, stdio signing configuration, HTTP/SSE client requirements, and test coverage; recognize a Db2 lock timeout when the driver wraps its diagnostic in a chained exception.
- **Agent-identity admin routes (root only)** — `POST /admin/agents` enrolls an identity after validating a possession proof bound to the new key, `GET /admin/agents` lists one principal's identities with keyset paging, `DELETE /admin/agents/{agent_id}` revokes, and `PUT /admin/agents/{agent_id}` rotates onto a replacement key under the version fence. Every route writes through the `AgentIdentityRepository` ABC on all six engines. Enrollment with a failed proof is a 400 with no storage write, a duplicate id is a 409, the per-principal cap is a 422, and unknown or already-revoked ids answer 404 identically; failure bodies name the outcome only. Covered by fake-repository route tests plus a per-engine lifecycle contract suite.
- **Agent-pack MCP and CLI surfaces (V8-P10 J4).** Two MCP tools are registered in the PINAKES wiki group: `export_agent_pack(namespace?, tier?, state?, limit?)` returns the manifest and, when the pack fits the 1,000,000-byte MCP inline bound, the entry files (`{found, namespace, tier, manifest, entries, accounting}`), and otherwise reports `oversized` with `measured_bytes` and points at the CLI/REST path; `import_agent_pack(manifest, entries, namespace?)` is a write tool that runs the verify preflight and refuses a drifted pack before anything is written. Both fence the namespace to the caller's scope before any REST call. A new `mnemos agent-pack` CLI group (`mnemos/cli/main.py`, backed by `mnemos/tools/agent_pack.py`) offers `export --namespace NS --out DIR` to materialize the pack directory, `verify DIR` to check a pack offline (exit 0 on ok, 1 on drift with the reason codes on stderr, no server needed) and `import --in FILE|DIR` to post the envelope and print the per-record outcomes; pack paths are kept inside the pack directory and import entries are sent as a list. The import route honors replica mode like the other write routes. The tools are documented in `docs/MCP_TOOLS.md`. See `docs/design/AGENT_PACK_EXPORT.md`.
- **Agent-pack import and round trip (V8-P10 J3).** `import_envelope` verifies an export envelope, holds its entries to the export size bounds, derives every record from the verified entry text (each parsed record must render back to the exact entry bytes; an untrusted-data frame added by an export is removed first) and writes through the fenced `replace_record` path. There is no way to supply records of the caller's own. A new record is created; an existing record with the same content is left alone; an existing record with other content is rebuilt only when the pack names a newer revision, otherwise it is skipped and reported as `conflict_skipped`, so an import never overwrites a newer build. A stored record with a permission document or a non-open source is never rebuilt, and masked source hashes are stored empty rather than as the redaction marker. Records go in bounded batches, one transaction each; a domain error rolls back and refuses only its batch (with the error class named), and any other error propagates. Covered by fake-based unit tests and a per-engine contract suite for the export, import, re-export round trip. See `docs/design/AGENT_PACK_EXPORT.md`.
- **MCP HTTP/SSE standalone start configures signed agent identity** — with `MNEMOS_AGENT_IDENTITY_ENABLED` on, `mnemos serve mcp-http` now enables signed-request verification and attaches the persistence backend it needs at startup (opening the configured backend when none is shared), and refuses to start with a clear log line when no backend can serve agent identities. Previously only the REST app did this, so a standalone MCP process refused every signed request. Agent credentials are still ignored when MCP bearer auth is disabled.
- **Agent key file hardening** — `save_private_key` writes through an exclusively created `0600` sibling file moved over the target and refuses a symlink at the target; `load_private_key` checks the opened descriptor (regular file, owner-only mode, owned by the running user) before reading.
- MCP transports accept the enrolled agent credential: the stdio bridge signs each REST leg with the private key from the file named by `MNEMOS_AGENT_KEY_FILE`, and the HTTP/SSE edge accepts the `Agent` scheme through the same persistence path as the REST surface. Signed stdio requests require `MNEMOS_AGENT_IDENTITY_ENABLED=true` in both the bridge process and server environments, plus bridge enrollment (`MNEMOS_AGENT_ID` and its owner-only key file); otherwise bearer behavior is unchanged.

- **Agent-identity request authentication (off by default)** — with `MNEMOS_AGENT_IDENTITY_ENABLED` set, requests that carry an `Agent` credential are verified end to end; with the flag unset nothing changes. A recognized request either verifies or gets one neutral 401 and never falls through to another credential. The signature is verified before the nonce is recorded, the timestamp is bounded on both sides of the server clock, the request body is read under a byte cap, and every refusal does the same work. An identity acts as its enrolled principal narrowed by the identity's scopes, never wider; a request outside the scopes is refused. Failures are budgeted per claimed id and per source, checked before any database read; an identity-store outage answers 503 and is not counted. Expired replay-protection rows are removed as part of the request path, and a full store answers 503. `UserContext` gains `agent_id` and `agent_scopes` (None on every other path).
- Added the storage contract and an in-memory reference for pulling external documents into MNEMOS (source registration and content-hash dedup).
- Source-intake persistence on SQLite and PostgreSQL (V8-P11 J2): migrations `0091_source_intake` (PostgreSQL) and `0086_source_intake` (SQLite) (registered sources with pull state, content-hash dedup index), a shared SQL repository core with per-engine dialects, facade exposure with the `source_intake` capability on both backends, and contract plus dialect unit tests.
- Added the storage contract and an in-memory reference for the bounded, signed retrieval-weight ledger (transition rows, locked head reads, bounded window reads and head verification), with no engine SQL yet; the six engine implementations arrive in later jobs. The in-memory head verification checks only that the materialized weight matches the latest ledger row and names every check it does not run.
- A pure function that assembles an agent pack from compiled records already read, with no routes, command line or storage yet (V8-P10).
- The agent-pack export read path: a builder that reads one namespace window through the compiled-record repository, composes the pack with the same gates and skip accounting, wraps entry and index text in the untrusted-data frame per the read policy, and serves it at `GET /v1/pinakes/packs/export` with the capability gate (V8-P10 J2). Framing is part of the delivered bytes: the manifest entry hashes and the pack digest cover the framed text, so the exported envelope passes the pack verifier for every caller.
- **New installs turn the audit chain on** — a fresh install on a systemd host now generates the chain signing key and a session secret once and writes them, with `MNEMOS_AUDIT_CHAIN=on`, to the service env file the unit loads. An existing install (any config, service env file, unit or database already present, or any state the installer cannot read) is left exactly as it was, an explicit `MNEMOS_AUDIT_CHAIN` or key setting always wins, and re-running the installer keeps the existing key. `off` remains the opt-out. `scripts/bench_audit_chain_latency.py` measures the SQLite write cost (about 0.43 ms per write on the measured host); see `docs/AUDIT_CHAIN.md`.
- **Signed audit payload version 3 records the acting agent** — a mutation made under a verified signed-agent request now signs the agent id as `actor` in the audit payload, while the principal ownership stays unchanged. Entries signed before payload versions (version 1) and access-field entries (version 2) keep verifying unchanged, and a wrong, over-long or non-string actor is refused. The memory routes pass the request's agent id through, and the empty value means no signed agent acted. The Oracle column is nullable (Oracle stores the empty string as NULL) and reads back as the empty string, the Db2 migration quoting is fixed, lineage rebuilds the head hash with the head entry's signed actor, the stored actor must equal the signed one, and an agent write whose access fields cannot be established is refused with a typed error instead of losing the actor. Only the memory create, update, delete, bulk-create and session-ingest routes pass an actor; admin archive/restore, document import, dedup, Persephone, Morpheus, federation and Charon import record none until a follow-up. Peers and rollback builds older than payload version 3 cannot verify these entries (see `docs/AUDIT_CHAIN.md`). The refusal holds in best-effort `on` mode as well as `required`.
- **Agent-identity nonce retention sweep** — the retention repository gains a bounded `retain_agent_identity_nonces` pass on every engine (SQLite, Postgres, MySQL, MariaDB, Oracle, Db2), and the retention worker runs it each pass with `MNEMOS_RETENTION_AGENT_NONCE_MAX_AGE_SECONDS` (default 900) and `MNEMOS_RETENTION_AGENT_NONCE_BATCH_SIZE` (default 1000). The sweep removes only rows whose `expires_at` is strictly before the cutoff, oldest first, at most one batch per call, and repeats cleanly. The retention worker only runs when `MNEMOS_RETENTION_ENABLED` is set and something launches `retention_worker`; no shipped unit or command does today (see `docs/RETENTION.md`). Tests now fail if the worker stops calling the sweep, and the MySQL live arm no longer depends on test order.

### Changed


### Fixed

- **PostgreSQL agent-identity ids order by code point** — migration `0090_agent_identity_agent_id_collation` pins `agent_identities.agent_id` to the `"C"` collation, so the id page and its keyset cursor no longer follow the database locale; the migration reads the live collation first and does nothing when it is already `"C"`. The Oracle and Db2 directories carry a comment-only file of the same name for the parity gate. The migration keeps one basename in all three directories for the parity gate.
- **MySQL and MariaDB Pinakes slugs are case-sensitive on existing databases** — `open()` now moves the `slug` column of the five Pinakes tables to `utf8mb4_bin` when it is not already, the same definition fresh installs create and migration `0086_pinakes_slug_collation` applies; before this, `Guide/Case` and `guide/case` compared as one value under the server default collation. Replays do nothing. `docs/PINAKES.md` now states what each engine's slug columns get, including that PostgreSQL slug equality is bytewise while ordering follows the database collation.
- **CHARON import and MORPHEUS audit writers surface the original transaction-fatal error on every engine** — a deadlock or lock-timeout error (MySQL/MariaDB 1213/1205, Db2 SQL0911N) raised by an audit write inside `async with tx.savepoint()` has already rolled the whole transaction back, so the savepoint's own `ROLLBACK TO SAVEPOINT` failed (MySQL/MariaDB 1305 "SAVEPOINT does not exist", Db2 SQL0880N) and that secondary error replaced the real one. It is not classified transaction-fatal, so audit mode `on` swallowed it and reported success after the earlier writes were lost. The CHARON import audit writer now marks the transaction INSIDE the savepoint block (as the MORPHEUS runner does), before the block unwinds, and both writers clear the mark in a `finally` so a recycled transaction id can never suppress a later rollback. The Oracle savepoint, which Db2 inherits, now skips its rollback-to step for a marked transaction like the MySQL family does, so the original error re-raises in both audit modes on the CHARON import and the MORPHEUS consolidation phase. The Postgres savepoint is unchanged (its rollback-to works on an aborted transaction). A live contract that really rolls the connection back at the 3rd audit insert pins both paths on every engine. Renamed the Db2 migration deadlock test to state the contract directly: the replay raises, it is never treated as benign.

- **MORPHEUS runner transaction-fatal audit errors on the MySQL family** — when an audit write raised a transaction-fatal error (MySQL/MariaDB server deadlock 1213, lock wait timeout 1205, ER_CHECKREAD 1020), the server had already rolled the whole transaction back, so the open savepoint no longer existed and the savepoint rollback failed with 1305 "SAVEPOINT does not exist", replacing the original error. The runner now marks the transaction when a transaction-fatal audit error is raised and the MySQL family savepoint skips its rollback-to step, so the ORIGINAL exception re-raises in both audit modes (on and required) and the run rolls back cleanly with no partial state. The transaction-fatal classifier also reads the pymysql/aiomysql error number from `args[0]`, not only from an `errno` attribute.
- **PostgreSQL insert classification after a rolled-back savepoint** — the PostgreSQL 19 `ON CONFLICT (id) DO SELECT` branch distinguished fresh inserts from conflict hits with an `xmin = txid_current()` discriminator, which misreported every insert following a rolled-back audit subtransaction as a skipped conflict even though the row was inserted (the CHARON import failure contract caught it as 3 inserted / 3 skipped for a 6-memory bundle). Every server version now classifies the insert by the command tag of `ON CONFLICT (id) DO NOTHING` — `INSERT 0 1` fresh, `INSERT 0 0` conflict — the same classification used on every other engine; genuine duplicate imports still count as skipped. Covered by updated driver-free unit tests (including a rolled-back-subtransaction regression pin) and new live-server probes.
- **Db2 migration deadlock handling** — removed SQLSTATE 40001 (SQL0911N deadlock/timeout) from the benign error set in `mnemos/persistence/schema.py`. A deadlock on statement k of a multi-statement migration causes Db2 to roll back the entire transaction server-side, so skipping statement k while running k+1..n leaves a half-built schema. Instead, the whole migration file is now retried from statement 1 up to 3 times with short backoff. If the file still fails after retries, a RuntimeError is raised. Covered by an updated test that verifies the deadlock detector and confirms 40001 is no longer in the benign set.
- **MORPHEUS runner transaction-fatal audit errors** — the audit write in `_write_morpheus_audit_entry` now classifies transaction-fatal errors (MySQL/MariaDB 1213/1205/1020, Postgres 40001/40P01/25P02, Oracle ORA-00060, Db2 SQL0911N) and re-raises them in ON mode instead of swallowing them. These errors mean the server already rolled back the data transaction; continuing would commit orphan audit rows and lose consolidated data. Audit-local errors (constraint, signing, encode) are still swallowed with the savepoint in ON mode.
- **CHARON import audit write placement** — moved the audit write outside the duplicate-swallowing try/except block in `mnemos/portability/charon.py`. Previously, an audit uniqueness failure could be mistaken for a duplicate memory error and swallowed, leaving the memory inserted without an audit row. Now audit failures propagate correctly: REQUIRED mode rolls back the entire import, ON mode isolates with the savepoint.

- **MORPHEUS consolidation-audit Db2 cleanup binds** — the live contract test's cleanup and per-run deletes now emit Db2-native SQL on the Db2 arm: `?` positional binds instead of Oracle-style `:name` binds, which the Db2 native cursor (`Db2BackendNative`) rejects outright. The Db2 arm of the suite now passes on every run, with zero leftover rows for the test prefix on every engine; the other engines keep their existing dialects (Postgres `$n`, MySQL/MariaDB `%s`, Oracle `:name`).
- **MORPHEUS consolidation-audit cleanup** — the live-engine contract test now deletes the rows it created through engine-direct SQL statements keyed by exact id, instead of relying on `delete_memory` with a visibility filter, which does not remove rows stamped by the consolidation phase. The cleanup removes the six seeded memory ids, the `morpheus_runs` row, and the per-run rows in the tables each engine actually ships (`morpheus_extract_run_memories` on every engine, `morpheus_run_leases` where it exists), then counts the leftovers for the exact ids and asserts zero. A one-time bounded legacy purge at fixture setup deletes rows from earlier failed runs whose ids match the exact test-created shapes, fetched with a bounded query and filtered in Python by regex.
### Added

- **Source intake (V8-P11 closeout).** Operators can register local-directory and single-URL sources, inspect and trigger pulls through REST, MCP, or `mnemos intake`, and review pull decisions in the audit chain. Intake remains disabled until `MNEMOS_SOURCE_INTAKE_ENABLED=on`; state and content-hash dedup are supported through all six persistence backends. Git-path and feed connectors remain specified follow-up work.
- **Source-intake repository contract and in-memory reference (V8-P11 job J1):** the `SourceIntakeRepository` ABC, its frozen `SourceRecord` / `HashHit` dataclasses, and a thread-safe in-memory reference implementation. The ABC states the contract for source registration (connector, config, namespace, owner, schedule), per-source pull state (last pull instant, last content hash, last status, failure count, error class), bounded keyset paging, atomic content-hash dedup (duplicate hash is a decision, not an error), and bounded hash-index pruning; every method documents its atomicity, idempotency, duplicate-key behavior, ordering, bounds, and the typed errors it may raise, and no method reads the clock — every timestamp is a caller argument, and the accepted text form is one canonical shape: `YYYY-MM-DDTHH:MM:SS.ffffffZ` (UTC only, `Z` suffix, six fractional digits, a real calendar date). The in-memory reference is the yardstick the contract suite is written against; the six SQL engines get dialect-correct implementations in later jobs (J2–J5) and join the same parameterized suite through the `REPOSITORY_FACTORIES` registration table. The capability is advertised through an optional `SourceIntakePersistence` protocol and `require_source_intake`, defaulting to "not supported" on every existing backend so nothing changes until an engine is wired. Covered by a contract suite that runs against the in-memory reference everywhere, with no server and no database.
- **Lineage trust and receipt request binding** — the lineage report now compares keys instead of only checking signatures. Every chain entry's stored writer key is compared against the key derived from the deployment's session secret for that writer id, and a sealed window's signer is compared against the current audit root key: an entry signed under another key fails with `entry_writer_untrusted` and a window sealed by another root key fails with `merkle_root_signed_by_foreign_key`. A new `trust` section names every writer key and seal signer compared. A stored row that differs from the head signed payload (content or permission mode edited without a new entry) is now a failure (`current_row_differs_from_head_payload`) while the chain itself still reports intact, and a chain longer than 5000 entries is a bounded report (newest entries walked, `truncated: true`) plus a failure instead of an unusable error. Recall receipts move to format version 2: the payload binds the search request it answers through `request_sha256` (normalized namespace, category, tags, limit and retrieval mode) plus a per-receipt `request_salt`, so a receipt for one request does not verify as another's; the verify route and CLI forward the request for the same check. Covered by the lineage and receipt contract suites on SQLite (and every engine whose DSN is set) plus unit tests. See `docs/AUDIT_CHAIN.md` and `docs/RECALL_RECEIPTS.md`.

- **Source-intake connector design (V8-P11, PINAKES 4.4):** `docs/design/SOURCE_INTAKE.md` specifies the design for pulling external documents (files, URLs, a git repository path, a feed) into the raw layer as memories with the V8-O01 origin recorded (kind, ref, title, retrieved_at, content_hash). The design covers the connector contract (ABC, registration, config), bounded fetch (size, time, redirects, content types), network-fetch safety (private and link-local ranges rejected, resolve-then-pin, no credentials in logs or records, no credentials forwarded across redirects), dedup by content_hash, incremental re-pull, scheduling and a kill switch (off by default), audit-chain entries for every ingest decision, idempotent failure handling and retries, REST/MCP/CLI surfaces, and a first connector set (local directory, single URL). Every feature states its behavior on all six engines (sqlite, postgres, mysql, mariadb, oracle, db2) and how the contract suite proves it. Design only — no product code ships with this document.
- Agent-pack export design (V8-P10 / PINAKES 6.3): a new design document, `docs/design/AGENT_PACK_EXPORT.md`, specifying how compiled records are exported as an agent pack — a directory a file-aware agent can read, with an index file, one entry file per concept, and a manifest carrying a content hash per entry and a digest for the whole pack. The design covers the properties the punch-list item names: the same input always produces byte-identical output (sorted entries, stable ids, no clock or randomness inside the pack), bounded size (record window, per-entry and total byte caps, path-safe file names with no traversal and no reserved names), citations kept as origin references instead of raw source content, and selection that never exports a record the caller cannot read (namespace fence, ACL, and the secret vault all respected, fail closed). Detail tiers match the V8-P04 read verb, the surfaces are REST, MCP and CLI over one shared implementation, and an import round-trip check (export, import, re-export, byte-compare) proves content equality. It states the behavior on all six engines (sqlite, postgres, mysql, mariadb, oracle, db2) and the contract suite that proves it, lists the open questions the design could not settle, and decomposes the work into ordered implementation jobs. Design only — no product code ships with the document.

- **Lineage verification for one memory (V8-O06)** — `GET /v1/audit/lineage?memory_id_str=...`, `mnemos audit verify-lineage MEMORY_ID` and the MCP tool `verify_memory_lineage` return one read-only structured report covering four checks: the per-memory audit chain (every signature, every link back to the first entry), Merkle inclusion of each sealed entry in its sealed window (root recomputed, inclusion proof, root signature), the signed origin (an `origin` block is covered by the head entry's signature over the row as stored now) and version contiguity on the main branch. `verified` is true when no check failed; `failures` and `warnings` carry stable codes, and a lineage that does not verify is a 200 with `verified: false`. Visibility matches `/v1/audit/proof`. New repository method `AuditChainRepository.get_audit_root` (the read side of `insert_audit_root`) on all six engines; `fetch_audit_snapshot` gains `lock=False` for the unlocked read. Contract `tests/persistence/test_memory_lineage_contract.py`. See `docs/AUDIT_CHAIN.md`.
- **Signed recall receipts on search (V8-O03)** — a search can ask for a receipt (`"receipt": true` on `POST /v1/memories/search`, and the same flag on the MCP `search_memories` tool). The response then carries `receipt`: the returned ids in order, a SHA-256 of each returned `content`, the principal, a hash of the query and the time, signed with the audit root key and verifiable against `GET /v1/audit/pubkey`. Verify with `mnemos audit verify-receipt FILE`, `POST /v1/audit/receipt/verify`, or offline with `mnemos.audit.receipts.verify_recall_receipt`. Receipts are stateless and off by default; they prove what the server returned, not that the content is true. A search that asks for a receipt while the audit chain or its root key is unavailable is refused with 503 rather than answered without one. Identical on all six engines (the receipt is computed over the result set); contract `tests/persistence/test_recall_receipt_contract.py`. See `docs/RECALL_RECEIPTS.md`.
- **The signed audit payload also covers owner, namespace and permission mode (V8-O02)** — an audit-chain entry now attests who owned the memory, which namespace it was in and its permission mode at the time of the mutation, in addition to the content fields it already covered. The signed payload gains a version: version 1 is the original shape and version 2 adds the three access fields; the version number is part of both the payload hash and the signed entry bytes, so an entry verifies under exactly one version. Entries signed before this change are version 1 and keep verifying unchanged, new entries chain onto them, and the chain tables are untouched (no migration, no re-signing). The writer signs the access fields a caller supplies (a delete signs the row image it locked before the mutation) and reads the rest from the row inside the same transaction; with neither available it writes a version 1 entry and logs a warning. `mnemos.audit.verified_audit_entry_from_row` recovers the version of a stored entry, `GET /v1/audit/proof` reports `payload_version`, and the federation feed's published chain head is computed with the entry's own version. Covered on all six engines by `tests/persistence/test_audit_payload_version_contract.py`, with a fixture entry signed by the previous build in `tests/test_audit_payload_version.py`. See "Payload versions" in `docs/AUDIT_CHAIN.md`.
- **The retrieval-weight refusal vocabulary is one documented table, and a refusal names only the checks that ran** — the pure verifier of a signed weight transition reported `canonical_bytes_mismatch`, `payload_hash_mismatch`, `evidence_hash_mismatch` and `signature_unchecked` for a record whose canonical form cannot be rebuilt at all (a weight spelled other than in the one canonical text of design §4.5, or a field the canonical form cannot carry), which named four failures that had not happened: the record has no canonical bytes, so there were no bytes to disagree with, no hash to recompute and no signature to check. The refusal now carries `canonical_bytes_unbuildable` plus the field-level code that says what is wrong with the record, and the codes of the checks that did not run stay in the skipped list rather than being reported as reason codes. The bytes and hash codes are unchanged for a record that CAN be rebuilt and disagrees with the supplied bytes, so a tampered record is reported exactly as before. The whole refusal vocabulary is now one table in the `mnemos/domain/retrieval_weight/payload.py` module docstring, and design §7.2.1 carries the new rule 8 that keeps it minimal. Covered by pure unit tests that run everywhere, including both spellings of a tampered weight that the two kinds of refusal distinguish.
- Agent identity persistence contract (V8-O08 job J2a): the `AgentIdentityRepository` ABC, its frozen `AgentIdentityRecord` / `AgentNonceRecord` dataclasses, and a thread-safe in-memory reference implementation. The ABC states the contract for enrollment with possession proof (recorded as a boolean `proof_recorded` flag, never the signature bytes), get by id and key id, bounded keyset paging, revocation, rotation with chain integrity (the reference retains a bounded history of superseded key generations so a past key id stays resolvable), atomic first-use nonce recording, and bounded nonce pruning; every method documents its atomicity, idempotency, duplicate-key behavior, ordering, bounds, and the typed errors it may raise, and no method reads the clock — every timestamp is a caller argument, and the accepted text form is one canonical shape: `YYYY-MM-DDTHH:MM:SS.ffffffZ` (UTC only, `Z` suffix, six fractional digits, a real calendar date); a space-separated, zone-less, offset-zoned, differently-precise, Unicode-digit, or impossible-date instant is refused, and string order equals instant order on every engine. `count_active_agent_identities` gates both the revocation and the expiry instant against the injected `now` (a revocation stamped after `now` does not count against the identity at `now`, exactly as an expiry stamped after `now` does not). The in-memory reference is the yardstick the contract suite is written against; the six SQL engines get dialect-correct implementations in later jobs and join the same parameterized suite through the `REPOSITORY_FACTORIES` registration table (a skeleton entry documents how an engine registers itself, and a portability test asserts every entry runs every contract test). The capability is advertised through an optional `AgentIdentityPersistence` protocol and `require_agent_identities`, defaulting to "not supported" on every existing backend so nothing changes until an engine is wired. Covered by a contract suite that runs against the in-memory reference everywhere, with no server and no database.
- Agent identity contract hardening (V8-O08 job J2a fix2): the contract suite is now portable across engines — every behavior test takes its repository from the `REPOSITORY_FACTORIES` fixture through a `make_repo(**limits)` factory contract, the genuinely implementation-specific tests moved to `tests/persistence/test_agent_identity_memory_impl.py`, and a portability test asserts every factory entry runs every contract test. New contract cases cover the two surviving mutants (a `bool` refused as every timestamp argument; a nonce whose `expires_at` equals the prune bound is kept and one microsecond later is deleted), the refusal of a prune bound in the future (`prune_in_future`), the enroll cap and the active count sharing one injected-instant definition, the refusal of non-canonical key id spellings (leading zeros, plus signs, whitespace, Unicode digits), fresh copies from every read so mutating a returned record changes no later read, and the time-relative revocation gate on `record_nonce` and `rotate` matching `count_active_agent_identities`.
- Agent identity contract hardening (V8-O08 job J2a fix3 and fix4): the scheduled-revocation and copy semantics are tightened and the scope input is narrowed. A rotation stamped before a scheduled (future) revocation is accepted and the scheduled revocation is CARRIED to the successor record, so a rotation that does not block the revocation never erases it. Every public method — every read AND every write path, including the rotate idempotent retry — hands back a FRESH copy of the stored record, so a caller that reaches past the frozen dataclass mutates the copy only and a record handed back is never a live view of the store. `prune_nonces` refuses an injected `now` later than the repository's own clock reading with the same typed `prune_in_future` error, so a caller-supplied `now` can never lift the guard and delete rows still inside their replay window. `enroll` and `rotate` scopes accept only an ordered `list` or `tuple`, exactly: every unordered or one-shot iterable (set, frozenset, dict, dict views, iterators, generators) and `str`/`bytes` is refused with the typed invalid, because their order is not the caller's (a set's order depends on the hash seed), so the stored scope order is deterministic across engines and runs; duplicate entries collapse to the first occurrence. A scheduled (future) revocation can now be made immediate: `revoke` returns `True` when the call changed the revocation state, so a later `revoke` with an EARLIER stamp moves `revoked_at` earlier and returns `True`, while a later stamp (or a repeat) returns `False` and changes nothing — the revocation is never moved later — and the retained history and any rotate successor carry the moved stamp consistently. The race tests are rewritten as barrier-started thread storms that drive the interpreter switch interval down, and the prune sweep's per-agent nonce budget is returned to the agent when rows are swept. Covered by the contract suite (which every engine inherits through the factory arms), the in-memory implementation suite, and the crypto suite, with no server and no database.
- Agent identity contract hardening (V8-O08 job J2a fix5): the independent live review of fix4 found the code correct but five behavior-changing mutants surviving the contract suite; each is now killed by a case every engine arm inherits through the factory. The active count is pinned per principal (a mutant that drops the user filter is caught), a rotate retry with a different `expires_at` is a typed conflict (the fence compares the stored successor's expiry with the requested one in both directions), the GLOBAL nonce ceiling across agents is enforced (a repository with a small `max_nonces` and a large per-agent budget refuses the record that would grow the store past the ceiling with the typed cap error), a rotation before a scheduled revocation carries that revocation into the SUPERSEDED generation too (the history read of the old key id never drops it), and the scope boundary is pinned (a `list` subclass with raising hooks is refused with the typed invalid, the 64/65 argument bound holds on enroll and rotate, and a passed list mutated after the call cannot change the stored scopes). The review also found one undocumented consequence of revoke-earlier: a revoke stamp may not be earlier than the chain's latest rotation instant — the maximum of the chain's retained `superseded_at` instants — so such a revoke returns `False` and changes nothing, because moving a revocation earlier than a rotation that already happened would place the revocation before the rotation and retroactively invalidate nonces accepted after the new stamp; replay safety is unchanged (a replay always returns `first_seen=False`, so `record_nonce` checks the replay before the revocation gate). The ABC `enroll` / `rotate` docstrings now state that `scopes` accepts only an exact `list` or `tuple` despite the `Sequence[str]` signature, and the design doc's per-engine schema notes replace the bare `revoked_at IS NULL` revocation shape with the fenced update every engine needs (`revoked_at IS NULL OR revoked_at > :stamp`, plus the rotation-floor guard). Covered by the contract suite (which every engine inherits through the factory arms), the in-memory implementation suite, and the crypto suite, with no server and no database.
- **Oracle and Db2 agent identity persistence (V8-O08 job J4)** — the agent identity repository runs on both engines through `OracleAgentIdentityRepository` and `Db2AgentIdentityRepository`, sharing the contract of the SQLite and PostgreSQL implementations: instants are canonical fixed-width text, a duplicate enrollment or nonce claim is the engine's unique-key error mapped to the typed duplicate or replay result (ORA-00001; SQLSTATE 23505 / SQL0803N) while every other driver error surfaces, and a handle-less call runs in one transaction that commits when the call returns and rolls back when it raises. The page cap is a bound parameter rendered per engine (`FETCH FIRST ? ROWS ONLY`), a stored public key reads back as exact 32-byte `bytes` (Db2 returns a buffer view), and ids order by code point as on the reference engines. Count ceilings (per-principal active cap, store identity ceiling, nonce budgets and global ceiling) and the revoke critical section are serialized by a row lock on a pre-seeded fence table (`agent_identity_fences`) in each engine's agent-identity migration (`0085` on Oracle, `0088` on Db2), so the contract race cases pass against live servers. The contract suite now drives live Oracle and Db2 arms (each repository gets a private user or schema that is dropped and verified afterwards; the arm skips only when its DSN variable is absent) and gained cross-principal store-ceiling, nonce-ceiling, nonce-budget, ordering and exact-bytes cases. The fixtures now close and verify every repository a test builds. Offline unit checks cover the call scope, fence order, page-cap rendering, error classification, row-count decisions and the migration column widths and keys.
- Retrieval weight configuration parser and pure bound/step rules — the first piece of the bounded, signed retrieval weight. The feature is off by default and stays off until an operator turns it on. The configuration is read from the environment and from the `[retrieval_weight]` table of `config.toml` (the environment wins), and a value that is out of range or that does not fit together — a default outside the weight interval, a step wider than the interval — warns and falls back to the documented defaults rather than leaving a configuration the rules cannot enforce. The rules themselves are pure: they read no database and decide every accepted or refused transition in decimal arithmetic, before anything is written, so the rounding of one engine's storage cannot change the interval the policy accepts. They cover the weight interval, the per-transition step cap, the rule that a signal which changes nothing is a no-op, the direction/target consistency rules, the refusal of a subject raising the weight of a memory it wrote itself, and the mandatory client-supplied `signal_id` that makes a repeated signal a no-op. A correction is the operator's reconciliation path: it may start from a head that sits outside the interval, because bringing such a head back inside is what it is for, and it is still bound by the step cap, so a head that drifted far is repaired one signed step at a time. A weight or an explicit target that is not already at the canonical four-decimal scale is refused rather than rounded, because rounding a stored value would hide that the stored value is not canonical. The configuration reports whether it fell back to the defaults, and a warning about a bad value names the source it came from and shows the text the operator wrote. Covered by pure unit tests that run everywhere, with no server and no database.

### Fixed

- **The audit chain repository works on Db2 without Oracle compatibility features, and binary audit values bind on MySQL and MariaDB** — two defects kept signed audit entries from being written or read on three engines. On Db2 the repository inherited Oracle SQL (`ROWNUM`, `TO_TIMESTAMP_TZ`, named binds) that a database without the Oracle compatibility vector rejects; it now emits Db2-native SQL for the entry lookup, insert, window claim, root insert and batch head lookup, and stores `signed_at` through `CAST(? AS TIMESTAMP)` so the stored value round-trips to the signed text. On MySQL and MariaDB every `bytes` bind failed inside the driver with PyMySQL 1.2 and later (the bytes escape aiomysql looks up became a non-callable placeholder); the MySQL module now installs the PyMySQL bytes encoder under that name when it is not callable. Both are the same changes carried by the pending audit-coverage work (V8-O04), taken unchanged so the two lines merge cleanly.

- **Agent identity persistence: the timestamp validator refuses a naive `datetime`, an impossible calendar date and a missing required instant** — three defects in the J2a slice found by review are fixed, all in the one validator every stored instant passes through (`_agent_identity_timestamp` in `mnemos/persistence/base.py`; the validators are re-implemented there because the crypto package's import chain cycles through `mnemos.audit`). First, the validator coerced any `datetime` through `value.isoformat()`, so a NAIVE `datetime` was accepted and stored as exactly the zone-less text the contract refuses elsewhere — an identity enrolled that way could not be rotated or counted active later without raising on a record the repository itself created. The validator now requires the exact pinned `str` shape and refuses every `datetime`, naive or aware, with the typed invalid. Second, the pinned shape alone admits values that are not instants — a month of 13, February 31, February 29 in a non-leap year all match the pattern — and a stored non-instant would compare wrongly against every other stored instant; the validator now proves the date is a real calendar day (month bounds, time-field bounds, and the calendar arithmetic for month lengths and leap years) before accepting the text, leaving the stored string untouched. Third, the optional form of the validator also guarded fields the ABC declares REQUIRED (`created_at`, a nonce's `first_seen_at` / `expires_at`, `older_than`) and returned `None` for `None`, so `revoke(revoked_at=None)` reported success while leaving the identity active and a null nonce instant later escaped as a bare `TypeError` out of the repository; `required=True` now refuses `None` with the typed invalid at the method boundary and in the record constructors alike, and `required=False` is passed only for the genuinely optional `expires_at`. The canonical single text shape is what makes the comparisons exact, so no instant parser or zone inference is introduced: with one accepted spelling, string order is instant order on every engine. Covered by the contract suite (`test_a_malformed_timestamp_is_a_typed_invalid`, `test_required_timestamps_refuse_none`), which runs against the in-memory reference everywhere, with no server and no database.

- **Agent identity persistence: the active count gates revocation and expiry against the injected `now`, and rotation keeps its proof obligation** — two behaviors of the J2a slice are now stated and pinned by the contract suite. First, `count_active_agent_identities(tx, user_id, *, now)` counts an identity as active only when it is neither revoked AT `now` nor expired at `now`: a revocation stamped after `now` does not count against the identity at `now`, exactly as an expiry stamped after `now` does not, and an expiry exactly at `now` still counts. `now` is a REQUIRED caller argument and never a clock read, so the same call returns the same count on every engine — which is what makes the per-principal cap testable — and a malformed `now` is a typed `AgentIdentityInvalid`. Second, `rotate` takes a REQUIRED `possession_proof` and refuses an empty, non-`bytes` or over-long one with the typed invalid, exactly like enrollment (§ 3.1): a rotation is a re-enrollment under the NEW private key, so the server may not accept one without a proof of possession. The repository records the boolean `proof_recorded` flag and never stores the proof bytes, so the record carries the fact, never the material. Both are pinned by the contract suite (`test_count_active_requires_an_injected_now_and_excludes_revoked_and_expired`, `test_the_active_count_is_per_principal`, `test_rotation_requires_a_possession_proof`, `test_enroll_records_the_possession_proof_as_a_flag_not_the_bytes`), which runs against the in-memory reference everywhere, with no server and no database.

- **The audit pre-image read works on MariaDB** — `fetch_audit_snapshot`, which reads and locks the fields signed by an imminent destructive mutation, selected `memories.embedding`, a column MariaDB does not have (it keeps vectors in `memory_embeddings`), so the read failed with error 1054. It now reads the vector through the join table on MariaDB.
- **MPF export no longer leaks credential-shaped origin fields through the origin block** — the non-secret-inclusive export path captured the `origin` block before the generic metadata redaction ran, then restored it verbatim after redaction. Any secret-shaped text in `ref` or `title` that the redaction had masked was therefore put back unredacted, so an export with `include_secrets=False` could disclose credential-shaped origin fields. The origin block is now rebuilt from the already-redacted metadata values and re-validated through the shared validator; the optional `content_hash` is dropped (the redactor masks a sha256 hex digest as a credential-shaped span), and a block left malformed by redaction is dropped rather than emitted unredacted or invalid. Covered by new surface tests that assert a credential-shaped `ref`/`title` never appears in the exported payload and that a clean origin keeps its non-hash fields.
- **Origin `content_hash` error messages no longer claim lowercase-only input** — the validator accepts uppercase hexadecimal (normalizing it to the canonical lowercase form), but its rejection messages said the digest must contain "64 lowercase hex characters", telling clients that uppercase input is invalid when it is accepted. The shared validator, the REST request model description, and the REST request validator error now describe the accepted canonical form ("64 hex characters", normalized to lowercase) without implying that uppercase input is rejected. Covered by a new unit test asserting the rejection message no longer says "lowercase".

- **The retrieval-weight configuration loader is bounded at load time** — the rules already bound the weight text they accept at the documented constants (`MAX_WEIGHT_TEXT_LENGTH`, `MAX_WEIGHT_INTEGER_DIGITS`), and a configured weight crosses a boundary too, so the loader now holds it to the same bounds before it parses anything: a weight text longer than the documented bound, or a weight whose integer part reaches the documented digit count, is refused with the fail-soft warning-and-default behaviour (one warning naming the setting and the source, the documented default, `fell_back_to_defaults`), and the digits are never fed to `Decimal` past the bound. A whole-number setting is bounded the same way, by the parsed value's MAGNITUDE (`Decimal(text).adjusted()`, the same measure the decimal parser uses) rather than by the length of its text, so a magnitude past the bound is refused at the parse whatever its spelling while the largest magnitude the bound allows passes the parse and meets the range check instead -- a different gate with a different warning, pinned by a test that distinguishes the two by the warning each emits. Both parsers import the bounds from the leaf module `mnemos/domain/retrieval_weight/limits.py` (the same single declaration the rules enforce), so the loader and the rules entry points can never drift apart; the copies live in one leaf module with no intra-package imports because the rules module depends on the loader's module and a top-level import in the other direction would close the import cycle and break the package at import time. Covered by pure unit tests that run everywhere, with no server and no database.
- **The retrieval-weight canonical weight text admits exactly one spelling per weight** — the verifier's canonical weight pattern accepted a leading-zero integer part (`00.9200`, `-00.0800`, `01.0000`, and any zero run before the point), so one weight had many signed spellings with different hashes, contradicting design §4.5's "exactly one canonical string exists per weight": a real-key-signed record carrying a leading-zero spelling verified valid while `build_payload` normalized the same weight to the unpadded spelling, and the build and the verify disagreed. The pattern is now ASCII-only with no leading zeros (`-?(0|[1-9][0-9]*)\.[0-9]{4}`), refuses `-0.0000` and every leading-zero spelling of negative zero, and caps the integer part at three digits, consistent with the configured weight bounds (the policy maximum is 1.25 and the widest storage form the design names is -99.9999); the cap is documented in the design and exported as `MAX_WEIGHT_INTEGER_DIGITS_CANONICAL`. The builder normalizes each weight through its bounded canonical form before writing it, so the text the builder writes is always the one text the verifier accepts. Covered by pure unit tests that run everywhere, including every spelling named above and a 100000-case fixed-seed grid proving build(x) text equals the only text verify accepts for x and that distinct accepted texts never denote the same Decimal.
- **The retrieval-weight transition payload is real JSON, the verifier fails closed, and each field is checked against its own bound** — the signed transition payload and the verifier that checks it are corrected to match the design. The canonical payload is now real JSON: it uses the same canonicalization the audit chain already uses, with sorted keys and compact separators, so every key and every string value is quoted and escaped. Two records whose free-text fields met across a separator could previously produce the same canonical bytes, the same hash and the same signature, so a record could be read as another; the canonical form now keeps a separator inside a value as data and the boundary cannot move. The verifier no longer accepts a record it did not fully check: the signature, the writer public key, the canonical bytes, the payload hash and the evidence hash are required, a record missing any of them is refused, and the result names the checks that did not run so a caller cannot mistake a partial check for a pass. The public key the signature is checked with must be the key the record carries, and a key that is empty, of the wrong width, of a non-canonical encoding or of small order is refused before it is used, so a trivial signature no longer passes against such a key. The audit linkage now compares the audit row's own fields — its entry id, its memory id, its payload hash, its writer and its signing time — rather than a value the caller supplied in their place, and a missing or malformed input is a typed refusal rather than an error. The hashes are the bare digests the design names: the audit memory key is the plain digest of the memory id, so a weight transition lands in the same audit chain as the memory it changes, and the two payload hashes are the plain digests of the canonical bytes and of the evidence subset, with the domain separation carried by the kind and version markers inside the canonical bytes. The evidence hash is now part of the signed payload, so it is covered by the signature. The canonical weight text is checked as text rather than as a number, so a spelling that is not the canonical four-decimal form — a missing place, a leading plus sign, a negative zero — is refused. The timestamps accept only the one canonical spelling of an instant. The builder and the verifier now agree on the direction of a record. Each bounded field is compared against its own bound, so a direction or a timestamp that is longer than that field allows is refused rather than borrowing another field's limit. Covered by pure unit tests that run everywhere, with no server and no database.
- **An invalid retrieval-weight value no longer aborts the settings build** — a bad `[retrieval_weight]` key in `config.toml` (a non-integral whole number such as `max_per_day = 7.5`, an over-precise decimal such as `min_weight = 0.12345`, a boolean where a mode string belongs, a list, a NaN or an exponent form) used to raise during the settings build, and with it the import of `mnemos.core.config` for every process in the deployment, including processes that never read the feature. The settings section now carries the raw value through untouched and the domain loader does all the validation: it logs one warning that names the key, falls back to the documented default for that setting, and sets `fell_back_to_defaults`, so the feature stays off and no process dies. The same fail-soft behavior applies to the `MNEMOS_RETRIEVAL_WEIGHT_*` environment equivalents. The decimal and integer parsers are also strict: they refuse NaN, Infinity, the exponent form, hex literals, non-ASCII digits, digit-grouping underscores and a leading plus, and they refuse a value carrying more than the canonical four decimal places rather than rounding it, matching what `config.toml.example` and the settings section already promised. In the rules, the canonical weight string accepts plain fixed-point decimal text only and normalizes negative zero so exactly one canonical string exists per weight; a transition whose weight or step magnitude cannot be carried in that form is refused with a reason code instead of raising. Covered by pure unit tests that run everywhere, with no server and no database.
- **Retrieval-weight rules return typed refusals for every weight they cannot represent, and the resolved configuration carries one scale everywhere** — the bound and step rules now bound the accepted weight text length and the integer-digit count at documented constants at the entry, so a weight that is huge, non-finite, or otherwise not plain fixed-point decimal text comes back as the module's typed refusal — a `ValueError` from the coercing functions, `False` from the predicates, or a refusal decision with a reason code from `compute_transition` — and never as a `decimal` exception that would propagate into a caller's transaction. A correction is now held to the canonical four-decimal scale at its origin exactly as an ordinary transition is: a stored head the canonical form cannot carry is refused rather than silently rounded, on both branches. Rounding is reserved for the computed candidate: the API is split into `canonicalize_candidate`, which rounds a computed candidate as design §6 prescribes, and `canonical_weight_string`, which requires a caller-supplied or stored value to already sit at the canonical scale and refuses otherwise, and the step-cap and direction-consistency predicates compare the movement, target, and destination as written. The documented default weights are written at the canonical four-decimal scale, so a fallback default never comes back beside a parsed value at a different scale. Covered by pure unit tests that run everywhere, with no server and no database.
- **The retrieval-weight configuration loader fails soft on a long value, the candidate sum is exact, and non-string inputs are typed refusals** — three defects in the first shipped slice of the feature are fixed. First, a decimal setting set to a very long integer value (25, 30, 33 or 5000 digits) used to raise `decimal.InvalidOperation` out of the loader, because the quantize-and-compare ran in the default 28-significant-digit context; the loader now bounds the accepted text length and the integer-digit count before any decimal arithmetic runs, against the same documented constants the rules enforce (declared once in a new leaf module, `mnemos/domain/retrieval_weight/limits.py`, imported by both the rules and the loader, and re-exported from the rules for existing callers), so such a value is refused with the loader's one warning and the documented default, `fell_back_to_defaults` set, and no decimal exception can escape — through the environment, through `get_settings()`, through `config.toml`, and at `import mnemos.core.config` time alike. Second, the candidate computation added the operands in the default 28-digit context, so a step with more fraction digits than the context carries was rounded by the context before the intended `ROUND_HALF_EVEN` quantize; the addition now runs in a local context wide enough for the widest pair of accepted operands, so the sum is exact and only the documented quantize rounds — a step of `0.00005000000000000000000000001` onto `0.3000` now rounds to `0.3001` instead of being refused as a no-change. Third, a non-string direction, owner, subject or signal source used to raise `AttributeError` from a `.strip()` call on a value that has none; every entry point now returns the module's typed refusal for any non-string value — `False` for the predicates, the `unknown_direction` decision from `compute_transition`, and the fail-closed refusal for the self-promotion rule. Covered by pure unit tests that run everywhere, with no server and no database, including a fresh-subprocess import check.
- **Decimal operands are bounded exactly like text, the step range is open at zero, an unknown mode sets the fallback flag, and the feature switch accepts only the design vocabulary** — four smaller defects in the retrieval-weight slice are fixed. First, the 32-character text bound applied only to `str`/`float` input, so a `Decimal` operand skipped it and a value too wide for the canonical context could reach the candidate computation; `to_decimal` now holds a `Decimal` to the same bound as the text form — its fixed-point text length and integer-digit count are checked against the documented constants, non-finite values are refused with the typed `ValueError`, and the `str` and `Decimal` forms of the same value always give identical results, so a 108-character step and a 5000-digit decimal are refused in both forms. Second, the step range is documented `(0, 0.20]` but the per-setting check was closed at zero, so a step of `0` fell through to the set-wide consistency fallback and discarded the valid min/max/default weights as well; the zero step now falls back per setting and only the step resets. Third, an unknown mode string warned and returned `off` but left `fell_back_to_defaults` false, so a configuration that named no valid mode looked accepted; the mode refusal now sets the flag like every other refused setting kind, and an empty or absent value stays "not configured" and silent. Fourth, the feature switch accepted boolean and integer spellings (`true`, `1`, `yes`, ...), so a stray `enabled = true` in `config.toml` or an exported `1` silently turned the feature on; the normaliser now accepts only the design's three-value vocabulary — `off`, `on`, `required`, case-insensitive after strip — and refuses everything else with the fallback to `off` and the flag set. The self-promotion rule and `compute_transition` also no longer raise `TypeError` when `trusted_sources` is not an iterable collection: a non-collection configures no trusted sources and the rule applies fail-closed, and an object whose `__str__` raises is refused as the typed `ValueError` instead of propagating the arbitrary exception. `config.toml.example` and the settings docstrings state the stricter vocabulary. Covered by pure unit tests that run everywhere, with no server and no database.
- **The row-type normalizers no longer stall on a tiny Decimal with a huge exponent.** The integrality check in `mnemos/persistence/row_types.py` padded a tuple of about `abs(exp)` zeros to decide whether the fractional digits were all zero, so a tiny value like `Decimal('1E-999999999')` — whose magnitude is far below the 10**38 bound — took 23.2 s and about a gigabyte of memory through `normalize_row_value`, `normalize_integer_row_value` and the federation quality_rating path (1878 of 100000 fuzz calls exceeded 5 ms). The check is now O(len(digits)) with no allocation proportional to the exponent: when `abs(exp) >= len(digits)` the value is integral only if every digit is zero (no padding), otherwise only the last `abs(exp)` digits (a slice) decide. Every documented outcome is unchanged (`0E-999999999` stays `0`, a tiny non-zero value is kept or refused), and the MIF property channel and `decimal_as_int` now gate on the exact Decimal type so a subclass overriding `__int__` can never run its override — it is dropped or refused with the typed error. The federation CHANGELOG entry now states the numeric-string contract exactly (ASCII digits only, 0..100, no sign, no leading zeros), the Oracle docstring uses US spelling, the live fractional round-trip test proves the Oracle normalizer on a Decimal-typed `NUMBER` read (a raw cursor with a Decimal output type handler, because oracledb's default handler returns float), and a new live test pins the cross-engine `kg_triples.confidence` VALUE parity with the row-boundary conversion decision documented in the module docstring. Covered by bounded-cost unit tests (best-of-5 timing under 5 ms, tracemalloc peak under 1 MB, a 100000-case fixed-seed fuzz) and the live-engine origin round-trip suite on every engine with a DSN.

- **The fractional quality-rating round-trip tests assert what each engine's declared column type can store.** The live-engine fractional tests previously assumed every non-SQLite engine returns a fractional `quality_rating` as a `Decimal` and preserved `0.05` exactly. The catalog says otherwise: `memories.quality_rating` is `integer` on PostgreSQL, `int` on MySQL/MariaDB, `INTEGER` on SQLite, `NUMBER(5,2)` on Oracle and `DECIMAL(5,2)` on Db2. An integer-typed column rounds a stored `0.05` to `0` in the database — not a normalizer defect — so those arms now store `50` and `100` and assert they come back unchanged as ints, while the decimal-typed arms (Oracle, Db2) still prove the `0.05` value survives, compared through `Decimal(str(x))` so the assertion never depends on which Python type the driver returns (oracledb hands back `float` for `NUMBER`, ibm_db_dbi hands back `Decimal` for `DECIMAL`). The declared type is read per engine from that engine's own catalog (`PRAGMA table_info`/`sqlite_master`, `information_schema`, `ALL_TAB_COLUMNS`, `SYSCAT.COLUMNS`) instead of a hardcoded guess, with fake-based unit tests for the classifier that run everywhere. The scratch-table proof table now declares its primary key `NOT NULL` (Db2 refuses a key over a nullable column, SQL0542N), reads it in a plain transaction (an Oracle `SET TRANSACTION READ ONLY` session pins its snapshot and cannot see a table created after the session's first statement — ORA-01466), drops it in a `finally` on every engine, and asserts the leftover scratch-table count is `0`.

- **MPF, MIF and federation export no longer emit Oracle/Db2 integer-typed fields in engine-native non-int form.** Oracle `NUMBER` and Db2 `DECIMAL` columns reach the row converters as `decimal.Decimal` on the engines whose drivers return them, so an exported integer field (quality_rating, permission_mode, version_num) could leave the serializer as a Decimal — which JSON renders as a string — and a strict MPF importer then refused the record, breaking the export-then-import round trip on those engines. A shared row-type normalizer (`mnemos/persistence/row_types.py`) converts integral Decimals to plain `int` at the Oracle row boundary and in every integer-typed export field, and a fractional value is refused loudly instead of being rounded; the MIF property channel and the federation replication path apply the same rule. Covered by fake-based unit tests over the required value set (Decimal('50'), Decimal('50.0'), 50.0, Decimal('50.5')) and by the live-engine origin round-trip suite on every engine with a DSN.

- **PostgreSQL memory inserts classify fresh-vs-conflict with the command tag, not the tuple header.** `PostgresMemoryRepository.insert_memory` now uses a single `INSERT ... ON CONFLICT (id) DO NOTHING` statement on every PostgreSQL version and reads the statement's command tag: a fresh insert is `INSERT 0 1` (and queues one federation NATS upsert), a conflict hit is `INSERT 0 0` (and queues nothing). An earlier PostgreSQL 19 path took `ON CONFLICT (id) DO SELECT ... RETURNING` and recovered the same answer from the tuple header (`xmin`/`xmax` against `txid_current()`); that heuristic cannot be correct. The range of transaction ids around the caller also contains CONCURRENT transactions, so a row a concurrent transaction committed with a later xid read as "inserted by me" — a genuine conflict reported as a fresh insert, which made the importer count the record and skip the idempotency comparison, silently dropping different content — and xid wraparound broke the comparison outright; inside a savepoint the subtransaction's xid also defeated the `= txid_current()` form, reporting every fresh import record as a conflict. The command tag depends on no transaction-id ordering, so it is correct at any savepoint depth and under concurrency; the server version read at `open()` is kept only for the backend's feature reporting. The importer additionally refuses two records carrying the same id within one envelope instead of letting the duplicate drop silently. Covered by the driver-free statement-shape suite, a live seven-case conflict suite (committed older row, concurrent later-xid row, same-transaction savepoint insert, savepoint-rollback-then-insert, insert-after-delete, a two-connection barrier race, and a rolled-back competing insert) that runs wherever a PostgreSQL DSN is set, and a fake-based importer test that runs everywhere.

- **Federation replication refuses a single bad peer `quality_rating` without wedging the page.** A peer that sent a fractional, out-of-range, boolean, or otherwise non-numeric `quality_rating` used to raise out of `_store_memories`, rolling back the whole replicated page so one bad record re-fetched the sync forever. The replicated quality_rating is now validated per record: `None` keeps the default of 75, an integral value (including an integral `Decimal`/`float`) becomes an `int`, and a numeric string from an older peer is accepted only when it is ASCII digits only, 0..100, no sign, no leading zeros, and then converted. `bool`, `list`, `dict`, fractional values, and anything outside `0..100` are refused for that record only — skipped, counted (`refused_quality` / `refused_quality_ids` in the sync result), and logged with a bounded message — while the rest of the batch still stores. Note `0` now stays `0`: it used to become 75 through a truthiness fallback (`value or 75`), a deliberate fix so a peer that genuinely rated a record 0 is not silently rewritten to the default. Covered by fake-based validation tests over the required value set and a live mixed-page test (good, bad, good) that runs wherever a database DSN is set.

- **Hostile Decimals no longer stall or blow up the row-type normalizers.** `mnemos/persistence/row_types.py` decides integrality from the Decimal's exponent and a constant-time magnitude comparison, never by formatting the value or calling `int()` on it: `Decimal('NaN')`/`sNaN`/`Infinity` and any Decimal above 10**38 are refused as `NonIntegralValueError` in constant time (the old `format(value, 'f')` path took 114 ms on `1E+100000`, 11.7 s on `1E+1000000`, and never returned on larger), and every value echoed in an error message is capped to 64 characters (the uncapped `!r` echo of a 1,000,000-digit value produced a 1,000,071-character message). `bool` is refused for an integer-typed field. In the Oracle `_materialize_value` path a non-integral Decimal is now KEPT as `Decimal` instead of being converted to `float`, which would silently lose precision; no caller of that helper requires a float. Covered by typed-refusal and timing tests over the hostile set plus a 100000-case fixed-seed fuzz (every call under 5 ms; only `int`/`None`/passthrough or `NonIntegralValueError`).

- **Origin live-engine coverage for MPF, MIF and federation** — added engine-aware round-trip tests for MPF export/import/export, MIF concept conversion, and live federation storage, following the existing origin contract fixture pattern. SQLite always runs; PostgreSQL, MySQL, MariaDB, Oracle and Db2 run when their test DSN is configured, using the provisioned embedding width from each live catalog. The new coverage exposed three focused product fixes: the shared origin validator now accepts only full date-time values with an explicit timezone and stores them in UTC with a trailing `Z`; REST request validation surfaces that rejection as the expected `ValueError` while preserving the field detail; and federation replication now carries the refused-origin count and local ids in its result while leaving a malformed-origin record unstored. MPF export also keeps the origin block intact when non-secret-inclusive redaction runs, removing the optional content hash rather than allowing a hash-like string to replace the whole block. The MIF and export projections select the provenance columns needed by their shared serializers on MySQL, MariaDB, Oracle and Db2. Covered by the new live-engine portability suite plus the existing origin unit, surface, and persistence contract suites.

- **Semantic search no longer returns nothing when the relevance floor or the out-of-distribution gate empties the result set** (`POST /v1/memories/search`, `semantic=true`). Previously the lexical (FTS) fallback ran only when the semantic branch returned zero rows BEFORE filtering; when the relevance floor or the OOD gate emptied a non-empty candidate set, the request returned nothing and never tried the lexical path, so a freshly saved record carrying an exact rare token was not found by an exact-token query although a lexical match exists. The same request now retries the lexical path once after both gates have decided, marks the served hits as lexical with the additive response field `semantic_fallback_served`, and keeps `semantic_boosted_order` false. The floor is not lowered and the OOD gate is not disabled; when the lexical retry also finds nothing the response is empty with no fabricated hits. A related PATCH fix: a content update now refreshes `verbatim_content` alongside `content` (an explicit `verbatim_content` in the same request still wins), so a read can no longer show the pre-update text beside the new content. Covered by fake-based tests that run everywhere and a live contract suite that runs on every engine whose DSN env var is set.
- The search fallback contract test (`tests/persistence/test_search_fts_after_floor_contract.py`) no longer pins fake vectors to 8 dimensions against live engines. The live arms previously overrode `MNEMOS_EMBEDDING_DIM` to 8 while the provisioned databases were sized for the deployment's configured width (the fleet standard is 1024), so every engine arm failed the M8 startup dimension check or rejected the insert with a dimension mismatch. Each live arm is now built through the lifecycle factory with only the arm's `MNEMOS_DATABASE_DSN` set, and the deterministic fake query vectors are built at the engine's resolved width (repository expected-width slot, backend settings, live embedding column, then the configured environment), so engines provisioned at any width run the contract unchanged. No assertion weakened.
- **MySQL/MariaDB full-text search no longer binds raw user text to the boolean-mode expression.** `MATCH ... AGAINST (... IN BOOLEAN MODE)` gives the characters `+ - < > ( ) ~ * " @` a special meaning as search operators, so binding raw user text let input punctuation change the meaning of the search: a hyphenated identifier was parsed as operators and matched nothing, and unbalanced quotes or parentheses raised a syntax error instead of returning results. The MySQL repository (inherited by the MariaDB backend) now builds a sanitized boolean expression from the user text: the text is split into alphanumeric word tokens, the surviving tokens are emitted as one quoted phrase plus the same tokens as required terms, no input character can survive as an operator, and the expression is bounded in tokens and characters. The attempt runs under a savepoint so a fulltext error cannot abort the caller's transaction, and when the expression would be empty (empty, whitespace, or punctuation-only input) or matched nothing the request falls back to a LIKE match on the original text — which is also where the InnoDB minimum-token-size and stopword behaviors land. Fake-based unit tests cover the expression builder and the statement shapes everywhere; the live contract suite's search-fallback arms now use unique per-test tokens and delete the rows they seed, so tests cannot see each other's data and re-runs on a used database are clean.
- **MySQL/MariaDB full-text search: the LIKE rescue now runs after the savepoint rollback, and the sanitized expression's character bound is enforced for oversized tokens.** Two corrections to the previous entry. First, the LIKE rescue used to run from inside the `except` of the fulltext statement, before the failed statement's cursor closed and before the savepoint scope rolled back; the rescue now records the failure, lets both the cursor and the savepoint contexts exit, and only then runs the LIKE match, so it always runs on a usable transaction. The rows-served and zero-hit paths are unchanged. Second, the 512-character bound on the sanitized expression was not enforced when a single word token was longer than the bound: the trailing-pair trim never removes the last pair, so an oversized token was emitted whole and the expression could exceed the bound. Oversized tokens are now truncated to the largest size that fits (a single token's emitted pair is `"token" +token`, twice the token plus a small overhead) or dropped when the bound leaves no room, and the expression never exceeds the bound; when nothing usable remains the request falls back to the LIKE match on the original text. Fake-based unit tests pin the call order (the rescue is the last statement, after the savepoint scope has exited) and the bound (a 600-character single token, many short tokens, a token exactly at the bound, and a sweep of every single-token length from 1 to 1200).
### Fixed

- **The contract fixture dimension guard now exempts pure unit tests of the environment resolver at function level, not whole files** — the guard's allow list was file-level, so a merged tree where `tests/persistence/test_search_fts_after_floor_contract.py` unit-tests the `_dim_from_env()` resolver directly (setting `MNEMOS_EMBEDDING_DIM` to `'384'`, or `'not-a-number'` with `PG_EMBEDDING_DIM` set to `'256'`, to drive the resolver's own lookup order) failed the scan even though those tests run no live engine and never touch a provisioned column — the shared provisioned-width helper is the wrong tool there and the pin is correct. The allow list is now keyed by module file name plus test function name with a reason per entry (`ALLOWED_FUNCTIONS`): the AST scan maps every node to its innermost enclosing function in a single breadth-first pass with an `ast.NodeVisitor` scope stack — the function definition node itself maps to the scope that contains it, its body to the function it defines, and module-level nodes to no scope — and skips only allow-listed functions, so every other hit anywhere — including other functions in the same file — still fails. A new test in the guard file proves this with synthetic modules written under `tmp_path`: the same constant pin fails the scan in a non-allow-listed function and passes in an allow-listed one, and all five constant shapes the guard understands (`os.environ[...] = '8'` with a string or int constant, `setdefault`, `monkeypatch.setenv`, `mock.patch.dict`, and a placeholder-free f-string) are detected in each case.
- **The remaining contract fixtures no longer pin the embedding width against the live Oracle and Db2 columns** — `tests/persistence/test_acl_contract.py`, `tests/persistence/test_oracle_untested_surfaces_contract.py` and `tests/persistence/test_oracle_kg_compression_fts_state_acl_nats_dispatch_log_ledger_contract.py` still constructed their live backends from a settings object pinned at 8, so the loud startup dimension check refused the Oracle arms (and any Db2 arm provisioned at a different width) with `EmbeddingDimMismatch`. Every live arm now reads the provisioned column width through the shared helper (`read_provisioned_width`, one PRODUCT reader per engine, MariaDB reading its own `memory_embeddings` join-table target) and mirrors it into the settings before the backend is built. The guard's AST scan was extended to every constant configuration shape the fixtures have used — subscript assigns with string or int constants, `setenv`/`setdefault`/`setitem` calls, `mock.patch.dict` mappings and placeholder-free f-strings — so a pinned width cannot come back in any of those forms. The loud startup check is unchanged: nothing catches or weakens `EmbeddingDimMismatch`.
- **Persistence contract fixtures now read the live embedding column width instead of pinning 8** — the shared test helper `tests/persistence/_embedding_dim.py` reads the provisioned width through the product readers and the backend ABC, so contract fixtures on the live engines (Postgres, MySQL, MariaDB, Oracle, Db2) configure `MNEMOS_EMBEDDING_DIM` to match the column they actually run against, and build their fake vectors at that width. A new AST guard, `tests/persistence/test_contract_fixture_dim_guard.py`, fails if any contract fixture assigns the variable to a string constant again; the intentional mismatch tests are allow-listed by name. The loud startup dimension check is unchanged: nothing catches or weakens `EmbeddingDimMismatch`.
- **Embedding dimension mismatches now raise EmbeddingDimMismatch on all engines** — Oracle and Db2 startup checks previously raised plain `RuntimeError` instead of the structured `EmbeddingDimMismatch` exception. Both engines now route through the shared exception class, carrying `configured_dim`, `column_dim`, `engine`, and `code='embedding_dim_mismatch'` attributes. The mismatch message never contains DSN, password, or host information. Db2 test DDL corrected to use `VECTOR(1024, FLOAT32)` (element type required). Oracle cursor cleanup uses the tolerant `_close_cursor` helper to avoid awaiting a synchronous close. Live decoy tests added for Db2, MySQL/MariaDB, and Postgres to verify schema/database filtering; Oracle decoy test documents why it requires DBA privileges.
### Fixed

- **PINAKES compiler merge identity ties refuse the merge** — the merge policy now enforces identity agreement among sources that tie on the chosen effective read audience. When the surviving sources tie on audience but disagree on `group_id` (for a group-readable audience) or `owner_id`, the merge is refused with `MergeConflict` naming the differing field — the winner is never picked by slug order. The merged record's `owner_id`, `group_id` and `namespace` all come from sources whose effective audience equals the chosen audience; when all tied sources agree they are kept. A group-read mode with no `group_id` is owner-only in effect (the read predicate's `group_id IS NOT NULL` conjunct), so `{640, no group}` merged with `{640, 'A'}` keeps mode 640 but no group id, which the predicate evaluates as owner-only. An explicit restricted mode is preferred over a missing one on the same audience, so an explicitly restricted mode is never lost in the merge. The unrankable-mode guard is restored: a consolidated pointer or a value that is not three octal digits refuses the merge. Covered by property tests sweeping modes `{600, 700, 640, 660, 644, 664, 666}` against group ids `{None, 'A', 'B'}` and owners `{'u1', 'u2'}` over pairs and triples, and live-engine tests for `{640, A} + {640, B}` (refuse), `{640, None} + {640, A}` (owner-only with no group id), `{600, u1} + {600, u2}` (refuse), and explicit-mode preference.

- **PINAKES compiler merge provenance carries permission and vault_state** — merged provenance rows now carry the per-source `permission` and `vault_state` through `merged.provenance` into the written rows, so a vaulted or restricted source keeps its recorded state after the merge. The compile path writes these fields through `SourceSnapshot.to_source_row`; the merge path now does the same. Covered by a live test that merges two records whose source provenance has non-null permission and vault_state and reads them back unchanged.

- **PINAKES compiler merge permission order** — the merge policy ranked permission modes by an invented order that put 640 above 600, so folding an owner-only record with a group-readable one stored the wider 640 mode. Restrictiveness is now the READ AUDIENCE the read predicate in `mnemos/core/visibility.py` evaluates, decoded from the mode's three octal digits rather than looked up in a table: owner-only (600, 700) is more restrictive than group-readable (640 and any mode granting group read without world read), which is more restrictive than world-readable (644 and above). Modes of the same audience tie-break on the numerically lower mode, so write/execute bits are never widened. The merged permission document is taken whole from the winning source, so its `group_id`, namespace and owner are never composed with a less restricted source's. `permission_mode = 400` is the read-only pointer MORPHEUS stamps on a consolidated original, not a readable mode, so a merge carrying it is refused; a value that is not three octal digits still refuses the merge. A missing mode is treated as the mode every engine evaluates a NULL column as (`COALESCE(permission_mode, 0)`). Covered by a full pairwise matrix asserting the merged mode never grants a larger read audience than any source, the named mode pairs, the pointer and non-octal refusals, and live-engine tests that a 600 + 640 merge stores 600 with no folded record keeping the wider mode, and that a refused merge (one record, a consolidated-pointer source, an unclassifiable mode, or a record named twice) writes no new record through the service path. Two comments that described a one-record merge as writing an "audit entry" are corrected: the merge writes no audit row, its audit is `MergePlan.merged_from`, and no PINAKES migration defines an audit table. The restrictiveness rank returned by `_permission_mode_rank` is now documented and tested as running opposite to the audience index it inverts — narrowest audience scores highest — so the direction cannot be read backwards.

### Changed

- **PINAKES compiler merge restrictions** — concept merges now enforce two product rules: (1) the merged record takes the MOST RESTRICTIVE permission of all sources (never widens access), computed by a single policy function; the order it uses is corrected in the entry above (read audience, decoded from the mode's digits, not a hand-written rank table). (2) A merge requires at least 2 distinct source records (MIN_MERGE_SOURCES) and accepts at most 100 (MAX_MERGE_SOURCES), so a one-record no-op merge is rejected and pathological merges are bounded. The permission policy is unit-tested for every pair of different modes, equal modes, and unknown-mode refusal; the source-count bounds are tested at the minimum, over the maximum, and with exactly one source. Existing tests continue to pass on every live engine.

### Changed


- **`hv/lc-sast-hardening-20261127-r3` refresh evaluated as a no-op** — the requested rebase of that branch's own commits (`25084a37d951..664b4923f68d`) onto `master` (`0b1e61fd5f6f`) was not performed, because `master` already carries every change the range makes or a strictly stronger equivalent of it. Seven of the twenty-one files it touches are byte-identical to `master`; the rest differ only because `master` moved ahead, so replaying them would revert hardened code — the installer path resolver's rejection of an out-of-base symlink target, charon's normalise-then-recheck containment, ABC-first admin lifecycle routing through `backend.admin_lifecycle`, pool plumbing in `mnemos.persistence.pool`, the journal compaction dialect/batch surface, the copy-script identifier checks and FK-orphan validation, the Dockerfile package checksums and non-root user, and the SBOM, outbound-policy and feature-ledger CI gates. The prescribed `git rebase --onto origin/master 25084a37d951` also cannot run as written: `25084a37d951` is not an ancestor of `master`, so git replays 779 commits of the unmerged stacked line rather than the branch's 15. Evidence recorded in `VERIFY_20261210_hv-lc-sast-hardening-20261127-r3-onto-0b1e61fd.md`.

### Fixed

- **Post-PATCH re-embed: one shared failure path for a raised or empty embedder, and the failure cause is now logged** — the review of the post-PATCH re-embed helper reported the falsy-vector branch after the embedder try/except as dead code. The branch was reachable, but the helper carried two near-identical copies of the failure handling (one after the `except`, one after the `if not vec:`), which is what made the control flow hard to verify. The helper now wraps ONLY the embedder call in the `try:`, records an exception and falls through, and a single shared branch clears the stale vector (fenced by the committed content revision, DEBUG-logged on a fence miss) whether the embedder raised or returned no vector; a successful embed is the only path that writes. The "generation failed" WARNING now names the exception type and message, which the old code swallowed entirely, so an operator can tell a model-load failure from an embedder that returned an empty vector. Behavior is otherwise unchanged: the same fenced clears, the same WARNING levels, the same propagation of DB write errors. Covered by a new unit test that pins both failure causes (raise vs. empty result) reaching the one fenced clear with distinct WARNINGs, alongside the existing fence-miss and route-level suites.

- **Tiered compiled-record read: token counting, record window and the found flag** — three corrections to the V8-P04 tiered read. The token estimator now follows its own documented rule: a word run is flushed when a punctuation run starts, a punctuation run counts as one token no matter how many characters it carries, and runs that reach the end of the text are flushed — previously `hello, world` counted 2 tokens instead of 3 and a compact JSON payload dropped every key, number and last string word, so the budget let through more than the caller asked for. The record window is narrowed to the servable lifecycle states in the repository query itself (a new `states` argument on the compiled-record reads, implemented on every engine), so a window full of unservable rows (candidate, stale, quarantined) no longer returns nothing while servable rows past the window go unserved and unnamed; the explicit `state` narrowing still applies on top and the truncation flag reports whether the servable window stopped before the corpus. The `read_records` MCP tool reports `found` from servable records existing (items served or cuts named), so a corpus whose every servable record the budget cut is no longer reported as an empty corpus, matching `docs/MCP_TOOLS.md`. The live-engine contract suite reads the same DSN variable names as the sibling suites (`MNEMOS_TEST_ORACLE_DSN`, not the never-set `MNEMOS_TEST_ORACLE`), so no engine is skipped for a missing variable. Covered by table-driven estimator unit tests, fake-based window and found-flag unit tests, and a live window arm on every engine whose DSN is configured.
- **Origin PATCH no longer drops the row's other metadata keys, and single create classifies the origin like every other write path** — on the engines whose metadata column comes back as JSON text (Oracle, Db2), an origin write through the PATCH route read the stored column as "no metadata" and the UPDATE then wrote only the reserved `origin` key, silently dropping every other key the row carried. The stored value now goes through one shared reader on every merge path: a mapping is copied, `None` starts empty, and JSON object text is parsed; text that is not a JSON object is refused with a clear 4xx and nothing written, never read as empty. A metadata PATCH that also carries an origin now merges onto the row's own stored metadata (the caller's keys ride on top), so the stored keys the patch does not repeat survive; server-owned markers (`secret_*`, `_provenance`) are re-derived by the classifier and never carried over stale. Single create also validates and merges the origin into the metadata BEFORE classification, matching bulk create and both PATCH paths, so the same input is classified identically on all four write paths and the origin's own string leaves are classified everywhere. Covered by fake-based unit tests (JSON-text rows, malformed stored text, marker refresh, one-input-one-verdict across create/bulk/PATCH) and a live contract assertion on every engine that inserts a row with extra metadata keys, PATCHes only the origin, and reads back every key plus the reserved one.
- **Origin contract test no longer fights the provisioned embedding width** — the live-engine origin contract test forced `MNEMOS_EMBEDDING_DIM=8` against databases already provisioned at 1024, so its Postgres, MySQL and MariaDB arms errored on the startup dimension guard instead of testing anything. The test now reads the provisioned column width from each engine's own catalog (the same readers the startup guards use) and configures the backend with exactly that width, tags every row id and namespace per run, deletes every row it creates in a `finally` block, and adds the missing contract assertion: one stored origin round-trips unchanged through create, get, update (PATCH) and search, and a malformed origin is refused with a 4xx while nothing is stored.
- Agent identity crypto: the canonical query now fails closed on raw input — a raw query string must be printable ASCII only (RFC 3986), so control characters, whitespace, and non-ASCII characters are refused rather than treated as equal to their percent-encoded forms; sign_request raises the module's own error type when its first argument is not a signed request; and verify_request converts untrusted signature and key material only inside its guarded block and accepts only the exact bytes, bytearray, and memoryview types, so a hostile conversion hook can no longer raise out of verification.
- Agent identity crypto: the canonical query form now decides bare-versus-explicit per occurrence from the raw segment, so a non-empty occurrence of a repeated name no longer turns a later bare occurrence into an empty-valued one. Parameters are sorted by the (name, has_value, value) triple, so the canonical output is a pure function of the multiset of triples and of nothing else: the bare form of a name always precedes its explicit form, matching the documented canonical form. verify_request returns False instead of raising AttributeError for a SignedRequest instance that carries no fields. A deterministic 100,000-case fuzz test against an independent reference decoder covers injectivity, order-independence, idempotence, the documented parameter order, and error typing.
- Agent identity crypto: bare-parameter detection no longer treats a raw '?' as a field boundary; percent-escape decoding rejects non-ASCII-hex characters; verify_request applies the same field validators as the builder and never raises on non-SignedRequest input; error messages no longer echo the rejected value.
- **The Oracle embedding-width read now parses the DDL as a column list, and every unreadable width logs one loud warning** — the previous regex scanned the whole `DBMS_METADATA.GET_DDL` text, so a string literal, a comment, or a decoy column could supply the width (`note varchar2(100) default ' embedding VECTOR(77, FLOAT32)', embedding vector(7, FLOAT32)` read 77 instead of 7), and `re.IGNORECASE` over a QUOTED identifier let a column named `"Embedding"` read as the `EMBEDDING` column. The read now strips `--` and `/* */` comments, splits the column list on top-level commas outside quotes and parentheses, and matches only a column whose identifier is exactly `EMBEDDING` (unquoted, case-insensitive) or exactly `"EMBEDDING"` (quoted, case-sensitive) with a fixed `VECTOR(<digits>[, <element type>])` type; a flexible `VECTOR(*, ...)`, a non-vector column, or two matching declarations all answer None. Every unreadable outcome — `no_table`, `no_column`, `not_vector`, `flexible_dimension`, `ambiguous`, `out_of_range`, `probe_error` — logs exactly one WARNING carrying the stable code `embedding_dim_unreadable:<reason>` on all six engines, and a dimension mismatch raises a RuntimeError whose message carries the structured fields `configured_dim`, `column_dim`, `engine` and `code='embedding_dim_mismatch'`. All widths go through one shared validator that accepts exact integers only (bool refused, non-integral floats refused, `Decimal` accepted only when integral) inside the single documented range 1..16000. The fail-open-with-warning policy stays: an unreadable catalog is not evidence of a mismatch. Covered by the exact live decoy shapes, a fixed-seed 100000-case fuzz over comments, defaults, quoted names, column order and whitespace, and per-reason-code logging tests for every engine.
- **The Oracle embedding-width read no longer loses a declaration to a comment marker inside a string literal, and never raises on a malformed dimension** — the comment stripper cut the DDL at the first `--` or `/*` it saw, so a DEFAULT literal carrying one (`note varchar2(100) default '-- not a comment'`) swallowed the `EMBEDDING` declaration that followed it on the same line and the probe answered "no column" for a healthy table; the stripper now tracks quotes and only strips a marker that stands outside a literal. A dimension that is not a plain integer (`VECTOR(8 (x), FLOAT32)`) raised `ValueError` out of the reader and out of the startup check; it is now reported as the unreadable shape `not_vector` with exactly one WARNING, and the reader treats any unexpected parser failure as `probe_error` — a probe never raises. Both shapes are pinned by new unit tests.
- **The live Oracle and Db2 probe tests connect through the DSN and assert the real width** — the Db2 arm built its connection string with a fixed host and port instead of the ones the DSN names, so on a host whose test databases listen elsewhere it could not reach the engine at all (`SQL30081N`). Both arms now read host, port, credentials and database from the DSN with `urlsplit`, the way the product's own DSN readers do. Their assertions are no longer self-canceling: the Db2 arm requires the catalog row to exist and name a `VECTOR` column (it previously asserted `row is not None or row is False`, which is true for almost any result), and both arms require the width the reader reports to be non-`None` and equal to the width read independently from the catalog (`SYSCAT.COLUMNS` / `DBMS_METADATA.GET_DDL`) and to the width a backend built the way the contract tests build one reports. An arm skips only when its DSN env var is unset or its driver is missing — a connection error fails it. Fake-based tests pin the DSN parsing and run everywhere.
- **The embedding-dimension contract test no longer pollutes shared databases** — it previously inserted a row with the fixed id `test-embedding-dim-contract` and never deleted it, so a stale row kept holding its vector and broke the search-after-write ranking test on the shared engines. Each live arm now writes a UUID-suffixed id with a vector derived from it at the engine's live width, deletes exactly that row in a `finally` block on every engine, and skips by name (not errors) when a backend cannot be built.
- **The embedding-dimension contract test fails on unreachable DSNs, not skips** — a configured DSN that cannot connect now fails the arm instead of skipping it, matching the principle that "a connection error fails the arm". The fixture skips only when the engine's DSN env var is absent (with a loud reason of the form "no ENGINE DSN configured"). The live-width assertion now requires the exact fleet provisioned width for engines with a DSN, not just "positive int or None". Unexpected exceptions from the width probe propagate instead of being swallowed into None.
- **The search-after-write status-contract test ranks by distance, not by id order** — every row the live arms of `tests/persistence/test_search_after_write_contract.py` write now carries its OWN vector, derived from its row id (a SHA-256 digest chooses a distinct axis per row, and a width too narrow for the row count resolves each digest to the next free axis instead of tying), so the exact match can only tie with itself and the ranking assertion measures the distance the engine computed rather than an id tie-break between rows that happen to hold the same vector. The MySQL and MariaDB arms additionally require the exact match to lead its neighbors by a fixed margin, and rows carrying the test's id prefix are purged before and after each engine arm so a rerun starts from a clean table. The per-backend DSN shortcuts (`ORACLE_DSN` / `DB2_DSN`) are set next to `MNEMOS_DATABASE_DSN` and the settings memo is dropped with the backend, so no setting or environment override from one arm leaks into the next. Fake-based unit tests pin the vector-uniqueness, margin and cleanup shape and run everywhere; the live arms pass on sqlite, postgres, mysql, mariadb, oracle and db2.
- **The search-after-write contract test now resolves its vector width from the provisioned column first** — the live-engine arms of `tests/persistence/test_search_after_write_contract.py` previously read the repository's expected-dim slot (mirrored from settings) before probing the live `memories.embedding` column width. A mirrored slot can in principle disagree with the provisioned column, which is exactly the mismatch that produces `ORA-51803` on Oracle and `SQL0461N` on Db2. The resolver now reads the live catalog width first and falls back to the repository slot, settings, and `MNEMOS_EMBEDDING_DIM` only when the catalog cannot be probed. A regression test pins the new priority.
- **MySQL semantic search degrades instead of failing when the server has no distance function** — MySQL Community Edition 9.x ships the `VECTOR` type but no `VECTOR_DISTANCE` function, so the first semantic search on such a server raised `OperationalError 1305` instead of returning results. The MySQL memory repository now recognizes the missing-function error (error 1305 naming `VECTOR_DISTANCE`, the name its SQL emits), remembers the capability once per process, logs one warning pointing at the native-vector remediation paths (mariadb backend, MySQL Enterprise/HeatWave), and serves the Python-side cosine fallback for that and every later search. Non-missing-function failures (timeouts, dead pools, duplicate keys) keep surfacing unchanged. Regression tests pin the detection, the one-probe degradation, and the memoization. The memo stays a plain process-local boolean rather than a lock-guarded check-and-set, and that choice is now recorded next to the flag with its measurements: the repository is driven by asyncio only, so no thread writes the flag and no `await` sits between the read and the write; guarding the read with `asyncio.Lock` cost roughly 691ns per semantic search against roughly 32ns for the bare read without lowering the probe count in a five-task overlap, and holding an `asyncio.Lock` across the fallback deadlocks, because the fallback issues its own cursor queries on the same connection while the first search still holds the guard. Overlapping searches are covered by a test that pins the real guarantee — every caller gets ranked results, the probe count stays bounded by the number of overlapping searches, and nothing blocks the event loop.
- **Oracle and Db2 repositories expose the configured embedding width** — both memory repositories now carry the `_expected_embedding_dim` slot (mirrored from the backend settings at construction, like MySQL, MariaDB and Postgres already do), so callers asking the repository how wide a vector must be get the provisioned width instead of falling through to the live-catalog probe or an 8-dimensional default. This is what the search-after-write contract test reads to build its deterministic vectors at the engine's provisioned width on Oracle and Db2 (1024 by default), fixing the `ORA-51803` / `SQL0461N` dimension-mismatch failures on those two engines.
- MySQL 9 collation mismatches on databases created with the server default: every MySQL/MariaDB migration CREATE TABLE and text ADD COLUMN now carries an explicit collation (`utf8mb4_unicode_ci`, `utf8mb4_bin` for OAuth identity tables), and the runtime schema backfills do the same, so joins and unique keys no longer fail when the database default is `utf8mb4_0900_ai_ci`. Covered by a live contract test that provisions a default-collation database, applies all MySQL/MariaDB migrations, checks every table and column collation, and joins across the migrated tables.
- Live persistence fixtures clean up the rows they own before and after each run, so rerunning the suite against a shared live database passes: deletion-fence requests, versions rows, and the Oracle gap-surface contract rows are removed by owner scope.
- The MORPHEUS consolidation-audit contract test is rerunnable on shared live databases: every seeded memory id carries a per-test uuid suffix, each scenario deletes exactly the rows it created (plus its run row) before the backend closes, and a dedicated test runs the same scenario twice in a row against one open live database.
- **MySQL Python-cosine fallback tie-breaking** — when multiple rows have identical vectors (same cosine distance), the fallback now breaks ties deterministically on row id instead of input order, so the exact-match row (lowest id among identical vectors) ranks first. Without this the exact-match row could rank second or later when an earlier-id row happened to have the same vector. Covered by a unit test that pins the tie-breaking contract.
- **Search-after-write contract test cleanup** — the live-engine arms of the search-after-write contract test now delete the rows they create in a `finally` block, so rerunning the suite against a shared live database does not accumulate stale rows. The test uses unique per-test ids to avoid collisions with rows from earlier runs.

### Added

- **PINAKES tiered, token-budgeted read (V8-P04)** — one read verb (`GET /v1/pinakes/records/read` and the `read_records` MCP tool) serves compiled knowledge in three tiers under a caller-supplied token budget: tier 0 an index (titles and ids), tier 1 summaries, tier 2 full cited records (body, claims with their source memory ids, provenance). The response states which tier was served, the tokens used against the budget, and which items were cut; a record is served whole or cut, never clipped. Token counting is a deterministic, engine-neutral estimator (`mnemos/core/tokens.py`, no network, no tokenizer library), so the same rows and the same budget always produce the same result on every engine. The read goes through the compiled-record ABC, so it is served on all six shipped engines (sqlite, postgres, mysql, mariadb, oracle, db2) and answers the capability error where the layer is not advertised; namespace and visibility rules are the existing read paths' rules. Covered by fake-based unit tests that run everywhere and a shared contract suite that runs on every engine whose DSN is configured.
- **PINAKES compile step: cited claims, incremental compile, concept dedup and merge** — the compile step of the ingest pipeline now ships as a pure domain module (`mnemos/domain/pinakes/compiler.py`) plus a service (`mnemos/persistence/pinakes_compiler.py`) that binds it to the compiled-record repository every engine serves. Every claim in a compiled record carries a citation — the source memory ids, the quoted span, and the quote and source content hashes — completed deterministically from the source snapshots, and a claim without a citation is refused before any write is planned. A compile run re-processes only the sources whose content hash changed since the last compile: a record whose every cited source is unchanged is left untouched, a changed source makes its record recompile through the fenced write, and a record whose cited sources were all deleted is deleted with them. Records that share a normalized concept key are merged deterministically — citations and provenance are unioned, claims are re-ordered by a total order over their whole content, the merged content hash is recomputed, and a merge that would drop a claim is refused; the folded records are deleted so the concept keeps exactly one record. The merge refuses when the concept's record set changed between its read and its write, and the surviving record's revision fences the write. The language-model call sits behind a small protocol with a deterministic fake; no network is involved in tests. Covered by fake-based unit tests that run everywhere and a contract suite under `tests/persistence` that runs on every engine whose DSN is set.
- **Design: bounded, reversible, signed retrieval weight (V8-O07)** — a design document (`docs/design/RETRIEVAL_WEIGHT.md`) specifying a per-memory retrieval weight that changes only through signed, audited transitions. The design covers data placement on all six engines, configured bounds and steps, current-weight materialization, category-decay and quality-rating interaction, ranking behavior in memory search and KRONOS reporting, compensation and correction rules, schema and verification failure handling, off-by-default rollout, and a six-engine test and implementation plan. No product code ships with this document.
- **Origin of a memory (V8-O01, part 1)** — a memory can now record where its content came from: a small validated `origin` object (`kind` — url, document, tool, conversation, or manual — plus a `ref` locator, an optional title, an optional ISO 8601 `retrieved_at`, and an optional sha256 `content_hash` of the source bytes). It is stored under the reserved metadata key `origin` (no schema change, engine-neutral on all six backends), is accepted on REST memory create, bulk create, and PATCH, and is returned as its own field in get, list, and search results. Malformed origins are refused with a clear 4xx at the edge and never silently dropped; a generic metadata write cannot shadow the reserved key with a differently shaped block. Because origin is part of metadata, it is already inside the signed audit payload: a test proves that tampering with a stored origin breaks chain verification when the audit chain is on. Covered by unit tests and a persistence contract suite that runs on every engine whose DSN is set.
- **Origin surfaces: MCP, versions, export/import, federation (V8-O01, part 2)** — the `origin` object now flows through every surface that moves memory data. MCP `create_memory`, `update_memory`, and `bulk_create_memories` accept an optional `origin` argument validated through the same shared helper as the REST surfaces; the generic `metadata` argument may not carry the reserved key. Version history (`GET /v1/memories/{id}/versions/{n}`) returns the snapshot's origin as its own field, and revert preserves origin through the new version row. MPF export emits origin as a first-class payload field for an explicit round trip. Federation replication re-validates origin on received metadata so a peer cannot push a malformed block under the reserved key on the receiving node. Covered by fake-based unit tests that run everywhere.
- **Design: optional signed agent identity (V8-O08)** — a design document (`docs/design/AGENT_IDENTITY.md`) specifying an optional third authentication mode next to API keys and OAuth: an enrolled agent holds an Ed25519 key pair and signs each request (method, path, body hash, timestamp, nonce); the server maps a verified signature to a principal and namespace. The design covers enrollment by a root principal, public-keys-only server storage, rotation and revocation with fail-closed behavior, replay protection via a bounded nonce store on all six engines through the persistence ABC, clock-skew window, ACL and audit-chain actor integration, MCP stdio and HTTP/SSE transports, error responses that leak nothing, migration and rollout (off by default, coexists with API keys), a threat model with explicit non-goals, a test plan, and a decomposition into implementation jobs with sizes. No product code ships with this document.
- **PINAKES compiled records on Db2** — the record layer now serves Db2 through a native `Db2CompiledRecordRepository` (same ABC as SQLite and PostgreSQL) delivered by `migrations_db2/0086_pinakes_compiled_records.sql` and wired into both Db2 backends with the `pinakes_records` capability. Db2 has no conflict clause, so the first-creation write is an `INSERT ... SELECT ... WHERE NOT EXISTS` on the row key and reads cap with `FETCH FIRST n ROWS ONLY`; timestamps bind naive UTC, and duplicate-key diagnostics map to the same lost-claim refusal as the other engines. The shared contract suite runs the Db2 arm wherever `MNEMOS_TEST_DB2_DSN` is set, with fake-cursor dialect checks that run everywhere.
- **PINAKES compiled records on Oracle** — the compiled-record layer (record header, claims, provenance and reverse index) is now served on Oracle through a new migration (0082) and the shared `CompiledRecordAdapter`. The Oracle backend advertises the `pinakes_records` capability, so compiler and read-path code can call `require_pinakes_records(backend)` without a 503. Contract tests run on Oracle whenever `MNEMOS_TEST_ORACLE` is set.
- **Resumable cross-request export snapshots (MPF v0.3)** — `POST /v1/export/snapshots` freezes one export (ordered memory ids, deletion-log ids and the per-page sidecar document) under a random snapshot id, and `GET /v1/export/snapshots/{id}/records` serves each page as an independent request from that frozen membership. Pages stay consistent no matter what is committed between requests: each record is emitted once with the snapshot-time sidecars, `wasInfluencedBy` provenance is scoped like the live 0.2/0.3 export path, and page 0 reports the full frozen `tombstone_count` so a capped `deletion_log` sidecar cannot hide tombstones. Cursors are opaque, bound to one snapshot, scope AND slice offset (a changed `limit` between requests never skips or duplicates records; foreign cursors are rejected), a snapshot opened with `include_secrets` is root-only to read as well, snapshots expire after `MNEMOS_EXPORT_SNAPSHOT_TTL_SECONDS` (default one hour) with a bounded retention sweep, and `mpf_version=0.1/0.2` behaviour is unchanged. Storage goes through a new `ExportSnapshotRepository` ABC backed by the existing `state` table on all six engines.
- **PINAKES typed edges** — knowledge-graph pages can now carry typed edges beyond `links_to`: `cites`, `supersedes` and `part_of`. Typed edges are produced from page metadata (a predicate-keyed list of target slugs) and are stored as ordinary KG triples, so backlinks for every edge type are derived at query time exactly as wikilink backlinks are — no inverse edge is ever stored. The `get_concept` and `trace_lineage` verbs accept an `edge_types` argument that widens or restricts the read; each requested predicate is walked in its own pass, every returned edge names the predicate it was read under, and a continuation cursor is bound to the edge-type window it was issued under. A new engine-neutral repository read, `fetch_kg_triples_for_page`, pages one endpoint's edges with a live-row total on all six shipped engines (sqlite, postgres, mysql, mariadb, oracle, db2) with per-dialect bind and pagination syntax; shared contract tests run on every engine whose DSN is configured, and fake-based dialect tests run everywhere.
- **KRONOS recall series on MySQL and MariaDB** — the bounded recall-series read that powers KRONOS anomaly detection and forecasting is now available on MySQL and MariaDB backends. Both engines implement the repository ABC with the same two-stage read (event log preferred, counter fallback) and report which stage served the data. The routes and MCP tools no longer return 503 on these engines.
- **KRONOS recall series on Oracle and Db2** — the bounded recall-series read now serves Oracle through a new `OracleKronosRepository` (per-recall event log with a per-memory counter fallback, named binds, `FETCH FIRST` caps, newest-first ordering) and Db2 through a `Db2KronosRepository` native `?`-bind spelling wired into both the compat and the native backend. Both engines advertise the `kronos_series` capability, so the KRONOS routes and MCP tools answer with a real series there instead of a reason-bearing error. With the Postgres, MySQL and MariaDB repositories already landed, all six shipped engines (sqlite, postgres, mysql, mariadb, oracle, db2) now serve the read. Covered by a live-engine contract suite that runs wherever a DSN is configured and fake-cursor unit tests that run everywhere.
- **Oracle gap-surface contract tests** — a new suite under `tests/persistence` covers the seven Oracle surfaces that exposed code without a test candidate (knowledge graph, compression, full-text search, state, ACL, NATS dispatch log, usage ledger). Scripted-cursor checks run on every engine with no server, and live arms run wherever the matching DSN env var is set. The parity matrix now shows a test candidate for each of those Oracle cells.
- **Oracle untested-surfaces contract tests** — a second suite under `tests/persistence/test_oracle_untested_surfaces_contract.py` covers the ten highest-risk Oracle surfaces that had no dedicated contract test: compression queue (enqueue/dequeue/mark_done/mark_failed/sweep/stats), webhooks (create/list/get/revoke subscriptions; claim/finalize deliveries), model registry (list_models/get_model/set_alias/resolve_alias/upsert_price/record_field_obs/merge_fields/export_snapshot/snapshot_digest/health), version repository (insert/fetch/list/export), branch repository (upsert/fetch/delete), memory content revision (fetch/set/clear embedding if revision), compression stats (gather_stats/fetch_compressed_variants_for_export), consultation audit (insert/get/list_window_entries/get_chain_stats), state namespace (list_namespace/delete_namespace), and federation peer lifecycle (create_peer/get_peer/update_peer/delete_peer/list_due_peers/record_sync_success/record_sync_error). Fake arms run everywhere; live arms skip when the DSN env var is unset.
- **PostgreSQL 19 idempotent memory writes** — `PostgresMemoryRepository.insert_memory` uses `ON CONFLICT (id) DO NOTHING` on every PostgreSQL version and classifies the outcome by its command tag: `INSERT 0 1` and one federation NATS upsert on a fresh insert, `INSERT 0 0` and no queueing on a conflict. A duplicate-id write is served by the insert statement itself, with no pre-check round trip, and the ABC status contract stays uniform across all server versions and all other engines. (The former PostgreSQL 19 `DO SELECT` + `xmin = txid_current()` branch was removed in the O04-FIX13c fix above: a rolled-back audit subtransaction left `txid_current()` unchanged and misreported every later insert as a skipped conflict.)
- **PostgreSQL idempotent memory writes** — `PostgresMemoryRepository.insert_memory` uses `INSERT ... ON CONFLICT (id) DO NOTHING` on every PostgreSQL version and classifies fresh-vs-conflict from the statement's command tag, so a duplicate-id write is served by the insert statement itself with no pre-check round trip. The command tag reports the insert count — `INSERT 0 1` on a fresh insert (one federation NATS upsert queued), `INSERT 0 0` on a conflict hit (no queueing) — so the ABC status contract stays uniform without reading the tuple header. An earlier PostgreSQL 19 path used `ON CONFLICT (id) DO SELECT ... RETURNING` and distinguished the two cases from the returned row's `xmin`/`xmax` header against `txid_current()`; that marker cannot be correct, because the transaction ids around the caller also belong to concurrent transactions (a row committed by a later-xid transaction read as fresh, dropping different content) and xid wraparound breaks the comparison. The command tag depends on no xid ordering and is correct at any savepoint depth. Behavior is unchanged on all other engines.

- **MORPHEUS lease queue on Oracle** — Oracle now serves the queued-execution contract (admission, claiming, heartbeat, release, lease verification, rollback guard). The implementation mirrors the SQLite semantics with Oracle-correct `FETCH FIRST 1 ROW ONLY FOR UPDATE SKIP LOCKED` claiming and `SYSTIMESTAMP` for database-clock liveness checks on the read-time fence. Admission no longer returns 503 on Oracle.
- **MORPHEUS lease-queue contract tests** — a shared suite under `tests/persistence/test_morpheus_lease_queue_contract.py` pins the queued-execution contract across the engines: the `supports_queue` capability flag is honest on all six (sqlite, oracle and db2 serve the queue — db2 through the inherited Oracle implementation behind the cursor translation — while postgres, mysql and mariadb refuse it with `MorpheusQueueUnavailable`), and the full lease lifecycle (claim, one-execution-at-a-time busy probe, heartbeat, release, execution fence, rollback guard, expired-lease-never-reclaimed) runs on SQLite always and on Oracle whenever its DSN env var is set.
- **Bounded log retention on every engine** — the retention worker now prunes `federation_sync_log`, `webhook_deliveries`, `nats_dispatch_log` and `oauth_mcp_tokens` on PostgreSQL, MySQL, MariaDB, Oracle and Db2, not just SQLite. Each engine deletes oldest-first in bounded batches with the same safety floors (terminal webhook attempts only, no live leases, superseded attempts only, unexpired tokens kept, and the replay horizon as a floor for both log tables). MariaDB reuses the MySQL statements and Db2 reuses the Oracle statements. Documented in `docs/RETENTION.md`; the backend parity matrix gains a `retention` row.
- **Search-after-write contract test** — a new contract suite (`tests/persistence/test_search_after_write_contract.py`) verifies that a freshly created memory is immediately findable by exact-token, fragment, and semantic queries on every shipped engine. The suite runs live arms wherever a DSN env var is set and fake-based unit tests everywhere. It also asserts that `embedding_status` never reports "ready" while no vector exists in the searchable location, closing the gap that allowed a live-server miss to go undetected. The deterministic fake vectors are built at each engine's configured embedding dimension (read from the repository's expected-width slot, the backend settings, the live embedding column, or `MNEMOS_EMBEDDING_DIM`, falling back to 8 when the engine is unconstrained), so engines provisioned at a different width — e.g. `MNEMOS_EMBEDDING_DIM=1024` on PostgreSQL, MySQL and MariaDB — no longer reject the test's inserts with a dimension mismatch. Oracle and Db2 now carry the expected-width slot on their memory repositories (mirrored from the backend settings at construction), so the live arms build their vectors at the provisioned width on every engine — the `ORA-51803` / `SQL0461N` dimension-mismatch failures on those two engines are gone. On MySQL Community Edition, which ships the `VECTOR` type but no distance function, the arm asserts the product's real contract: the semantic search degrades to the Python-side cosine fallback, still returns the just-created record with a finite vector rank, and the exact-token FTS query finds it.

### Fixed

- **Oracle and Db2 embedding column width probe** — Oracle 23ai reports `ALL_TAB_COLUMNS.DATA_TYPE` as the bare string `VECTOR` with no width, so the probe now reads the current owner's `MEMORIES` DDL through a single `DBMS_METADATA.GET_DDL` call per owned table row, materializes the returned CLOBs, and parses the `EMBEDDING` column declaration. The query is restricted with `SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')` and does not require privileges beyond the owner's own objects. The parser accepts fixed `VECTOR(N, element_type)` and `VECTOR(N)` forms, tolerates whitespace, and remains scoped to `EMBEDDING` so another vector column cannot supply its width. Db2 reports the width through `SYSCAT.COLUMNS.LENGTH` when `TYPENAME` is `VECTOR`; its probe selects both columns and is restricted by `TABSCHEMA = CURRENT SCHEMA`. Both probes return `None` when the width cannot be determined (unreadable DDL, missing row, flexible `VECTOR(*, ...)`, or non-VECTOR type), log a probe failure once, and avoid unbound-row errors. Unit tests cover owner-scoped SQL, async and sync CLOB materialization, Oracle DDL formatting, Db2 `LENGTH`, malformed rows, and query failures. The contract test fixture builds backends through `build_configured_persistence_backend` with monkeypatched settings, matching the search-after-write contract test. The Oracle probe aliases `all_tables` as `t`, not the bare word `table`: `TABLE` is an Oracle reserved word, the pre-fix alias made the statement fail to parse on every server (ORA-00903/ORA-00936 at the alias), and the swallowed error silently disabled the startup dimension guard — the exact state this entry claims to fix. A unit test pins the reserved-word form away. When the owner-scoped read finds no `MEMORIES` row — including a connection that reaches the table through a grant on another owner's object, which the `SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')` scope cannot see — the probe now logs one warning that the startup dimension guard is disabled — carrying the stable reason code `embedding_dim_unreadable:no_table` alongside the operator-facing explanation — so an operator can tell "guard disabled" from "guard passed". The dead catalog-shape helper `_check_catalog_embedding_dim` and the stale test that pinned it with the old `DATA_TYPE` row shape are removed, and the Db2 docstrings that still described the removed `TYPENAME` width parse now describe `TYPENAME = 'VECTOR'` with the width from `SYSCAT.COLUMNS.LENGTH`.
- **Baseline failures on fresh PostgreSQL** — the live-Postgres arms of the model registry contract, namespace isolation, webhooks, MORPHEUS queue and consolidation suites, the MCP OAuth restart suite, and the stdio SDK-compat test now pass against a bare database. Three product defects were fixed: the MORPHEUS consolidate UPDATE on PostgreSQL sent a literal `{fence_clause}` instead of the replica fence (missing f-string prefix), curated routing reads took no lock so a reader never waited for an open writer (reads now take `SHARE`, writers keep `EXCLUSIVE`), and the webhook item serializer only accepted repository records, not raw driver rows. The test fixtures now create the `mnemos` roles and provision pgvector inside an isolated throwaway schema (never a shared schema on the search path), wire the lifecycle/app backend state the routes read, and provision the minimal webhook schema instead of assuming a pre-migrated database. The stdio test no longer imports the 2.x-only runner module on the 1.x SDK, and its fake `run` matches the unbound call shape.
- **Webhook delivery contract tests** — a shared suite under `tests/persistence/test_webhook_delivery_contract.py` pins the delivery lifecycle (idempotent claim, bounded attempts, retry successor, terminal success, response-body audit, chain repair, batch-claim limit) on every engine whose DSN is set, with fake-based checks that run everywhere.
- **PINAKES compiled records on MySQL and MariaDB** — both engines now serve the compiled-record layer: numbered migration `0082_pinakes_compiled_records.sql` on each (MySQL uses native JSON columns, MariaDB uses LONGTEXT like the rest of its schema), the shared `CompiledRecordAdapter` with an `INSERT IGNORE` first-creation rendering for the MySQL family, and the `pinakes_records` capability advertised on both facades. The shared contract suite runs its full revision-fence, provenance, reverse-index and permission cases against live MySQL/MariaDB servers when their DSN variables are set, with fake-based dialect checks running everywhere.
- **PINAKES compiled records** — the record layer now has a storage contract (`CompiledRecordRepository`), a shared adapter serving SQLite and PostgreSQL, numbered migrations on both engines, and a contract suite covering the revision fence, provenance plus reverse index, and permission recomputation. A refused compile (bad confidence or state, a claim without text, a missing or duplicate source id) is validated before the first write statement, so the previously stored record is never left half-written; the stale-marking sweep deduplicates and chunks its source ids so a large batch stays under every engine's bind-parameter limit.
- **Living feature ledger** — `scripts/ledger.py` tracks one JSON fragment per change under `docs/ledger/entries/`, derives the merge commit and release from git, renders `docs/LEDGER.md`, and validates fragments in CI (`lint:ledger`). Seeded with the 40 MNEMOS 8 punch-list items from `docs/v8-status/V8-PUNCHLIST.json`.
- **MORPHEUS lease queue on MySQL and MariaDB** — the queued-execution contract (`POST /admin/morpheus/runs` admission, claiming, heartbeats, release, the execution fence and the rollback guard) is now served on the MySQL family, not only SQLite. Admission no longer answers 503 on MySQL 8+ and MariaDB 10.6+. The claim serialises its check-and-insert with a single `morpheus_claim_gate` row locked `FOR UPDATE` for the life of the claim transaction (the liveness read is not a lock on its own; without the gate two concurrent claimers could each take a different queued run and leave two live leases at once), takes its candidate with `FOR UPDATE SKIP LOCKED`, and gates the win on a conditional phase update, because InnoDB locking reads do not honor `LIMIT` under `SKIP LOCKED`. A candidate whose lease insert reports an unexpected lease row is excluded from the claimer's remaining passes, so a refused run cannot stall the loop on the row lock it already holds. Lease deadlines are written with a microsecond interval, so a fractional lease is not truncated to an already-expired deadline. The lease and gate tables ship in migration 0079 and the inline startup DDL on both engines, and the fence reads lock the lease row. PostgreSQL keeps its session-advisory-lock queue unchanged.
- **Bounded log retention on PostgreSQL** — the PostgreSQL webhook-retention delete compared the `superseded` flag against the integer `1`, but that column is a `BOOLEAN`, so the statement was refused at runtime. The comparison now reads `superseded = TRUE`, matching the rest of the PostgreSQL webhook path. The MySQL, MariaDB, Oracle and Db2 engines keep `superseded = 1`, where the column is numeric.

### Fixed

- **Audit-key lookup on Db2** — Db2's `HASH(id, 2)` returns the digest as a hex `VARCHAR`, not as bytes, so the audit-key statement sliced the raw digest and bound the key as bytes: neither side of the comparison matched the expression's type. The statement now takes the leading 32 hex characters (the key's own width in characters) and binds the key's upper-case hex form, so the comparison is character to character. The live-engine contract fixtures were rebuilt on the same pattern as the retention contract — each engine's own pool factory, one `?`-style statement per engine with per-engine placeholder conversion, deterministic ids, naive UTC instants on MySQL/MariaDB/Db2 — and every live arm deletes its own rows before and after each test, so reruns pass. Each arm also closes its pool through the backend exactly once, which is what the Oracle arm's "connection pool is not open" teardown error was.
- **MySQL export-snapshots property** — `MysqlBackend.export_snapshots` annotated its return with `ExportSnapshotRepository` without importing the name, so the module failed lint and the annotation was unresolvable. The import is added alongside the adapter it names.

### Fixed

- **Versions fence on every engine** — the snapshot-suppression fence (`set_suppress_version_snapshot`, `fetch_versioned_memory_ids`, `fetch_memory_head_checks`) is now real on MySQL, MariaDB, Oracle, and Db2. Suppression is tx-object scoped with savepoint restore on each engine (same contract as SQLite and Postgres `SET LOCAL`), `fetch_versioned_memory_ids` probes `memory_versions` instead of `memories`, and `fetch_memory_head_checks` joins `memory_branches` for the `main` head. The parity generator now resolves each ABC's operations against that ABC's own wired repository, so the versions row reports support where the code exists.
- Contract tests in `tests/persistence/test_versions_contract.py` cover the group on every engine whose DSN is set, plus recording-cursor SQL-shape tests that run everywhere.
- **Non-memory deletion fences** — KG triples, journal entries, state keys, entities and sessions now check the deletion request scope before writing, the same way memory writes already do. A write onto a principal and namespace with a request in progress is refused with 409, while other owners and namespaces keep working. The probe runs inside the write transaction on every backend (the transaction handle is passed to the fence), and object-level writes (KG triple PATCH, entity PATCH/link) are fenced by the TARGET row's scope, so root editing another tenant's mid-deletion row is refused too.
- **Replica read barrier** — new opt-in `ReplicaConsistencyRepository` (`commit_lsn` / `wait_for_commit`, off by default: a missing LSN waits for nothing). Postgres waits with `WAIT FOR LSN` on 19+ and a bounded `pg_last_wal_replay_lsn` poll before that; the other five engines return at once with no behavior change.
- **Memory ACL management on MySQL and MariaDB** — both backends now serve the per-principal grant/revoke/list surface (`MysqlAclRepository`, shared by `MariadbBackend`) with the `ACL_CAPABILITY` claim, so the ACL management routes work there the same way they already do on PostgreSQL, Oracle, and Db2. No new migration was needed: the `memory_acl` table already ships in `migrations_mysql/0073` and `migrations_mariadb/0073`, and startup also provisions the schema directly when opening a connection. SQLite stays out by design (single-user tier, routes answer 503 there).
- **Oracle lease clock frame** — the Oracle MORPHEUS lease queue now reads one clock everywhere: the lease expiry is computed in SQL from the database clock (normalized to UTC) and every liveness comparison — the claim busy probe, heartbeat, release, lease verification, and the rollback guard — reads that same UTC-normalized database timestamp at the check itself. No lease statement binds a worker-side instant, so a client clock that differs from the database clock can no longer make the busy probe and the liveness checks disagree and admit a second execution.
- **MORPHEUS lease queue on Db2** — the queued-execution methods (admission reads, claim, heartbeat, release, execution fence, rollback guard) are now implemented for Db2 on the same 0079 lease table the other engines use, with Db2 locking (`FOR UPDATE SKIP LOCKED DATA`) and the database clock on both sides of every lease comparison. Admission on Db2 no longer answers 503.
- **Db2 webhook subscription writes** — creating and revoking a webhook subscription on Db2 no longer fails on the first call. Both methods inherited from Oracle read a value back out of the write with an `INSERT`/`UPDATE .. RETURNING .. INTO` clause and `cursor.var(...)` OUT binds; Db2 has no `RETURNING` clause and `ibm_db_dbi` has no OUT binds, so the inherited code raised `AttributeError: '_Db2AsyncCursor' object has no attribute 'var'` against a live database. `Db2WebhookRepository` now overrides both: the subscription INSERT keeps the caller-supplied id and reads `created_at` back by that id in the same transaction, so the returned record carries the value the column default stored rather than the application clock, and revoke reports the fenced UPDATE's own row count, so a second revoke of an already-revoked subscription reports `False`. The chain-repair sweep is a single searched UPDATE with no correlation name on the target table, because Db2 LUW rejects an alias there; the "never steal an unexpired lease" guard and the one-execution-at-a-time rule are unchanged. Covered by fake-cursor unit tests that run everywhere and by the live Db2 arms that run when `MNEMOS_TEST_DB2` is set.
- **Db2 webhook contract test transaction** — the live Db2 arm of the webhook delivery contract suite opened a transaction with `conn.begin()`, a method the pooled Db2 connection does not have (a Db2 transaction starts with its first statement and ends at commit or rollback). The arm now wraps the pooled connection the same way the Db2 repository tests do.
- **Db2 NULL-key unique indexes** — Db2 treats NULL key parts as equal in a unique index, so a unique index over a nullable column allowed only one NULL row. Migration 0084 rebuilds `sessions.session_id` with `EXCLUDE NULL KEYS`; migration 0085 rebuilds `uniq_consultation_memory` on an expression so several `consultation_memory_refs` rows with a NULL `memory_id` coexist (`EXCLUDE NULL KEYS` does not help a composite index whose other column is NOT NULL). Deleting two memories that one consultation referenced no longer fails. A sweep of the live Db2 catalog found no other unique index over a nullable column.
### Fixed

- **Oracle to Postgres copy validates before cutover** — the copier now checks every foreign key on the copied tables for orphan rows (equal row counts never proved FK validity; `NULL` keys are not orphans), and a staged mode (`--staging-suffix` plus `--cutover`) copies into staging tables, validates there, and swaps them into the live tables in one transaction only after clean validation. A bad run exits nonzero, reports `FK_VIOLATION`/`no_cutover`, and leaves the live tables untouched.

### Fixed

- **Oracle MORPHEUS lease claim serialization** — the claim sequence (table lock, busy probe, candidate select, lease insert, phase flip, orphan-lease delete) runs under the `LOCK TABLE morpheus_run_leases IN EXCLUSIVE MODE` lock issued on the transaction's connection. The busy-probe cursor is closed immediately after the liveness check; a fresh cursor is opened per claim-loop pass and closed in its own `finally`. The table lock persists for the transaction lifetime regardless of cursor close, so the whole claim remains serialized. The lease liveness predicates (`verify_execution_lease`, `rollback_blocked_by_lease`) normalise the database clock with `CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)` so the comparison against the naive-UTC `expires_at` column stays correct even if the pool session callback's `ALTER SESSION SET TIME_ZONE = '+00:00'` pin fails to apply.

### Changed

- **Audit-key lookup on every engine** — resolving the memory behind an audit entry now asks the database for the matching row instead of reading through the caller's visible memories page by page. Each engine uses its own SHA-256 function (PostgreSQL `sha256()`, Oracle `STANDARD_HASH`, MySQL/MariaDB `SHA2`, Db2 `HASH(id, 2)`) with the key passed as a parameter and the returned id re-checked in Python; SQLite, which has no SHA-256 in SQL, keeps the key in an indexed `audit_key` column maintained when the row is written (new migration `0083_memory_audit_key`), so its lookup is a bound comparison too. All six engines honour the caller's visibility and the archived flag the same way.
- **KRONOS recall series on PostgreSQL** — PostgreSQL now serves the KRONOS recall-series routes and MCP tools through the repository ABC (`PostgresKronosRepository`), advertising the `kronos_series` capability exactly like SQLite. The legacy pool-based path (`mnemos/domain/kronos/legacy.py`) and its route/tool branches are removed; every served engine reads one bounded, namespace-scoped series and buckets it in Python, so identical rows produce identical results. Contract tests run on a real PostgreSQL server when `MNEMOS_TEST_POSTGRES_DSN` is set; fake-based unit tests run everywhere.
- **Db2 webhook delivery lifecycle migration** — Db2 now ships migration `0083_webhook_repository.sql`, which evolves the legacy `0001` webhook tables (keyed on `state` / `attempt_count`) into the lease-aware delivery shape the `Db2WebhookRepository` reads and writes (lease token and expiry, writer revision, status timestamps, supersede flag, scheduled and delivered times, response status and body, error text, payload hash, attempt number), mirroring Oracle migration 0066 and MySQL migration 0040. The migration backfills existing rows without touching populated columns, repairs duplicate live and succeeded rows before installing the uniqueness indexes, and is safe to replay. The Db2 webhook repository and contract tests now build their schema from the real migrations instead of a private DDL copy, and a regression test proves the migration applies to a fresh database and replays cleanly.
- **Db2 model registry** — IBM Db2 now implements the full `ModelRegistryRepository` contract (band-aware prices, per-field observations with provenance, one-hop aliases with lookalike rejection, append-only versioned curated routing, sync-log counters, health snapshots and a deterministic export/digest), replacing the named non-support placeholder. The Db2 SQL is native (positional `?` binds, `CURRENT TIMESTAMP`, `FETCH FIRST 1 ROW ONLY`, `MERGE` replaces, `SYSIBM.SYSDUMMY1`), so it runs on both the compat and native Db2 cursors; the `model_registry_field_obs.field` column is quoted because it is a Db2 reserved word. `MNEMOS_PHASE2_BACKENDS` is now empty — every shipped engine (sqlite, postgres, mysql, mariadb, oracle, db2) implements the contract. The contract suite gains a `db2` arm that runs when `MNEMOS_TEST_DB2_DSN` is set; the stub suite (`tests/persistence/test_model_registry_db2.py`) runs everywhere without `ibm_db`. `model_registry_unsupported.py` keeps only the base placeholder class. The backend parity matrix is regenerated.

- **Refresh** — `hv/lc-sast-hardening-20261127-r1` merged onto `master` (2d878fa7). The branch was reviewed and approved but was no longer a fast-forward of `master`. `master` now carries the equivalent hardening — including the stricter installer symlink containment (targets resolving outside the base are rejected) and benign `..` normalisation in charon bundle paths — so the merge converged on `master`'s code and only this entry remains.

- **Refresh** — `hv/lc-sast-hardening-20261127` rebased onto `master` (8379733e). The branch was reviewed and approved but was stacked on unmerged work, so it could not merge as it stood. The rebase replays the branch's own commits onto `master`; `master` already carries the equivalent hardening (SQL identifier allow-list, installer and bundle path bounds, download verification, workflow action pins, sequence-name binding), so the replay converged on `master`'s code and only this entry remains.

- **Pool plumbing location** — the asyncpg pool wrapper (acquire-timeout proxy, the acquire/retry/transaction helpers, and the infrastructure-error predicate) now lives in `mnemos/persistence/pool.py`, the layer that owns pool access. `mnemos.core.pool` still resolves every public name to the same objects. The change is mechanical: no behaviour, timeout, retry or shutdown semantics changed, and no retries were added to writes.
- **Refresh** — `hv/lc-sast-hardening-20261127` merged onto `mnemos-sec-base-20261127` (25084a37). The branch was reviewed and approved but was no longer a fast-forward of the base; the refresh applies the base's newer code on top of the branch's SAST hardening changes (SQL identifier allow-list, installer/bundle path bounds, download verification, workflow action pins, sequence-name binding, explicit base images, and charon bundle-path escape hardening) with no conflicts.

- **Refresh** — `hv/lc-sast-hardening-20261127` rebased onto `master` (f822bace). The branch's own commits (25084a37..73b81439) are replayed onto `master`; `master` already carries the equivalent hardening (SQL identifier allow-list, installer and bundle path bounds and symlink containment, download verification, workflow action pins, sequence-name binding, outbound-policy guard), so the replay converged on `master`'s code and only this entry remains.
- **Hive job tools over MCP (opt-in)** — `hive_job_list`, `hive_job_get` and `hive_job_create` let an authenticated MCP client list, read and submit jobs on a GRAEAE Hive bus. They are off unless `MNEMOS_MCP_HIVE_TOOLS=1` and `MNEMOS_HIVE_URL` are set, use the same MCP authentication as every other tool, and submission requires the root role, an allowed repo and kind, and both branches; the server caps priority and description size and appends the standard job rules.

## 7.3.4 — 2026-11-30

### Fixed

- **Federation journal on MariaDB** — startup provisioning no longer creates the first-pass update trigger with a reference to a column that MariaDB nodes do not have, which MariaDB 12.3 rejects when the trigger is created. 7.3.3 carried that regression for MariaDB nodes; PostgreSQL, Oracle, SQLite and MySQL nodes were not affected. A test now checks every statement issued for a dedicated-embeddings node.

## 7.3.3 — 2026-11-30

### Fixed

- **Federation journal on MariaDB** — nodes that keep vectors in the `memory_embeddings` table now get the final journal trigger shape from both the startup provisioning path and migration 0074. The update trigger no longer references a column MariaDB does not have, the `event_kind` column and index are created before the triggers that use them, and explicit vector writes are journaled by triggers on `memory_embeddings`. Provisioning is safe to repeat.

## 7.3.2 — 2026-11-28

### Fixed

- **Write provenance** — the API key id is normalised to text before it is stamped, so writes made with a database-backed API key no longer fail when the backend returns the id as a native UUID.

## 7.3.1 — 2026-11-27

### Changed

- **Image** — refreshed the bundled rclone (1.76.0) and cloudflared (2026.11.2) tool binaries; no application changes.

## 7.3.0 — 2026-11-26

### Added

- **PostgreSQL hot standby** — replica mode detects recovery, serves reads, suppresses startup writes and returns a structured 503 for mutations. Operators can select `MNEMOS_REPLICA_MODE=auto|on|off`.
- **Monitoring** — the read-only `monitor` role can read `GET /stats` and `GET /v1/federation/status`.
- **Memory history** — repository-backed REST list, get and diff reads use snapshot visibility across backend families. MCP adds `list_memory_versions` and `get_memory_version`. Non-Postgres stores record version snapshots on value changes.
- **Model registry** — PostgreSQL persists banded prices, benchmark provenance, field observations, versioned curated routing and health summaries. Concurrent routing replacements allocate distinct versions.
- **Federation repair** — operators can inspect fenced, damaged replicas through the API or CLI on all six backends. Dry-run is the default. Apply releases same-peer consolidation references before deletion and resets the affected sync state for replay.
- **Portability** — CHARON streams MIF exports with keyset paging and spooled indexes. STYX validates identities using a disk-backed spool and reports spool failures. Progress includes the final batch.

### Fixed

- **Embedding and search** — editing memory content refreshes its embedding and clears the old vector when embedding fails. Embedder and reranker each admit one recovery probe under concurrent load.
- **Federation configuration** — explicitly clearing a nullable peer filter takes effect while required settings retain their values.
- **PostgreSQL export** — timestamp filters bind as datetimes.
- **Sessions** — context attaches to the actual system message. Session operations select the active backend's session store.
- **MCP sessions** — an open streamable GET no longer keeps an idle MCP session alive, so abandoned client streams expire after the idle window instead of filling the per-principal session cap.
- **KRONOS** — hourly forecasts use completed hours.
- **Document import** — conversions wait asynchronously for capacity, use separate converters and release capacity on cancellation.
- **API keys** — last-used updates coalesce into one active flush and recover after a cancelled update.
- **Audit** — the service-profile worker switch controls sealer startup and shutdown. Startup handles an unavailable signing key or chain and reports disabled sealing.
- **Repository queries** — consultation selection uses the owner bind consistently and accepts the Db2 read-only query hint. Model alias validation trims surrounding whitespace.

### Hardening

- **Federation** — outbound responses stream under `FEDERATION_MAX_RESPONSE_BYTES` (64 MiB by default). Oversize reads record a transient failure and retry on the next tick. Peer HTTP status handling is preserved.
- **Visibility and redaction** — version reads apply namespace exclusions and principal ACLs. Missing namespace context receives a consistent access decision. Classification version 3 redacts full private-key spans, including reads with older stored classification metadata.
- **Operations and persistence** — validate work directories, staging ownership, session and repository inputs, and bound resource use in maintenance, export and backup paths. Installer environment-file creation sets permissions before writing configuration.

### Migrations and changed behaviour

- **Registry and ACL schema** — the two dialect-specific 0073 changes are listed below. Unobserved prices become NULL, and a recorded zero remains a free price. Multiple aliases can identify the same target.
- **Import events** — document-import webhook delivery requires a classified namespace. Clients should use the namespace returned by classification.
- **Standby clients** — direct writes to the primary. Clients using bounded peer reads or the monitor role should handle the retry and access semantics above. No public endpoint removal identified in the endpoint diff.

## 7.2.1 — 2026-11-22

- Added the read-only `monitor` role for `GET /stats` and `GET /v1/federation/status`.

- **Federation (security)** — an outbound peer response is now read as a STREAM under a byte cap (`FEDERATION_MAX_RESPONSE_BYTES`, default 64 MiB) instead of being buffered whole by `r.json()`. Every caller keeps its old failure contract: a non-2xx peer answer is still an `httpx.HTTPStatusError` carrying that status (the bounded read hands back the status, not a response object that is already closed), a 401/403/404 keeps its meaning, and a 2xx that is not JSON is a peer defect rather than a decode crash in the reconcile. The cap applies to every peer call on the sync tick: the feed pull, the by-id pull, the schema preflight, the embedder-fingerprint exchange, the anti-entropy digest and the parity redispatch. A declared `content-length` over the cap is refused before a byte of the body is read. A peer that answers with more than the cap is a transient sync failure: nothing is applied, the peer's `last_error` names the peer and the byte count, and the pull retries on the next tick. The inbound side already had a bound (`MAX_BODY_BYTES`, a chunked-aware ASGI limiter); this is its outbound counterpart. Without it a registered peer (or anything that could answer on its URL after the DNS pin) could return a multi-GB body and take the worker — which also serves the API in the default profile — down.

## 7.2.0 — 2026-11-12

A minor release on the 7.x line: one additive database migration (0072, applied automatically at startup, nothing
dropped or rewritten), security fixes, and stricter secret detection. Peers on 7.1 keep federating with 7.2 nodes:
same-major peers sync without the same-minor migrations-fingerprint check.

- **Federation journal** — migration 0072 adds `event_kind` to journal rows (one nullable column with a default, one index, replaced trigger functions, additive on all five dialect families) and makes a content change absorb any pending metadata-only rows for its memory. *Correction after release:* the first version of this entry said 0072 stopped recall bookkeeping (`recall_count`, `last_recalled_at`) from appending journal events and quoted about 75 events per live memory. That was already true from migration 0068 (7.1.0): on a copy of the production database a recall bump adds no journal row under either 0068 or 0072, and a content edit adds the same rows under both. The 75-events figure was measured before 0068.
- **Federation** — a replica this node soft-deleted locally is skipped without advancing the receive fence, so a later restore replays normally (MN-35). The native feed serializer applies the same vault filtering and redaction as the row path. MN-25: the concurrent-sync trigger contract is pinned. `POST /v1/federation/peers/{id}/sync` blocks on the per-peer sync lock when another pass for the peer is in flight and returns the result of its own pass — it is never a 409 (`FederationSyncInProgress` is not part of the contract; the only 409s from the trigger route remain schema-compatibility and unverifiable-schema aborts). Regression test: `tests/test_federation_sync_trigger_blocks_20261110.py`.
- **Audit** — `/v1/audit/proof` is gated on read visibility of the memory, closing a cross-tenant existence oracle (CF-22).
- **Deletion fence** — the CF-09 deletion fence runs on every bulk, ingest and portability import write path, so a deleted memory cannot come back through an import (MN-05).
- **Document import** — the `memory.created` webhook redacts vaulted chunk content (MN-02), and an import fails closed when the post-classification namespace is missing instead of falling back to the caller's namespace.
- **Secret detection** — new detectors for Stripe keys, bearer JWTs, AWS access-key pairs and AWS secret keys, and credentials wrapped across a space or line break. A wrapped token is only reported when a credential prefix or keyword anchors it; 40-hex git SHAs, UUIDs, paths, identifiers and ordinary words are not treated as secrets.
- **Rate limiting** — with `RATE_LIMIT_TRUST_PROXY=true` the client is the right-most `X-Forwarded-For` entry written by our own proxies (`RATE_LIMIT_TRUSTED_PROXY_HOPS`, default 1), not the client-chosen left-most entry (CF-23). The default `RATE_LIMIT_TRUST_PROXY=false` is unaffected.
- **NATS** — namespace subject tokens are collision-free (MN-17): `.` still renders as `_`, and every other character outside `[A-Za-z0-9-]`, including `_` itself, is percent-encoded (`a_b` becomes `a%5Fb`).
- **Webhooks** — delivery dedup correlates on `delivery_id`; raw-string and falsy memory ids are handled.
- **Tunnels** — a start request that would conflict returns 409 before a tunnel credential is minted.
- **Oracle and SQLite** — Oracle duplicate-id aggregation uses `JSON_ARRAYAGG ... RETURNING CLOB`; SQLite maps the webhook subscription description.
- **Search cache cleanup** — the dead `SCAN MATCH "mnemos:search:*"` invalidation sweeps and the `_get_cache_key` / `_vis_epoch_current` helpers they existed to serve are removed. The per-user search cache never existed in the runtime (`_lc._cache` is hard-wired to `None` with no Redis, and the search handler stopped reading a cache), so every sweep matched keys of a cache that was never written. The four remaining routes keep their `/stats`-entry invalidation, and the ACL grant/revoke path keeps its visibility-epoch bump — which the MCP principal-context cache (role/namespace authorization inputs) subscribes to — and now always runs it instead of early-returning when no cache is configured. The "Cache coherency" section of `docs/MULTIUSER_ACL_DESIGN.md` is updated to match.
- **Tools** — an Oracle to PostgreSQL copy tool and runbook (`scripts/oracle_to_postgres_copy.py`, `docs/MIGRATING-ORACLE-TO-POSTGRES.md`), an ownership-reassignment script, and a hardened `scripts/backfill_embeddings_http.py`. The installer falls back to `lsb_release` for an unmapped distro, and the compose postgres-upgrade list includes every mounted migration.
- **Docs** — operator version pins and container-image tags track 7.2.0.

Upgrade note: take a database backup first. Each node replays its own migration set on start, so a node still running 7.1 restores its pre-0072 journal triggers when it restarts: roll every node that shares a database together. Rolling back to 7.1.1 is supported; it runs on the migrated schema and restores its own triggers. NATS subscribers that match an exact namespace token containing `_` or other characters outside `[A-Za-z0-9-]` must use the encoded form.

## 7.1.1 — 2026-11-08

- **Oracle** — the federation replica-health write (`record_sync_lag`) bound a variable named `:rows`, a reserved word, so every peer pull on an Oracle primary failed with ORA-01745 after the sync (HTTP 500 on `/v1/federation/peers/<id>/sync`, peer status never refreshed). The bind names are renamed (`:rows_n`, `:lag_s`, `:emb_status`, and `:owner_uid` in the scoped audit-log read) and a test now rejects any reserved-word bind name in the Oracle backend.
- **Docs** — the operator-facing version pins and container-image tags were re-pinned from 7.1.0 to 7.1.1 after the tag (documentation only).

## 7.1.0 — 2026-11-08

A minor release on the v7.0 line: about 1,800 commits since 7.0.5 (core c2dd6bfa, 2026-09-27), roughly 17,000 lines of product code,
42 new modules and five database migrations (0067 to 0071, applied automatically at startup, no destructive changes).

- **Federation** — replica health provisioning and reporting, sync counters, a narrowed journal trigger, skipped-deleted accounting,
  digest-folded ids, and a peer sync interval that is validated against the database floor.
- **API** — new memory-mutation and read-policy layers, a shared error model, route policy moved into core, and stricter request validation.
- **Persistence** — SQLite, PostgreSQL, MySQL/MariaDB, Oracle and Db2 backends hardened for parity (exact content-hash dedup, NULL-namespace
  matching, LISTAGG overflow fallback, a metadata equality index, memory index hygiene).
- **Provenance** — server-side provenance stamping and a classified metadata channel; import conflicts compare caller metadata only.
- **Webhooks** — secrets and the stored namespace are redacted from `memory.created` payloads; dispatch, lease and finalize paths tightened.
- **Embeddings** — an embedding contract and a runtime embedder with an automatic remote fallback endpoint.
- **MCP over HTTP** — bearer authentication is an environment toggle (`MNEMOS_MCP_AUTH_ENABLED`, defaulting to the REST auth setting).
- **Tests and docs** — large characterisation suites for the API, domain and persistence layers; the documentation version pins track 7.1.0.

Upgrade note: take a database backup first. Migrations 0067 to 0071 run on first start; Oracle and Db2 receive parity files.

## Pre-release history

- ✅ **Webhook subscriptions** — outbound notifications on memory write, consultation completion. HMAC-signed delivery, retry with exponential backoff.
- ✅ **OAuth/OIDC authentication** — browser-based login via Google, GitHub, Azure AD, or custom OIDC providers. Coexists with existing API-key auth.
- ✅ **Cross-instance memory federation** — pull-based peer sync with Bearer-authenticated peers. Federated memories stored locally with `federation_source` metadata, `fed:{peer}:{remote_id}` id prefix, and a background worker that respects per-peer sync intervals.
- ✅ **Plugin `CompressionEngine` ABC** — open extension point; operators register additional engines alongside the built-ins (APOLLO + ARTEMIS).
- ✅ **Competitive-selection compression contest** — every eligible engine runs per memory; highest composite_score wins; every loser recorded with its reject_reason. Scoring profile is operator-configurable (`balanced` | `quality_first` | `speed_first` | `custom`).
- ✅ **Persisted audit log** — three new tables (`memory_compression_queue`, `memory_compression_candidates`, `memory_compressed_variants`) with full history queryable via `GET /v1/memories/{id}/compression-manifests`.
- ✅ **GPU circuit breaker** — per-endpoint three-state breaker (CLOSED → OPEN → HALF_OPEN → CLOSED); gpu_required engines fast-fail during outages instead of piling requests onto a dead endpoint.
- ✅ **Admin enqueue endpoints** — `POST /admin/compression/enqueue` (specific memory IDs) and `POST /admin/compression/enqueue-all` (bulk with filters) for operators to drive the contest from the API layer.
- ✅ **Optional too-short content gate** — `MNEMOS_CONTEST_MIN_CONTENT_LENGTH` skips memories below a threshold before spending GPU time on content that can't be meaningfully compressed.
- ✅ **v2 versioning trigger bytea fix** — the `mnemos_version_snapshot()` trigger no longer crashes on memories containing backslash sequences (common in code, paths, regex, logs).
- ✅ **CHARON federation schema preflight** — peers exchange schema signatures before sync and return 409 on incompatible strict-mode pairings.
- ✅ **Dev↔prod MPF restore drill** — `docs/RESTORE-DRILL.md` is validated on a primary-to-staging restore path.
- ✅ **Slice 1: audit quick wins** (`a62a099`) — session history returns the most recent messages first with deterministic system-row pinning, and project URLs now point at `mnemos-os/mnemos`.
- ✅ **Slice 2: memory-read tenancy + DAG integrity** (`d42c475`) — shared memory read visibility, per-snapshot history visibility, same-memory DAG guards, race-safe branch creation, `MN001` to HTTP 409 reconciliation guidance, and a compose `postgres-upgrade` service for existing volumes.
- ✅ **Webhook retry state machine + leases + outbox discipline** — persisted leases, one-success-per-chain guards, repair worker separation, bulk-create parity, and terminal success trigger.
- ✅ **MCP unified registry** — stdio and HTTP/SSE expose the same 23 tools from `mnemos/mcp/tools/`, including CRUD, KG, DAG, bulk create, stats, deletion-request management, model recommendation, KRONOS observability, and the PANTHEON model facade.
- ✅ **Faithful OpenAI-compatible gateway** — propagated generation controls, OpenAI-format SSE, registry-honest model discovery, and explicit 400/404 responses when the selected provider cannot honor a requested feature.
- ✅ **Namespace-uniform tenancy** — state, journal, entities, sessions, consultations, webhooks, and memory read/history paths use the owner+namespace discipline.
- ✅ **PostgreSQL streaming-replication doctrine** — single-site HA uses Postgres primary/standby replication; MNEMOS federation is for remote or curated data flows.
- ✅ **Compression cleanup** — live compression is APOLLO + ARTEMIS through the contest worker; retired compatibility shims and vestigial session compression columns are gone.
- ✅ **GDPR right-to-be-forgotten** — deletion-request lifecycle (`requested → confirmed → soft_deleted → restored | hard_deleted | cancelled`) plus soft-delete worker (Phase B) and hard-delete worker (Phase C). 30-day restore window; trigger-suppressed hard delete preserves the audit chain.
- ✅ **MORPHEUS slices 3 + 4** — CONSOLIDATE phase merges near-duplicate clusters into a canonical with read-only pointers (`permission_mode=0o400`, `consolidated_into`); EXTRACT phase mines latent KG triples from prose `verbatim_content`. Both phases opt-in, namespace-scoped, rollbackable via `morpheus_run_id`.
- ✅ **PERSEPHONE archival subsystem** — cold-set rotation moves rarely-recalled memories into a zstd-compressed `memory_archive` table with stub-pointer in `memories`. Restore on demand. Federation-aware (peers see archive marker via the version trigger).
- ✅ **PANTHEON + IRIS unified LLM facade** — OpenAI-compat `/pantheon/v1/{models,chat/completions,embeddings,route/explain}`. Auto-populated catalog from GRAEAE muses; alias prefix resolver (`auto:reasoning`, `auto:cheap`, `auto:fast`, `consensus:<task>`); per-(user,session) caps on `consultation_only` tier; rolling-window adaptive routing. IRIS exposes `pantheon_list_models` + `pantheon_route_explain` MCP tools.
- ✅ **KRONOS v0.1** — recall-pattern anomaly detection (z-score over `recall_count` history), namespace drift detection, recall-load forecasting (EWMA), PERSEPHONE eligibility forecast. CPU-only via numpy; Tesseract GPU integration deferred to v5.1.
- ✅ **DAG wiring for compression derivations** — every successful compression contest persists a child row in `memory_versions` parented to the source memory's `branch='main'` HEAD on `branch='distilled'` or `branch='narrated'`; `change_type='compress'` extends the CHECK constraint; commit hash is content-derived.
- ✅ **NATS substrate v0.2** — bounded next slice. PANTHEON routing-log → `mnemos.pantheon.routing` opt-in publish; `pantheon_routing_audit` table fed by an optional consumer worker.
- ✅ **MCP §6.4 cross-tenant security gates** — uniform error-shape normalization across all 23 tools, parameter-shape audit log (no raw values), per-tool rate buckets, role + namespace validation in the dispatcher, root-bypass logged as warning, generic error messages from `_safe_path_*` helpers (no value echo).
- ✅ **Document-import retry-safety** — content-derived `import_chunk_key` prevents duplicate chunk insertion on retry; ON CONFLICT (key) DO UPDATE returns canonical row id.
- ✅ **Connector smoke gallery** — end-to-end smoke per surface (Claude Code, Cursor, Codex CLI, Continue, Cline, Claude Desktop, ChatGPT) with mechanically-validated JSON snippets.
- ✅ **Rust hot-path accelerator (mnemos_hot v0.2)** — Rust implementations of cosine, top_k, batch cosine, embedding parse, embedding L2-normalize, composite search re-rank, deterministic judge scoring, and SHA-256 batch hashing. All wired with MNEMOS_HOT_RS_ENABLED=1 opt-in plus identical Python fallback.
- ✅ **Coherent package layout** — production code now lives under `mnemos/` with `api/routes`, `core`, `db`, `domain`, `persistence`, `mcp`, `webhooks`, `workers`, `hooks`, `installer`, `tools`, and `cli` subpackages.
- ✅ **Persistence abstraction** — `PersistenceBackend` owns the contract; `PostgresBackend` uses asyncpg + pgvector + RLS + LISTEN/NOTIFY, and `SqliteBackend` uses aiosqlite + sqlite-vec + FTS5 + JSON1 + WAL.
- ✅ **Deployment profiles** — `server`, `edge`, and `dev` select safe defaults through `MNEMOS_PROFILE` or `mnemos serve --profile`.
- ✅ **Multi-worker support** — Redis-backed circuit breaker, rate limiter, and concurrency limiter coordinate API workers; in-process fallback remains for single-worker dev and edge installs.
- ✅ **Single-binary distribution** — PyInstaller artifacts for linux-x86_64, linux-aarch64, and macos-aarch64 bundle sqlite-vec and the migration chain.
- ✅ **Unified CLI** — `mnemos serve / install / worker / export / import / consult / health / version` replaces the old top-level Python entry points.
- ✅ **Architectural enforcement** — seven import-linter contracts keep API, domain, db, core, persistence, MCP, and webhook boundaries honest in CI.
- ✅ **GRAEAE mode validation** — routing modes plus `single`, `debate`, and `majority` are modeled as a `Literal`; unknown modes 422 instead of falling through.
- `bulk_create_memories` now runs through the backend transaction and webhook outbox surface, so it works on SQLite-backed edge profiles as well as Postgres-backed server profiles.
- The SQLite-backed `edge` profile intentionally exposes a narrower HTTP API: sessions, entities, state, and MORPHEUS telemetry routes return 503 because those surfaces still depend on server-profile Postgres SQL.
- MORPHEUS run and cluster endpoints are operator-only telemetry. They require root credentials because responses can include namespaces, configs, errors, and memory IDs across tenants.
- v5.0 still does not ship the separate web frontend, mobile clients, or hosted MNEMOS Cloud; those remain roadmap items.
- Load testing exposed long-tail latency under sustained 50-concurrent writes (p99 ~33s). Search and read paths held up well (search p99 ~300ms; reads p50 ~120ms). Tuning the worker / pool budget is a v5.1 target.
- PANTHEON v0.2 caps live in an in-process bucket; horizontal scaling needs a Redis-backed cap store (deferred to v5.1+).
- Web UX in the separate `mnemos-web` frontend repo
- Mobile clients: Android Termux hardening first, iOS native later
- Hosted MNEMOS Cloud and foundation-tier OSS standardization work (MCP-MD via LF AI & Data) in the v5.x+ frame
- Hatchet workflow-engine integration alongside the NATS substrate (deferred from v5.0)
- KRONOS Tesseract GPU integration (deferred from v5.0)

## [Unreleased]

Landed on `master` after the v7.0.0 tag, so **not present in the published
`7.0.0` image or wheel**.

### Added

- **Signed agent identity: the crypto core lands (first slice of V8-O08).**
  New `mnemos/agent_identity/` module builds the canonical bytes an enrolled
  agent signs for each request — method, path, query string, body hash,
  timestamp, nonce, agent id and audience, under a version marker — and signs
  or verifies them with Ed25519, using the same crypto library the audit chain
  already uses. The query string and the audience are part of what gets signed,
  so reordering query parameters or reusing a signature on another deployment
  does not verify. This slice is the crypto helpers and their unit tests only:
  no storage, no routes, no schema, and nothing is wired into authentication
  yet, so a deployment behaves exactly as before until later slices land.
  See `docs/design/AGENT_IDENTITY.md`.

- **Signed agent identity: canonical forms, bounds and fail-closed input handling.**
  The crypto helpers now canonicalize query strings one-to-one: reserved
  characters inside parameter names and values are always percent-encoded, so
  distinct `(name, value)` pairs never map to the same canonical string. Query
  parsing decodes UTF-8 strictly and distinguishes bare parameters from
  empty-valued ones on the decoded form. All text field validators reject
  strings that do not encode to UTF-8 (lone surrogates, C1 controls), and
  `verify_request` returns `False` (never raises) for hostile `SignedRequest`
  fields. Public key loading and verification reject small-order and
  non-canonical Ed25519 points. `validate_nonce` and `decode_public_key` accept
  exactly one canonical text form and return the canonical value. Documented
  maximum lengths are enforced for query, path, audience and parameter count.
  Audience and method/path validation match the verifier's normalization
  strictly (rejecting all Cc characters, including C1 controls, NUL and newline
  in method and path). Covered by expanded tests that reproduce each defect
  before fixing it.

- **Signed agent identity: the SQLite and PostgreSQL storage lands.**
  New migration `0084_agent_identities` creates the three tables behind
  enrolled agents — the current generation per agent, the retained
  superseded generations, and the replay-nonce rows — on both engines, with
  every instant stored as fixed-width UTC text so text comparison is instant
  comparison. New repositories implement the agent-identity contract on
  SQLite and PostgreSQL (exposed as `backend.agent_identities`): enrollment
  with a per-principal cap, key rotation with a version fence and bounded
  retained history, revocation with scheduled-revocation carry, and the
  replay gate with a per-agent nonce budget and a store-wide ceiling.
  Duplicate enrollment, double rotation and duplicate nonce claims are
  decided by the databases' own unique indexes and fenced updates, so
  racing callers produce exactly one winner. The portable contract suite
  now runs against both engines with the same cases, including real-thread
  races. MySQL, Oracle and Db2 follow in later slices.

- **Signed agent identity: the MySQL and MariaDB storage lands.**
  New migrations `migrations_mysql/0084_agent_identities` and
  `migrations_mariadb/0084_agent_identities` create the same three tables
  on both engines, with every instant stored as fixed-width UTC text and the
  matched identifier columns declared with explicit binary collations, so a
  case-insensitive match never folds two distinct principals into one row.
  A new repository implements the agent-identity contract for the MySQL
  family (exposed as `backend.agent_identities` on both facades). The
  first-creation writes (identity row, replay nonce) are plain `INSERT`
  statements whose duplicate-key error is the decision, so first use versus
  replay is settled atomically by the primary key; no decision reads an
  affected-row count. The cap-checked critical sections (enroll, rotate,
  revoke, nonce recording) take named session locks (`GET_LOCK`) that are
  released before the pooled connection goes back, and enroll takes a second
  store-wide lock after the principal lock so the store ceiling holds across
  principals. Deadlock, lock-wait-timeout and snapshot-conflict errors are
  classified with the project's existing fatal-error reading so the original
  error surfaces untouched. The shared core gains the same rotate and
  store-wide fences for the other engines. The contract suite runs a MySQL
  and a MariaDB arm over private databases that are dropped on every exit
  path, a live pool suite exercises the production call scope, and
  thread-race cases cover the store ceiling, the nonce ceiling and budget, and
  the per-principal cap. Oracle and Db2 follow in later slices.

- **`MNEMOS_MCP_AUTH_ENABLED`: MCP HTTP/SSE bearer auth is an environment
  toggle.** Unset, it follows REST auth (`MNEMOS_AUTH_ENABLED`, else the
  profile: `server` on, `edge`/`personal`/`dev` off). Off, the server starts
  with no token, ignores any `Authorization` header and serves every caller as
  the legacy single-token identity, logging one WARNING. On, behaviour is
  unchanged. **Upgrade note:** edge/personal/dev deployments that used
  `MNEMOS_MCP_TOKEN(S)` with REST auth off now run MCP without auth; set
  `MNEMOS_MCP_AUTH_ENABLED=true` to keep tokens. See docs/INSTALL.md.

- **`fetch_memory_context`: one filter-driven statement per backend.**
  Every backend now builds its read predicate from a
  `VisibilityFilter` and renders it with that dialect's existing
  renderer, instead of splicing `AND m.namespace <> 'vault'` into
  hand-written SQL. On Postgres `fetch_memory_context` previously had
  two branches (root / non-root) with the vault subtraction hardcoded in
  both; both now go through `_render_postgres_visibility`. The
  subtraction is a property of the filter (`exclude_namespaces`), so a
  backend cannot forget it while editing its own SQL. Rendered
  predicates are row-identical to the previous form on Postgres:
  `memories.namespace` is `NOT NULL` (v1_multiuser migration,
  `ALTER TABLE memories ALTER COLUMN namespace SET NOT NULL`), so the
  renderer's `namespace IS NULL OR ...` arm is unreachable there — and
  that `IS NULL` arm is the repo-wide convention already used by
  `eligibility.py`, `api/routes/memories.py` and the SQLite renderer.
  MySQL now resolves its filter with `VisibilityFilter.for_caller(user)`
  rather than recomputing `getattr(user, "namespace", None) or
  "default"` (the fallback lives in the factory, so it cannot drift from
  Oracle/Db2). SQLite composes its WHERE clause from a list of
  predicates rather than string concatenation with a
  trailing-`AND` variable, so the statement stays well-formed for every
  caller shape including a userless one. Postgres/MySQL/SQLite read
  visibility is otherwise unchanged; no caller-observable behaviour
  changes on any backend.
- **One factory for root-equivalent reads (F-06 slice 1 follow-up).**
  `VisibilityFilter` gains `for_system()` and `for_caller()`, and
  `Db2MemoryRepository.fetch_memory_context` /
  `OracleMemoryRepository.fetch_memory_context` now build their filter
  with `for_caller` instead of hand-constructing a `ROOT_BYPASS` filter
  next to the `for_read` call for authenticated root users. Those two
  root-like paths were two separate constructions of one concept, so the
  vault subtraction had to be remembered independently in each — the
  exact drift that previously produced a vault leak. `for_system()`
  emits byte-for-byte what `for_read` emits for a root user and is
  pinned as such by `tests/test_visibility_system_caller.py`.
  Separately, `MysqlMemoryRepository.fetch_memory_context` no longer
  dereferences `user.namespace` on a non-root caller: the method is typed
  `user: Any`, and a duck-typed caller omitting the field raised
  `AttributeError` where the Db2/Oracle siblings already fell back to
  `"default"`; it now uses the same `getattr(...) or "default"` form.
- **`MemoryRepository.fetch_memory_context` is the sole gateway context
  read (F-06 slice 1).** The OpenAI-compat gateway no longer acquires the
  raw asyncpg pool: `mnemos/db/openai_compat_repo.py` calls the persistence
  ABC, so every backend serves the compiled `COALESCE(compressed_content,
  content)` winner and the caller's tenancy from one place. The vault
  subtraction that previously lived in the gateway's SQL is now part of the
  ABC contract and is applied by all six backends — including for root
  callers — and each row carries its `namespace` so callers need no second
  query. `tests/test_fake_backend_sql_binding.py` pins the registry-statement
  handling of the Postgres-over-fake-connection helper (pair lookups bind by
  placeholder, not argument order, and unrecognised SQL raises instead of
  silently returning every row).
- **ABC-first persistence rule: written and enforced (backlog F-14).**
  The governing rule from `docs/FEATURES_TO_BE_DONE.md` §0b — "a new or
  repaired storage capability is delivered as ABC method → implementation
  on all six backends → facade exposure → route calls the ABC; raw
  `_lc._pool` access outside `mnemos/persistence/` is the defect, not the
  shortcut" — is now stated in the docs workers actually read
  (`AGENTS.md`, "Governing rule — ABC-first persistence", and a pointer in
  `docs/MNEMOS_CORE_BOUNDARY.md`) and protected by CI. New:
  `scripts/check_abc_first_guard.py`, a **ratchet** guard that scans the
  tree for raw `_lc._pool` / `_lc._raw_pool` references outside
  `mnemos/persistence/` (skipping comment/docstring mentions) and compares
  per-file counts against the committed baseline
  `tests/abc_first_baseline.json` (24 code references across 8 files at
  master; docstring and comment mentions of the pattern do not count). It fails only when an in-baseline file's count goes **UP** or a
  **new** file gains a reference — never on a reduced count — so a stale
  baseline left by a parallel job that removes references first can never
  break a merge. The failure message names `file:line`. Wired as the
  `lint:abc-first` GitLab job and an "ABC-first persistence guard" step in
  the GitHub PR check; unit tests live in
  `tests/test_abc_first_guard.py` (clean tree passes, added reference in an
  existing file fails, added reference in a new file fails, reduced count
  passes, persistence-internal references ignored, regen round-trips,
  missing baseline fails closed, prose mentions not counted). The sibling
  residue-removal jobs lower counts in parallel; when they land, re-run the
  script with `--regen` in their MR to record the lower counts.
- **Streamable HTTP MCP at `/mcp`.** MNEMOS now exposes the current MCP
  transport alongside the OAuth-protected legacy `/sse` fallback. Both routes
  use the same tool registry, bearer/OAuth authorization, role, namespace,
  and backend context. `/mcp` is the preferred endpoint for Codex and modern
  remote MCP clients.
- **`GET /admin/compression/status` — read-only compression/contest
  introspection (backlog F-15).** The only ways to learn the effective
  `MNEMOS_CONTEST_ENABLED` setting, the compression queue depth, or the
  variant count were the *mutating* enqueue routes or log scraping. The new
  admin route (same admin scope as the other `/admin` routes) reports:
  the effective contest + Apollo settings, the contest engines
  (`installed` = importable, `enabled` = installed AND the contest gate
  that starts the distillation worker is on — Apollo additionally gates
  on `MNEMOS_APOLLO_ENABLED`; Artemis has no separate toggle), the queue
  depth snapshot, and the variant count. It is strictly read-only: it
  issues only aggregate SELECTs and never calls the enqueue routes.
  Per the §0b governing rule the route calls the persistence ABC —
  `CompressionQueueRepository.get_compressed_variants_count` (new
  abstract method, implemented on all six backends: sqlite, postgres,
  mysql, mariadb, oracle, db2-inherited) and the new
  `get_compression_queue_status` bundle (default implementation delegates
  to the two ABC primitives) — no raw `_lc._pool` access. A backend that
  cannot supply the variant count returns the `-1` absence sentinel
  through the ABC and the route surfaces it as `null` with a reason,
  never a fabricated zero. The sentinel is mapped only from the
  specific missing-table condition (MySQL/MariaDB errno 1146,
  asyncpg `UndefinedTableError`, Oracle ORA-00942, SQLite
  "no such table"); every other error (connection loss, lock timeout)
  propagates so a dead DB is never masked as "missing table". The
  queue snapshot's own `variants` field keeps its pre-F-15
  non-negative contract (a missing variants table reports `0`
  there), so distillation-worker monitoring is unaffected.
- **MCP DAG + model tools route through the persistence ABC (backlog
  F-06, slice 2 of 4).** `mnemos/mcp/tools/dag.py` (4 refs) and
  `mnemos/mcp/tools/models.py` (2 refs) no longer read
  `_lc._pool`: each tool now resolves the node's persistence backend
  facade and runs inside `backend.transactional()` through the
  repository ABCs that already exist on all six backends —
  `MemoryRepository.fetch_memory_log` / `fetch_diff_commit_pair` /
  `fetch_checkout_commit`, `BranchRepository.create_memory_branch`,
  and `ConsultationAuditRepository.fetch_recommended_model`
  (classification (a) per `docs/POSTGRES_ONLY_SURFACE.md` §2 rows 6 and
  10 — unwire, no new ABC surface needed). The DAG tools' read gate
  also classifies (a): it goes through the pre-existing
  `MemoryRepository.assert_memory_readable` (already abstract on the
  ABC and implemented on all six backends before this slice), so the
  MCP and REST paths enforce the same visibility predicate on every
  backend — the new `_mcp_assert_memory_readable` runtime helper is a
  thin wrapper over that existing ABC method, passed the backend that
  owns the transaction (no new ABC method was added). The tools also
  work on the SQLite edge profile, where the raw-pool code returned
  "Database unavailable" (or fell back to REST).
  `mnemos/mcp/tools/models.py`'s transport fallback keeps its pre-ABC
  semantics: the old guard was `user is None and not _lc._pool`, and
  `lifecycle._pool` is the *asyncpg* pool, so it was only ever non-None
  on a Postgres deployment — the guard really meant "no local Postgres
  pool -> proxy the recommendation through the REST API". The decision
  is now made against the ABC's facade instead of the raw pool, so on
  Postgres every `user` value takes exactly the branch master took (the
  same SQL, the same response shape), while on the other five backends
  the direct path is available instead of a self-HTTP round trip.
  `mnemos/mcp/tools/kronos.py` (2 refs) is classified (c) — **genuinely
  Postgres-only** and documented as such: the KRONOS domain SQL is
  Postgres-specific (`date_trunc`, `AT TIME ZONE`,
  `NOW() - n * INTERVAL`, two-stage `memory_recall_log` fallback), so
  the pool is the pool's own owner, not a bypassed ABC. The direct pool
  read is retained with that justification, and on non-Postgres
  backends the tools now return a reason-bearing
  "requires the Postgres backend" error instead of
  `{"success": False, "error": "Database unavailable"}` — never a
  fabricated 0-count success. Classification is backend-based
  (`isinstance(backend, PostgresBackend)` via the lifecycle-owned
  facade), not pool-based, so a transiently-None pool or a pool object
  on a non-Postgres deployment cannot flip the error message; the
  transiently-dead-pool case on a Postgres deployment still reports the
  original actionable "Database unavailable". New tests:
  `tests/test_mcp_tools_persistence_abc.py` (SQLite end-to-end, fails
  pre-change), `tests/test_mcp_tools_abc_contract.py` (six-backend
  ABC surface contract), `tests/test_mcp_kronos_postgres_only.py`
  (non-Postgres error contract, fails pre-change).
  `_lc._pool` refs in the three files in scope: `dag.py` 4 -> 0,
  `models.py` 2 -> 0, `kronos.py` 2 -> 2 (retained, classification (c)).

  Per-reference decisions (8 references):

  | file:line (master) | tool | decision |
  |---|---|---|
  | `dag.py:69` | `tool_log_memory` | (a) ABC already covers it -> unwired to `MemoryRepository.fetch_memory_log` + `assert_memory_readable` |
  | `dag.py:138` | `tool_branch_memory` | (a) -> unwired to `BranchRepository.create_memory_branch` |
  | `dag.py:184` | `tool_diff_memory_commits` | (a) -> unwired to `MemoryRepository.fetch_diff_commit_pair` |
  | `dag.py:257` | `tool_checkout_memory` | (a) -> unwired to `MemoryRepository.fetch_checkout_commit` |
  | `models.py:65` | `tool_recommend_model` | (a) -> the guard now asks the facade whether a local persistence path exists |
  | `models.py:93` | `tool_recommend_model` | (a) -> unwired to `ConsultationAuditRepository.fetch_recommended_model` |
  | `kronos.py:44` | `tool_kronos_anomalies` | (c) genuinely Postgres-only (the KRONOS domain SQL is Postgres-specific) -> retained, with the reason in a comment |
  | `kronos.py:100` | `tool_kronos_forecast` | (c) genuinely Postgres-only -> retained, with the reason in a comment |

  No new ABC surface was needed (no (b) case): every method the tools
  now call was already abstract on the ABC and implemented on all six
  backends before this slice.
- **OpenAI-compat gateway routes through the persistence ABC (F-06 slice 1).**
  `mnemos/db/openai_compat_repo.py` no longer references `_lc._pool` directly:
  `fetch_memory_context` routes through
  `MemoryRepository.fetch_memory_context` (all six backends), which owns the
  caller's visibility and the secret-vault subtraction, and the four `model_registry`
  lookups (`fetch_model_recommendation`, `lookup_provider_for_model`,
  `fetch_available_models`, `fetch_model_provider`) route through
  `ConsultationAuditRepository` (all six backends). On SQLite the
  repository was previously a dead code path (it only saw a raw asyncpg
  pool); it now serves every call through the ABC. The
  `ModelRegistryUnavailable` exception stays on
  `openai_compat_repo` as the gateway's 503 signal: Postgres raises it
  out of `fetch_model_provider` on a *query failure* (pre-ABC behaviour
  preserved), the other five backends report `None` with a logged reason
  per the null-with-reason contract. The contract is now declared on the
  ABC base method's docstring so a subclass raising is not a Liskov
  surprise. A backend that cannot supply a value reports `null` with a
  reason, never a fabricated default.

- **Sessions and consultations facades for the MySQL family.** The
  `.sessions` and `.consultations` facade properties declared on the
  persistence ABC are now served on MySQL and MariaDB: the MySQL family
  gained a `MysqlSessionsRepository` and a user-facing
  `ConsultationsRepository`, and MariaDB inherits both facades. The
  regenerated backend parity matrix no longer lists these as backlog
  gaps; the remaining MySQL-family backlog cell is `acl`.

### Fixed

- **Db2 audit-chain timestamps bind as a Db2-native string (SQL0180N
  gone).** The MORPHEUS consolidation audit write bound the signed ISO
  8601 string (with `T`/`Z`/offset) straight into a Db2 `TIMESTAMP`
  column, which Db2 rejects with SQL0180N; both Db2 dialects failed every
  audit entry with "no audit entries written". The audit insert now casts
  the bound value (`CAST(? AS TIMESTAMP)`) with a `YYYY-MM-DD HH:MM:SS.ffffff`
  UTC string, matching the other Db2 timestamp insert paths. The stored
  value round trips to the exact signed string, so entry signatures verify
  on read — pinned by a test that reads each entry back and verifies it
  against the stored timestamp.
- **MySQL/MariaDB bytes binds work on PyMySQL >= 1.2 (`'str' object is
  not callable` gone).** PyMySQL 1.2 replaced aiomysql's
  `escape_bytes_prefixed` helper with a plain string sentinel, so every
  `bytes` bind (the audit chain's keys, hashes and signatures) raised
  `TypeError` inside aiomysql before reaching the server. The MySQL
  backend now restores the PyMySQL bytes encoder under the name aiomysql
  resolves at call time, idempotently, at module import — before any
  connection can be opened — so both the pool factory and direct
  `aiomysql.connect` callers are covered.
- **Postgres gains the `morpheus_run_leases` migration (0083).** SQLite,
  MySQL, MariaDB, Oracle and Db2 all provisioned the MORPHEUS run-lease
  table at startup, but the Postgres migration set had no file for it, so
  a Postgres deployment that ran the queue path hit "relation
  morpheus_run_leases does not exist". `0083_morpheus_run_leases.sql`
  mirrors the other engines' definition, is idempotent
  (`IF NOT EXISTS`), and is applied by both the runtime schema bootstrap
  and the installer's migration list.
- **The audit-chain coverage test resolves every path from the repo
  root.** Running `tests/test_audit_chain_coverage.py` from any directory
  other than the repo root (e.g. cwd=/) used to resolve its enumeration
  paths against the cwd and report false coverage gaps; paths now anchor
  on `Path(__file__).resolve().parents[1]`.
- **Db2 kg-triple inserts no longer fail with a datetime field overflow.** The
  `kg_triples.created` column is a `DATE`, and `Db2KGRepository.insert_kg_triple`
  bound the caller's Python `datetime` through `CAST(? AS DATE)`. The `ibm_db`
  CLI cannot fit a datetime bind into a `DATE` target that way and rejects the
  statement with `CLI0114E` (`SQLSTATE=22008`, "Datetime field overflow") for
  both naive and timezone-aware values, so any knowledge-graph triple import
  carrying a `created` timestamp failed on Db2. The bind now routes through
  `DATE(CAST(? AS TIMESTAMP))`, which drops the time component before the date
  cast — the column's semantics — and a `NULL` still falls back to `CURRENT
  DATE` via `COALESCE`. The live origin-portability suite's `kg_triples.confidence`
  parity test additionally pins the per-engine Python type now: every engine
  returns `float` for `0.05`, `0.9` and `1.0`, except Oracle, whose row
  normalizer turns the integral `1.0` into `int` `1` (documented in
  `mnemos/persistence/row_types.py`), and asserts a leftover count of `0` after
  cleanup.

- **SQLite `readonly=True` transactions are now enforced (backlog F-01).** A
  write (or DDL) issued on a `SqliteBackend.transactional(..., readonly=True)`
  scope used to *silently succeed* and escalate to a write lock — SQLite has
  no `START TRANSACTION READ ONLY`, and the docstrings documented that the
  promise was decorative. The scope now sets `PRAGMA query_only=1` immediately
  after BEGIN and restores the connection's prior value in a `finally` block,
  so writes raise `sqlite3.OperationalError` ("attempt to write a readonly
  database") and the transaction rolls back — matching the server-side
  rejection on the other five backends. The restore is unconditional (commit,
  rollback, exception, abandoned generator), so the single serialized
  connection is never left read-only after the scope ends; nested savepoint
  scopes stay safe because `ROLLBACK TO`/`RELEASE` are not write operations.
  `readonly=False` behaviour is unchanged. Both docstrings that previously
  said readonly is not enforced (`persistence/sqlite.py` `transactional`,
  `PersistenceCapabilityBase.transactional`) now describe the enforcement.
  New regression tests in `tests/test_charon_sqlite_roundtrip.py` cover the
  rejected write, surviving reads, the `query_only` reset on every exit path,
  and savepoint nesting; the existing snapshot-read isolation tests
  (stream + MPF export) pass unmodified.

- **Last raw-pool access in the API layer routed through the persistence
  facade (backlog F-06, slice 4/4 + F-06a).** `require_postgres_pool_or_503`
  in `mnemos/api/persistence_helpers.py` resolved the pool straight off the
  lifecycle module global; it now resolves through the persistence facade
  (`backend.pool`) first and keeps the module global only as a documented
  owner fallback (the lifecycle is the pool's owner — class (c) under §0b:
  left, and annotated). To make the facade path honest on every backend,
  `NestableTransaction` gains a `raw_connection()` escape hatch
  (ABC method → implemented on all six backends: postgres, sqlite, oracle,
  mysql, db2-inherited, mariadb-inherited → the facade's existing `pool`
  surface → callers resolve through the facade), with a six-backend
  contract test (`tests/test_raw_connection_contract.py`) and
  fail-before/pass-after tests pinning that the helper reads the facade,
  not the global. Behaviour on Postgres is unchanged: on a healthy
  Postgres profile the facade surface IS the wrapped pool the global
  holds, so the same object is returned. F-06a: the stale "86+ legacy
  paths" comment in `mnemos/core/lifecycle.py` (and the matching "86+"
  in `mnemos/core/pool.py`'s `TimeoutPool` docstring) is replaced with a
  recount — 27 references on master 0073bb49 (counted
  `grep -rc '_lc\._pool' mnemos --include=*.py` outside
  `mnemos/persistence/`), versus the 28 the 2026-10-18 F-06 table
  recorded. `mnemos/core/pool.py`'s own two references are the pool's
  owner module documenting the direct-acquire pattern it fixes and are
  annotated as such (class (c), left); `mnemos/api/routes/admin.py`'s
  remaining mention is F-15 docstring prose, now said so explicitly.
  Post-F-06 slice-4 residue outside `mnemos/persistence/`: 26 references
  across `db/openai_compat_repo.py` (9), `mcp/tools/dag.py` (4),
  `webhooks/finalize.py` (3), `mcp/tools/models.py` (2),
  `mcp/tools/kronos.py` (2), `webhooks/lease.py` (2),
  `core/pool.py` (2, owner), `webhooks/workers.py` (1) — sibling
  slices own those files.
- **Webhook worker no longer reads the raw lifecycle pool (F-06, slice 3
  of 4).** The three remaining `_lc._pool` references outside the
  repository layer in the webhook worker runtime —
  `mnemos/webhooks/finalize.py` (3), `mnemos/webhooks/lease.py` (2) and
  `mnemos/webhooks/workers.py` (1) — were leftovers from the pre-item-7
  asyncpg migration, not needs: the ABC `WebhookRepository` already
  covers every one of those call paths (claim, guard, finalize,
  response-body store) on all six backends, and the webhooks subsystem
  has been neutral across all of them since item 7. Each reference now
  goes through the **temporary** facade accessor
  `mnemos.core.lifecycle.get_temporary_legacy_webhook_pool()` (renamed
  from `get_legacy_webhook_pool()`), which returns the raw asyncpg pool
  only while the legacy migration window is open (no persistence backend
  installed, pool present — the state `test_webhook_retry_state.py`
  still runs in) and returns `None` the moment any of the six backends
  is installed, so a backend that cannot supply a value never gets a
  fabricated handle. The accessor is a **temporary Postgres-only bridge**,
  not a supported handle: it is pinned by a test to a fixed ceiling of
  zero call sites outside `mnemos/persistence/` and the webhooks module
  so it cannot spread silently. Production behaviour on Postgres is
  byte-for-byte unchanged (the accessor returns the very pool the old
  reads returned); on the other five backends the fallback branch was
  already unreachable because the backend was installed.
  Two genuine defects found while wiring the slice through:
  `lease._RecordView` declared `__slots__` while the item-7 ABC claim
  path assigns `lease_expires_at` / `claim_db_now` onto it (every ABC
  claim on every backend raised `AttributeError`) — the base view keeps
  its `__slots__` and the two claim-clock values now travel on a
  dedicated slotted subclass, `lease._ClaimedRecordView`; and
  `finalize._finalize_delivery` constructed
  `webhook_types.WebhookDeliveryOutcome`, a name that exists only on
  `mnemos.persistence` (the ABC path raised `AttributeError` before the
  state machine could run). Both are fixed with regression tests.
  `_lc._pool` references in the slice files: **6 before, 0 after** — but
  read that honestly: **all 6 moved behind the temporary accessor and 0
  were removed outright.** None of the six was unwired through the ABC
  in this slice; the ABC already owned those call paths, and what the
  slice removed is the webhooks package's *direct* naming of the
  lifecycle pool attribute. The raw-pool fallbacks themselves are still
  in the tree — reachable only while the legacy window is open.
- **API-key creation is backend-neutral.** Minting a key was PostgreSQL-only in
  two places while *looking one up* had been backend-neutral since v6.3, so an
  operator on the SQLite edge profile could authenticate with a key but had no
  supported way to create one: `POST /admin/users/{user_id}/apikeys` sat behind
  `require_postgres_pool_or_503` and then ran a raw asyncpg INSERT (GET and
  DELETE on the same table did the same), and `mnemos install`'s
  `create_api_key` tried asyncpg, psycopg, psycopg2 and the `psql` CLI — all
  four PostgreSQL-only — so an edge/dev install finished with no usable
  credential. `OAuthRepository` gains five abstract methods (`user_exists`,
  `count_active_api_keys`, `create_api_key`, `list_api_keys`,
  `revoke_api_key`) implemented on all six backends, with a shared
  `build_api_key_row` normalising six genuinely divergent `api_keys` tables
  into one Row shape. The caller still generates and hashes the secret; the
  repository never sees plaintext, matching `lookup_api_key`.
  Live-verified on SQLite, PostgreSQL 17, MySQL 9.1 and MariaDB 12.3.
  **Oracle and Db2 are code-reviewed against their migrations only and are not
  live-tested.**
- **SQLite deployments could mint a key that never worked.** PostgreSQL has
  seeded the `default` root user since `migrations_v1_multiuser.sql`; SQLite
  never did, so `api_keys.user_id` had nothing to join against and
  `lookup_api_key`'s INNER JOIN silently dropped every key.
  `migrations_v7_0_default_user_seed_sqlite.sql` seeds the row. Seeding grants
  nothing on its own — a key must still be minted.
- **`DELETE /admin/apikeys/{id}` with a malformed id** returned 500 on
  PostgreSQL (the id reached the database as `$1::uuid`); it now validates the
  UUID first and 404s like any other unknown id.
- **`insert_memory` did not signal duplicates uniformly.** Five backends return
  `"INSERT 0 0"`; SQLite raises `DuplicateMemoryError`. That divergence is
  deliberate and stays, but any caller wanting an idempotent insert had to
  handle both shapes — checking one silently broke the other. The predicate is
  promoted to `persistence.base.is_duplicate_memory_error` so CHARON uses it
  rather than growing a second copy.
- **`scripts/ci_apply_postgres_migrations.py` could not connect at all.** It set
  `PGOPTIONS="-c ON_ERROR_STOP=1"`, but that is a `psql` client variable, not a
  server GUC, and PostgreSQL 17 rejects it with `FATAL: unrecognized
  configuration parameter`. Unnoticed because its only caller,
  `test:integration`, is gated behind `RUN_DB_TESTS`.

### Added

- **Persistence primitives for a backend-neutral export.** `transactional()`
  takes `isolation=` and `readonly=`; `Transaction.savepoint()` /
  `NestableTransaction` give explicit nested scopes; `fetch_server_now()`
  returns the *database* clock (the MPF export anchors its cursor on it, so app
  vs DB clock skew would admit or drop rows); and
  `fetch_visible_export_memory_ids` / `fetch_deletion_log_for_export` supply the
  neutral projection. A requested isolation level a backend cannot honor raises
  rather than silently downgrading.
  SQLite reaches the same guarantee by a **different mechanism**: it has no
  `REPEATABLE READ` vocabulary, so the implementation relies on the WAL-mode
  read snapshot and pins it with a probe `SELECT` immediately after `BEGIN`.
  `readonly=True` is a server-enforced prohibition on the other five backends
  and only a snapshot/locking hint on SQLite — a write issued on such a
  transaction there still succeeds. See the `transactional()` docstring in
  `mnemos/persistence/base.py`.
  Live-tested against PostgreSQL 17 (pgvector) and SQLite;
  **MySQL, MariaDB, Oracle and Db2 are code-reviewed against their dialects and
  migration schemas, not live-tested.**

### Changed

- Add-on CI/release pins moved to the reviewed GRAEAE / KNEMON / PANTHEON /
  CHARON tips.

### Known to be unchanged

`POST`/`GET /admin/users`, the OAuth provider and identity admin routes, all
five `/v1/webhooks` routes, `/v1/kg/*`, `/v1/memories/{id}/versions` and
friends, `/v1/memories/{id}/compression-manifests`, `restore=true`,
`POST /v1/memories/rehydrate`, the DAG routes and the KRONOS routes still
require a PostgreSQL pool and return 503 elsewhere. See
[KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md).

## [7.0.0] — 2026-09-16

### v7.0.0 release

Development line opened 2026-09-15 as 7.0.0.dev0, pinned to 7.0.0 the
following day after a full adversarial re-review (Codex, direct, not a
delegated verdict) found and fixed real defects in the dev0 line before
release: an Oracle import-cycle, audit-coverage exclusions masking
reachable code, a backend-parity drift gate that was wired into the
GitHub mirror workflow only (never canonical GitLab CI), defects in the
oracle-split AST move-checker, a CHARON streaming-cursor validation gap,
and stale composition pins. Full detail: `docs/V7_REVIEW_REMEDIATION.md`.

### Development began

v7 development line opened per operator directive. Tracks the non-bug
roadmap items from the 2026-09-14 adversarial review that were deferred
pending architecture design (each preceded by a GRAEAE consultation):

- Split the largest backend files by repository domain, starting with
  one mechanical, contract-verified extraction (audit/journal methods)
  as a proof of the pattern before touching the rest.
- Generate a backend parity matrix (`docs/BACKEND_PARITY.md`) from real
  test-collection markers and implementation stubs, CI-gated against
  drift.
- Critical-path coverage gates (required-audit write path first) using
  named required fault-injection tests plus branch coverage scoped to
  those files only, not a global percentage.
- CHARON: intra-page streaming export output as a safe interim step,
  distinct from the deferred MPF v0.3 cross-page snapshot consistency
  work.
- Real benchmark execution, Phase 1 only (1k/10k corpus, concurrency
  1/5/10, local SQLite) — Phase 2 (100k/1M, packing density) stays
  blocked on an operator hardware-allocation decision.

## [6.4.1] — 2026-09-14

### Fixed — docs

`SECURITY.md`'s supported-versions table and `KNOWN_LIMITATIONS.md`'s
header both still named 6.3.x as the current release line after 6.4.0
shipped. Bumped both to 6.4.

## [6.4.0] — 2026-09-14

### Added — public tunnel management on the admin API

`scripts/mnemos_tunnel_setup.py` has been checked in since v5.0.1 as an
executable contract for a daemon-side REST surface that did not exist:
the script refused to run without `--force` and warned that
`/admin/tunnels/start` would 404. That surface now ships, and the script
is a working tool rather than a specification.

**REST.** `POST /admin/tunnels/start`, `GET /admin/tunnels/status`,
`DELETE /admin/tunnels/stop` (`mnemos/api/routes/tunnels.py`). `start`
takes `{backend, authtoken, target_port}` and returns the public `url`
plus a `token` the tunnel's target will actually accept. One tunnel per
process — `start` returns 409 while one is open — and the tunnel is torn
down on daemon shutdown rather than left orphaned with a live public URL.

**Two backends** (`mnemos/tunnels/`), both driving the vendor's agent
binary rather than a vendor SDK, so nothing new enters the runtime
dependency closure. `cloudflare` (`cloudflare_bridge.py`) runs a
`cloudflared` quick tunnel: no account, no domain, no credential, which
is why it is the default. `ngrok` (`ngrok_bridge.py`) runs the ngrok
agent, reads the public URL back from the agent's local API on a port
MNEMOS pins, and passes the authtoken through the environment rather
than argv. A missing agent binary returns 503 naming the binary and how
to install it.

**Authorization.** The routes take the same `require_root` dependency as
every other `/admin/*` route, and additionally require
`MNEMOS_TUNNELS_ENABLED=true` (`[mcp] tunnels_enabled`), default off.
Opening a tunnel makes the instance reachable from the public internet;
gating that on root auth alone would make a leaked root API key
sufficient to expose the node, with no host access needed.

**Token.** No new credential type is minted. `start` returns an OAuth 2.1
access token from the MCP edge's existing authorization server when one
is configured (12-hour lifetime, reported as `expires_in`), otherwise the
configured static `MNEMOS_MCP_TOKEN`. Both are credentials
`mnemos serve mcp-http` already accepts. When neither is configured the
route returns 503 rather than handing back a token that would 401 on
first use. `MNEMOS_MCP_TOKENS` — the per-user map — is deliberately not
used as a source, since handing out one entry would grant that user's
identity to whoever holds the connector URL.

**Scope, stated plainly.** Ephemeral tunnels only. Both backends produce
URLs that change on restart. Cloudflare **Named** tunnels — the stable
`mnemos.yourdomain.com` option the connector docs recommend for anything
long-lived — still require the manual `cloudflared tunnel create/route`
flow and are not created, routed or managed by these endpoints.

`Dockerfile.enterprise` now installs pinned `cloudflared` and `ngrok`
binaries for both published architectures, so the feature is live in the
published image rather than inert for want of a CLI.

`docs/connectors/chatgpt-pro-developer-mode.md` and
`docs/connectors/README.md` describe the shipped flow; the "not
implemented" and "currently inert" language is gone.

## [6.3.10] — 2026-09-14

- **Fixed**: with `6.3.9`'s quota-lock fix live, every GRAEAE consultation
  against Oracle failed a step further in, with a *different* 503:
  `Consultation persistence failed; audit trail is required.` Root cause,
  this time in `mnemos-core` itself (not the `mnemos-graeae` add-on):
  `OracleConsultationsRepository.create_consultation_with_audit` inserts
  `graeae_audit_log` in two steps — a placeholder `chain_hash` (the real
  HMAC hash needs `sequence_num`, which doesn't exist until the row is
  inserted), then an `UPDATE` once it's computed. Postgres and SQLite use
  `""` as that placeholder because both distinguish an empty string from
  `NULL`. Oracle does not — an empty `VARCHAR2` bind is coerced to `NULL`,
  and `graeae_audit_log.chain_hash` is `NOT NULL`
  (`db_migrations/migrations_oracle/0002_graeae.sql`) — so `""` raised
  `ORA-01400: cannot insert NULL into ("MNEMOS"."GRAEAE_AUDIT_LOG".
  "CHAIN_HASH")` on every single consultation. Fixed in
  `mnemos/persistence/oracle.py` by using a non-empty, same-length
  (64 hex chars) sentinel placeholder instead, overwritten by the same
  `UPDATE` inside the same transaction.
- **Process note**: this bug was invisible until `6.3.9` fixed the
  earlier quota-lock crash — every prior request had already 503'd
  before reaching this code path, so the Oracle-only NULL-coercion defect
  had zero production traffic to surface it. New regression test:
  `tests/test_oracle_audit_chain_placeholder.py` (driver-free, captures
  the bound SQL params the way `test_oracle_recency_dialect.py` does).
  Verified against the pre-fix code: fails with `AssertionError` on the
  empty placeholder; passes with the fix.

## [6.3.9] — 2026-09-14

- **Fixed**: `6.3.8`'s fix for the GRAEAE consult quota 503 was itself
  incomplete — `_lock_quota_row_for_update` no longer awaited
  `conn.cursor()`, but its `finally` block still unconditionally
  `await`ed `cursor.close()`. Deployed and hit immediately against
  real production Oracle: `AsyncCursor.close()` is a plain synchronous
  call there (closing a cursor needs no DB round trip), unlike
  `execute()`/`fetchone()` on that same cursor, which genuinely are
  coroutines. `await cursor.close()` raised `TypeError: object
  NoneType can't be used in 'await' expression`, reproducing the exact
  "Shared consultation quota storage is unavailable." 503 with the
  first fix already live.
- **Process note**: fixed upstream in `mnemos-graeae` (`342f2c1`) with
  a `_maybe_await()` helper mirroring the defensive normalization
  `oracle.py`'s own `_call()` already uses for this same
  inconsistent driver surface, instead of hardcoding another
  assumption about which cursor methods are coroutines. New regression
  tests use a fake connection shaped like the real driver (synchronous
  `close()`) — the earlier fakes happened to make `close()` a coroutine
  too and didn't catch this. Repinned here via `.github/addons.lock.json`.

## [6.3.8] — 2026-09-13

- **Fixed**: every GRAEAE consultation (`POST /v1/consultations`,
  `graeae_consult`) against an Oracle or Db2-backed instance returned
  `503 Shared consultation quota storage is unavailable.` — reported
  live against production. Root cause: `mnemos-graeae`'s
  `_lock_quota_row_for_update` called `await conn.cursor()` for the
  Oracle/Db2/Db2BackendNative branch, but `cursor()` is a synchronous
  method on both python-oracledb's async connection and this repo's own
  `Db2BackendNative` wrapper (`_Db2NativeAsyncConnection.cursor`) — only
  `execute`/`fetchone`/`fetchall`/`close` are coroutines. Awaiting the
  plain cursor raised `TypeError: object AsyncCursor can't be used in
  'await' expression`, caught by `_enforce_consult_quota`'s broad
  except-Exception and re-raised as the 503 above.
- **Process note**: every existing test in
  `mnemos-graeae/tests/test_graeae_consult_quota.py` passed
  `tx.conn=None`, which trips `_lock_quota_row_for_update`'s
  `if conn is None: return` early-exit — so the Oracle/Db2 branch had
  zero test coverage despite the file appearing well-tested. Fixed
  upstream in `mnemos-graeae` (`58f56ae`) with new regression tests
  using an Oracle-shaped fake connection (synchronous `cursor()`, async
  execute/fetchone/close), and repinned here via
  `.github/addons.lock.json`.

## [6.3.7] — 2026-09-13

- **Fixed**: `6.3.6`'s Db2 fix for `0061c_morpheus_runs_parity.sql` was
  itself syntactically invalid against a real Db2 12.1.5 instance —
  discovered rolling the fleet's federated MNEMOS nodes forward, the
  first time this migration had ever run against real Db2 (a fed node
  on Db2 had also been stuck on `6.2.4` since before item 11/11a).
  `SQL0104N unexpected token "HANDLER" ... expected "CONDITION"`: this
  Db2 instance rejects `DECLARE ... HANDLER` inside a `BEGIN ATOMIC`
  compound statement outright. The pre-existing `DROP CONSTRAINT`
  guards two sections below (unchanged since before this session) had
  the identical defect — never caught because this file had never run
  against real Db2 before either.
- **Fix**: changed all four `BEGIN ATOMIC` blocks in
  `migrations_db2/0061c_morpheus_runs_parity.sql` to plain `BEGIN` —
  confirmed directly against a live Db2 instance (both forms tested).
  Also corrected the `DROP COLUMN` guards' SQLSTATE from `42704`
  (undefined object — correct for `DROP CONSTRAINT`) to `42703`
  (undefined column/attribute — the actual code Db2 raises for a
  missing column), also confirmed live.
- Validated end-to-end against a real Db2 12.1.5 instance: ran the
  corrected file against a legacy-shape table (full migration
  succeeded) and again against the resulting canonical-shape table
  (full idempotent replay — every statement either succeeded, hit an
  already-known-benign "already exists" signal, or was silently
  swallowed by the fixed handler).
- **Process note**: this is the fourth real defect this release line
  has surfaced purely by deploying to the fleet's actual database
  instances (Oracle on `6.3.4`/`6.3.5`/`6.3.6`, now Db2 on `6.3.7`) —
  every one of these was a migration path that had simply never been
  exercised against its real backend before, because that backend's
  fed node had been stuck on an old version since before the migration
  was written. None of these were, or could have been, caught by the
  SQLite/mocked local test suite.

## [6.3.6] — 2026-09-13

- **Fixed**: rolling `6.3.4` back to `6.2.4` on a production Oracle
  database crash-looped on a *different* migration than the one that
  originally broke: `RuntimeError: ORACLE schema migration
  0061c_morpheus_runs_parity.sql failed at ALTER TABLE morpheus_runs
  DROP COLUMN run_type: ORA-00904: "RUN_TYPE": invalid identifier`.
  Root cause: migrations in this codebase carry no applied-state
  tracking table and are replayed **in full, every boot** — an
  unguarded `DROP COLUMN` succeeds the first time it ever runs against
  a real database, then raises "invalid identifier" on every subsequent
  boot because the column is already gone. This is the same failure
  class as `6.3.4`'s `nats_dispatch_log` fix, just in a different
  migration file (`0061c_morpheus_runs_parity.sql`, item 11/11a's
  `morpheus_runs` retcon) — it had simply never been exercised against
  a real, already-migrated Oracle database before today, because
  production had been stuck on `6.2.4` (predating this migration)
  since 2026-09-10.
- **Fix**: both `migrations_oracle/0061c_morpheus_runs_parity.sql` and
  `migrations_db2/0061c_morpheus_runs_parity.sql` now wrap their
  `DROP COLUMN run_type` / `DROP COLUMN metrics` statements in a
  guarded block that treats "column does not exist" (Oracle ORA-00904,
  Db2 SQLSTATE 42704) as a benign replay signal — the same idiom this
  file already used for its `DROP CONSTRAINT` statements two sections
  below.
- Audited every Oracle and Db2 migration file for the same pattern
  (unguarded `DROP COLUMN` / `RENAME COLUMN` / bare `DROP TABLE`
  outside an already-idempotent guard) — no other instances found.
- **Process note**: because migrations replay in full on every boot
  with no applied-state tracking, EVERY one-shot, non-repeatable DDL
  statement (drop column, rename column, drop table, one-time data
  backfill) in an Oracle or Db2 migration is a landmine that will not
  fire on a fresh database and WILL fire on the second real boot against
  an already-migrated one. A fresh-database test run (which is what the
  local suite and most manual testing exercises) cannot catch this
  class of bug — only a REPLAY against an already-migrated real
  database can, which is exactly what happened here for the first time
  today.

## [6.3.5] — 2026-09-13

- **Fixed**: deploying `6.3.4` to a production Oracle database made
  every `GET /v1/memories` (and any other read of a `TIMESTAMP WITH TIME
  ZONE` column) return `500 Internal Server Error`:
  `oracledb.exceptions.NotSupportedError: DPY-3022: named time zones are
  not supported in thin mode`. Also silently hid the `webhooks`
  persistence capability from `/health` — its startup probe query hit
  the same error and was caught elsewhere as "capability absent" rather
  than surfacing loudly. Root cause: the item 6/12 webhook work
  (`780b8e88`) added a per-session `ALTER SESSION SET TIME_ZONE = 'UTC'`
  to make `SYSTIMESTAMP`-derived values unambiguously UTC. `'UTC'` is a
  **named** zone; Oracle records `SESSIONTIMEZONE` exactly as entered,
  and python-oracledb's thin driver (no Oracle Client libs required) can
  only decode `TIMESTAMP WITH TIME ZONE` values tagged with a *fixed
  offset* — a value tagged with the named region `'UTC'` raises
  DPY-3022 the instant any later query in that session fetches a TSTZ
  column. Never caught before deployment: the local suite runs against
  SQLite/mocked Oracle, and this specific driver-level distinction
  (named zone vs. fixed offset) only shows up against a real Oracle
  instance in thin mode — the exact gap `tests/test_oracle_live.py`'s
  live arms exist for, but production had been stuck on `6.2.4` (predating
  this code) since 2026-09-10, so this was the first time it ran against
  real traffic.
- **Fix**: `ALTER SESSION SET TIME_ZONE = '+00:00'` instead of `'UTC'`
  — functionally identical (UTC has no DST, so the offset never
  changes) but expressed as a fixed offset, which thin mode decodes
  without issue.
- Added `test_oracle_pool_session_callback_pins_fixed_offset_not_named_zone`
  to `tests/test_oracle_live.py` (skipped without `ORACLE_DSN`, same as
  every other live arm in that file) asserting `SESSIONTIMEZONE` is a
  fixed offset and that a `SYSTIMESTAMP` fetch does not raise.
- **Process note**: this is the second real defect this release line
  surfaced only by actually deploying to a live Oracle instance (see
  `6.3.4`'s note on the same migration file) — every backend-specific
  driver-mode behavior (thin vs. thick Oracle client, named vs. offset
  timezones, DKMS-style ABI mismatches on other stacks) is a class of
  bug the mocked/SQLite-only local suite structurally cannot catch.

## [6.3.4] — 2026-09-13

- **Fixed**: deploying `6.3.3` to a production Oracle database
  crash-looped `mnemos serve` on every restart:
  `RuntimeError: ORACLE schema migration 0013_nats_dispatch_log.sql failed
  at CREATE INDEX idx_nats_dispatch_log_dispatched_at:
  ORA-00904: "DISPATCHED_AT": invalid identifier`. Root cause: item 9
  retconned `0013_nats_dispatch_log.sql`'s Oracle/Db2 `CREATE TABLE` from
  a legacy `(id, subject, payload, published_at, acked_at)` shape to the
  canonical `(event_id, subject, dispatched_at)` shape by editing the
  same migration file in place, rather than adding a new migration. A
  database that had already provisioned the table under the pre-retcon
  shape (our prod Oracle instance, provisioned months before the retcon)
  hits `ORA-00955`/`table already exists` on the `CREATE TABLE`, which
  the migration runner's benign-error handling correctly treats as an
  idempotent replay and skips — but the table is still in the OLD shape,
  so the very next statement, `CREATE INDEX ... (dispatched_at DESC)`,
  fails for real: there is no such column. MySQL/MariaDB never shipped
  this table before item 9, so they had no legacy shape to collide with;
  only Oracle and Db2 carried the gap.
- **Fix**: both `migrations_oracle/0013_nats_dispatch_log.sql` and
  `migrations_db2/0013_nats_dispatch_log.sql` now check the live schema
  (`user_tab_columns` / `SYSCAT.COLUMNS`) for the canonical
  `dispatched_at` column before creating the table, and `DROP TABLE`
  first if the table exists but is still in the legacy shape. The legacy
  columns were never read by any production code (dedupe-log rows only;
  the docstring already established this), so dropping and recreating
  loses only in-flight dedupe markers — worst case one NATS event gets
  redelivered and reprocessed once, which every consumer already
  tolerates as an at-least-once bus.
- **Process note**: rewriting an already-shipped numbered migration's
  `CREATE TABLE` in place to change an existing table's shape is only
  safe for backends where the table is brand new in the same change
  (MySQL/MariaDB here). Any backend where the table predates the retcon
  needs the migration itself to detect and handle the legacy shape,
  because migrations in this codebase have no applied-state tracking
  table and are replayed on every start — "table already exists" alone
  cannot distinguish an already-canonical replay from a still-legacy one.
- The production `mnemos-api.service` (root-managed Podman quadlet,
  `/etc/containers/systemd/mnemos-api.container`) was rolled back to
  `6.2.4` immediately on hitting the crash loop and confirmed healthy
  before this fix was written, to avoid an extended production outage
  while root-causing.

## [6.3.3] — 2026-09-13

- **Fixed**: `v6.3.2`'s release build failed on both arch legs at the
  "Resolve enterprise digest" step — `##[error]An error occurred trying
  to start process '/usr/bin/bash' ... Argument list too long`. Root
  cause: that step mapped `steps.bake.outputs.metadata` (full
  provenance+sbom attestation JSON for all 3 bake targets, ~150KB) into
  the step's `env:` block. GitHub Actions execs the step process with
  that value as a literal environment-variable argument, and Linux's
  `MAX_ARG_STRLEN` caps any single exec argument/env value at 128KB —
  exceeding it is a hard kernel-level `E2BIG`, not something either arch
  legitimately produced or something raising the workflow's timeout
  could fix. `v6.3.0`, `v6.3.1`, and `v6.3.2` published no image and
  should not be used.
- **Fix**: write `steps.bake.outputs.metadata` to a file via a `run:`
  heredoc instead of passing it through `env:` — GitHub Actions
  substitutes `${{ }}` expressions directly into the step's script file
  on disk, which is a normal file write with no `MAX_ARG_STRLEN`
  constraint, rather than an execve argument.
- **Process note**: `docker/bake-action`'s `metadata` output is not
  bounded in size — anything derived from it (digest lookups, tag
  extraction) should always go to a file, never through `env:` or a
  GitHub Actions output that a later step maps into `env:`, once
  `attest = ["type=provenance", "type=sbom"]` is enabled on more than a
  couple of targets.

## [6.3.2] — 2026-09-13

- **Fixed**: `v6.3.1`'s release build still failed — pip's `everything`
  stage install (`--constraint mnemos-core==6.3.1`) hit
  `ResolutionImpossible`: all 4 pinned add-on wheels (charon, graeae,
  knemon, pantheon) declared `mnemos-core>=6.2,<6.3`, which excludes the
  6.3.x line entirely. This is the first mnemos-core minor version bump
  since these packages were split out of the monorepo, so the
  narrow-upper-bound constraint had never actually been exercised against
  a real minor bump before. Widened all 4 add-ons' `mnemos-core`
  constraint to `<6.4` (each add-on repo, `main` branch) and repinned
  `.github/addons.lock.json` to the new commits. `v6.3.0` and `v6.3.1`
  published no image and should not be used; this is the real first
  successful attempt at the 6.3 release content.
- **Process note**: bumping mnemos-core's minor version now requires
  bumping the matching upper-bound constraint in every add-on repo
  (charon, graeae, knemon, pantheon) that pins `mnemos-core<N.M` — this
  was previously undocumented and untested since it had never happened.

## [6.3.1] — 2026-09-13

- **Fixed**: `v6.3.0`'s release build failed before publishing any image —
  `.github/workflows/release-images.yml`'s "Stage add-on wheels" step
  (`pip wheel --no-deps --no-build-isolation`) requires an ambient
  `setuptools`, which `actions/setup-python@v5`'s Python 3.13 environment
  does not provide by default (CPython 3.12+ dropped bundled distutils;
  newer `setup-python` environments no longer pre-install setuptools).
  This was latent in the workflow but only surfaced once the same-day
  Python-3.13 floor bump also raised this step's `setup-python` version
  from 3.11 (which happened to include it) to 3.13. Fixed with an explicit
  `pip install --upgrade pip setuptools wheel` step before the add-on
  wheel builds. `v6.3.0` published no image and should not be used; this
  is the real first attempt at the 6.3 release content.

## [6.3.0] — 2026-09-13

- **Added**: `memory_tags` — lightweight, multi-valued tags for multi-project
  memory scoping, exposed identically via REST and MCP. Junction-table
  design (mirrors `memory_acl`'s existing pattern) across all 6 backends;
  tags compose with the existing read-visibility predicate the same way
  category/subcategory filters already do, and are deliberately kept
  outside `memory_versions` (metadata about placement, not content).
- **Added**: completed the `WebhookRepository`/persistence-ABC migration
  sequence (items 11c, 11d, 12) — MORPHEUS's `phase_consolidate`,
  `phase_synthesise`, `phase_extract`, and `phase_replay` all now run
  through `MorpheusRepository` across all 6 backends instead of raw
  `asyncpg.Pool` SQL, and `deletion_request_worker` no longer requires a
  Postgres-only pool (its pre-existing-but-unreachable ABC dispatch path
  is finally live).
- **Added**: real sliding-window `NatsRateLimiter` and lease-based
  `NatsConcurrencyLimiter` (Redis→NATS JetStream migration, partial) — not
  yet wired into any production call site; the actual Redis cutover is a
  separate follow-up.
- **Fixed**: `worker_lifecycle.py`'s backend-dialect dispatcher had no
  Postgres branch, so `deletion_request_worker`'s Postgres path raised
  `TypeError` on every real deployment once its `main()` started passing a
  real backend object instead of a raw pool — every Postgres deployment's
  deletion/hard-deletion worker would have been completely non-functional.
  Fixed with real asyncpg dialect support (`$N` param markers,
  `conn.execute`/`fetchrow`/`fetch`, `FOR UPDATE SKIP LOCKED`).
- **Fixed**: tag-only `PATCH` had a TOCTOU authorization gap and a
  lost-update race under concurrent writers (two concurrent tag-replace
  requests could each land, producing the union of both). Fixed on all 6
  backends with a locked, visibility-checked read before the write.
- **Fixed**: MySQL/MariaDB's MORPHEUS-consolidate rollback snapshot
  captured the *new* `permission_mode` instead of the original, due to a
  same-statement column-evaluation-order hazard — rollback would have
  restored the wrong value. Fixed by binding the pre-fetched original value
  explicitly.
- **Fixed**: Oracle/Db2's REPLAY phase excluded ordinary NULL-provenance
  memories (a sign error in the NULL-handling logic) — undercounted every
  normal REPLAY scan on those two backends.
- **Fixed**: Oracle/Db2 `memory_tags.tag` columns were byte-length under
  default settings while the API validates by character count — a
  128-character Unicode tag could pass validation and fail at the DB layer.
- **Fixed**: triaged and fixed master's pre-existing 20 failing tests (13
  originally tracked + 7 more that appeared later). Root cause for 13: test
  code was bypassing this codebase's own sqlite async-compat wrappers,
  hitting a driver-version mismatch unrelated to the code under test. The
  remaining 7 are honestly `skipif`'d on the optional `nats-py` dependency
  not being installed in CI's unit-test environment.
- **Changed**: `requires-python` floor raised to `>=3.13` (was `>=3.11`,
  which was never actually validated and is currently false — real Python
  3.11 hits a `Protocol.__instancecheck__`/`BackendCapabilityMissing`
  incompatibility). All 5 Dockerfiles' base image bumped to `python:3.13-slim`
  to match.
- **Changed**: `.github/workflows/release-images.yml` no longer publishes
  `mnemos-core` or `mnemos` as their own separately-tagged, public ghcr.io
  packages — only `mnemos-enterprise` is published, per the 2026-09-10
  single-image-standardization decision. The intermediate images are still
  built (via Docker Buildx Bake, chaining the existing Dockerfiles as
  dependent build contexts) since `mnemos-enterprise` is built FROM them,
  they are simply no longer pushed as discoverable packages in their own
  right.

## [6.2.5] — 2026-09-11

- **Added**: `WebhookRepository` ABC (item 2 of the ongoing webhook/ABC fix
  sequence) now has full 13-method concrete implementations for
  PostgreSQL, SQLite, and MySQL/MariaDB (items 3, 4, 5). Every method
  mirrors PostgreSQL's row-per-attempt semantics (leases, writer-revision
  fencing, retry-chain convergence, repair) adapted for each backend's real
  concurrency model: `SKIP LOCKED` on Postgres/MySQL/MariaDB, `BEGIN
  IMMEDIATE` on SQLite. No production caller migration yet -- the live
  `mnemos/webhooks/*` asyncpg code is unchanged (a later item in the
  sequence).
- **Fixed**: non-Postgres backends now raise `BackendCapabilityMissing` on
  `backend.webhooks` instead of silently stranding enqueued webhook rows.
- **Bumped add-on pin**: `graeae` overlay pinned to `84b7dd79` (was
  `cee5b9e`), carrying a real production fix -- `/v1/consultations` was
  unconditionally 503ing (`"Shared consultation quota storage is
  unavailable"`) because the per-principal quota enforcement required
  Redis, which was removed as a mnemos-core dependency. The quota now
  persists through the existing backend-neutral `StateRepository` ABC
  (`state_kv`) instead, serialized by each backend's native row lock
  (`pg_advisory_xact_lock` / `SELECT ... FOR UPDATE` / `BEGIN IMMEDIATE`)
  -- no external cache dependency. The MCP `graeae_consult` tool was never
  affected (it bypasses this quota gate entirely).

## [6.2.4] — 2026-09-10

- **Added**: MySQL/MariaDB's Python-side cosine-fallback search (used when
  the database lacks native vector-distance functions -- MariaDB always,
  MySQL Community Edition) now supports the same optional Rust acceleration
  as SQLite and Postgres already had. New shared `HotSearchMixin`
  (`mnemos/persistence/hot_search.py`) replaces two near-duplicate per-row
  cosine loops in `mysql.py` and `mariadb.py`. `MNEMOS_HOT_RS_ENABLED`
  remains default-off.
- **Added**: `mnemos_native_search` (the in-repo PyO3 Rust extension,
  `mnemos-rust-ext/`) is now actually built into the published image --
  `Dockerfile.core` compiles it from source via maturin, per-architecture,
  with a hard guard against accidental QEMU-emulated builds. Previously the
  module existed in the repo but was never installed in any published
  Dockerfile, so the acceleration path above had nothing to load even when
  enabled.
- **Removed**: dead code -- `mnemos/domain/search/native_bridge.py` had zero
  real callers (only its own test and benchmark script referenced it).
  `mnemos/domain/federation/native_bridge.py` is unrelated and unaffected.

## [6.2.3] — 2026-09-10

- **Added**: `mnemos-enterprise` now builds for linux/amd64 AND linux/arm64
  as a single multi-arch OCI manifest under one tag — not a second image,
  standard `docker pull` platform resolution. Verified on real arm64
  hardware (O6N) that `oracledb` (thin mode) and `aiomysql` both work,
  including a live query against a real production Oracle database from
  an arm64 host. Only `ibm_db` (Db2) is genuinely amd64-only (no arm64
  Linux wheel; sdist build fails there) and is now installed conditionally
  by architecture instead of gating the whole image to amd64.
- **Docs**: AGENTS.md's machine-readable install guide updated to reflect
  the above — container deploys are no longer restricted to amd64, and the
  pip fallback path is framed as "smaller footprint / bare metal" rather
  than "arm64-only".

## [6.2.2] — 2026-09-10

- **Fixed**: MariaDB 11.8 `mnemos serve` could never complete schema
  provisioning — `memory_archive` and `session_memory_injections` FK'd
  `memories.id`, which this backend deliberately declares
  `CHARACTER SET ascii`, but both tables were imported unmodified from the
  shared MySQL DDL (no such override), so MariaDB refused the FK with
  errno 150 "Foreign key constraint is incorrectly formed". Fixed by
  giving both tables the same MariaDB-specific override already applied
  correctly everywhere else `memories.id` is referenced.
- **Operational** (no code change): Db2 nodes failing on
  `CREATE VECTOR INDEX ... SQL0614N` and `/health` returning
  `database_connected:false` were both provisioning gaps, not bugs — the
  database must be created with `PAGESIZE 32768` (immutable after
  creation), and `MNEMOS_DB2_DIALECT=native` must be set explicitly (the
  `compat` default's DUAL-token translation doesn't cover the literal
  liveness-probe SQL). See docs/db2-eap-recipe-2026-05-20.md.
- **Infra**: `mnemos-enterprise` is now the ONLY published container image.
  `mnemos-core`, `mnemos`, and `mnemos-stiphos` container images were
  retired from ghcr.io/ncz-os — the `mnemos-core` **pip package** is
  unaffected. arm64 / bare-metal / smaller-footprint installs use the pip
  path (`pip install mnemos-core[...]`) instead of a container; see
  AGENTS.md's decision procedure.

## [6.2.1] — 2026-09-09

Build-matrix fix for 6.2.0. `mnemos-core` published correctly at 6.2.0, but
the `mnemos` (everything) and `mnemos-enterprise` images never built: all
four overlays (`pantheon`/`knemon`/`graeae`/`charon`) pin their
`mnemos-core` dependency to the current release *line*
(`>=6.1,<6.2`) by design, and that pin needs bumping on every core minor —
it was not bumped for 6.2.0, so pip's resolver rejected `mnemos-core==6.2.0`
outright every time `Dockerfile.everything` tried to install the overlay
wheels. Bumped all four to `>=6.2,<6.3`. The release-images workflow reads
overlay commits from `.github/addons.lock.json` at the tag it builds — since
tags are an immutable reproducibility contract, the fix needed a new tag
rather than moving `v6.2.0`.

## [6.2.0] — 2026-09-09

Security-audit release. 11 fixes across mnemos-core and the bridge/tool
family, an OAuth 2.1 authorization server on the MCP edge, and the
migration-replay crash-loop fix carried over from Unreleased.

### Security — 11-finding audit round, mnemos-core + bridge family

- **`mnemos-core`**: OAuth 2.1 MCP provisioning hardening (weak
  signing-key rejection, dedicated OAuth database provisioning before
  store access, MORPHEUS dead-letter handling); `judge.py` no longer
  swallows a hot-rs size-limit `ValueError` as a benign fallback.
- **`mnemos-bridge-anthropic` / `-openai` / `-core` / `-gemini` /
  `-crewai`**: tool-policy gates inverted from denylist to allowlist —
  an invented/unrecognized tool name is now rejected by default instead
  of passing through unfiltered. `-openai` also closes a credential-drop
  fallback path; `-core` enforces HTTPS-by-default and redacts secrets
  from transport URLs; `-crewai`'s inversion was verified against the
  server's exact tool contract.
- **`mnemosctl`**: removed the `--allow-unlisted-host` bypass entirely
  and fixed a DNS-rebinding gap in `sync-from`'s host allowlist —
  previously a crafted redirect or DNS answer could route a
  bearer-credentialed sync request to a non-allowlisted host.
- **`mnemos-stiphos`**: agent identity is now cryptographically bound
  (was pure self-attestation — any token holder could impersonate any
  agent); job claims are an atomic compare-and-swap instead of two
  separate transactions; endpoint authorization added; the reaper is
  now heartbeat-aware instead of duplicate-executing live jobs.
- **`mnemos-rs`**: credential-bearing CLI flags no longer appear in
  process argv; closed a real bypass in the plaintext-HTTP-loopback
  guard where an `HTTP_PROXY`/`HTTPS_PROXY` environment variable could
  route a request the guard believed was loopback-only through an
  ambient proxy — all HTTP client builders now disable ambient proxy
  discovery.
- **`mnemos-bridge-claude-connector`**: backend-URL credentials
  (userinfo, signed-URL query params, URL fragments) no longer leak into
  log lines or exception/error text on the proxy and OAuth-validation
  paths.

### Added — OAuth 2.1 authorization server on the MCP edge

Provider-neutral OAuth 2.1: discovery, dynamic client registration,
authorization-code + PKCE (S256), refresh tokens, bearer-JWT validation.
Coexists with the legacy static-bearer path on the same MCP HTTP/SSE
edge. See `docs/connectors/chatgpt-pro-developer-mode.md` (Cloudflare
Tunnel + ngrok, including Cloudflare's Tunnel API for scripted
auto-provisioning) and `docs/connectors/codex-cli.md` (Codex-specific
setup, including the Developer Mode prerequisite Codex shares with
ChatGPT's own connector registry). `AGENTS.md` now prompts the deploying
agent to ask the operator which connectivity mode(s) — LAN stdio, the
remote OAuth gateway, or both — they want before finishing setup.

### Fixed — schema migration replay crash-loops on a seed-data unique-violation

Static seed-data migrations (e.g. `0033_subscription_plans`) are replayed
on every startup with no separate migration-tracking table. DDL
already-exists errors were already treated as benign on replay, but a
duplicate-key violation on the accompanying `INSERT` was not, across all
three backends (`23505` for Postgres/Db2, `ORA-00001` for Oracle). A
duplicate-key hit on replay means the exact row was already inserted by a
prior run — as benign as the already-handled DDL cases, since the
migration file's `INSERT` is static and deterministic.

Found debugging a Db2-backed host whose `mnemos-api` container
crash-looped forever after a restart following a partial-then-recovered
prior migration run — every retry hit `SQL0803N`/`SQLSTATE=23505` on the
same static `INSERT` and never got past schema replay to serve traffic.

## [6.1] — 2026-08-18

The 6.1 line. 175 files changed against 6.0.1, +10618/-2138.

**Read this first if you operate a fleet:** federation between 6.0 and 6.1
nodes does not work in both directions until both sides are on 6.1. A 6.0 node
refuses a 6.1 peer until it is upgraded, so plan the rollout rather than
mixing versions indefinitely. See "Federation" below.

### Security — an unauthenticated `mnemos serve` could bind a reachable interface

With authentication disabled — the default under the edge/personal profile —
every protected route receives a synthetic root principal. `mnemos serve`
nevertheless defaulted `--host` to `0.0.0.0`, and both the published images and
the quickstart compose file map that port. The documented `docker run -p
5002:5002` therefore handed full administrative access to any client that could
reach the port: read, write, and delete of every memory, root-only
administration, provider spend, and federation and webhook state.

Startup now fails closed on exactly that combination — unauthenticated **and**
bound off-host. Loopback binds are unaffected, as is an authenticated service
on `0.0.0.0`. A deliberately open port on a trusted network is still possible
via `MNEMOS_ALLOW_UNAUTHENTICATED_NETWORK_BIND=1`, named to be uncomfortable to
type. The guard is enforced in the application, not only in the CLI, so
importing the app directly cannot bypass it.

### Security — MCP served authorization decisions from a stale cache

`MCPUserContext` carries `role` and `namespace` — authorization inputs — and
was held for 300 seconds with nothing invalidating it on an ACL change.
Narrowing a principal's role, or revoking a key, kept being honoured over MCP
for up to five minutes after the change committed. The principal-context cache
is now invalidated when visibility narrows, and revoked MCP keys fail closed.

All four cache-backed reads were audited: the search cache was already
epoch-keyed, `stats:global:v2` holds no per-principal data, and the decay table
is not visibility-dependent. The MCP principal context was the one that leaked.

### Security — the secret-detection denylist is stored as digests

The denylist itself contained the plaintext values it was meant to detect.

### Federation — three defects that together stopped replication

Three independent defects compounded, and two of them failed silently.

**Compatibility is now decided on the MAJOR version.** The gate compared
`major.minor` for exact equality, so a 6.0 node refused a 6.1 node outright and
every rolling minor upgrade broke federation until an operator hand-set
`compat_mode=permissive` on each peer. Minor releases are backwards compatible
by our own versioning contract. Cross-minor peers also skip the
migrations-fingerprint comparison, which legitimately differs between minors. A
major difference still aborts, and an unreadable peer signature is treated as
unverifiable rather than implicitly compatible.

**The feed defaults to the trusted-LAN full-corpus scope.** `create_memory`
writes `permission_mode` 600 and the world-read gate requires `% 10 >= 4`, so
the feed offered nothing at all. Peers reported `{"pulled": 0}` successfully,
with no error anywhere, which is why the condition was invisible. Set
`federation_feed_include_private=false` for offsite federation, where the
narrow scope is the correct default.

**LAN peers are registrable.** `FEDERATION_ALLOW_PRIVATE` and
`FEDERATION_ALLOW_INSECURE` defaulted false, so a private fleet could not
register its own peers. Both now default true for LAN installs; set them false
for offsite federation.

The SSRF guard was split rather than loosened while doing this. Link-local
(cloud instance metadata), multicast, reserved, and unspecified addresses are
blocked on every network regardless of the flag; RFC1918 and loopback are what
the flag gates. A DNS name that resolves to 169.254.169.254 is still refused
with the flag on.

### Fixed — the published image required AVX512 and died on the first write

**Anyone running MNEMOS with `MNEMOS_EMBED_BACKEND=llamacpp` on a CPU without
AVX512 should upgrade.** That configuration serves `/health` happily and then
kills itself on every write.

`llama-cpp-python` is the one base dependency that compiles from source, and
ggml defaults to `GGML_NATIVE=ON` — `-march=native` against the *build*
machine. The published image therefore contained instructions the target CPU
could not execute.

The failure mode is what made this expensive to find:

- `import llama_cpp` **succeeds**, so startup completes and `/health` returns
  200. The container looks perfectly healthy.
- The SIGILL fires on the first *call* into `libllama`, which happens when
  something embeds — that is, on the first write.
- uvicorn dies, the supervisor restarts it, `/health` goes green again, and the
  client sees an empty response with no error anywhere.

The build now pins an explicit, portable baseline instead of inheriting the
build machine's instruction set: `GGML_NATIVE=OFF` with AVX, AVX2, FMA, and
F16C on for amd64 (Haswell-era, 2013) and AVX512 explicitly off. arm64 ignores
those flags and keeps its NEON baseline. `GGML_NATIVE=OFF` is the load-bearing
part — without it the build silently inherits whatever hardware built it, which
is not a property anyone can see by reading the Dockerfile.

**Operator note:** the immediate workaround without upgrading is
`MNEMOS_EMBED_BACKEND=http` pointed at an embedding server running the same
model, which keeps stored vectors compatible. Switching *model* is not safe —
two models at the same dimensionality produce mutually incompatible vector
spaces (see 6.0.1).

### Fixed — a dead rate-limit store took the whole API down

`Dockerfile.core` sets `MNEMOS_PROFILE=server`, which resolves
`rate_limit.storage_uri` to `redis://localhost:6379/1`, but the
single-container image ships no Redis. Every request then raised
`ConnectionError` inside SlowAPI's limit check.

`SlowAPIMiddleware` resolves the handler for such an error by **exact type**:

```python
except Exception as e:
    exception_handler = app.exception_handlers.get(
        type(e), _rate_limit_exceeded_handler
    )
```

`main.py` registers the fail-open handler only for `RateLimitExceeded`, so a
`ConnectionError` matched nothing, slowapi fell back to its own handler, read
`exc.detail`, and raised `AttributeError: 'ConnectionError' object has no
attribute 'detail'` straight out of `dispatch`. The result was an unhandled
**500 on every route, `/health` included**, from a container that had reported
"Application startup complete". Registering the handler for `Exception` does
not help either: the lookup is not subclass-aware, and the set of errors an
arbitrary storage backend can raise is not enumerable.

The fix is at the limiter. `_FailOpenLimiter._check_request_limit` re-raises
`RateLimitExceeded` and swallows everything else with a loud warning, so
slowapi never sees a non-`RateLimitExceeded` exception at all. This covers the
`@limiter.limit()` decorator path as well as the middleware path. Swallowing
alone is not sufficient — the middleware treats "no exception" as "limits were
evaluated" and proceeds to
`_inject_headers(response, request.state.view_rate_limit)`, state that only the
aborted check sets. `_inject_headers` is now a no-op when no limit was
evaluated.

Rate limiting is a protective measure: losing its store now degrades to
"unlimited" and says so in the log, never to "the API is broken". The image
also defaults to `memory://`. Genuine limit violations still return 429.

`tests/test_rate_limit_middleware_store_outage.py` drives real requests through
`SlowAPIMiddleware` with a store that raises, and fails against the stock
limiter.

### Fixed — hard deletion was broken on SQLite, the default backend

The GDPR resweep called the `soft_delete_target` and `count_live_target_rows`
primitives, which bind asyncpg-style (`$1` placeholders, variadic params). On
aiosqlite that raised `TypeError: Connection.execute() takes from 2 to 3
positional arguments but 4 were given`, so no hard deletion could ever complete
on the backend the published images use by default. It now calls the
backend-neutral `_soft_delete` and `_scope_counts` pair, which is what its own
docstring already described.

### Fixed — Oracle schema migrations

Migrations carry no applied-state table: the ordered SQL list is re-run on
every start, so every statement must be idempotent.

`0050_lifecycle_workers.sql` relaxes a column with `ALTER TABLE
deletion_requests MODIFY (memory_id NULL)`. Oracle rejects a nullability change
that is already satisfied, where Postgres accepts `DROP NOT NULL` idempotently:

```
ORA-01451: column to be modified to NULL cannot be modified to NULL
```

A fresh install therefore aborted at that statement, and an existing install
started exactly once — the first replay made the column nullable, and every
start after that hit ORA-01451 and aborted. `ORA-01451` and `ORA-01442` are now
benign on replay for `ALTER` statements, including when the statement begins
with SQL comments, which defeated the first attempt at this fix because the
leading `--` lines meant it never matched `startswith("ALTER ")`.

### Fixed — migrations are replayable

Three statements were not idempotent, and each raised "already exists" against
a real 6.0.1 database: two `CREATE INDEX` and one `ADD CONSTRAINT`. The
consequence was not cosmetic — psql aborts the surrounding transaction on
error, so every remaining statement in that file was skipped, silently, and
differently depending on how far a previous run had got.

### Fixed — deletion workers could not claim work on Oracle

Both deletion workers went to `error` on their first tick, and `/health`
reported `degraded`:

```
ORA-02014: cannot select FOR UPDATE from view with DISTINCT, GROUP BY, etc.
```

The claim branch already knew Oracle rejects `FETCH FIRST` combined with
`FOR UPDATE`, and built this instead:

```sql
SELECT * FROM (SELECT * FROM deletion_requests WHERE ... ORDER BY ...)
WHERE ROWNUM <= 1 FOR UPDATE SKIP LOCKED
```

That has the same defect. The lock still targets an inline view, and the
`ROWNUM` inside it is enough to raise ORA-02014 on its own. Oracle now locks
the base table, with the ordering and the limit moved into a scalar subquery —
a predicate, not a locked relation. An empty queue yields NULL, so `id = NULL`
matches nothing and the caller sees "nothing to claim", the same result the
other dialects produce.

### Fixed — Db2 no longer depends on Oracle compatibility mode

Db2 shared the Oracle branch, so it inherited `ROWNUM` — which on Db2 exists
*only* under `DB2_COMPATIBILITY_VECTOR=ORA`. That made the deletion worker
depend on an instance-wide Oracle-compatibility setting that a Db2 deployment
is under no obligation to enable. On a stock instance it would have failed.

Db2 now emits native SQL:

```sql
... ORDER BY ... FETCH FIRST 1 ROWS ONLY
FOR UPDATE WITH RS USE AND KEEP UPDATE LOCKS SKIP LOCKED DATA
```

`KEEP UPDATE LOCKS` takes the row lock at read time so two workers cannot both
read the row and race to the UPDATE; `SKIP LOCKED DATA` makes the others step
over it rather than block.

The generated statement was executed against a live instance of every supported
backend rather than merely asserted in a unit test:

| Backend | Result |
|---|---|
| Oracle 23ai EE | old form raises ORA-02014; new form returns the row |
| Db2 CE 12.1 | accepted; uses no compatibility-mode construct |
| PostgreSQL 16 | unchanged, passes |
| MariaDB 11 | unchanged, passes |

`tests/test_deletion_claim_sql_dialects.py` pins the generated shape for all
four dialects and fails against the old code: `FOR UPDATE` must sit outside
every subquery, Db2 must not emit `ROWNUM`, the queue ordering must survive,
Postgres and MySQL/MariaDB must be untouched, and the hard-delete branch must
still bind `restore_by` exactly once.

### Fixed — Db2 could not migrate: reorg-pending after the lifecycle ALTERs

`0050_lifecycle_workers.sql` issues nine consecutive `ALTER TABLE`s against
`deletion_requests` and then creates an index on it. Db2 puts a table into
reorg-pending state after REORG-recommended ALTERs and refuses everything else
on it until a REORG runs:

```
SQL0668N Operation not allowed for reason code "7"
on table "DB2INST1.DELETION_REQUESTS"
```

The executor now recognises that error, reorganises the named table, and
retries the statement once. This is handled in code rather than by adding a
`REORG` to the `.sql` deliberately: migrations replay on every start, so an
unconditional REORG would rewrite the table on every boot. Reacting to the
error means it runs only when Db2 actually asks for it.

### Fixed — MariaDB could not create two tables: foreign-key charset mismatch

```
(1005, "Can't create table `mnemos`.`memory_archive`
 (errno: 150 \"Foreign key constraint is incorrectly formed\")")
```

The MariaDB backend declares `memories.id VARCHAR(64) CHARACTER SET ascii` but
inherits most of its table definitions from the MySQL module, where columns
carry no charset clause and take the database default (utf8mb4). MySQL requires
a foreign key and its referent to agree on charset *and* collation.

Six tables reference `memories(id)`. Four were already redefined with ascii
columns; `memory_archive` and `session_memory_injections` were left inherited,
and those are exactly the two that failed. Both are now overridden.
`session_memory_injections.session_id` stays utf8mb4 on purpose — `sessions.id`
really is utf8mb4, and each FK column must match its own referent rather than a
single project-wide charset. `migrations_mysql/0050_lifecycle_workers.sql`
carried the same omission.

### Fixed — a MariaDB node could not be given a federation peer

`POST /v1/federation/peers` returned HTTP 500 on MariaDB:

```
(1064, "You have an error in your SQL syntax; check the manual that
 corresponds to your MariaDB server version for the right syntax to use
 near 'JSON),\n CAST(NULL AS JSON), 1, 300, 'strict', ...' at line 6")
```

`MariadbFederationRepository` inherits its SQL from the MySQL repository, which
binds JSON columns as `CAST(%s AS JSON)`. MySQL has a real JSON type and
accepts that; MariaDB does not implement the cast at all — its JSON type is an
alias for LONGTEXT with a `json_valid()` CHECK, so the cast is both unsupported
and unnecessary. Because peer creation was the only way to tell a node about a
peer, the failure was total rather than partial: a MariaDB node could never
federate.

The JSON bind and the JSON-column read expression are now overridable class
attributes; MariaDB overrides both, MySQL keeps the cast.
`tests/test_mysql_family_json_binding.py` pins the split, asserts the two
dialects genuinely differ so they cannot be collapsed back together, and
asserts on the source of `create_peer` and `update_peer` — an inline cast would
bypass the override and fail only on a live MariaDB, which CI does not have.

### Fixed — federation sync failed on MariaDB with an AttributeError

```
AttributeError: 'MariadbBackend' object has no attribute 'audit_chain'
```

`domain/federation.py` guards its audit write with
`backend.audit_chain is not None`, which requires the attribute to exist. The
persistence backends are bare classes rather than subclasses of the type that
declares the property, so each one has to define it: SQLite, PostgreSQL, and
Oracle do, and Db2 inherits Oracle's. The MySQL family defined neither, so
MariaDB raised instead of answering. Every sync that applied a mutation
returned HTTP 503, which meant a MariaDB node could not pull a single memory
even once its peer existed.

`MysqlBackend` now implements the property and returns `None`, which is what
the base class documents for a backend that has not shipped audit-chain rows;
callers treat it as `MNEMOS_AUDIT_CHAIN=off`.
`tests/test_backend_audit_chain_attribute.py` asserts every backend exposes it,
that it is a property rather than a method (a bound method is never `None`, so
the guard would silently take the wrong branch), and that the MySQL family
answers `None` rather than raising.

### Fixed — the GRAEAE consultation audit chain never verified

Three components disagreed. The writers hashed
`sha256(prev + prompt_hash + response_hash)`; the verifier computed an HMAC over
eight ordered fields; and `fetch_audit_chain` did not even SELECT four of those
fields. The verifier therefore hashed `None` for half its inputs and rejected
every row ever written. The hashing now lives in `mnemos/core/audit_chain.py`,
shared by the writers and the verifier, is signed with the algorithm the
verifier actually checks, and is versioned. The Oracle writer was ported to the
keyed v2 chain.

### Fixed — assorted correctness

- **Postgres** advertises the `supports_webhooks` capability flag it implements.
- **MySQL/MariaDB** no longer fail every start over a single unsupported layer.

### Resilience — NATS

- Circuit-breaker failure counts reset on success, so a recovered endpoint stops
  being treated as failing.
- Concurrency-slot leases are renewed while a call is in flight, instead of
  expiring under a long call.
- The visibility epoch moved from a Redis `INCR` to NATS JetStream KV.
- Degradation now enforces real limits rather than nominal ones.

### Performance

- **Bulk create** batches embeddings and commits in a single transaction.
- **Webhook delivery** batches inserts and publishes to NATS post-commit.
- **CHARON** route surface can be declined, so small hosts do not pay for it.
- **openvino** dropped from the `full` extra; it is a large dependency that most
  installs do not use.

### Architecture and hygiene

- **Layering is enforced and clean**: all 7 import-linter contracts pass.
  `persistence` no longer imports `domain` (the archive record format moved down
  to `mnemos/persistence/archive_format.py`) and no longer imports `workers`
  (the deletion primitives and the SQL they sweep moved down to
  `mnemos/persistence/deletion_ops.py`, which is where connection-level SQL
  belongs).
- **env-discipline restored**: all process-environment access routes through
  `core.config`.
- **ruff** rule families are selected explicitly rather than inherited.

### Platform

- Verified building and serving on **native aarch64** (CIX Sky1): the image
  builds, the container reports healthy, and `/health` returns 200.
- Containers are the only distribution; native single-binary builds were
  dropped.
- CI no longer caches `.venv`, which was causing intermittent
  missing-dependency failures, and now installs the `persephone` extra. Without
  it pytest hit a collection error and aborted the entire run, reporting
  "7 skipped, 1 error" while 3000+ tests never executed.

### Known issues at this release

- **CHARON `/v1/export` is Postgres-only.** On Oracle and Db2 it returns 503
  `"Database pool not available"`, which reads as a transient outage but is
  actually by-design unsupported — the route uses raw asyncpg SQL. An
  Oracle-backed host cannot be backed up through the native export path; use
  Data Pump.
- **The MySQL-family charset split is not fully resolved:** `memories.id` is
  ascii while `sessions.id` is utf8mb4 on the same database, because one is
  overridden by the MariaDB module and the other inherited. This is
  self-consistent and working, but any new table referencing either must pick
  its charset per column. Unifying them would need an ALTER migration for
  existing installs.
- **`test:multi-worker` is advisory** (`allow_failure: true`) and the smoke has
  not yet been observed passing end to end.

## [6.0.1] — 2026-07-10

### Fixed — `_LlamaCppBackend` embeddings missing L2-normalization

`mnemos/runtime/embedder.py`'s `_LlamaCppBackend._embed_sync` returned
`llama_cpp.Llama.create_embedding()`'s raw output unnormalized, unlike
`_OpenVINOBackend._embed_sync` and `_CixNpuBackend._embed_sync`, which
both L2-normalize. Any deployment on `MNEMOS_EMBED_BACKEND=llamacpp`
(the in-process path for AMD ROCm / NVIDIA CUDA / CPU hosts per the
2026-05-21 in-process-embedding architecture decision) stored
correctly-shaped but wrong-magnitude vectors.

`mnemos/api/routes/memories.py`'s `score_to_similarity()` converts a
backend's raw distance to a similarity via `sim = 1.0 - (v*v)/2.0` for
the `euclidean_unit` metric — valid only when both vectors are unit
length (max distance ≈ 2). Un-normalized llama.cpp vectors produced raw
distances around 20+, so `sim` came out deeply negative, clamped to
`0.0`, and fell below `effective_semantic_floor()` (default 0.65) on
every query. `insert_memory` succeeded and the vector really was
stored (confirmed via direct `VECTOR_DIMENSION_COUNT()` / raw
`VECTOR_DISTANCE` queries) — `semantic_search` just silently returned
zero rows, with no exception or log line anywhere in the stack.

Fix: `_embed_sync` now L2-normalizes its output, matching the other
two in-process backends.

**Operator note:** any memories written under `MNEMOS_EMBED_BACKEND=llamacpp`
before this fix have wrong-magnitude vectors permanently stored and
will not surface in search until re-embedded/backfilled. Separately —
not a code bug, but a deployment trap this fix's investigation
surfaced — switching embedding *backend* is not the same as preserving
the embedding *model*: two different models at the same dimensionality
(e.g. bge-m3 vs bge-large-en-v1.5, both 1024-dim) produce mutually
incompatible vector spaces, so a host with an existing corpus must
migrate to a backend serving the *identical* model or run a full
re-embed.

Pinned by `tests/test_inprocess_embedder.py::test_real_embed_is_l2_normalized`.

### Fixed — Webhook deliveries limit cap + capabilities GIN index (#205)

Two LOW audit findings (`mem_1778221719390_8cb1ba`) bundled.

(a) `mnemos/api/routes/webhooks.py:list_deliveries` — the
`limit: int = 50` parameter had no caller-side bound. A caller
could pass `limit=10_000_000` and pull a multi-million-row
delivery dump in one round-trip. Capped at 200 with
`Query(50, ge=1, le=200)` matching adjacent listing endpoints
(`memories.py` uses `ge=1, le=500`; the webhook endpoint is the
operational shape with smaller pages).

(b) `model_registry.capabilities @> $3` containment queries (used
by `providers.py:106` for provider/model discovery) had no GIN
index. As the registry grows (provider syncs, model retirements)
this can degrade to seq-scan. Added
`migrations_v5_3_5_model_registry_capabilities_gin.sql`
(`CREATE INDEX IF NOT EXISTS ... USING GIN (capabilities)`),
registered in `mnemos/installer/db.py` canonical loader and in
both `docker-compose.yml` + `docker-compose.staging.yml`
(initdb mount + `postgres-upgrade` apply step) so existing
volumes get the index too. SQLite path is unaffected (no
TEXT[] column there).

Pinned by `tests/test_webhooks_limit_and_capabilities_gin.py`
(4 tests): the FastAPI `Query(...)` `ge`/`le` bounds, the
migration file exists with `CREATE INDEX ... USING GIN`,
registration in installer's canonical list, ordering after
`v5_3_4`. The pre-existing
`tests/test_migration_lists_sync.py` was updated to include
the new migration.

### Fixed — GC stale `(principal, tool)` keys in MCP rate-limit buckets (#204)

Audit LOW finding (`mem_1778221719390_8cb1ba`) at
`mnemos/mcp/tools/_security.py:16`: ``_TOOL_RATE_BUCKETS`` was a
``defaultdict(deque)`` that pruned timestamps inside each deque on
every touch but never dropped the (principal, tool) keys themselves.
A high-churn principal flow (CI matrix, rotating tokens) leaked
memory — small per-entry, monotonically growing for the lifetime
of the process.

Fix: amortized periodic sweep (`_gc_stale_buckets`) every 256
touches. Drops buckets whose newest timestamp is past the cutoff
(principal stopped calling) plus any empty buckets (a
``defaultdict`` lookup that created the entry but the touch raised
before the append). A hard cap at 4096 triggers a fallback
`_evict_oldest_buckets` pass that drops the oldest-by-last-
timestamp entries until the dict is at half-cap.

Pinned by `tests/test_mcp_rate_bucket_gc.py` (6 tests):
constants in sane range, sweep drops past-cutoff buckets, sweep
drops empty buckets, beyond-cap eviction drops the oldest by
last-timestamp, periodic sweep actually fires every Nth touch,
hot-path rate-limit semantics unchanged.

### Fixed — MCP principal context cache TTL + size bound (#203)

Audit MED finding (`mem_1778221719390_8cb1ba`) at
`mnemos/mcp/http.py`: `_principal_context_cache` was an unbounded
`dict[str, MCPUserContext]` that NEVER expired. Operator role /
namespace changes were hidden for the lifetime of the process,
and high-churn principal-id flow (token rotation, CI matrix)
could grow the cache without bound.

Fix: TTL = 300s + size cap = 1024. New `_principal_cache_get`
and `_principal_cache_set` helpers handle expiry on read,
half-oldest eviction on cap-overflow, and a `_monotonic` clock
indirection so tests can advance time without sleeping.

Backward compat: tests under
`tests/test_mcp_user_passthrough.py` and
`tests/test_mcp_nats_sse.py` historically did
`cache[key] = MCPUserContext(...)` (bare entry, not tuple). The
get helper treats bare entries as never-expires so those tests
keep passing without churn.

Pinned by `tests/test_mcp_principal_cache_ttl.py` (5 tests):
TTL/cap constants in sane range, set + within-TTL get returns
the context, past-TTL get evicts and returns None, beyond-cap
set evicts oldest and stays at-or-below cap, bare-context
backward compat still works.

### Fixed — Postgres `semantic_search` embedding-dim guard (#202)

Audit MED finding (`mem_1778221719390_8cb1ba`) at
`mnemos/persistence/postgres.py:semantic_search`: the path cast
arbitrary-length embeddings to `vector` without validating
against the configured dim. `SqliteMemoryRepository` already had
`_require_dim` for this exact case; the Postgres path was the
asymmetric gap.

Without the guard, an embedding-endpoint switch (e.g. operator
points `INFERENCE_EMBED_HOST` at a different model whose dim
doesn't match the schema-sized column) surfaces as a generic
asyncpg `DataError` from the `<=>` cast layer. With the guard,
the path raises a Python `ValueError` naming the actual vs
expected dim and the remediation steps (verify
`INFERENCE_EMBED_HOST` / restart with matching
`MNEMOS_EMBEDDING_DIM` / swap the embedding endpoint back).

Mirrors the SQLite-path `_require_dim` shape so MNEMOS surfaces
the same operator-facing message regardless of profile.
`PostgresBackend.__init__` now plumbs
`settings.database.embedding_dim` into the memory repo (with a
defensive fallback to None for stripped-down test settings).

Pinned by `tests/test_postgres_semantic_search_dim_validation.py`
(6 tests): no-op when unset, short/long vector raises with
operator-friendly message, exact-match passes, message names
remediation steps, source-level guard that the
`_require_dim` call is the first statement of `semantic_search`.

### Fixed — `BulkCreateRequest.memories` capped at 1000 (#201)

Audit MED finding (`mem_1778221719390_8cb1ba`):
`BulkCreateRequest.memories` had no `max_length` cap, unlike
newer hardened request fields. The `/v1/memories/bulk` handler
iterates the list with one transaction per memory (N+1 writes +
publishes), so an unbounded request can open thousands of round-
trips through dedup + insert + version trigger + webhook outbox.

Cap matched to the compression-enqueue admin pattern (1000 ids
max). Validation rejects over-cap requests at the Pydantic
boundary as 422 before any auth/RLS work happens. The deeper
fix — bulkifying into a single SQL statement — is tracked
separately because it changes partial-failure semantics across
the batch.

Pinned by `tests/test_bulk_create_max_length.py` (4 tests):
1001 items rejected, exactly 1000 accepted, 1/100 under cap
accepted, source-level guard that the literal `max_length=1000`
remains in the model definition.

## [5.0.1] — 2026-05-08


### Fixed — Webhook DNS validation now bounded by WEBHOOK_DNS_TIMEOUT (#200)

Audit MED finding (`mem_1778221719390_8cb1ba`): `mnemos/webhooks/
validation.py:54` `_resolve_addrs()` called `loop.getaddrinfo()`
without `asyncio.wait_for`, so slow DNS could stall the async
webhook validation path indefinitely. The configured timeout
(`WEBHOOK_DNS_TIMEOUT`, default 10.0s, lives in
`_WebhookSettings.dns_timeout`) was used by
`_derive_lease_defaults` for lease-budget arithmetic but never
applied to the actual resolution.

Fix: wrap the `getaddrinfo` call in `asyncio.wait_for(...)` with
the configured timeout. Translate the resulting
`asyncio.TimeoutError` into a 422 `HTTPException` with a
distinct `"url host DNS resolution timed out"` detail so
operator logs distinguish slow-DNS from un-resolvable-host.

NB: the timeout `except` clause must come BEFORE the
`(socket.gaierror, OSError)` catch — in Python 3.11+
`asyncio.TimeoutError` aliases builtin `TimeoutError` which is
an `OSError` subclass. Without the explicit ordering the timeout
path silently degrades into the generic
`"url host could not be resolved"` message.

Pinned by `tests/test_webhook_dns_timeout.py` (3 tests):
hang→TimeoutError under tiny `dns_timeout`, TimeoutError→422
translation with the specific detail string, fast resolution
still returns the address list.

### Fixed — Starlette 1.0 compat + pydantic-settings precedence pin (#199)

Surfaced by a fresh-install load test on a staging node (Python 3.13 +
Postgres 17 + clean `pip install -e .[dev,server,edge,...]`).
Two real downstream regressions hidden by stale local
dependency pins:

1. **Starlette 1.0 removed `on_shutdown=`** — `mnemos/mcp/http.py:686`
   passed `on_shutdown=[_drain_audit_tasks_on_shutdown]` to
   `Starlette(...)`. That kwarg was deprecated in 0.x and removed
   in 1.0; fresh installs pull 1.0 → `TypeError:
   Starlette.__init__() got an unexpected keyword argument
   'on_shutdown'` → 9 hard failures across `test_mcp_nats_sse`,
   `test_mcp_http_health`, and `test_connector_smoke`. Local env
   had Starlette 0.x where the deprecation warning fired but
   tests passed.

   Fix: converted the audit-drain hook to an `@asynccontextmanager`
   `_mcp_http_lifespan(app)` that yields then awaits
   `_drain_audit_tasks_on_shutdown()` on exit. Starlette
   constructor now uses `lifespan=_mcp_http_lifespan`. Behavior
   identical — drain still runs on shutdown — but compatible
   with Starlette 1.0+.

   Updated `tests/test_mcp_audit_log.py::
   test_http_transport_registers_drain_on_shutdown` to assert the
   new shape (`lifespan=_mcp_http_lifespan` + `await
   _drain_audit_tasks_on_shutdown()` inside the context manager).

2. **pydantic-settings 2.12 inverted env vs init-kwarg precedence**
   — between 2.11 and 2.12, the rule for `validation_alias` env
   vars vs constructor kwargs flipped. MNEMOS instantiates
   `_DatabaseSettings(**db_section)` from TOML (line 724) and
   relies on `PG_BACKEND` / `PG_DSN` / etc. env vars to override
   empty/inherited TOML values. On 2.12+ env vars no longer
   override init kwargs.

   Fix: pinned `pydantic-settings>=2.0.0,<2.12` in pyproject.toml
   with an inline comment explaining why. The runtime override
   path is preserved; lifting the pin requires either upgrading
   to a precedence-agnostic config-loading shape or accepting
   the new precedence rule as the documented behavior.

   Test:
   `tests/test_postgres_embedding_dim.py::test_runtime_settings_pg_backend_overrides_toml_init`
   was already pinning the expected behavior — it just failed
   silently against modern pydantic-settings on the local box
   because the local pin was stale.

**Load-test results on staging** (HEAD `110651c` + this slice):
- All 2521 unit/integration tests pass on Python 3.13 + clean
  install + the 23-tool MCP registry from `_TOOL_ORDER`.
- ruff clean.
- Live serve on :5202 against fresh `mnemos_v532_barrage`
  Postgres DB. /health 200, auth probes 401/200, POST/search/
  bulk-create/export/stats all return correct shapes. 100
  OpenAPI paths.
- Server log shows only expected configuration warnings (no
  SESSION_SECRET, no INTERNAL_AUDIT_TOKEN, Redis fallback) and
  zero ERROR-level events, zero tracebacks.

### Fixed — Aspirational endpoint references marked historical (#198)

Surfaced by the deep documentation-sweep codex audit at HEAD
`de13b51` (saved as MNEMOS `mem_1778221719446_2cdcad`). Two doc
surfaces described REST endpoints that don't exist on the daemon:

- `docs/DREAM_STATE_DESIGN.md` (the original Jungian-framed
  divergent-ideation design) describes
  `/v1/dreams/{version_id}/promote`,
  `/v1/dreams/{version_id}/acknowledge`, and
  `/admin/dreams/run`. None of those exist; the shipped MORPHEUS
  subsystem uses `/v1/morpheus/runs*` + `/admin/morpheus/runs`
  (`mnemos/api/routes/morpheus.py:156, 190, 282, 334`). Added an
  inline "did not ship as designed" callout at §9 so the
  promotion-workflow section's endpoint names are clearly
  forward-looking, plus a "[Shipped as `/admin/morpheus/runs`]"
  inline mark on §X's bullet list.
- `docs/connectors/chatgpt-pro-developer-mode.md` and
  `docs/connectors/README.md` describe an experimental
  `mnemos-tunnel-setup` helper that calls daemon-side
  `/admin/tunnels/*` endpoints. As of v5.3.2 the
  `mnemos.tunnels.ngrok_bridge` module + the daemon-side
  endpoints are NOT implemented; the script is aspirational.
  Reworded both doc references to make this explicit and steer
  operators to the manual `mnemos serve mcp-http` + ngrok path
  that works today.

This is the deferred half of the #194 endpoint-name slice — at
that time the audit-driven scope was doc-name correction, while
this slice surfaces the underlying script + missing-endpoint
contract. Keeping the design content as-is preserves the
intentional historical narrative; only the framing was tightened
so future readers don't grep for non-existent routes.

Pinned by `tests/test_doc_aspirational_endpoints_marked.py`
(4 tests): "did not ship as designed" callout near `/v1/dreams/*`
+ live `/admin/morpheus/runs` named; "currently inert" /
"not implemented" warnings near `/admin/tunnels/*` in both
connector doc surfaces; live morpheus routes still in
`mnemos/api/routes/morpheus.py`.

### Fixed — MCP tool-count + hooks-package doc drift (#197)

Surfaced by the deep documentation-sweep codex audit at HEAD
`de13b51` (saved as MNEMOS `mem_1778221719446_2cdcad`). Live MCP
`TOOL_REGISTRY` has 23 tools as of HEAD `07e1154`, but the docs
were stuck in two prior eras:

- 18-tool claims pre-dated the addition of `pantheon_list_models`,
  `pantheon_route_explain`, `kronos_anomalies`, `kronos_forecast`,
  and `recommend_model`.
- 22-tool claims pre-dated the addition of `list_deletions`.

Fixed:

- `README.md` — top-level package layout dropped the (removed)
  `hooks` subpackage; current-state v5.x description; MCP tool
  enumeration now includes `list_deletions`; "18 tools" claims
  on lines 682 + 701 → 23.
- `ROADMAP.md` — cross-tenant security gates "across 22 tools"
  → 23 (with `list_deletions` added to the example list);
  "22 tools from one canonical registry" line → 23.
- `docs/SPECIFICATION.md` — Module-tree dropped `hooks/` (already
  removed in #182); "18 tools from `mnemos/mcp/tools/`" → 23;
  "MCP (stdio and HTTP/SSE, 18 tools)" section heading → 23.
- `docs/connectors/README.md` — "Source of truth" path now
  includes `kronos.py` and `deletions.py` alongside
  memory/kg/dag/models; "canonical 18-tool registry" → 23.

Historical `hooks` mentions in v4.0.0/v4.1.1 "what shipped"
sections of README + ROADMAP are deliberately preserved — they
describe what was real at those tagged releases.

Pinned by `tests/test_doc_mcp_tool_count.py` (4 tests):

- No stale "X tools" / "X MCP tools" count in operator docs
  (live count read at runtime via `len(TOOL_REGISTRY)`).
- `docs/connectors/README.md` "source of truth" line names all
  six canonical MCP tool modules.
- `README.md` MCP enumeration includes `list_deletions`.
- `TOOL_REGISTRY` keeps the canonical tool set.

### Fixed — Doc module-path drift + broken cross-links (#196)

Surfaced by the deep documentation-sweep codex audit at HEAD
`de13b51` (saved as MNEMOS `mem_1778221719446_2cdcad`). Operator
+ architecture docs referenced module paths that no longer exist
in the v4 package layout, plus several broken cross-links to
docs that were never written.

Module-path corrections:

- `docs/MEMORY_ARCHITECTURE.md` named `mnemos/api/lifecycle.py`.
  Updated to describe the actual split:
  `mnemos/core/lifecycle.py` (boot/shutdown + globals),
  `mnemos/api/lifecycle_hooks.py` (FastAPI startup/shutdown),
  and `mnemos/api/main.py` (`add_middleware` registration).
- `docs/OPERATIONS.md:841` named `mnemos/api/observability.py`;
  corrected to `mnemos/core/observability.py`.
- `docs/OBSERVABILITY.md:249` named `mnemos.api.lifecycle._cache`;
  corrected to `mnemos.core.lifecycle._cache`.
- `docs/OBSERVABILITY.md:251` named `mnemos.domain.graeae.providers`
  (no such module). Replaced with the live
  `mnemos.domain.graeae.provider_worker` +
  `mnemos.domain.graeae.provider_sync`.
- `docs/MEMORY_EXPORT_FORMAT.md:594` referenced `mnemos.mpf`.
  Real portability code lives under `mnemos.domain.portability`.
  Same file's `tools/mpf_dump.py` / `tools/mpf_load.py` updated to
  `mnemos/tools/memory_export.py` / `mnemos/tools/memory_import.py`
  / `mnemos/tools/mpf_validate.py`.
- `docs/history/V3_5_CHARTER.md:328` + `docs/history/V3_6_CHARTER.md:141` show
  `python3 -m mnemos.iris.server` as a planned MCP server. The
  module was never implemented; added a "historical" note next
  to each block pointing readers at the live MCP model tools at
  `mnemos/mcp/tools/models.py`.

Broken cross-links:

- `DOCUMENT_IMPORT_GUIDE.md:339-340` linked to `./API.md#memories`
  and `./SEMANTIC_SEARCH.md` — neither file exists. Replaced with
  `API_DOCUMENTATION.md` (root) and `docs/SPECIFICATION.md`.
- `docs/OPERATIONS.md:838-839` named `docs/ARCHITECTURE.md`,
  `docs/API.md`, and `examples/` in the contributor reference;
  none of those paths exist. Replaced with the live docs:
  `README.md`, `docs/MEMORY_ARCHITECTURE.md`,
  `docs/SPECIFICATION.md`, `API_DOCUMENTATION.md`, and the live
  FastAPI OpenAPI spec at `/docs` on a running instance.

Pinned by `tests/test_doc_module_paths_match_code.py` (10 tests):
5 forbidden module-path strings × no-references-anywhere; 2
unqualified pre-restructure prefixes (`api/observability.py`,
`api/auth.py`); no `mnemos.mpf`; live module paths actually exist;
charter docs keep the "never implemented" callout near
`mnemos.iris.server`.

### Fixed — Doc env-var drift (PG_* runtime + MNEMOS_API_KEY) (#195)

Surfaced by the deep documentation-sweep codex audit at HEAD
`de13b51` (saved as MNEMOS `mem_1778221719446_2cdcad`).

- `docs/SPECIFICATION.md` listed `MNEMOS_DB_HOST/PORT/NAME/USER/
  PASSWORD` and `MNEMOS_KEY` as runtime config. The runtime
  `_DatabaseSettings` class in `mnemos/core/config.py` uses
  `env_prefix="PG_"`, so the canonical runtime names are
  `PG_HOST/PG_PORT/PG_DATABASE/PG_USER/PG_PASSWORD`. The API key
  is `MNEMOS_API_KEY` (`MNEMOS_KEY` is only used by
  `tests/test_live_e2e.py`, not fleet config). Updated the
  Bind+DB and Auth subsections to match.
- `DEPLOYMENT.md` showed `PG_POOL_SIZE=50` in the production
  `.env` example; replaced with `PG_POOL_MIN=5` + `PG_POOL_MAX=50`
  per the actual `_DatabaseSettings.pool_min_size` /
  `pool_max_size` validation aliases.
- `docs/OBSERVABILITY.md` named `MNEMOS_DB_POOL_MAX_SIZE` as the
  pool cap; corrected to `PG_POOL_MAX`.
- `docs/OPERATIONS.md` restore-test command set
  `MNEMOS_DB_NAME=mnemos_restore_test`; corrected to
  `PG_DATABASE=...`.
- `docs/MEMORY_ARCHITECTURE.md` claimed operators select the
  compression engine via `MNEMOS_COMPRESSION_ENGINE`. No such
  env var is read anywhere; the engine choice runs through the
  contest mechanism (every registered engine produces a
  candidate; best-by-quality wins). Reworded to describe the
  contest, kept the `MNEMOS_JUDGE_MODE` reference (real, lives
  at `_CompressionSettings.judge_mode`).

Note: `MNEMOS_DB_*` is a legitimate INSTALLER alias accepted by
`mnemos/installer/__main__.py` for env-only deploys; it is not
the runtime-config shape. The CHANGELOG entry from a4eaf5b that
mentions both names side-by-side is therefore historically
accurate and kept as-is.

Pinned by `tests/test_doc_env_vars_match_config.py` (3 tests):
PG_POOL_MIN/MAX validation aliases live; `_DatabaseSettings`
keeps `env_prefix="PG_"`; no forbidden env names
(`MNEMOS_DB_POOL_MAX_SIZE`, `PG_POOL_SIZE`, `MNEMOS_KEY`,
`MNEMOS_COMPRESSION_ENGINE`) appear in operator/runtime docs.

### Fixed — Endpoint-name corrections in connector + portability docs (#194)

Surfaced by the deep documentation-sweep codex audit at HEAD
`de13b51` (saved as MNEMOS `mem_1778221719446_2cdcad`).

- `docs/MEMORY_EXPORT_FORMAT.md` (lines 377, 579) said
  `POST /v1/export`. The live route is `GET /v1/export` per
  `mnemos/api/routes/portability.py:41`.
- `docs/connectors/openai-custom-gpt.md:184` referenced
  `/v1/health` for an auth probe. Health is unversioned
  (`/health`).
- `docs/connectors/{claude-desktop,cline,continue,cursor}.md`
  + `docs/connectors/README.md` all referenced
  `/v1/mcp/discovery`. That route does not exist — MCP
  discovery is the protocol's `tools/list` JSON-RPC method
  over SSE/stdio, not a REST endpoint. Replaced the curl
  examples with two practical checks: `/health` for server-up
  + a Python one-liner against the canonical `TOOL_REGISTRY`
  (`python3 -c 'from mnemos.mcp.tools import TOOL_REGISTRY;
  ...'`). The connectors README's reference to a now-missing
  `mnemos serve mcp-stdio --print-schema` flag was also
  replaced with the same Python-side registry check.

Pinned by `tests/test_doc_endpoints_match_routes.py` (3 tests):
the live `@router.get("/export"...)` shape, the absence of any
`/mcp/discovery` route in `mnemos/api/routes/` AND in any doc
under `docs/`, and that `/health` is in the unversioned
`mnemos/api/routes/health.py` router (not behind `/v1`).

### Fixed — Doc version drift across operator surfaces (#193)

Surfaced by the deep documentation-sweep codex audit at HEAD
`de13b51` (saved as MNEMOS `mem_1778221719446_2cdcad`). Both
`pyproject.toml` and `mnemos/_version.py` were at 5.3.2, but
~10+ operator-facing docs still claimed "current is v5.0.0" or
worse — `SYSTEM_REQUIREMENTS.md` + `QUICK_START_REQUIREMENTS.md`
+ `SECURITY.md` were claiming current is v4.0.0.

Updated "current state" claims (left historical mentions alone):

- `README.md` — header, install commands, docker pull, single-
  binary URL, "current GA line" summary paragraph.
- `DEPLOYMENT.md`, `API_DOCUMENTATION.md` — header status lines +
  install pins.
- `SYSTEM_REQUIREMENTS.md`, `QUICK_START_REQUIREMENTS.md`
  — release-line headers (4.0.0 → 5.3.2!) + install pins +
  download URLs.
- `ROADMAP.md` — "Current status" header.
- `docs/history/EVOLUTION.md` — "current vX.Y release line" line.
- `docs/OPERATIONS.md` — header + §11.1 Architecture banner.
- `docs/INSTALL.md` — install matrix + bundle commands.
- `docs/SPECIFICATION.md` — header version + "Authoritative for
  the checked-out vX.Y tree" line.
- `docs/GRAEAE_FEATURES.md` — header status.
- `SECURITY.md` — "current release line" paragraph + "as of"
  marker.
- `docs/papers/mnemos-dag-distillation.md` — IRIS reference
  paragraph.

Pinned by `tests/test_doc_version_pins_match_code.py` (13 tests):

- `pyproject.toml` ↔ `mnemos/_version.py` agreement
- "current vX" phrase across 10 operator docs
- no stale `==<old>` install pins in install/quick-start docs
- no stale `releases/download/v<old>/` URLs in download docs

The test file reads `__version__` at run time so future bumps
auto-update without churning the test against a literal.

### Removed — 7 audit-flagged dead helpers + 2 orphan fixtures (#192)

Surfaced by the deep cross-code codex audit at HEAD `de13b51`
(saved as MNEMOS `mem_1778221719390_8cb1ba`). All confirmed zero
callers across the corrected #186-onwards scope (mnemos/, tests/,
scripts/, systemd/, deploy.sh, pyproject.toml).

Helpers:

- `ProviderResponse` Pydantic class (mnemos/domain/models.py) —
  declared but no route used it as `response_model=`.
- `ProviderResponse` `@dataclass` (mnemos/domain/graeae/engine.py)
  — declared but never instantiated. Live shape is
  `ProviderQueryResponse` (used by `_provider_worker_payload`).
- `ModelRecommendation` Pydantic class (mnemos/domain/models.py) —
  duplicate of the live dataclass at
  `mnemos/persistence/types.py` (which is re-exported via
  `mnemos/persistence/__init__.py`).
- `JournalEntry` (mnemos/api/routes/journal.py) — Pydantic
  response model; routes return raw dict/list.
- `_sha256_hex` (mnemos/db/deletion_log.py) — PostgreSQL
  `digest(..., 'sha256')` is the live hashing path inside the
  deletion-log SQL.
- `_looks_like_sqlite_conn` (mnemos/db/deletion_log.py) —
  duplicate of the live function in
  `mnemos/db/mcp_audit_repo.py`.
- `_row_get` (mnemos/db/deletion_log.py) — declared but never
  called inside the module.
- `drain_routing_log_queue_for_tests`
  (mnemos/domain/pantheon/routing_log.py) — exported in
  `__all__` but no test/script ever called it. `__all__` entry
  also removed.

Plus 2 orphan pytest fixtures:

- `event_loop` in `tests/__init__.py` — pytest only collects
  fixtures from `conftest.py`, not package `__init__`, so this
  was silent dead code since the v4.0 restructure.
- `event_loop` (session scope) in `tests/test_e2e.py` — no
  test in the file requested it as a parameter; pytest-asyncio
  `mode=Mode.STRICT` auto-manages the loop.

`hashlib` import in `deletion_log.py` removed (only consumer
was `_sha256_hex`); `asyncio` import in `tests/test_e2e.py`
auto-removed by ruff (only consumer was the dropped fixture).

Pinned by `tests/test_dead_audit_helpers_192_removed.py` (18
tests). Helpers with intentional duplicates in other modules
(`ModelRecommendation`, `_looks_like_sqlite_conn`, `_row_get`)
are pinned by per-file `definition_removed` checks; the
external-caller scan skips them to avoid false positives on
the live duplicates.

### Removed — Dead memory-tier API + stale README claim (#191)

127-line `mnemos/domain/memory_categorization/tiers.py` was an
entire dead API: `MemoryTier` dataclass, `TIER_1..4` instances,
`TIERS` registry, `TIER_NAMES`, `get_tier`, `get_tier_by_name`,
`list_tiers`. After #188 removed `JournalManager` and
`TierSelector` (the only modules that knew about the hot/warm/
cold/archive tier model), the entire tier API was orphaned.

`memory_categorization/__init__.py` slimmed: now only exports
`EntityManager` + `StateManager` (the two classes with live
callers in tests + `mnemos/api/routes/state.py`).

README:641-643 also corrected — claimed the package "still
exposes a hot/warm/cold/archive selector for hook-side prompt
budgeting." Hooks were removed in #182, the selector itself had
no callers, and the claim painted a feature that no longer
existed. Section dropped from README. Surfaced by the deep
codex audit at HEAD `de13b51`.

Pinned by `tests/test_dead_tier_api_removed.py` (14 tests:
file-absence × 1, __all__-entries × 1, no-imports-anywhere × 10,
no-bare-module-import × 1, README-claim-absent × 1).

### Removed — 4 dead compat-shim / placeholder modules (#190)

Four modules with zero imports anywhere — three were thin
re-export shims over the canonical `mnemos.core.resilience`
location, one was an empty placeholder docstring:

- `mnemos/db/repositories.py` (1 line) — empty placeholder
  ("Repository placeholders for future SQL extraction work.").
  No symbols, no callers.
- `mnemos/domain/graeae/_concurrency.py` (10 lines) — re-exported
  `ConcurrencyLimiterPool` / `ProviderConcurrencyLimiter` from
  `mnemos.core.resilience`.
- `mnemos/domain/graeae/_circuit_breaker.py` (11 lines) —
  re-exported `CircuitBreaker` / `CircuitBreakerPool` /
  `CircuitState`.
- `mnemos/domain/graeae/_rate_limiter.py` (10 lines) —
  re-exported `RateLimiter` / `RateLimiterPool`.

Live callers (engine.py, _cache.py, _quality.py,
tests/test_resilience.py) all import from
`mnemos.core.resilience` directly. Sibling `_cache.py` and
`_quality.py` ARE imported and remain.

Pinned by `tests/test_dead_compat_shim_modules_removed.py`
(8 parametrized cases: file-absence × 4 + no-imports × 4).

### Removed — Dead `GraeaeEngine._query_provider` wrapper (#189)

Thin pass-through wrapper at `mnemos/domain/graeae/engine.py:1196`
over `_call_provider_worker` with no callers. The 3 real call
sites (lines ~695, ~1046, ~1132) all invoke
`_call_provider_worker` directly. The wrapper added a function-
call layer with no behavior of its own.

Two stale doc references in the same module (`_load_providers`
docstring and `_probe_model` docstring) updated to point at
`_call_provider_worker`. One stale reference in
`MQ_INTEGRATION.md` (migration step 3) likewise updated.

Pinned by `tests/test_dead_query_provider_wrapper_removed.py`
(3 tests: method-absence, no-references-anywhere with engine.py
slice-marker allowlist, allowlist-exception-must-be-comment-only
to prevent regression doorway).

### Removed — Dead JournalManager + TierSelector classes (#188)

Two entire classes dead since v4.0 A.1 (commit 72508a5): both
re-exported from `mnemos/domain/memory_categorization/__init__.py`'s
`__all__` but never imported by any other module.

- `JournalManager` in `mnemos/domain/memory_categorization/
  journal.py` (224 lines, full file removed) — date-partitioned
  journal entry management. Sibling `StateManager` in
  `state.py` is the live state-tracking class (imported in
  `tests/test_state_manager_durability.py` and used by
  `mnemos/api/routes/state.py`).
- `TierSelector` in `mnemos/domain/memory_categorization/
  tier_selector.py` (156 lines, full file removed) — task-to-
  tier mapping prototype. (At the time of #188 the live tier
  accessors `get_tier`, `get_tier_by_name`, `list_tiers` in
  `tiers.py` were retained; #191 then removed those too once
  it was confirmed they had no callers.)

`__init__.py` `__all__` updated. Sibling `EntityManager`
(entities.py) and `StateManager` (state.py) ARE imported in
tests and remain.

Pinned by `tests/test_dead_categorization_managers_removed.py`
(6 parametrized cases: file-absence × 2, __all__ entry × 2,
no-imports-anywhere × 2).

### Removed — 3 dead installer helpers (#187)

First slice run with the corrected dead-code scan scope (#186
lesson): now also greps `scripts/*.py`, `systemd/*.service`,
console_scripts in `pyproject.toml`, and shell scripts.

- `pgvector_installed(config)` in `mnemos/installer/db.py` —
  defined but never called. Installer `__main__` imports
  `run_migrations`, `setup_database`, `setup_sqlite_database`,
  `create_api_key`, `verify_connection` from this module — but
  not `pgvector_installed`. Pgvector is installed unconditionally
  via `CREATE EXTENSION IF NOT EXISTS vector` in `setup_database`.
- `service_status(service_name)` in `mnemos/installer/service.py`
  — defined but never called. Installer `__main__` imports
  `create_service_user`, `enable_service`, `install_launchd`,
  `install_systemd`, `start_service` from this module — but not
  `service_status`. Operators use `systemctl is-active mnemos`
  / `launchctl list ai.mnemos` directly when post-install status
  is needed.
- `_which_exists(name)` in `mnemos/installer/service.py` —
  was only called by `service_status`; cascade-dead.

Pinned by `tests/test_dead_installer_helpers_removed.py` (6
parametrized cases). Test scope explicitly covers
`scripts/*.py`, `scripts/*.sh`, `systemd/*.service`, `deploy.sh`,
and `pyproject.toml` to prevent the #186-style false positive.

### Removed — 3 small dead public helpers (#185)

Continuing the dead-code audit:

- `publish_federation_memory_upsert(row)` (row-form overload) in
  `mnemos/persistence/nats_events.py` — defined but never called.
  Live callers use the `_event(event)` variant directly
  (`postgres.py` + integration tests).
- `get_tier_compression_budget` and `get_tier_compression_ratio`
  in `mnemos/domain/memory_categorization/tiers.py` — single-
  line accessors over `get_tier(level).token_budget` /
  `.compression_ratio`. Dead since the v4.0 package restructure.

Larger update_graeae_config / update_openclaw_models functions
in `mnemos/domain/graeae/model_registry.py` (also dead since v4.0)
deferred — those are 100+ lines each and need a careful review of
whether they're stale prototypes worth removing or in-progress
features worth wiring up. `register_task_classifier` (public-API
setter pair where the getter IS used by openai_compat router)
also kept — possible contract preservation rather than dead code.

### Removed — 3 more dead helpers (#184)

Continuing the #183 dead-code audit:

- `_get_db()` in `mnemos/core/lifecycle.py` — async helper that
  returned `_pool.acquire()`. No callers; everything uses
  `get_pool_manager().acquire()` directly (with the
  `require_postgres_pool_or_503` guard).
- `_executemany()` in `mnemos/persistence/sqlite.py` — wrapped
  `conn.executemany` with sqlite-value normalization. No callers;
  multi-row writes go through individual `await conn.execute(...)`
  calls. Sibling `_executescript` is still live.
- `log_deleted_memory_row()` (public-named, single-row variant)
  in `mnemos/db/deletion_log.py` — superseded by the set-scope
  `log_target_memory_deletions` (used by the deletion request
  worker) and `log_morpheus_run_memory_deletions` (used by the
  morpheus runner). The single-row form had no callers.

### Removed — 5 dead private helper functions (#183)

AST scan flagged 16 module-level non-decorated functions with
single-occurrence names. Five underscore-prefixed (private) ones
were genuine dead code:

- `_read_visibility_predicate` in `api/routes/memories.py`
- `_federation_tombstone_filters` in `api/routes/federation.py`
- `_metadata_has_key` in `domain/morpheus/runner.py`
- `_select_cheapest` in `domain/pantheon/aliases.py`
- `_reset_row_for_infra_retry` in
  `domain/compression/worker_contest.py` (its own docstring
  admitted "kept for backward compatibility with the round-32
  single-site call shape" — exactly the kind of stale shim
  CLAUDE.md says to avoid)

Public-API candidates (e.g. `register_task_classifier`,
`pgvector_installed`, `get_tier_compression_*`) deferred to a
separate audit — those need extra-careful "is anyone importing
this externally?" review before removal.

### Removed — Dead mnemos/hooks/ package (#182)

The entire `mnemos/hooks/` tree (640 lines: `hook_registry.py`,
`prompt_submit.py`, `session_start.py`, `__init__.py`) was dead
since v4.0 — no imports anywhere in `mnemos/`, `tests/`, or
`docs/`. Only reference was `pyproject.toml`'s
`setuptools.packages.find` list (circular: listing it for
packaging doesn't make it used).

Removed the directory + the pyproject.toml entry. 3 regression
tests in `tests/test_dead_hooks_package_removed.py` pin:
- directory does not exist
- pyproject.toml doesn't list `"mnemos.hooks"`
- no source file imports from `mnemos.hooks` (catches a merge
  that re-introduces a stale import)

If a hook system is needed in the future, build it deliberately
rather than recovering this dead variant — the patterns it used
will be out of date with the rest of the codebase.

### Removed — 7 dead module-level constants (#181)

AST scan for module-level `UPPER_CASE = ...` assignments with
only one occurrence in the entire `mnemos/`+`tests/` tree (the
definition itself) found 8 candidates. 7 were genuine dead code
and removed:

- `TUNNEL_PREDICATE_PREFIX` in `mnemos/tools/knossos_mcp.py`
- `DEFAULT_NATS_SSE_SUBJECT` in `mnemos/mcp/http.py`
- `QUEUE_GROUP` in `mnemos/webhooks/nats_trigger.py`
- `_STRUCTURAL_EDGES` in `mnemos/tools/adapters/cognee.py`
- `_VALID_REASONS` + `_VALID_PROFILES` in
  `mnemos/api/routes/admin.py` (kept speculatively in #170 "for
  any operator-introspection callers"; no such callers exist)
- `_INFRA_RESET_SQL` (single-row variant) in
  `mnemos/domain/compression/worker_contest.py` (replaced by the
  batch variant `_INFRA_RESET_BATCH_SQL`)
- `_SYMBOL_RE` in `mnemos/domain/compression/apollo_schemas/code.py`

`_REGISTRY_LOCK` in `gpu_guard.py` was also flagged but kept —
defensive code in a single-threaded asyncio context where the
lock would never serialize a real race anyway.

8 parametrized tests in
`tests/test_dead_module_constants_removed.py` pin the removals.

### Removed — Dead ProviderListResponse model (#180)

`ProviderListResponse` was declared in `mnemos/domain/models.py`
but never used by any route — only `OAuthProviderListResponse`
appears in the codebase. Removed; same dead-model shape as
`SessionHistoryRequest` in #179.

Found by extending the #178/#179 declared-vs-consumed audit to
*Response* models. Test pins the removal so a future
re-introduction without wiring fails loudly.

### Removed — Dead Pydantic request fields (#179)

Continuing the #178 declared-vs-consumed audit, two more silent
gaps closed:

- `ConsultationRequest.context` was declared but never read by
  the `consult_graeae` route handler. Removed.
- `SessionHistoryRequest` was an entire dead model — route uses
  `Query()` params directly, model was never imported. Removed.

3 tests in `tests/test_dead_pydantic_fields.py`: pin both
removals + best-effort scan over all `*Request` models in
`mnemos/domain/models.py` for fields not referenced in
`mnemos/api/routes/`. Fields consumed indirectly (via
`model_dump()` or `**body.dict()`) are listed in a
`_KNOWN_INDIRECT_REFERENCES` allowlist; a future model field that
silently isn't consumed AND isn't in the allowlist will fail the
test, prompting a manual review.

### Removed — Unused MemoryUpdateRequest.quality_rating field (#178)

`MemoryUpdateRequest.quality_rating` was declared in the Pydantic
model but never consumed by the `update_memory` route handler.
Clients setting it expected updates that silently never happened —
a doc-vs-behavior gap. Removed the field.

Pydantic v2's default `extra="ignore"` means existing clients
that still pass `quality_rating` parse through unchanged; the
field simply no longer appears in the OpenAPI schema as a
"supported" update.

3 tests in `tests/test_memory_update_request_no_quality_rating.py`
pin the removal so a future re-introduction without handler
wiring fails loudly.

### Changed — Universal exc_info=True regression covers entire mnemos/ tree (#177)

Replaced the four parametrized regression tests added in
#173/#174/#175/#176 (which covered routes, workers, domain+core,
nats+mcp = 122 modules) with a single universal sweep over the
ENTIRE `mnemos/` tree (212 modules). Empty/trivial modules pass
the guard via `assert not missing`; only modules with an
`except Exception as <name>:` block calling `logger.error(...)`
without `exc_info=True` fail.

A new module added anywhere under `mnemos/` that doesn't follow
the contract will fail this test the moment its file lands —
even in trees that didn't have any matching handlers when the
sweep was originally written (installer, persistence, federation,
hooks, etc.).

### Fixed — Final exc_info=True sweep across nats + mcp (#176)

8 except-block logger.error calls across `mnemos/nats/` and
`mnemos/mcp/` lacked `exc_info=True`:
- `nats/client.py`: 2 (drift detection + transient probe failure)
- `mcp/tools/__init__.py`: 1 (generic tool failure)
- `mcp/tools/dag.py`: 4 (log_memory, branch_memory,
  diff_memory_commits, checkout_memory)
- `mcp/tools/models.py`: 1 (recommend_model)

Combined with #161/#172/#173/#174/#175, the entire codebase under
`mnemos/api/routes/`, `mnemos/workers/`, `mnemos/domain/`,
`mnemos/core/`, `mnemos/nats/`, and `mnemos/mcp/` now consistently
uses `exc_info=True` for except-block logger.error calls.

Extended the parametrized regression test to cover nats + mcp (14
new test parameters). Total coverage: 119 modules across 4 trees.

### Fixed — exc_info=True sweep across domain + core (#175)

10 except-block logger.error calls across `mnemos/domain/` and
`mnemos/core/` lacked `exc_info=True`:
- `domain/graeae/api_keys.py`: 1 (PRF parse failure)
- `domain/graeae/engine.py`: 1 (provider routing failed)
- `domain/openai_compat/providers.py`: 1 (routing failed)
- `domain/openai_compat/router.py`: 2 (streaming preflight + sync)
- `domain/openai_compat/streaming.py`: 2 (route + response)
- `core/lifecycle.py`: 3 (persistence init + pgvector + FTS fallback)

Combined with #161/#172/#173/#174, the entire codebase under
`mnemos/api/routes/`, `mnemos/workers/`, `mnemos/domain/`, and
`mnemos/core/` now consistently uses `exc_info=True` for
except-block logger.error calls. Extended the parametrized
regression test to cover all four trees (75 new domain+core test
parameters).

### Fixed — Workers exc_info coverage + extended regression test (#174)

`mnemos/workers/distillation.py`'s nested DB-reconnect except
handler logged without `exc_info=True`. Fixed and extended the
parametrized regression test from #173 to cover all worker modules
in addition to routes — same logging contract applies (operators
need stack traces in worker logs, doubly so for retried/async
batch processing).

### Fixed — All route except handlers now log with exc_info=True (#173)

10 `except Exception as e:` blocks across 5 route modules
(`document_import.py`, `health.py`, `ingest.py`, `providers.py`,
`sessions.py`) called `logger.error(...)` without `exc_info=True`.
Combined with #161 (entities) + #172 (dag), the entire
`mnemos/api/routes/` tree now uses `exc_info=True` consistently.

A new parametrized regression test in
`tests/test_routes_exc_info_coverage.py` walks every route file in
`mnemos/api/routes/` and asserts the contract — any future "polish"
pass that drops `exc_info=True` from any route gets caught.
Implementation uses a line-based scan rather than a multiline regex
(catastrophic backtracking made the regex variant hang on dag.py).

### Fixed — dag.py except blocks now log with exc_info=True (#172)

5 `except Exception as e:` blocks in `mnemos/api/routes/dag.py`
called `logger.error(f"... {e}")` without `exc_info=True`.
Operators saw the exception's `__str__` in logs but no stack
trace — hard to diagnose where the failure originated.

Added `exc_info=True` to all 5 (DAG Log, Branches, Branch
creation, Commit fetch, Merge failures), matching the #161
entities-route pattern.

2 tests in `tests/test_dag_route_error_logging.py`: source-level
guard that every `except Exception as e:` block in dag.py
calling `logger.error` includes `exc_info=True`; module-level
guard that `logger` is defined at module scope.

### Changed — EntityCreateRequest.entity_type tightened to Literal (#171)

Last remaining `if request.X not in ENUM_CONSTANT` runtime check.
`EntityCreateRequest.entity_type` is now `Literal["person",
"project", "concept", "document", "decision", "event"]` mirroring
the `ENTITY_TYPES` constant. Removed the runtime check at
`create_entity` (was `HTTPException(400)`).

Because `Literal[*ENTITY_TYPES]` (PEP 646 unpacking) isn't
supported in stable Python yet, the values are duplicated. A
parity test in `tests/test_entities_create_literal.py` reads the
Literal annotations via `typing.get_type_hints` and asserts they
equal `set(ENTITY_TYPES)` — a future addition to one without the
other will fail loudly.

13 tests: parity guard + 6 parametrized accepts (one per
documented type) + 6 parametrized rejects (uppercase, trailing
whitespace, trailing newline, undocumented value, empty,
comma-injected).

### Changed — Remaining enum-string fields tightened to Pydantic Literal (#170)

Continuing the #168/#169 pattern, three more `str` fields validated
at the route handler against fixed enums are now Literal[...]:

- `MergeRequest.strategy` → `Literal["latest-wins", "manual"]`
  (in mnemos/api/routes/dag.py)
- `CompressionEnqueueRequest.reason` →
  `Literal["on_write", "manual", "scheduled", "reprocess"]`
- `CompressionEnqueueRequest.scoring_profile` →
  `Literal["balanced", "quality_first", "speed_first", "custom"]`
- Same Literal types applied to `CompressionEnqueueAllRequest`
  (alias the type so the two models stay in sync).

Removed 5 redundant runtime checks in
`mnemos/api/routes/dag.py::merge_branch` and
`mnemos/api/routes/admin.py::compression_enqueue` +
`compression_enqueue_all`.

4 existing tests updated from `HTTPException(422)`-from-handler to
`ValidationError`-at-parse-time semantics. Two `_VALID_REASONS` /
`_VALID_PROFILES` sets retained for any operator-introspection
callers, with new public type aliases `CompressionReason` /
`CompressionProfile` mirroring the Literal enums.

### Changed — UserCreate.role + OAuthProvider.kind tightened to Pydantic Literal (#169)

- `UserCreateRequest.role` was `str` validated at the route handler;
  fixed comment said "user or root" but runtime accepted three
  values. Tightened to `Literal["user", "root", "federation"]`.
- `OAuthProviderCreateRequest.kind` was `str` validated at the
  route handler. Tightened to `Literal["oidc", "oauth2"]`.
- Removed the redundant runtime checks in
  `mnemos/api/routes/admin.py`'s `create_user` and
  `oauth_create_provider` handlers.
- 1 existing test (`test_admin_still_rejects_arbitrary_roles`)
  updated to expect `ValidationError` at model parse time instead
  of `HTTPException` from the handler. 2 new tests in
  `tests/test_oauth.py`: kind accepts "oidc"/"oauth2"; rejects
  invalid (saml, uppercase, trailing whitespace, empty, unknown).

### Changed — compat_mode tightened to Pydantic Literal (#168)

- `FederationPeerCreateRequest.compat_mode` was `str` validated at
  the route handler via `if request.compat_mode not in ("strict",
  "permissive")`. Moved to
  `Literal["strict", "permissive"]` so Pydantic auto-422s before
  the handler runs, with field-level error detail and a proper
  enum in the OpenAPI schema. Same tightening applied to
  `FederationPeerUpdateRequest.compat_mode` (now
  `Optional[Literal["strict", "permissive"]]`).
- Removed the redundant runtime checks in
  `mnemos/api/routes/federation.py`'s register_peer + update_peer
  handlers.
- 4 tests in `tests/test_federation.py`: accepts strict +
  permissive; rejects invalid (loose, STRICT, trailing-space, "",
  "off"); update path accepts None + valid value; update path
  rejects invalid.

### Fixed — Enforce FederationPeerCreateRequest.name constraint (#167)

- The Pydantic field's docstring claimed "lowercase alnum + dash,
  3-64 chars" but the field had no actual validator. Even though
  only root can register peers, peer names get spliced into
  federated memory IDs downstream — weird chars (newlines,
  underscores, slashes) leaked into IDs.
- Added `pattern=r"\A[a-z][a-z0-9\-]{2,63}\z"` (Pydantic v2 uses
  Rust regex; `\z` is the end-of-string anchor) plus
  `min_length=3`/`max_length=64` so the docstring's claim is now
  enforced.
- 2 tests in `tests/test_federation.py`: 5 valid shapes accepted
  (peer-1, alpha-beta, p123, etc.); 13 invalid shapes rejected
  (empty, too-short, too-long, uppercase, underscore, period,
  whitespace, newline, null byte, leading digit/dash, slash,
  non-ASCII).

### Fixed — _sql_identifier / _sql_cast reject trailing newline (#166)

- Added 45 boundary tests for `_sql_identifier` and `_sql_cast` in
  `mnemos/core/security.py` — these helpers prevent SQL injection
  via dynamic table/column/cast names interpolated into f-string
  queries (used by `assert_owned_context`). They previously had no
  direct test coverage; only their integration paths were
  exercised.
- The new tests caught a real validator gap: the regexes used
  `^...$` anchors, but Python's `$` matches before a trailing
  newline by default. So `_sql_cast("uuid\n")` returned without
  raising. Postgres treats `\n` as whitespace so the immediate
  exploit surface was limited, but the validator's contract is
  "no whitespace, no control chars" — fixed by switching to `\A`
  and `\Z` anchors which match only at start/end of string.

### Added — Verify warning emission on bounded-backlog drop (#165)

- `test_schedule_audit_persist_bounded_backlog` previously only
  asserted the `_INFLIGHT_AUDIT_TASKS` set count didn't grow when
  the cap was reached. Without verifying the warning log line, a
  future refactor could silently drop the diagnostic — operators
  hitting the cap would have no signal that audit rows were being
  dropped. Test now uses `caplog` to assert the warning fires AND
  names the dropped tool + caller (so operators can tell which
  invocations they're losing).

### Added — Parametrized writer coverage for all VALID_OUTCOMES (#164)

- `tests/test_mcp_audit_log.py` parametrized
  `test_insert_audit_record_accepts_each_valid_outcome` over all 6
  values of `VALID_OUTCOMES` (called/success/failure/error/denied/
  root_bypass). Earlier coverage only exercised "error" + the
  garbage-rejection case; the new emission paths from #154
  (rate-limit → "denied"), #156 (context-mismatch → "denied"), and
  #157 (handler-failure → "failure") would have silently regressed
  if the schema CHECK or repo validation drifted out of sync with
  the dispatcher.

### Fixed — Stdio bridge logs drained audit task count on shutdown (#163)

- `mcp/stdio.py`'s drain finally-block discarded the
  `drain_pending_audit_tasks()` return value, so stdio operators
  had no observable signal that audit writes were waiting at
  shutdown. The HTTP/SSE bridge already logged this; stdio now has
  parity (`drained N pending mcp_audit_log persist task(s) on
  shutdown`).
- Source-level test in `tests/test_mcp_audit_log.py` pins the
  capture+log pattern so a future refactor can't silently drop the
  observability.

### Fixed — Reject empty owner_id/namespace at /v1/export route (#162)

- Added `min_length=1` constraint on `owner_id` and `namespace`
  query parameters in `mnemos/api/routes/portability.py`. Empty
  strings now fail-fast with HTTP 422 at the FastAPI validator
  rather than silently reaching `export_memories` and producing
  empty result sets (the SQL would filter `owner_id=""` /
  `namespace=""`, which never matches a real memory).
- Defense-in-depth alongside #159 (cursor decoder rejects empty
  strings) and #160 (cursor encoder rejects empty strings). Now
  the entire pipeline — request → validate → encode → decode —
  rejects empty-string scope at every layer.
- 2 tests in `tests/test_portability_v02_emission.py`: empty
  owner_id rejected with 422; empty namespace rejected with 422.

### Fixed — Entities route 500s now log the underlying exception (#161)

- 4 `except Exception:` blocks in `mnemos/api/routes/entities.py`
  raised HTTP 500 with no log entry. Operators saw "Internal
  server error" in the response without any breadcrumb to diagnose
  the underlying cause (DB connection drop, asyncpg error, etc.).
  Added `logger.error(..., exc_info=True)` calls to all 4 (matching
  the pattern that the create-entity handler already used).
- 2 tests in `tests/test_entities_route_error_logging.py`: source-
  level regression guard that every `except Exception:` block
  contains `logger.error(..., exc_info=True)`; module-import guard
  that `logger` is defined at module scope.

### Fixed — Encoder also rejects empty-string scope (#160)

- Defense-in-depth follow-up to #159: `_encode_deletion_log_cursor`
  now also raises `ValueError` when `effective_owner=""` or
  `effective_ns=""` is passed. Without this, the encoder would
  happily pack an empty string into a cursor that the decoder
  (post-#159) then rejects on the next page — symmetrical
  validation at the source prevents the bug from propagating into
  a cursor in the first place.
- 2 tests in `tests/test_portability_v02_emission.py`: encoder
  rejects empty string for both fields; encoder + decoder
  round-trip continues to work for null scope (regression).

### Fixed — Reject empty-string scope in deletion_log cursor decode (#159)

- `_decode_deletion_log_cursor` previously accepted
  `effective_owner=""` / `effective_ns=""` because the type check
  was `isinstance(val, str)` and empty string passed. Cursors
  produced by this server use `null` for unscoped, never an empty
  string — an attacker constructing a cursor with empty-string
  scope bypassed the per-tenant guard for root callers (the SQL
  query would filter on `owner_id=""` / `namespace=""`, an
  unexpected query shape that never matches a real memory but
  shouldn't be reachable).
- Tightened the type check to also reject empty strings with HTTP
  400 ("must be a non-empty string or null"). Null remains the
  documented value for unscoped root exports.
- 3 new tests in `tests/test_portability_v02_emission.py`: empty
  effective_owner rejected, empty effective_ns rejected, null scope
  accepted (regression — must continue working for unscoped exports).

### Added — Boundary tests for parameter_shape size limits + dead-code cleanup (#158)

- 5 new tests in `tests/test_mcp_audit_log.py` covering the
  `_validate_parameter_shape` size limits that previously had no
  coverage:
  - rejects key names over `_MAX_PARAMETER_SHAPE_KEY_LENGTH` (128)
  - accepts key names at exactly the limit (boundary)
  - rejects `item_types` lists over `_MAX_PARAMETER_SHAPE_ITEM_TYPES` (16)
  - accepts `item_types` at exactly the limit (boundary)
  - asserts `_MAX_PARAMETER_SHAPE_TYPE_NAME` was removed
- Removed `_MAX_PARAMETER_SHAPE_TYPE_NAME = 32` — defined but never
  read. The closed `_ALLOWED_SHAPE_TYPE_NAMES` allowlist is strictly
  more restrictive than any 32-char ceiling would be, so the
  constant was dead code. The new test pins the cleanup so a future
  reintroduction can't go uncovered.

### Changed — Handler "failure" return distinguished from raised "error" (#157)

- `execute_tool` now emits `outcome="failure"` (instead of "error")
  when a handler returns `{"success": False, ...}` without raising.
  A raised exception continues to emit `outcome="error"`. The
  schema's CHECK constraint already permitted both values; mapping
  them to distinct outcomes lets operators query
  `WHERE outcome = 'failure'` ("tool ran but said no") vs
  `WHERE outcome = 'error'` ("tool raised") cleanly.
- 3 tests in `tests/test_mcp_tool_security.py`: handler-returning-
  False maps to "failure" with error_class="ToolError"; raised
  exception maps to "error" with the raised type's name as
  error_class; successful return maps to "success".

### Changed — Context-mismatch denials emit outcome="denied" (#156)

- The three `ContextMismatch` early-return paths in `execute_tool`
  (caller_id, role, and namespace mismatch between transport-side
  context and authenticated user) now audit with `outcome="denied"`
  instead of `outcome="error"`. These represent attempted
  cross-tenant or privilege-escalation requests, not internal
  errors — operators querying denials should see them alongside
  rate-limit denials.
- Combined with #154 (rate-limit denials), this makes
  `SELECT * FROM mcp_audit_log WHERE outcome = 'denied'` a
  one-stop query for "any tool call that was rejected by policy" —
  rate-limits + context-mismatches.
- 3 tests in `tests/test_mcp_tool_security.py`: caller-id mismatch,
  role mismatch, namespace mismatch.

### Changed — Rate-limit denials in audit log emit outcome="denied" (#154)

- `execute_tool`'s `PermissionError` handler now distinguishes
  rate-limit denials from generic permission errors. When the
  exception text contains `rate limit` (case-insensitive), the
  audit row is recorded with `outcome="denied"` instead of
  `outcome="error"`. The schema's CHECK constraint already permitted
  both values (`called/success/failure/error/denied/root_bypass`),
  but the dispatcher previously only emitted `error`, leaving
  operators with no way to query rate-limit events distinctly.
- After this change:
  ```sql
  SELECT * FROM mcp_audit_log WHERE outcome = 'denied'
   ORDER BY created_at DESC;
  ```
  cleanly returns rate-limit denials. Generic
  `PermissionError`/Resource-not-found cases continue to map to
  `outcome="error"` (no semantic change).
- 3 tests in `tests/test_mcp_tool_security.py`: rate-limit
  PermissionError → "denied"; non-rate-limit PermissionError →
  "error"; case-insensitive match (e.g. "Rate Limit Exceeded") →
  "denied".

### Added — Route-level trust-boundary tests for /v1/internal/mcp_audit (#153)

- 8 tests in `tests/test_mcp_audit_route_trust_boundary.py` covering
  the FastAPI dependency-injection wiring of
  `_require_internal_audit_token` end-to-end via TestClient:
  legacy mode (token unset) accepts authenticated bearer with no
  audit header; legacy mode ignores even garbage audit headers;
  locked-down mode (token set) accepts correct
  `X-Mnemos-Audit-Token`, rejects missing / wrong / whitespace-only
  values; constant-time-compare guard catches prefix-match attempts;
  source-level guard ensures the route signature still wires the
  trust-boundary dependency.
- Existing `test_mcp_audit_log.py` covered the writers (insert,
  persist_via_pool, persist_via_http) but didn't exercise the
  dependency-injection wiring at the FastAPI route level — a future
  refactor that dropped `Depends(_require_internal_audit_token)`
  would have been caught only by manual inspection.

### Added — Length-floor warning for short audit tokens (#155)

- `_warn_if_audit_token_unset` now also warns when the configured
  `[server].internal_audit_token` is set but shorter than
  `_AUDIT_TOKEN_MIN_LENGTH` (32 chars / 128 bits). The lockdown
  itself uses `hmac.compare_digest`, which doesn't care about
  length — so a short token still locks down the endpoint, but a
  4-char value is trivially brute-forceable. The autogen path
  produces 64-char hex; anything dramatically shorter is almost
  certainly an operator typo or placeholder.
- Distinct message from the legacy-mode warning so operators can
  disambiguate from log records. Names a copy-paste-ready remediation
  (`python -c 'import secrets; print(secrets.token_hex(32))'`).
- 5 new tests in `tests/test_audit_token_startup_warning.py`: warns
  when too short, silent at exactly the floor, warns just below the
  floor, distinguishes unset-vs-short, remediation guide included.

### Added — Startup warning for legacy audit-token mode (#152)

- **`_warn_if_audit_token_unset(settings)`** helper in
  `mnemos/api/main.py` emits a one-time WARN at API import / boot
  when `[server].internal_audit_token` is empty. After #150/#151 the
  installer makes the autogen default-on, so an unset token at
  runtime usually means an operator-initiated downgrade or a
  partial/incomplete upgrade — surface it so nobody is surprised
  that `/v1/internal/mcp_audit` is operating in legacy mode (any
  authenticated bearer-token caller can POST audit rows).
- **Remediation paths in the message.** Names BOTH the
  `python -m mnemos.installer --upgrade` autogen route and the
  `MNEMOS_INTERNAL_AUDIT_TOKEN` env-var override so operators can
  pick whichever matches their deployment shape.
- 6 tests in `tests/test_audit_token_startup_warning.py` (including
  a source-level guard that the helper is invoked at import time).

### Added — MCP audit token autogen on --upgrade path (#151)

- **Surgical patch helper `_patch_config_toml_internal_audit_token`**
  mirrors the embedding-dim helper: parse with tomllib, surgically
  insert into the `[server]` block, atomic `install -m` write
  preserving owner/group/mode. Idempotent — second call is a no-op
  when the token is already populated.
- **Wired into `--upgrade` flow** after the embedding-dim refresh.
  Brings legacy v5.3.4-era installs (where #148 added the env var
  but operators rarely set it) up to the #150 default-on posture
  without rewriting profile-derived defaults the operator may have
  tuned. Matches the same `MNEMOS_CONFIG_PATH` resolution semantics
  as the embedding-dim patch — patches the file the runtime reads.
- **Soft failure mode.** If the patch can't run (unreadable config,
  malformed TOML, atomic-write failure), the upgrade still
  succeeds and a warning explains how to hand-edit the token in.
  This is intentional: the upgrade itself completed, and the audit
  endpoint operates in legacy mode without the token — degraded
  but functional.
- **Honors `MNEMOS_INTERNAL_AUDIT_TOKEN` env** at upgrade time so
  operators can rotate the token as part of the upgrade.
- 11 tests in `tests/test_installer_audit_token_upgrade_patch.py`
  covering: insertion when missing, no-op when populated, replace
  empty/quoted placeholder, append section when missing, env-var
  rotation, preservation of unrelated [server] settings (port,
  profile, base IPv6 URL, workers), unparseable-config soft fail,
  missing-file soft fail, file-mode preservation, idempotency on
  repeated runs, source-level guard that the upgrade dispatcher
  invokes the patcher AFTER the embedding-dim patch.

### Added — MCP audit token autogen at install time (#150)

- **Installer auto-populates `[server].internal_audit_token`** in
  config.toml on first install (or re-install where the field is
  empty), via `secrets.token_hex(32)` (256-bit hex). The trust
  boundary on `/v1/internal/mcp_audit` is now default-on for new
  installs rather than requiring operators to manually set the env
  var first — without the autogen, most operators would leave the
  endpoint in legacy mode (any authenticated caller can POST audit
  rows).
- **Resolver priority**: `MNEMOS_INTERNAL_AUDIT_TOKEN` env (operator
  override / rotation) → existing token in the runtime-resolved
  config (honors `MNEMOS_CONFIG_PATH` so we read the same file the
  service reads, avoiding API/bridge token skew) → existing token in
  the in-memory config being patched → fresh `secrets.token_hex(32)`.
- **`_resolve_config_write_target` honors MNEMOS_CONFIG_PATH.** The
  writer now patches the file the runtime actually reads when the
  env var is set, instead of dumping the autogen token into a stale
  `repo_path/config.toml` the service will never load.
- **`_set()` regex hardened** with line-anchored section + key
  detection — `(?:^|\n)\[<sec>\]` for headers, `\n[ \t]*` consumed
  before the key (preserves indented TOML keys; rejects
  commented-out `# key = ...` lines because `\n[ \t]*#` followed by
  the key char fails). Also rejects mid-line `[` (IPv6 URL literals
  like `base = "http://[::1]:5002"` are content, not boundaries).
  Affects ALL fields the installer patches, not just
  internal_audit_token.
- **TOML-aware parsing + post-write validation.**
  `_read_existing_internal_audit_token` uses `tomllib` (stdlib,
  py3.11+) for the read side; the writer validates the patched
  content with `tomllib.loads()` AND asserts `parsed[server].
  internal_audit_token` is non-empty before replacing the file. A
  regex slip that lands malformed TOML or an empty key fails
  loudly with the original file unchanged.
- Wired into both `_write_config_toml` (existing config path) and
  `_render_minimal_config` (no-example minimal config). config.toml
  is already written with mode `0o600`, so the secret stays sensitive.
- 5 codex rounds, 6 commits (`748548e..8e8fac6`); 29 tests in
  `tests/test_installer_audit_token_autogen.py`; full suite 2080.

### Added — MCP audit Phase-D shutdown drain (#149)

- **Tracked audit tasks** in `_INFLIGHT_AUDIT_TASKS` set; each
  scheduled task is added on creation and removed via
  `add_done_callback` so the set always reflects in-flight writes.
- **`drain_pending_audit_tasks(timeout)` helper.** Called from all
  three transport teardowns: API FastAPI lifespan
  (`register_lifespan_cleanup_hook("mcp audit drain", ...)`), MCP
  stdio `main()` finally block, and MCP HTTP/SSE Starlette
  `on_shutdown=[...]`. Drain timeouts log a warning with the
  still-pending count but don't propagate — shutdown must complete.
- **Bounded backlog.** `_MAX_INFLIGHT_AUDIT_TASKS = 1024`. At the
  cap, `_schedule_audit_persist` refuses new schedules with a
  warning log so an audit-DB outage doesn't unbounded-grow the set.
  The Python logger entry is still emitted (always-on surface), so
  the call isn't a silent loss.

### Added — MCP audit `/v1/internal/mcp_audit` lockdown (#148)

- **`MNEMOS_INTERNAL_AUDIT_TOKEN` env** (`_ServerSettings.
  internal_audit_token`). When set, `/v1/internal/mcp_audit`
  requires `X-Mnemos-Audit-Token: <value>` matching the env
  (constant-time `hmac.compare_digest`). Any token holder who
  doesn't share the env can't POST audit rows. When unset, the
  endpoint operates in legacy bearer-token mode for phased rollout.
- **Bridge auto-includes the header.**
  `persist_audit_record_via_http` reads
  `settings.server.internal_audit_token` and adds the header when
  configured. Bearer auth on the underlying tool calls still
  establishes caller_user_id/role attribution; the new token is
  purely a trust-boundary gate.

### Added — MCP audit Phase-D durable surface (#146)

- **New `mcp_audit_log` table** (`db/migrations_v5_3_4_mcp_audit_log.sql`)
  with idempotent migration + sqlite parallel + `GRANT SELECT, INSERT
  TO mnemos_user` for installer-managed Postgres upgrades. Schema:
  `id, caller_user_id, role, tool, parameter_shape JSONB, outcome,
  error_class, created_at`. Outcome `CHECK` constraint covers
  `called/success/failure/error/denied/root_bypass`. Three indexes
  for the common operator queries (`created_at DESC`,
  `(caller_user_id, created_at DESC)`, `(tool, created_at DESC)`).
- **New `mnemos.db.mcp_audit_repo`** with three writers:
  `insert_audit_record(conn, ...)` (postgres-only, sqlite skipped
  like `deletion_log`), `persist_audit_record_via_pool` (in-process
  API path), `persist_audit_record_via_http` (standalone MCP bridge
  fallback against `/v1/internal/mcp_audit`). The combined
  `persist_audit_record` entry point tries pool first, falls back
  to HTTP — so both API-process and standalone bridge deployments
  persist transparently.
- **New internal route `POST /v1/internal/mcp_audit`** in
  `mnemos/api/routes/mcp_audit.py`. Bearer auth via existing MCP
  token mechanism. `caller_user_id` and `role` derived from the
  auth context (NOT from body fields) so bridges cannot forge
  attribution. Strict `_validate_parameter_shape` validator rejects
  raw values: closed allowlist for `type` and `item_types`
  (`str/bool/int/float/list/dict/none/bytes/tuple/set/frozenset/
  NoneType`), max 64 keys, max 16 item_types per entry, no nested
  dicts. The redaction guarantee documented for this table is
  enforced at the trust boundary, not just at the dispatcher.
- **Per-user MCP token preferred over global** in the http
  fallback. `MNEMOS_MCP_TOKENS=user:mcp_token:api_key` mode sets
  the per-call backend api_key in MCP context;
  `persist_audit_record_via_http` reads
  `current_mcp_backend_api_key()` first, falls back to
  `settings.server.api_key` for single-user / API-process
  deployments.
- **Root-bypass entries tagged.** `_mcp_log_root_bypass` writes
  with `outcome='root_bypass'`, supporting operator queries like
  `SELECT * FROM mcp_audit_log WHERE outcome = 'root_bypass'`
  for elevation-event review.
- **KNOWN_LIMITATIONS.md updated** to reflect Phase-D shipped with
  documented residuals: trust boundary on `/v1/internal/mcp_audit`
  (any token can POST self-attributed rows; needs bridge-only
  credential or mTLS in v5.3.5+) and untracked audit task on
  shutdown (stdio bridge can exit before HTTP POST completes;
  needs bounded lifecycle queue + drain in v5.3.5+).

### Added — MPF v0.2 deletion_log keyset cursor pagination (#142)

- **Composite index on `deletion_log (executed_at, id)`** for
  keyset performance (`migrations_v5_3_3_deletion_log_export_index.sql`).
- **Keyset cursor pagination** in
  `mnemos.domain.portability.export.export_memories`. Tuple
  comparison `(executed_at, id) > ($cursor::timestamptz, $id::uuid)`
  splits >50k tied-timestamp tombstone buckets that the round-141
  time-window pagination couldn't.
- **Self-contained opaque cursor** carrying keyset position
  (executed_at, id), snapshot anchor (`export_as_of` from DB-side
  `SELECT now()`, NOT app clock), original window
  (`deletion_log_from/to`, with explicit `null` for unbounded
  sides), and tenant scope (`effective_owner`, `effective_ns`).
  Subsequent pages derive window AND scope SOLELY from cursor;
  combining `deletion_log_cursor` with `owner_id`/`namespace`/
  `deletion_log_from`/`deletion_log_to`/empty-string-cursor is
  rejected at the route with HTTP 400.
- **Cursor anti-forgery for non-root callers.** Cursor scope is
  unsigned base64-JSON, so a non-root attacker could mint a cursor
  with a victim's owner/namespace. Non-root callers' cursor
  `effective_owner` and `effective_ns` MUST equal
  `user.user_id`/`user.namespace`, else HTTP 403. Root accepts
  cursor scope as canonical (root has explicit cross-tenant
  authority).
- **Scope binds ALL envelope surfaces.** Cursor decode happens
  BEFORE the read-only transaction, so records, KG triples,
  memory_versions, compression_manifest, AND deletion_log all use
  the cursor-bound scope on subsequent pages. Round-3 caught the
  earlier shape where only deletion_log used cursor scope.
- **Legacy pre-round-4 cursors rejected** with HTTP 400 ("restart
  pagination from page 1"). No silent fallback to request-derived
  scope (which the route also rejects).
- **Route guard:** `deletion_log_cursor` / `deletion_log_from` /
  `deletion_log_to` require `include_sidecars=true` AND
  `mpf_version=0.2`; otherwise 400 instead of silent no-op (which
  could let an operator's pagination loop terminate prematurely).
- **Late-commit caveat documented.** `executed_at <= export_as_of`
  is best-effort, not a true cross-call MVCC snapshot. A deletion
  transaction that begins before page 1 and commits after page 1
  has its row become visible on later pages, but its `executed_at`
  may sort before the cursor and be silently skipped. Operational
  mitigations (quiesce deletes, run pages back-to-back, cross-check
  by count) documented in `export_memories` docstring; full fix
  (held-snapshot via `pg_export_snapshot()` + materialized export
  jobs) roadmap'd for MPF v0.3.

### Changed — Postgres upgrade hardening (#138)

Codex-reviewed across rounds 17-49, closing 33 codex findings; the
v5.3.4 cut targets the common single-cluster local install + remote-
DSN reject paths.

- **`_resolve_runtime_backend` now mirrors runtime priority exactly**
  per pydantic-settings 2.10.1 semantics. `backend` field uses
  `validation_alias`, so env `PG_BACKEND` overrides init kwargs
  (TOML); empirically verified.
  `host`/`port`/`database`/`user` use `env_prefix='PG_'` with no
  validation_alias, so init kwargs (TOML) win over env. The
  installer's `_resolve_runtime_backend` and `_resolve_db_field_strict`
  reflect the per-field split.
- **`MNEMOS_CONFIG_PATH` honored** across resolver, loader, and
  post-migration patch+verify. Hardcoded `repo_path/config.toml` was
  replaced with `_resolve_runtime_config_path` that mirrors runtime
  `_config_paths` order. Operator-cwd `config.toml` is NOT a
  candidate (the installer runs in operator's shell, not the
  service's `WorkingDirectory=repo_path`), so a stray cwd config
  cannot shadow the actual installed service config.
- **`_psql_superuser` / `_psql_superuser_file` use `-v ON_ERROR_STOP=1`**
  so psql exits non-zero on the first SQL error in a `-c` or `-f`
  invocation. Previously psql could continue past non-fatal errors
  and exit 0, letting `run_migrations()` report 'OK' on partial
  schema drift.
- **`run_migrations` fails fast on the first failed migration file.**
  Migration order is documented as load-bearing; previous behavior
  set `success=False` and kept applying later files, leaving
  ambiguous schema drift. Combined with `ON_ERROR_STOP=1`, the
  first SQL error in any migration aborts the whole run.
- **Backend-aware `--upgrade` dispatch.** Profile-only dispatch
  (which round-19 introduced) was wrong because profile is a
  deployment-shape signal (where the workload runs), not a DB-
  backend signal (what the DB actually is). The new
  `_resolve_runtime_backend` is consulted before dispatch:
  `sqlite` → `setup_sqlite_database`, `postgres` → `run_migrations`.
  DSN/url-based configs (DATABASE_URL/MNEMOS_DATABASE_URL/PG_URL +
  DSN variants + [database].url/[database].dsn in TOML) are
  explicitly refused with 400; the runner is not DSN-aware.
- **`_is_local_postgres_host` narrowed.** Accepts only
  `None`/`""`/`"localhost"`. Explicit IPs (`127.0.0.1`, `::1`)
  rejected as TCP-intent that diverges from the socket-based
  migration runner. Whitespace-only and padded values
  (`" localhost "`, `"127.0.0.1\n"`) fail closed at both the
  loader (with a clear "trim the whitespace or fix the typo" error)
  and the locality guard.
- **Empty/malformed `PG_PORT`/`embedding_dim`/`backend` fail closed**
  with a `ValueError`, matching runtime Pydantic
  `ValidationError`. Distinguishes absent (None / empty string,
  fall through to default) from present-but-malformed (raise).
- **`run_migrations` validates `db_name` as a bare identifier**
  (Round-50 finding 2). Without `_validate_identifier`,
  `psql -d "host=10.0.0.5 port=5432 dbname=staging"` would have
  bypassed every host/port/DSN/url guard and connected to whatever
  the conninfo encoded.
- **Per-user `MNEMOS_PROFILE_OVERRIDE` env supported.** Mirrors
  runtime `_profile_from_sources` priority:
  `MNEMOS_PROFILE_OVERRIDE` > `[server].profile` >
  `[deployment].profile` > `MNEMOS_PROFILE` > backend/conn-field
  inference > legacy `personal` → `edge`. Installer CLI flag
  `--profile <p>` now sets `MNEMOS_PROFILE_OVERRIDE` so it wins
  over stale TOML.
- **Two residual round-50 limitations documented.** `localhost`
  with asyncpg uses TCP (resolves via DNS), while psql with no
  `-h` uses the socket — multi-cluster hosts can have these
  point to different DBs. Closing this needs a TCP-aware migration
  runner (out of scope for v5.3.4). And the existing residuals
  in KNOWN_LIMITATIONS.md (MCP write quota, GDPR write-fence)
  remain.

### Fixed — Migration list drift across installer/sqlite/docker-compose (#143, #146)

- 4 v5.1+ postgres migrations and 2 sqlite migrations had drifted
  away from EXPECTED_MIGRATIONS, EXPECTED_SQLITE_MIGRATIONS,
  docker-compose.yml, and docker-compose.staging.yml. All 4
  surfaces now sync; the regression test passes 7/7.
- `migrations_v5_3_4_mcp_audit_log.sql` (#146) appended to all
  surfaces in the same shape.

### Fixed — Connector gallery references (#144)

- Commit 5b92ab6 deliberately removed `docs/connectors/continue-dev.md`
  as orphan after v5.0.11 introduced `continue.md` as canonical.
  Four sites still referenced the old slug, breaking 2 connector
  smoke tests:
  - `tests/test_connector_smoke.py:43` (STDIO_SURFACES tuple)
  - `tests/test_connector_doc_configs.py:194` (EXPECTED_DOCS)
  - `tests/test_mcp_namespace_isolation.py:4` (module docstring)
  - `mnemos/mcp/tools/memory.py:32` (_ns_with_default helper docstring)
  All four updated to canonical `continue.md`.

### Added — Configurable SQLite embedding dim

- `_DatabaseSettings.embedding_dim` (default 768) reads `MNEMOS_EMBEDDING_DIM`
  or `PG_EMBEDDING_DIM`. Lets the same source build target multiple embedding
  models — 768 for nomic-embed-text (the default), 512 for
  bge-small-zh-v1.5 (Cix Sky1 NPU substrate), 1536 for OpenAI
  text-embedding-3-small, 3072 for text-embedding-3-large. Range: [1, 8192]
  per sqlite-vec `SQLITE_VEC_VEC0_MAX_DIMENSIONS`. Out-of-range values warn
  and fall back to 768.
- **Dim-mismatch is now fatal at startup, not silent degradation.** Both the
  vec0 virtual table (`memory_embedding_vec`) and the fallback shadow table
  (`memory_embeddings`) are checked on `SqliteBackend.open()`. If the existing
  dim differs from the resolved dim, a `RuntimeError` is raised with the
  exact `sqlite3` commands the operator must run to migrate. Refusing to
  start beats running new-dim queries against stale-dim rows and returning
  meaningless cosine scores.
- **Installer threads `embedding_dim` end-to-end.** `MNEMOS_EMBEDDING_DIM`
  read at install time is persisted to the generated `config.toml`
  (`[database] embedding_dim = N`) and to the systemd `EnvironmentFile`
  (`/etc/mnemos/mnemos.env` → `MNEMOS_EMBEDDING_DIM=N`), so subsequent
  service restarts run with the same dim the install was sized for. Without
  this, an install at 512 followed by a default-env service start at 768
  would trip the dim-mismatch guard. All three installer modes — `--unattended`,
  `--wizard`, and `--agent` — apply `MNEMOS_EMBEDDING_DIM` via the centralized
  `_apply_embedding_dim_from_env()` helper.
- **Runtime embedding-dim invariant.** `SqliteMemoryRepository.semantic_search()`
  and `upsert_memory_embedding()` now validate `len(embedding)` against the
  configured dim on every call and raise `ValueError` with actionable
  troubleshooting on mismatch. Without this, a misconfigured embedding
  endpoint after startup (e.g. swapped to a different model mid-flight)
  could poison the table or silently degrade search to "rank by recency"
  (cosine returns 0.0 on length mismatch).
- **Exhaustive fallback-dim scan at startup.** Replaced the single-row
  sample with `_scan_fallback_embedding_dims()` that builds a `{dim: count}`
  histogram across all `memory_embeddings` rows via
  `json_array_length()`. A DB poisoned before the runtime invariant landed
  could have mixed-dim rows; sampling could pick a matching row and hide
  the corruption. The startup guard now reports the exact stale-dim shape
  (e.g. `dim=768 x42`) in its error message and refuses to start until
  every row matches the configured dim.

### Added — Postgres embed-dim ALTER on fresh install

- `_alter_postgres_embedding_dim()` runs after migrations apply. When
  `cfg.embedding_dim != 768` it inspects the existing column type via
  `format_type(atttypid, atttypmod)` and:
  - Returns idempotent OK if the column already matches `vector(<dim>)`,
    even on populated tables. Re-running the installer with the same
    dim is a no-op.
  - On a fresh install with type mismatch, ALTERs the column to the
    target dim. Cheap (no rows to re-embed).
  - On a populated install with type mismatch, refuses with a
    Postgres-correct transactional recovery command (`BEGIN; UPDATE
    memories SET embedding=NULL; ALTER … TYPE vector(<dim>) USING NULL;
    COMMIT;`). The previous draft mistakenly referenced the SQLite-only
    `memory_embeddings` table — fixed.
- Capped at 2000 dimensions for pgvector ivfflat compatibility (the
  baseline `idx_memories_embedding` is ivfflat). Above 2000-D the
  installer fails closed — the previous version returned True and
  silently let the installer persist e.g. 3072 into config while
  leaving the DB at 768, breaking runtime cosine. Halfvec / no-ANN
  strategies for >2000-D dims are a separate scope.
- COUNT(*) safety gate fails closed on any error (psql rc != 0,
  unparseable output). The ALTER uses `USING NULL` which clears all
  embedding rows it rewrites — running it under uncertainty about the
  row count would silently destroy data on a populated DB.
- COUNT and ALTER run under a single ACCESS EXCLUSIVE table lock via a
  plpgsql DO block (`LOCK TABLE memories IN ACCESS EXCLUSIVE MODE; …;
  ALTER …`). Splitting them into separate sessions would race against
  any concurrent writer that inserts a row between our COUNT-returns-0
  and our ALTER-takes-its-lock — that row would be silently nulled.
  Refusal on populated DB happens via `RAISE EXCEPTION` inside the
  block; the wrapper detects the `MNEMOS_EMBED_DIM_REFUSE` marker and
  renders operator-facing recovery instructions.
- `--upgrade` now round-trips `embedding_dim` from `config.toml`. Before,
  `_load_existing_config()` skipped the field; an existing 512-D install
  would lose its dim on `--upgrade`, default back to 768, skip the
  ALTER entirely, and leave config + DB schema mismatched.
- `--upgrade` also re-persists `embedding_dim` to config.toml and the
  managed service env file after a successful migration. Without this,
  a one-shot `MNEMOS_EMBEDDING_DIM=512 ... --upgrade` against a 768-D
  config would ALTER the DB to 512 but leave config.toml + service env
  at 768; the next normal service start would then send 768-D queries
  against a 512-D pgvector column and fail at runtime.
- The post-migration persistence step is fatal-on-fail. The DB may
  already be at `vector(<new dim>)` when we try to update config.toml
  and `/etc/mnemos/mnemos.env`; if either write fails OR the config.toml
  read-back doesn't reflect the expected dim, `--upgrade` returns 1 with
  explicit manual-fix instructions. The previous best-effort behavior
  swallowed exceptions and ignored `_write_env_file()`'s False return,
  letting automation report a successful upgrade with mismatched config.
- `_load_existing_config()` now infers `profile=server` from a config.toml
  that has `[database].backend = "postgres"` or explicit non-default
  postgres connection fields, even when no `[server].profile` is set.
  The previous default-to-edge behavior would silently rewrite a postgres
  install as sqlite on next `_write_config_toml`, since edge/dev profiles
  imply sqlite. Explicit `[server].profile` still wins.
- New `_patch_config_toml_embedding_dim()` does a surgical regex update of
  only `[database].embedding_dim`. The `--upgrade` flow uses this instead
  of `_write_config_toml()` so it doesn't accidentally rewrite
  profile-derived defaults like `[database].backend`, `[rate_limit]
  storage_uri`, `[graeae] mode_default`, `[logging] level`, or
  `[compression] workers`. A model-swap upgrade preserves every other
  production setting verbatim.
- New `_patch_service_env_embedding_dim()` does the same surgical update
  for `MNEMOS_EMBEDDING_DIM` in the systemd `EnvironmentFile`. The full
  `_write_env_file()` would rebuild the file from `cfg.graeae_providers`
  (which `_load_existing_config()` doesn't repopulate on `--upgrade`),
  silently erasing `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `GEMINI_API_KEY`,
  `TOGETHER_API_KEY`, and any operator-managed lines. Surgical patch
  preserves all of them. The temp file is staged in the system temp dir
  (not in `dirname(env_path)`) so `tempfile.mkstemp` doesn't raise
  PermissionError on the root-owned `/etc/mnemos` shape; the patcher
  then tries `os.replace` and falls back to `sudo install` preserving
  uid/gid/mode of the existing file.
- `--upgrade` skips the env patch (instead of failing) when the systemd
  EnvironmentFile doesn't exist. Config-based upgrades can't tell the
  difference between a systemd install, a no-service install, and a
  non-Linux deployment — config.toml doesn't persist `cfg.create_service`.
  `MNEMOS_NO_SERVICE_ENV=1` provides an explicit opt-out for no-service
  shapes. Operators on launchd / no-service receive a clear note in
  stderr explaining how to set the env var manually if needed.
- The env-file replace path always uses `install -m -o -g` (preserving
  uid/gid/mode from the existing file), with sudo as fallback when
  permission denied. The previous direct `os.replace` from system temp
  would install the new file as `root:root` when run as root, locking the
  `mnemos` service group out, and would also raise `EXDEV` on hosts
  where /tmp is a separate filesystem.
- `--upgrade` handles a missing config.toml without unconditionally
  failing. For env-only / container-shaped deployments where there's no
  config.toml on disk, the upgrade verifies that `MNEMOS_EMBEDDING_DIM`
  in the environment matches the upgrade target dim and accepts. If they
  diverge, the installer refuses with explicit instructions to persist
  the env var in the launcher before retrying.
- `_patch_config_toml_embedding_dim()` mirrors the env-file patcher's
  ownership-preserving pattern. The previous `os.replace` from a
  0600-mode tempfile would install the patched config.toml as the
  running uid:gid with 0600 — breaking the `mnemos` service group's
  read access on a root:mnemos 0640 production shape. The fix reads
  uid/gid/mode from the existing file and goes through `install -m -o
  -g` (with sudo fallback) so the metadata is preserved verbatim.
- `_config_from_env()` now accepts both `MNEMOS_DB_*` (the installer's
  unattended-install convention) AND `PG_*` (what `service._write_env_file()`
  emits to the systemd EnvironmentFile, and what runtime config parses).
  Without the PG_* fallbacks, a container shape that mirrored the
  service env file would hit `--upgrade` with cfg defaults
  (localhost/mnemos/mnemos_user) and target the wrong DB.
  `_load_existing_config()` similarly falls back to env mode when either
  `MNEMOS_DB_PASSWORD` OR `PG_PASSWORD` is set, so an env-only deploy
  using just PG_* vars (no config.toml) is supported. MNEMOS_* aliases
  win when both shapes are set.
- `_patch_config_toml_embedding_dim()` now uses `tomllib` to validate the
  file is parseable TOML before patching, and re-validates the result
  after patching. The header-line regex tolerates leading whitespace and
  trailing inline comments (both valid TOML). If `tomllib` parses a
  `[database]` table that the regex can't safely span (e.g.,
  `[[database]]` array-of-tables), the patcher refuses with a clear
  error rather than appending a duplicate `[database]` section that
  would corrupt the file post-ALTER.
- Installer aborts (`return 1`) if `run_migrations()` returns False,
  preventing config.toml + service env from getting written at the
  configured dim while the DB schema stays at the old type.
- The base `db/migrations.sql` still defines `vector(768)` as the
  cold-path baseline; `_alter_postgres_embedding_dim()` is invoked
  unconditionally (idempotent — short-circuits when type already
  matches). The previous `embedding_dim != 768` short-circuit silently
  let an existing 512-D install downgrade to a "successful" 768 install
  while the column stayed at 512.

## [5.0.0] — 2026-05-02

Major release closing the v3.6 / v4.x charters and absorbing the
v4.2.0a14 alpha line. v5.0 is the first release that ships the
full divergent dream-state pipeline (REPLAY → CLUSTER →
CONSOLIDATE → SYNTHESISE → EXTRACT), the right-to-be-forgotten
worker, the archival subsystem, the unified LLM facade, and the
recall-pattern observability surface.

A staging load test validated the release at 2500 concurrent
writes / 2000 reads / 200 search round-trips against a fresh
Postgres 17 deployment: 98.5% write success, 99.7% read success,
100% search success.

### Added — Subsystem modularization

- Optional subsystem extras: `morpheus`, `persephone`, `pantheon`,
  `kronos`, `knossos`, `apollo`, `artemis`, `nats`, and `hot`.
- Named bundles: `edge`, `server`, `ml`, `interop`, and `full`, so
  operators install deployment shapes instead of selecting every
  individual subsystem.
- Missing optional subsystems now fail closed with HTTP 503 install
  hints, MCP tools for missing subsystems are filtered from
  `tools/list`, and optional workers no-op cleanly when their extra
  is unavailable.
- Migration note: `pip install mnemos-os==5.0.0` is now core-only.
  Use `pip install 'mnemos-os[full]==5.0.0'` for the prior
  all-bundled behavior or `pip install 'mnemos-os[server]==5.0.0'`
  for production server deployments.

### Added — GDPR right-to-be-forgotten

- **Deletion-request lifecycle.** New ``deletion_requests`` table
  with status state machine (requested → confirmed → soft_deleted
  → restored | hard_deleted | cancelled). Admin endpoints under
  ``/admin/deletion_requests`` for create / cancel / confirm /
  restore / force-purge. Per-target advisory lock + active-row
  partial unique index prevent overlapping requests.
- **Soft-delete worker (Phase B).** ``deletion_request_worker``
  picks ``status='confirmed'`` rows, two-phase sweep
  (``confirmed`` → ``sweep_verifying`` → ``soft_deleted``) with
  ``SELECT FOR UPDATE SKIP LOCKED`` and 30-day restore window via
  ``restore_by``.
- **Hard-delete worker (Phase C).** Purges rows whose
  ``soft_deleted`` window has elapsed. Trigger-suppressed
  hard-delete via ``SET LOCAL mnemos.suppress_version_snapshot``
  so the audit chain isn't polluted with surrogate version rows.
- **Operational caveats** documented in ``KNOWN_LIMITATIONS.md``
  with recovery SQL for the rare race windows (final-verify
  race, sweep-verifying exhaustion under pathological concurrent
  writes).

### Added — MORPHEUS divergent dream-state, slices 3 + 4

- **CONSOLIDATE phase.** Merges near-duplicate clusters into a
  canonical with read-only pointers (``permission_mode=0o400``)
  on the originals. New ``consolidated_into`` column on
  ``memories``. Soft-only: never hard-deletes user data.
  Federation-aware: peers receive a consolidation tombstone via
  the federation feed (see consolidation event type). Opt-in via
  ``MNEMOS_MORPHEUS_CONSOLIDATE``.
- **EXTRACT phase.** LLM mining of latent KG triples from
  ``verbatim_content`` of prose memories not yet triplified.
  Two-model split: fast/quantized for raw extraction, optional
  strong reasoner for verification (gated on ``extract_verify``).
  Results land in ``kg_triples`` with ``extracted_by_run_id``
  provenance. New ``triples_extracted_at`` idempotency column on
  memories. Opt-in via ``MNEMOS_MORPHEUS_EXTRACT``.

### Added — PERSEPHONE archival subsystem

- **Cold-set rotation.** ``memory_archive`` table holds
  zstd-compressed full payloads; live ``memories`` row keeps a
  stub-pointer (content cleared, ``archived_at`` set) so the
  primary table stays small while preserving identity.
- **Sweep + restore.** ``persephone_archival_worker`` and
  ``/admin/persephone/{sweep,archive/{id},restore/{id},status}``
  endpoints. Eligibility: not consolidated, not deleted, last
  recall ≥ M days ago. Archived rows hidden from search and list
  by default; ``?include_archived=true`` opts in (root-only).
- **Federation-aware.** Peers see the archival event via the
  existing version trigger.
- Operator-gated by ``MNEMOS_PERSEPHONE_ENABLED``.

### Added — PANTHEON + IRIS

- **PANTHEON v0.1 scaffold.** Unified LLM facade in front of the
  GRAEAE muses registry. ``/pantheon/v1/{models,
  chat/completions, embeddings, route/explain}`` OpenAI-compat
  routes. Auto-populated catalog from existing muses; alias
  prefix resolver (``auto:reasoning``, ``auto:cheap``,
  ``auto:fast``, ``consensus:<task_type>``); per-model
  ``usage_tier`` metadata.
- **PANTHEON v0.2.** Per-(user, session) hard caps on
  ``consultation_only`` tier (configurable via
  ``MNEMOS_PANTHEON_CONSULTATION_CAP``); MNEMOS routing-log writes
  for every routing decision (``category=pantheon_routing``,
  ``namespace=pantheon``); rolling-window adaptive routing policy
  that scores backends by latency / error / cost from the recent
  routing-log. ``/pantheon/v1/route/explain`` returns the full
  resolution chain with per-candidate scores.
- **IRIS MCP tools.** ``pantheon_list_models`` and
  ``pantheon_route_explain`` tools registered on the canonical
  MCP surface, gated by the same V4 §6.4 security checks.
- Disabled by default (``MNEMOS_PANTHEON_ENABLED=false``); 503
  with profile-aware message when off.

### Added — KRONOS v0.1

- **Recall-pattern anomaly detection.** Z-score over
  ``memories.recall_count`` history per memory. Flags spikes
  (``trending``) and drops (``eligible_for_persephone``).
- **Namespace drift.** Compares last 7-day recall volume against
  prior-30-day baseline.
- **Recall-load forecasting.** EWMA over hourly recall buckets
  predicts next-window load with 95% CI.
- **PERSEPHONE eligibility forecast.** Predicts how many
  memories become archive-eligible in the next N days.
- New ``/admin/kronos/{anomalies,drift,forecast}`` routes;
  ``tool_kronos_anomalies`` and ``tool_kronos_forecast`` MCP
  tools. Operator-gated by ``MNEMOS_KRONOS_ENABLED``.
- v0.1 is CPU-only via numpy. GPU integration via Tesseract
  deferred to v5.1.

### Added — DAG wiring for compression derivations

- Each successful compression contest now persists a child row
  in ``memory_versions`` parented to the source memory's
  ``branch='main'`` HEAD, on ``branch='distilled'`` (raw
  compression artifact) or ``branch='narrated'`` (prose).
  ``change_type='compress'`` extends the existing CHECK
  constraint; commit hash is content-derived (sha256 over
  parent + variant + branch). Compressed artifacts are now
  walkable from the original memory's version history.

### Added — Rust hot-path completion (mnemos_hot v0.2)

- **Deterministic judge scoring.** Compression fidelity can use the
  Rust bigram-overlap / Levenshtein / length-ratio scorer, with the
  Python scorer preserved as the fallback and source of truth.
- **Embedding L2-normalize batch.** MORPHEUS and compression
  embedding helpers dispatch batch normalization to Rust when
  ``MNEMOS_HOT_RS_ENABLED=1``.
- **Composite search re-rank.** Postgres semantic search can opt into
  vector + decayed-recency reranking via ``boost_recency`` while the
  default pgvector ordering remains unchanged.
- **SHA-256 batch hashing.** Compression DAG commit-hash payloads use
  the Rust batch helper when enabled, falling back to ``hashlib``.
- Parity invariant: every Rust accelerator is opt-in and covered by
  Python-fallback parity tests with float tolerance at ``1e-9``.

### Added — NATS substrate v0.2

- Bounded second slice. PANTHEON routing-log → NATS publish to
  ``mnemos.pantheon.routing`` (opt-in via
  ``MNEMOS_NATS_PUBLISH_PANTHEON_ROUTING``). New
  ``pantheon_routing_audit`` table fed by an optional consumer
  worker. Webhook outbox migration and federation rewire remain
  deferred to substrate v0.3.

### Added — MCP §6.4 security gates

- Cross-cutting audit + hardening across all 22 MCP tools:
  parameter-shape audit log (no raw values), per-tool rate
  buckets honouring ``mnemos.core.rate_limit``, role + namespace
  validation in the dispatcher, root-bypass logged as a warning,
  and uniform error normalization (``Resource not found`` /
  ``Invalid tool input`` / ``Rate limit exceeded`` /
  ``Tool execution failed``) so error shapes don't leak ownership
  data.
- ``_safe_path_segment`` and ``_safe_path_value`` raise generic
  errors that don't echo the offending value or the regex
  pattern.
- ``_rest_delete`` now ``raise_for_status`` (was silent on 4xx).
- Tool surface count includes the four v5 additions:
  ``pantheon_list_models``, ``pantheon_route_explain``,
  ``tool_kronos_anomalies``, and ``tool_kronos_forecast``.

### Added — Document import retry-safety

- ``import_chunk_key`` content-derived idempotency key prevents
  duplicate chunk insertion on retry; ON CONFLICT (key) DO
  UPDATE returns the canonical row id. Per-chunk transaction
  isolation ensures partial failures don't poison the import.

### Added — Connector documentation + smoke

- End-to-end smoke per surface (``tests/test_connector_smoke.py``):
  spawns the configured stdio MCP transport, sends ``tools/list``,
  validates the canonical tool registry returns, exercises
  ``search_memories``. ChatGPT HTTP/SSE smoke uses a mock REST
  backend.
- Documentation gallery covers all 8 connector surfaces with
  mechanically-validated JSON snippets.

### Added — Documentation

- ``docs/RFC-002-REENGAGEMENT.md`` — re-engagement memo for the
  MemPalace working group framing MNEMOS as a contributor to
  MIF rather than a competing format.
- ``docs/papers/mnemos-dag-distillation.md`` — design paper
  draft. Git-like DAG + LLM-synthesized distillation/narration
  + judge-verified fidelity.

### Operational

- Load testing exposed long-tail latency under sustained
  50-concurrent writes (p99 ~33s) — a v5.1 optimization target.
  Search and read paths held up well (search p99 ~300ms; reads
  p50 ~120ms with the same long tail under contention).
- All migrations apply cleanly on a fresh Postgres 17 + pgvector
  install. ``mnemos_proteus_test`` was provisioned with all v4.2
  migrations through ``migrations_v4_2_pantheon_routing_audit.sql``
  in a single ``run_migrations`` call.

## [4.2.0a14] — 2026-05-01

Pre-release alpha consolidating five overnight waves of work
between 2026-04-30 and 2026-05-01: NATS multi-replica federation
+ webhook receivers, partial-outage test infrastructure, latent
bug fixes (RLS SQL, pool acquire timeouts), Accept-header content
negotiation, MCP get_memory format parameter, /metrics auth gate,
path-traversal hardening across MCP tools, TimeoutPool wrap, and
an OpenAPI-export CLI for Custom GPT / Actions consumers.

A single ``v4.2.0a14`` tag bundles work from a2 through a14;
intermediate alphas were tagged but not released. Release notes
group by area rather than by intermediate version.

### Added

- **NATS multi-replica receivers (`a8`)**: queue-group sharding
  on JetStream consumers so federation + webhook receivers scale
  horizontally without duplicate processing.
- **Live-broker integration test harness (`a9`,
  `tests/integration_nats/`)**: ``ManagedBroker`` fixture spawns
  a real ``nats-server`` per test, with ``--server_name=<uuid>``
  identity check that rejects port-race squatters; partial-
  outage tests drive the production ``consumer_loop`` reconnect
  + backoff path against true broker restarts. Skips cleanly
  when no ``nats-server`` binary is present.
- **Federation feed compressed-variant payloads (`a14`)**: new
  ``GET /v1/federation/feed?prefer_compressed=true`` query
  param emits the winning ``memory_compressed_variants`` row in
  place of raw content when the variant is strictly smaller on
  the JSON wire (gated via Postgres ``to_json(text)::text``
  exact-byte measurement). Bytes-on-wire reduction up to 4–6×
  for variant-bearing memories. v3.6 charter §2.5 surface 1.
- **Accept-header content negotiation on
  ``GET /v1/memories/{id}`` (`a14`)**:
  - ``Accept: text/plain`` → prose narration body (same as
    ``/v1/memories/{id}/narrate?format=prose``).
  - ``Accept: application/x-apollo-dense`` → raw winning-
    variant content (same as ``?format=dense``).
  - Default (``application/json``, ``*/*``, missing) → existing
    JSON ``MemoryItem``.
  ``Vary: Accept`` set on every representation so caches do not
  conflate types. Both branches honour the same
  ``VisibilityFilter.for_read`` contract — federated / world /
  group-readable memories are returned identically across
  Accept values. v3.6 charter §2.5 surface 2.
- **MCP ``get_memory`` ``format=prose|dense`` (`a14`)**: stdio
  + HTTP-SSE MCP clients can request the compressed variant
  representations through the same content-negotiation paths
  the HTTP API exposes. v3.6 charter §2.5 surface 3.
- **``MNEMOS_METRICS_REQUIRE_AUTH`` (`a14`)**: optional Bearer-
  token gate on ``/metrics``. Default off (network-scope
  convention preserved). When enabled, the request must carry
  a valid Bearer token from an ``api_keys`` row whose owning
  user has ``role='root'``; non-root keys return 403,
  unknown / revoked keys return 401, and a settings-read
  failure fails closed (503).
- **``mnemos dump-openapi`` CLI (`a14`)**: emits the FastAPI
  OpenAPI spec without booting the server. ``--output PATH``,
  ``--indent N`` (0..8), ``--title T`` overrides, and
  ``--target {full|gpt-actions}``. The ``gpt-actions`` target
  truncates endpoint summary/description fields to 300 chars
  and parameter description fields to 700 chars per OpenAI's
  Custom GPT Actions production limits, so the artifact
  imports cleanly into a Custom GPT or OpenAI Actions bridge.
  v4.1 connector deliverable.
- **``mnemos doctor`` CLI (`a13`)**: pure-stdlib accelerator
  detection (NVIDIA CUDA / Tegra, Intel iGPU, Apple Silicon)
  that names the recommended ``mnemos-os[ml|gpu|phi]`` extra.
- **Connector documentation gallery (`a13–a14`)**: per-surface
  Markdown guides (``docs/connectors/{claude-code,cursor,
  codex-cli,continue-dev,cline}.md``) with mechanically-
  verified config snippets. Canonical MCP tool surface table
  in the README enumerates 22 tools with R/W classification,
  including ``pantheon_list_models``, ``pantheon_route_explain``,
  ``tool_kronos_anomalies``, and ``tool_kronos_forecast``,
  and the ``kg_``-prefix asymmetry called out (``kg_create_triple``
  has the prefix; ``update_triple`` / ``delete_triple`` do
  not). The ``mnemos_`` UI prefix some agents add (Cursor's
  tool drawer) is documented as display-only.
- **Memory architecture design paper
  (``docs/MEMORY_ARCHITECTURE.md``, `a13`)**: 3000-word
  description of identity, provenance, version DAG,
  compression/synthesis, federation, persistence, and
  observability.
- **Operator observability guide
  (``docs/OBSERVABILITY.md``, `a13`)**: Prometheus scrape
  config, the live metric set, optional metrics auth, and the
  shipped Grafana dashboard
  (``docs/observability/grafana/mnemos-overview.json``).
- **TimeoutPool proxy wrap (`a14`)**: wraps the asyncpg pool
  at lifecycle creation so the 86+ legacy ``_lc._pool.acquire()``
  call sites inherit ``DEFAULT_ACQUIRE_TIMEOUT`` uniformly,
  without per-site migration. The distillation worker's pool
  also routes through ``wrap_pool_with_timeout`` at start +
  reconnect.
- **``mnemos.core.pool.is_infrastructure_error`` predicate
  (`a14`)**: distinguishes pool / connection-loss class
  errors (asyncio.TimeoutError + asyncpg connection family)
  from content / processing failures, used by the compression
  worker's broad-except handlers to avoid converting pool
  pressure into terminal MARK_FAILED rows.
- **Compression queue infra-retry semantics (`a14`)**: when
  the worker hits a pool / connection error, the affected
  rows are reset to ``status='pending'`` with ``attempts``
  decremented (``GREATEST(attempts - 1, 0)``) and an
  ``error='infra_retry: ...'`` breadcrumb. The stale-running
  sweep refuses to terminalize rows whose ``error`` is
  ``NULL`` or starts with ``infra_retry:`` regardless of
  ``attempts``, so sustained pool pressure cannot terminalize
  a content-OK row. ``counts['infra_errors']`` is the new
  telemetry bucket.
- **MNEMOS_DEFAULT_NAMESPACE write-stamp (`a13`)**: MCP
  create/search/list/bulk tools stamp the configured
  namespace on writes. Documented as a write-stamp / search-
  filter ergonomic, NOT enforced isolation; root keys cross.
- **Profile-aware ``require_postgres_pool_or_503`` helper +
  67-site migration sweep (`a14`, rounds 53-60)**: every
  Postgres-only route now emits a profile-aware 503 detail
  that names the route AND tells operators to set
  ``MNEMOS_PROFILE=server`` (or ``MNEMOS_PERSISTENCE_BACKEND
  =postgres + a working PG_*``) to enable the route. The old
  bare ``Database pool not available`` detail conflated
  "this route is Postgres-only-by-design" with "the pool is
  transiently down" — operators on edge profiles chased
  phantom outages. 67 call sites across 14 modules
  (journal, ingest, sessions, portability, providers, oauth,
  dag, document_import, kg, webhooks, versions,
  consultations, memories, admin, federation) migrated onto
  the canonical helper. ``oauth_me`` keeps a non-raising
  ``if cookie_session and _lc._pool:`` fallback because it
  short-circuits to a personal/api-key response rather than
  raising; documented in
  ``tests/test_postgres_only_503_invariant.py``.
- **AST invariant pins the bare-503-shape (`a14`,
  round-61)**: ``tests/test_postgres_only_503_invariant.py``
  bans the bare ``if not _lc._pool: raise HTTPException(503,
  "Database pool not available")`` shape across
  ``mnemos/api/routes/`` and asserts ``require_postgres_pool
  _or_503`` is called from ≥20 sites — a future regression
  to the bare shape trips a unit test before code review.
- **Document-import transactional outbox + HTTP status
  surfacing (`a14`, rounds 47-50)**: per-chunk ``async with
  conn.transaction():`` wraps the memory INSERT and
  ``_dispatch_webhook(conn=conn)`` so the delivery row joins
  the same transaction (corpus-review-2026-04-29 #2 closure).
  Single-file ``POST /v1/documents/import`` returns 207 Multi-
  Status when ``errors`` is non-empty + 502 Bad Gateway when
  every chunk failed on a retryable infra fault; multi-file
  ``POST /v1/documents/batch-import`` aggregates per-file
  ``status_code`` into a top-level 207 (mixed) or 502
  (every per-file ``status_code == 502``) so HTTP-status-
  only clients see partial / full failure even when the
  body is JSON.
- **AST invariant: every dispatch call passes ``conn=``
  (`a14`, round-52)**:
  ``tests/test_dispatch_outbox_invariants.py`` AST-walks
  every call to ``mnemos.webhooks.dispatcher.dispatch``
  (and aliased imports) and fails if any call is missing
  the ``conn=`` keyword — the transactional-outbox guarantee
  that the delivery row joins the caller's transaction.
- **``mnemos dump-openapi --server-url`` (`a14`,
  round-51)**: Custom GPT / OpenAI Actions consumers can
  now bake the deployment hostname into the spec at export
  time (``servers: [{url: ...}]``) rather than patching by
  hand post-export. ``--target gpt-actions`` deep-copies the
  cached FastAPI ``app.openapi()`` dict before mutation so
  the per-CLI-invocation server override doesn't bleed into
  pytest fixtures.
- **OpenAI Custom GPT connector doc (`a14`, round-42)**:
  ``docs/connectors/openai-custom-gpt.md`` covers Custom GPT
  Actions setup against ``mnemos dump-openapi --target
  gpt-actions``: spec generation, Bearer-auth wiring,
  endpoint description / parameter description limits.
- **Claude Desktop connector doc (`a14`, round-44)**:
  ``docs/connectors/claude-desktop.md`` fills the previously
  broken README link with stdio + HTTP/SSE recipes.
- **Connector-doc config validation tests (`a14`,
  round-46)**: ``tests/test_connector_doc_configs.py``
  mechanically parses every fenced JSON block in
  ``docs/connectors/*.md`` and fails the suite on a config
  that won't parse. Surfaced two pre-existing broken-JSON
  bugs in ``continue-dev.md`` and ``claude-desktop.md``
  (placeholder ``...existing...`` / ``... ...`` syntax that
  never parsed); both fixed in the same commit.
- **MNEMOS_NODE_NAME hostname-fallback warning (`a14`,
  round-39)**: when ``MNEMOS_NODE_NAME`` is unset and the
  NATS connect helper falls back to ``socket.gethostname()``,
  one WARNING line is logged the first time so operators
  see the fallback explicitly. Subsequent connects stay
  silent (one-shot ``_NODE_NAME_FALLBACK_LOGGED`` flag).
  NATS-corpus-review-V4.2 finding #9 closure.
- **NATS payload sensitivity + ACL guidance
  (``docs/NATS_OPERATIONS.md``, `a14`, rounds 40-41,
  corrected round-45)**: per-subject sensitivity table
  documents that JetStream nudges carry only memory IDs
  (not bodies); bodies are fetched via authorized HTTP feed.
  Sample ACL configs for ``mnemos-server`` (pub/sub) vs
  ``mnemos-observer`` (subscribe-only) vs federation peer
  scope-tight pattern. NATS-corpus-review-V4.2 findings
  #10, #11.

### Fixed

- **document_import retry-safety arc (`a14`, rounds 62..68)**:
  the round-54..60 503-helper sweep dropped a stub route_label
  on ``import_memories_from_document``; codex caught it in
  round-61 review, then surfaced six progressively-deeper
  problems over rounds 62..67 before round-68 closed the loop
  with a real schema-level idempotency primitive. The full arc:
  - **round-62**: per-caller ``route_label`` (single-file vs
    batch); batch endpoint pre-loop pool check so SQLite/edge-
    profile 503s escape uncaught with the correct top-level
    status. Pool check precedes Docling-availability check.
  - **round-63**: aggregator surfaces top-level 503 if ANY
    per-file is 503 (so a mid-batch pool drop doesn't hide
    behind a 207 body). Helper wraps acquire to convert
    asyncpg/asyncio.TimeoutError to HTTPException(503,
    route_label).
  - **round-64**: helper returns ``(payload, 503)`` preserving
    committed-chunks ``memory_ids`` on infra failure instead of
    raising bare HTTPException(503).
  - **round-65**: ``unconfirmed_memory_ids`` field surfaces
    in-flight chunk IDs whose INSERT was accepted but commit-
    ack was lost. Retry-aware clients query
    ``GET /v1/memories/{id}`` to reconcile.
  - **round-66**: documentation revised — a single 404 on the
    reconciliation read is NOT a safe rollback oracle under
    Postgres MVCC; three operator-honest retry options
    documented in DOCUMENT_IMPORT_GUIDE.md.
  - **round-67**: deferred-primitive section corrected —
    ``ON CONFLICT (...) DO NOTHING RETURNING id`` returns 0
    rows on conflict, NOT the existing row's id. Two viable
    shapes (DO UPDATE no-op SET vs two-step INSERT-then-SELECT)
    documented with their trade-offs.
  - **round-68**: ships the full primitive — migration
    ``migrations_v4_2_document_import_chunk_idempotency.sql``
    adds ``import_chunk_key`` (sha256 of owner_id+namespace+
    source_file+chunk_num with NUL separators) and a partial
    UNIQUE index. Helper switches to ``ON CONFLICT
    (import_chunk_key) DO UPDATE SET import_chunk_key =
    EXCLUDED.import_chunk_key RETURNING id`` and trusts the
    RETURNING value as the canonical id. Postgres serializes
    the conflict path against the prior in-flight transaction,
    so commit-ambiguous retries are now safe — ``new_memory_id
    ()`` remains the surrogate but the canonical id is whatever
    came back from RETURNING. The no-op SET fires the AFTER
    UPDATE trigger, but ``mnemos_version_snapshot()`` only
    writes a new ``memory_versions`` row when audited fields
    are IS DISTINCT — ``import_chunk_key`` is not in that
    audited set, so retry-conflicts produce zero version-row
    churn.
- **LATENT BUG: ``SET LOCAL <name> = $1`` SQL on RLS-enabled
  Postgres (`a14`)**: PostgreSQL ``SET`` syntax does NOT
  accept bind parameters (per the official docs). The
  ``maybe_set_pg_rls`` helper and the parallel ``_rls_context``
  in ``mnemos/api/routes/memories.py`` had been using this
  shape since at least v3.0. The bug was latent because the
  live deployment runs ``MNEMOS_RLS_ENABLED=false``; the day
  someone flipped RLS on, every authenticated read would have
  500'd with a Postgres syntax error before the protected
  query ran. Both call sites now use ``SELECT
  set_config('<name>', $1, true)``.
- **Path-traversal across MCP / Knossos / KG tool surfaces
  (`a14`)**: caller-controlled ``memory_id`` / ``commit_hash``
  / ``triple_id`` / ``drawer_id`` / ``subject`` values
  spliced into REST paths could escape the
  ``/v1/memories/`` (and similar) prefix via httpx dot-
  segment normalization. With the new ``_rest_get_text``
  helper returning raw text, this widened to an
  exfiltration vector for any text endpoint
  (e.g. ``/metrics``). Validation + URL-encoding helpers
  ``_safe_path_segment`` (strict alphanum + ``_:-`` whitelist
  for IDs; admits documented federated id grammar
  ``fed:<peer>:<remote>``) and ``_safe_path_value`` (looser
  whitelist for free-form fields like KG entity names; rejects
  ``..`` traversal + URL-rewrite chars) applied at every
  splice site across ``mnemos/mcp/tools/{memory,dag,kg}.py``
  and ``mnemos/tools/knossos_mcp.py``.
- **Compression worker turning pool pressure into terminal
  failed rows (`a14`)**: pre-fix, every post-dequeue
  ``Exception`` ran ``MARK_FAILED``. After the round-28
  TimeoutPool wrap, asyncio.TimeoutError reached that
  handler and converted transient pool pressure into
  permanent failed compression rows. Eight-round
  iterative fix split infrastructure errors from content
  errors, reset un-processed batch tails before re-raising,
  unified all post-dequeue infra exit paths through one
  tail-reset site, and rewrote the stale-running sweep to
  refuse terminalization without a recorded content-error
  breadcrumb.
- **MORPHEUS / DAG endpoints (`a13`)**: cross-namespace
  telemetry leak on MORPHEUS read endpoints and DAG read /
  visibility skew with memory CRUD already-fixed in
  ``v4.1.3``; v4.2.0a14 verifies the pre-existing fixes.
- **Federation peer URL validation aligned with webhook SSRF
  policy (`v4.1.3`)**: peer registration runs through the
  same private-IP / metadata-host validator as webhooks.
- **Connector documentation honesty (`a12–a13`)**: 5 connector
  doc files refactored after 12+ rounds of codex review
  caught doc-overstating-code patterns: enforced isolation
  (which is not enforced; docs now say "write stamp"); per-
  key ``default_namespace`` (no such column; namespace lives
  on ``users``); CLI shape (real CLI is
  ``mnemos serve mcp-stdio``, not ``mnemos mcp serve --stdio``;
  endpoint is ``/sse``, not ``/v1/mcp/sse``); SSH inline-env
  caveat (``env VAR=val cmd`` is not shell-safe for tokens
  with metacharacters); MCP tool-name registry asymmetry
  (kg_create_triple has the prefix; update_triple /
  delete_triple do not — autoApprove takes the bare name).
- **fastembed semantic-similarity scoring (`a12`)**: the
  ``QualityAnalyzer`` previously called ``model.encode()``
  on fastembed which silently returned 85.0 for every pair.
  Switched to ``model.embed([text1, text2])`` returning an
  iterator of ndarrays. Added a ``-1.0`` sentinel for failed
  embeddings + a ``HEURISTIC_ONLY_CAP=70`` so high-trust
  task types cannot auto-approve from heuristic-only signal.
- **Heuristic compression auto-approve floor (`a12`)**:
  approve threshold dropped from 100 to 70 when no semantic
  signal is available, so a memory cannot reach
  ``approved`` purely on heuristics.

### Changed

- **psycopg dropped from default install (`a12`)**: psycopg's
  LGPL-licensed transitives don't fit MNEMOS's
  Apache/MIT/BSD/MPL closure. asyncpg-only by default;
  installer's ``create_api_key`` falls back through asyncpg
  → psycopg → psycopg2 → ``psql`` CLI when the optional
  shim is installed.
- **psutil + spacy removed from default deps (`a12`)**: zero
  imports across ``mnemos/``; both unused since the v4.0
  refactor.
- **torch removed from required deps (`a12`)**: heavyweight
  ML deps moved behind opt-in extras
  (``mnemos-os[ml|gpu|phi]``); fastembed (Apache-2.0,
  ~20MB) replaces sentence-transformers (which depended on
  torch). ``mnemos doctor`` recommends the right extra
  per host accelerator.
- **/narrate endpoint visibility (`a14`)**: lifted to
  ``VisibilityFilter.for_read`` so federated / world /
  group-readable memories render identically to the JSON
  ``GET /v1/memories/{id}`` path. RLS context (``SET LOCAL
  ...``) applied inside the transaction to match the JSON
  path's defense-in-depth.

### Operational

- **No-op for v4.1.3 deployments**: every change in this
  alpha is additive or replaces internal mechanism without
  changing the existing on-the-wire contract. The federation
  feed ``prefer_compressed`` query, MCP ``format`` parameter,
  Accept-header dispatch, and dump-openapi CLI are all
  opt-in.
- **Variant write-time wire-byte measurement
  (``federation_feed``)**: the byte gate uses
  ``2 * octet_length(to_json(v.compressed_content)::text)``
  vs ``octet_length(to_json(m.content)::text) +
  COALESCE(octet_length(to_json(m.verbatim_content)::text), 0)``.
  ``to_json(text)::text`` returns the exact JSON-escaped
  serialization Postgres emits on the wire, so the gate is
  conservative without false positives on control-character-
  heavy content.

## [4.2.0a1] — 2026-04-30

NATS JetStream substrate alpha — first slice of the v4.2 MQ work
chartered in `project_mnemos_graeae_mq_design.md`. Additive only:
existing webhook outbox remains the durable delivery path.

### Added

- `mnemos/nats/` package: `connect_nats`, `ensure_streams`,
  `publish_event`, `get_jetstream`. Fail-open — if NATS is
  unreachable or `MNEMOS_NATS_URL` is unset, publishing is a silent
  no-op.
- `MNEMOS_MEMORY` JetStream stream declared on startup. Subjects
  `mnemos.memory.created.<namespace>`, `…updated.…`, `…deleted.…`.
  File-backed, 30-day retention, 10 GB cap, 2-min duplicate window.
- `MNEMOS_NATS_URL` + `MNEMOS_NATS_TOKEN` settings (typed
  `_NatsSettings`).
- `memory.created` events now publish to NATS in addition to the
  transactional webhook outbox. `Nats-Msg-Id` header set to
  `<memory_id>.created` for idempotent re-publishes.
- Hatchet workflow-engine integration deferred to v4.2.0a2.

## [4.1.3] — 2026-04-29

Corpus-review hardening release.

### Fixed

- Pinned webhook delivery DNS resolution from validation through HTTP connect to close DNS-rebinding SSRF.
- Moved consultation completion and DAG live-merge webhooks into the transactional outbox path, with delivery scheduled only after commit.
- Released GRAEAE provider concurrency slots in `finally` during cancelled fan-out.
- Marked sessions, entities, state, and MORPHEUS HTTP routes as Postgres-only on edge profiles with explicit 503 responses.
- Restricted MORPHEUS run telemetry reads to root/operator callers.
- Migrated route-level asyncpg acquires to `PoolManager.acquire()`.
- Aligned DAG read preflight with memory read visibility while keeping branch/merge writes strict-owner scoped.
- Applied webhook SSRF URL validation to federation peers; private peer URLs require `FEDERATION_ALLOW_PRIVATE=true`.
- Added typed `AuthSettings` and server-profile fail-closed auth defaults via `MNEMOS_AUTH_ENABLED`.
- Made SQLite duplicate explicit memory IDs raise `DuplicateMemoryError` instead of silently succeeding.

## [4.1.2] — 2026-04-29

GRAEAE provider-routing fix + container-env operations standard.

### Fixed

- `mnemos.domain.graeae.engine._ranked_candidates` tiebreak ordering
  added an explicit non-reasoning preference between `last_synced` and
  `len(model_id)`. Before this fix, the `len()` fallback accidentally
  promoted `-reasoning` SKUs (shorter names) over `-non-reasoning`
  siblings of equal weight/version, so xAI Grok consultations came
  back tagged with `\confidence{N}` blocks instead of clean text.
  Provider helper `_is_reasoning_variant(model_id)` formalizes the
  classification.
- New regression suite at `tests/test_graeae_ranked_candidates.py`
  covers the helper + the tiebreak ordering.

### Operational

- v4.x container env standard documented: every `mnemos serve`
  container MUST mount `~/.api_keys_master.json` →
  `/etc/mnemos/api_keys.json` (read-only) AND set
  `MNEMOS_KEYS_PATH=/etc/mnemos/api_keys.json`. The v4.1.1 cutover
  surfaced that without these, GRAEAE quietly falls back to
  empty-key/no-provider state and every consultation 401s.
- Pre-existing reasoning-variant rows in `model_registry` should be
  marked `deprecated=true` for Grok-family providers via:
  `UPDATE model_registry SET deprecated = true WHERE provider = 'xai'
   AND model_id ~ '-reasoning$' AND model_id NOT LIKE '%non-reasoning'`.
  v4.1.2 rollout includes this UPDATE on the primary and GPU nodes
  before container restart.

## [4.0.0] — 2026-04-29

Major refactor + multi-backend persistence + multi-worker support release.

### Added

- Persistence abstraction (`PersistenceBackend` ABC) plus SQLite implementation
  using sqlite-vec / FTS5 / JSON1 / WAL.
- Deployment profiles: server (Postgres + Redis + multi-worker), edge
  (SQLite single-worker), dev (SQLite + DEBUG).
- Multi-worker support via Redis-backed circuit breaker / rate limiter /
  concurrency limiter; in-process fallback preserved.
- Single-binary distribution via pyinstaller for linux-x86_64,
  linux-aarch64, macos-aarch64 with sqlite-vec bundled.
- Unified `mnemos` CLI: serve / install / worker / export / import /
  consult / health / version.
- 7 import-linter contracts enforce package boundaries in CI.
- Pydantic Settings singleton replaces 105 ad-hoc `os.environ.get` calls;
  CI bans `os.environ` outside `core.config` + `installer`.
- 3 new GRAEAE reasoning modes: single, debate, majority.

### Changed

- Codebase restructured into `mnemos/` package (`api/routes` / `core` / `db` /
  `domain` / `mcp` / `webhooks` / `workers` / `hooks` / `installer` / `tools` /
  `cli`).
- `portability.py` (2679 LOC) split into 10 focused files + repository
  layer; route file is now 82 LOC.
- `openai_compat.py` (1366 LOC) -> 7 focused files; route file 270 LOC.
- `mcp_tools.py` (1278 LOC) -> 6 per-domain modules.
- `webhook_dispatcher.py` (1748 LOC) -> 11 modules per concern.
- `workers=1` pin removed; multi-worker safe with Redis.

### Fixed

- GRAEAE empty-body bug (HTTP 200 + 0 bytes on short prompts under
  `arch_design` with no mode field).
- Unknown mode values now 422-rejected (was silent fallthrough).

## [3.5.1] — 2026-04-28 (doc-triage patch)

Documentation and version-state reconciliation only. No product behavior
changes from v3.5.0.

### Changed

- Bump package/runtime version metadata from 3.4.1 to 3.5.1.
- Reframe README, deployment, specification, API, roadmap, evolution, and
  release-charter docs around the shipped v3.5.x state.
- Preserve historical LETHE / ANAMNESIS / ALETHEIA references, but remove or
  reframe current-state docs that still described retired compression engines,
  `CompressionManager`, the `DistillationEngine` compatibility wrapper, or
  vestigial session compression columns as active.
- Surface shipped v3.2-v3.5 features in user-facing docs: two-dimensional
  owner+namespace tenancy, MORPHEUS, recall tracking, MPF portability,
  CHARON schema preflight, webhook retry leases/outbox hardening, MCP registry
  parity, faithful OpenAI-compatible gateway handling, PostgreSQL streaming
  replication doctrine, and namespace-uniform audit closure.

## [3.5.0] — 2026-04-28

v3.5.0 is the audit-driven hardening and uniform-tenancy release. It shipped
the branch sequence that began after v3.4.1: session-history ordering,
memory-read tenancy and DAG integrity, webhook retry hardening, RLS
group-select parity, the federation compound-cursor tie-breaker, consultation
audit endpoint scoping, MCP transport parity, faithful OpenAI-compatible
gateway controls, namespace-uniform tenancy across remaining product surfaces,
bulk webhook parity, and the single-site PostgreSQL streaming-replication
doctrine.

### Added

- **Shared read-visibility helper** — `api/visibility.py` now owns
  `read_visibility_predicate` (`api/visibility.py:40-96`),
  `version_visibility_predicate` (`api/visibility.py:99-137`),
  `_assert_target_head_visible` (`api/visibility.py:140-168`),
  and `handle_trigger_pgerror` (`api/visibility.py:24-37`).
- **Trigger replacement migration** —
  `db/migrations_v3_5_trigger_same_memory_parent.sql` replaces
  `mnemos_version_snapshot()` so UPDATE/DELETE resolve branch HEADs
  under lock, fail closed on missing/NULL/foreign heads with SQLSTATE
  `MN001`, and keep the DELETE tombstone path live.
- **RLS group-select policy migration** —
  `db/migrations_v3_5_rls_group_select_unix_bits.sql` replaces
  `mnemos_group_select` so RLS uses Unix group-read bit math
  (`((permission_mode / 10) % 10) >= 4`), matching
  `read_visibility_predicate` and closing #25.
- **Docker existing-volume upgrade path** — `docker-compose.yml` and
  `docker-compose.staging.yml` now include a one-shot
  `postgres-upgrade` service that applies v3.5 database patch
  migrations after Postgres is healthy. This is required because
  `/docker-entrypoint-initdb.d` only runs when a volume is first
  initialized.
- **Regression coverage** — new slice-2 tests cover branch visibility,
  cross-memory DAG guards, visibility gaps in logs, trigger concurrency
  locking, `MN001` update/delete conflict mapping, version tenancy, and
  migration-list sync. The merged branch reports 768 passing tests.

### Changed

- **Slice 13 Phase-1 audit closure.** Internal categorization managers now
  require caller context and scope state, journal, and entity CRUD by
  `owner_id + namespace`; memory-created webhook delivery rows are enqueued in
  the same transaction as the memory insert; unknown chat-completion models now
  return OpenAI-style `404 model_not_found`; stale session compression columns
  are dropped by a new v3.5 migration; deployment docs and templates now state
  the v3.5 single-worker runtime contract.
- **Memory read surfaces use one predicate.** `list_memories`,
  `get_memory`, search, rehydrate, and gateway context now share the
  owner/federated/world/group-readable predicate. The Redis search
  cache key serializes raw inputs with `json.dumps(..., separators=...)`
  and includes group IDs so `None`, empty string, and group variation
  cannot collide.
- **History reads are per-snapshot.** `list_versions`, `get_version`,
  `diff_versions`, HTTP DAG log/get-commit/merge paths, and MCP
  log/checkout/diff paths gate each `memory_versions` row by the
  snapshot's own `owner_id`, `namespace`, and `permission_mode`.
  `memory_versions` lacks `group_id` and `federation_source`, so the
  version predicate intentionally fails closed for those historical
  cases.
- **DAG writers serialize on branch identity.** `merge_branch` and
  feature-branch `revert_memory` share `_branch_advisory_lock_key`
  (`api/handlers/dag.py:21-40`) and use advisory-lock-before-row-lock
  discipline. Main-branch revert still updates the live memory row
  through the trigger under the main GUC; feature-branch revert is a
  pure DAG insert.
- **Branch creation is race-safe.** HTTP and MCP branch creation lock
  the parent memory row with `FOR SHARE`, resolve the starting snapshot
  after the lock, and insert with `ON CONFLICT DO NOTHING RETURNING`.
  MCP implicit-HEAD retries are idempotent; explicit `from_commit`
  retries must match the existing head.
- **Merge writes target tenancy.** Merge commits copy content and
  provenance from the source snapshot but owner/namespace/permission
  from the target branch head; drift guards compare all versioned
  fields including tenancy before mutating live main.
- **Branch logs do not bridge hidden history.** Recursive log walks are
  same-memory only, and `parent_hash` is emitted only when the actual
  immediate parent is also visible.
- **Session history order fixed.** Slice 1 returns the most recent
  history messages instead of the oldest, with deterministic system-row
  pinning.
- **Project URLs moved.** `pyproject.toml` metadata points at
  `mnemos-os/mnemos`.
- **Legacy compatibility shims removed.** Federation cursors are compound-only,
  webhook recovery assumes current writer rows (`writer_revision=1`), session
  creation no longer accepts `compression_tier`, and the ARTEMIS compression
  path no longer exposes the `DistillationEngine` compatibility wrapper.
  Search helpers also use the full read-visibility predicate whenever
  `owner_id` is supplied instead of preserving the owner/federation-only
  fallback for omitted `group_ids`.
- **Slice 9 HA replication doctrine** — single-site deployments now document
  PostgreSQL streaming replication as the canonical HA path: one writable
  primary, read-only standbys, WAL shipping, and a stable writer endpoint for
  MNEMOS. Federation stays first-class, but is reserved for genuinely remote
  scenarios such as multi-site deployments, multi-org curated feeds, developer
  laptop replicas with intermittent connectivity, and planned v4 SQLite-based
  local-replica profiles.
- **Slice 12 — compression semantics** — drop session-layer always-NULL
  `compression_ratio` fiction columns from `session_messages` +
  `session_memory_injections`; document operator-batched compression doctrine in
  `docs/COMPRESSION.md`. Real compression layer
  (`memory_compression_queue`, `memory_compression_candidates`,
  `memory_compressed_variants`, `StatsResponse`, `RehydrationResponse`, admin
  batch endpoints) unchanged.
- **Namespace-uniform product surfaces.** State, journal, entities, sessions,
  and GRAEAE consultations now carry the same owner+namespace discipline as
  memory rows. Entity uniqueness is widened to
  `(owner_id, namespace, entity_type, name)`; state keys are scoped by
  `(owner_id, namespace, key)`.
- **Bulk memory create webhook parity.** `POST /v1/memories/bulk` now emits
  `memory.created` through the same transactional outbox path as single
  memory creation for every successful item and rolls back the batch if outbox
  enqueue fails.

### Fixed

- **Slice 8 OpenAI-compatible gateway honesty (#5/#6/#7)** —
  `/v1/chat/completions` now propagates `temperature`, `max_tokens`, and
  `top_p` through GRAEAE into provider payloads; supports OpenAI-format
  SSE when `stream=true`; accepts string or content-block message payloads;
  and passes tools/tool_choice, response_format, stop/n, and penalties only
  where the selected provider can honor them. Unsupported provider/field
  combinations now return explicit HTTP 400s instead of being silently
  dropped. `/v1/models/{model_id}` now returns 404 for unregistered models,
  and model discovery no longer synthesizes `owned_by="Unknown"` entries.
- **Slice 7 MCP split-brain (#24)** — `api/mcp_tools.py` is now the
  canonical MCP tool registry for stdio and HTTP/SSE transports. The live MCP
  surface includes CRUD, bulk create, stats, KG tools, DAG log/branch/diff/
  checkout, and `recommend_model`, with registry parity tests pinning both
  transports. HTTP/SSE now supports `MNEMOS_MCP_TOKENS=user:api_key` per-user
  bearer issuance and logs a WARNING when legacy shared `MNEMOS_MCP_TOKEN`
  mode would collapse clients onto one backend identity.
- **Slice 6 consultation audit endpoint scoping (#22)** —
  `/v1/consultations/audit` now returns only the caller's consultation audit
  rows for non-root users, while root retains the global operational view.
  `/v1/consultations/audit/verify` now scopes non-root verification to the
  caller's own consultation audit rows and keeps full-chain verification for
  root. Existing consultation detail and artifact routes are pinned by
  regression tests to return 404 for another user's consultation IDs.
- **Slice 5 round-2 search compression probe cleanup** — large
  `/v1/memories/search` result sets no longer call the retired
  distillation backend health check or log misleading "compression
  disabled" telemetry. The live compression path remains the
  queue-driven APOLLO/ARTEMIS contest and its persisted variants.
- **Federation feed cursor tie-breaker** — `/v1/federation/feed` now
  paginates with an opaque cursor carrying both `updated` and `id`, filters
  with `(m.updated > cursor_updated OR (m.updated = cursor_updated AND
  m.id > cursor_id))`, and orders by `m.updated ASC, m.id ASC`. The puller
  decodes the cursor for the next page while persisting the existing
  timestamp cursor column, so no schema migration is required. Feed servers
  are compound-cursor-only; malformed or missing cursors start an initial
  fetch from the beginning.
- **Webhook retry replay state machine** — `api/webhook_dispatcher.py:121-146`
  now recovers due `pending` rows plus `retrying` rows only when no
  successor attempt exists. Superseded attempts use
  `status='abandoned'` plus `superseded=TRUE`, while final failures keep
  `superseded=FALSE`; `db/migrations_v3_5_webhook_superseded_marker.sql`
  adds the audit marker and converts rows from the pre-round-8 branch-only
  terminal state. `db/migrations_v3_5_webhook_attempt_unique.sql` adds a
  live partial unique index on `(subscription_id, event_type, payload_hash,
  attempt_num)`, and successor inserts now use `ON CONFLICT DO NOTHING
  RETURNING` after an in-transaction successor recheck.
  `db/migrations_v3_5_webhook_retry_terminal_state.sql` repairs existing
  superseded `retrying` rows with `abandoned`.
  Round 3 replaces the long-held `FOR UPDATE SKIP LOCKED` send lock with
  `lease_token` / `lease_expires_at` persisted claims in
  `db/migrations_v3_5_webhook_attempt_lease.sql`, so DNS validation and
  outbound HTTP no longer hold shared DB connections. It also caps active
  sends per process, gates recovery claims and successor inserts
  with a per-chain advisory lock, and runs a startup repair burst before
  backing off to periodic repair sweeps. Operators must drain webhook
  writers before applying the v3.5 webhook retry migrations during rolling
  upgrades. Round 4 derives one wall-clock send deadline from
  `WEBHOOK_LEASE_SECONDS`, reserves a finalize buffer, wraps DNS validation,
  the HTTP POST, and the response-body read in that deadline, and streams
  response bodies into a fixed audit cap so a slow receiver cannot outlive
  the lease or hold a semaphore slot indefinitely. Round 5 anchors each send
  timeout to the DB-returned claim timestamps instead of a fresh static
  budget, and sends `Accept-Encoding: identity` on webhook POSTs as the first
  response-compression defense. Round 6 switches
  webhook lease/expiry SQL from transaction-snapshot `NOW()` to
  `clock_timestamp()`, reads audited response bodies through `aiter_raw()` and
  rejects non-identity response encodings before decompression, and adds
  `db/migrations_v3_5_webhook_writer_revision.sql` so current-writer rows are
  explicitly stamped with `writer_revision=1`. Round 7 adds
  `db/migrations_v3_5_webhook_status_updated_at.sql`, a trigger-maintained
  status-transition timestamp for audit and repair observability. Round 9 relaxes the
  idempotent repair sweep so out-of-order `pending`/`retrying` overwrites of an
  already superseded attempt are terminalized again whenever a newer successor
  exists. Round 10 splits retry repair and delivery recovery into independent
  lifespan tasks so slow webhook POSTs cannot starve the repair cadence, and
  makes the repair predicate skip rows with an unexpired lease so active
  new-worker sends do not lose ownership. Round 11 moves the app-side send
  deadline anchor inside `_claim_delivery` immediately before the lease UPDATE,
  makes lease-valid success finalization cancel free live successors under the
  chain advisory lock, and drains in-flight webhook delivery attempts during
  graceful shutdown before any last-resort cancellation. Round 12 schedules
  recovered rows into the lifecycle-tracked delivery-attempt registry instead
  of awaiting sends inside the recovery worker, adds succeeded-predecessor
  guards to claim, failure-finalize, and repair paths so active successors
  converge after canonical success, and treats response headers as the delivery
  acknowledgement while response-body capture becomes best-effort audit data.
  Round 13 extends the succeeded-predecessor guard into success finalization,
  so an active successor that also receives 2xx is abandoned/superseded with
  its response audit metadata instead of creating a second succeeded row.
  Round 14 broadens the convergence guard from earlier predecessors to any
  succeeded chain peer across claim, success-finalize, and failure-finalize
  paths, and adds `db/migrations_v3_5_webhook_succeeded_unique.sql` with a
  partial unique index that structurally enforces one terminal succeeded row
  per retry chain. Round 15
  excludes the current delivery id from succeeded-chain peer checks, requires
  active peer-abandon updates to still target live non-superseded attempts, and
  isolates ordinary stream/client cleanup exceptions after response headers so
  captured acknowledgements still finalize while `CancelledError` propagates.
  Round 16 makes revocation, final-failure, and retry-failure terminal UPDATEs
  require the leased row to still be live (`pending`/`retrying` and not
  superseded), so failure finalization cannot overwrite same-row terminal
  writes that already won. Round 17
  applies the same live-row guard to the success finalize UPDATE, clearing only
  stale lease columns when a same-row terminal write has already won, and
  moves recovery to claim due rows with a lease in the dequeue CTE before
  scheduling send tasks so repeated recovery polls do not enqueue duplicates
  behind the send semaphore. Round 18 sizes each recovery claim batch to the
  send semaphore's current free slots, treats `lease-expired-before-send` as a
  non-consumptive lease release instead of a failed attempt, and makes
  recovery-preclaimed sends take the retry-chain advisory lock for a final
  live-lease and succeeded-peer recheck before any outbound POST. Round 19
  makes external 2xx ACKs trump later lease expiry during success finalization:
  matching token ownership plus a still-live row is enough to persist
  `status='succeeded'`, while failure paths still require lease validity.
  Post-header stream/client cleanup is also bounded so a stuck `__aexit__`
  cannot delay finalization indefinitely. Round 20 moves status-code
  finalization ahead of response-body capture and stream/client cleanup:
  headers first persist `response_status` with `response_body=NULL`, then a
  post-finalize audit update fills the body only if capture finishes within its
  own timeout. Cleanup is also post-finalize best-effort. Round 21 splits the
  successful 2xx terminal UPDATE into its own short committed transaction, then
  reacquires the chain advisory lock for best-effort free-successor cleanup so
  cleanup lock contention, exceptions, or shutdown cancellation cannot roll back
  an already ACKed `status='succeeded'`. It also makes recovery-preclaimed sends
  re-check for live successors, including active-leased successors, under the
  pre-POST chain lock and abandon/supersede the older attempt before any
  duplicate outbound delivery.
  Round 22 keeps the ACK-protecting behavior for ordinary per-successor
  cleanup failures while closing the mixed-version replay window in the common
  case: the success UPDATE now finds and abandons free live successors in the
  same chain-locked transaction, with each abandon isolated by an explicit
  savepoint. A post-commit cleanup pass remains only as a fallback for
  successors inserted after the in-transaction successor query but before the
  success commit.
  Round 23 makes that convergence fully atomic for rolling-upgrade safety:
  per-successor savepoints and the post-commit fallback are removed, so a
  2xx success row and all free successor `status='abandoned'` updates commit
  or roll back together. Cleanup exceptions and `CancelledError` before commit
  now roll back the ACK record and partial cleanup, leaving the lease-owned
  attempt retryable. The rare tradeoff is a bounded duplicate POST after
  lease expiry, logged for observability, instead of a committed succeeded
  predecessor with live successors that old pre-GA workers could replay.
  Round 24 adds
  `db/migrations_v3_5_webhook_succeeded_terminal_trigger.sql`, making
  `status='succeeded'` terminal at the database layer. Old id-only writers
  that attempt to move an ACKed row back to `pending` or `retrying` now fail
  with a trigger-raised `check_violation`, while response-body audit updates
  and lease clearing remain permitted.

### Conflicts and operator handling

- Trigger-raised `MN001` maps to HTTP 409 with reconciliation guidance:
  the branch row is missing, has `NULL head_version_id`, or points to a
  version from another memory. Operators should reconcile
  `memory_branches` against `memory_versions` for that memory before
  retrying the write.

### Deferred after v3.5.0

- Dedicated per-memory deletion-log table and GDPR wipe workflow remain v4
  scope. v3.5.0 keeps the DELETE tombstone snapshot path live in the version
  DAG, but it does not add a separate deletion-log subsystem.

## [3.4.1] — 2026-04-26

Federation schema-compat preflight + dev↔prod MPF restore drill.
Cross-version federation safety is the headline: peers now exchange
schema fingerprints before opening sync, refusing to pair when their
migration sets diverge unless an operator explicitly opts in via
`compat_mode=permissive`. Eight rounds of Codex adversarial review
on the federation handshake (verdict: SHIP). Restore-drill runbook
validated end-to-end on 10k records (~13s, 770 rec/sec) from a
primary to a staging node.

### Added

- **`GET /v1/federation/schema`** — preflight endpoint returning
  `mnemos_version`, `schema_signature` (`major.minor`), and
  `migrations_fingerprint` (sha256 over filename + content of
  `db/migrations*.sql`). Peers call this before opening sync and
  refuse to pair on mismatch.
- **`federation_peers` columns** — `compat_mode`
  (`strict|permissive`, default `strict`), `peer_mnemos_version`,
  `last_schema_check_at`. `strict` blocks sync on schema mismatch
  with HTTP 409 + operator-action message; `permissive` allows it
  through with a logged warning.
- **Typed exceptions** — `FederationSchemaIncompatible` /
  `Unverifiable` / `Transient` map to HTTP 409 / 409 / 503 so
  peers can distinguish "your schema is wrong" from "I can't
  reach you right now."
- **Native vs federated memory counts in `/stats`** — top-level
  totals plus a per-peer breakdown so operators can see at a
  glance which peer contributed which slice of the catalog.
- **`docs/RESTORE-DRILL.md`** — step-by-step dev↔prod MPF
  round-trip runbook: 5MB body cap on `/v1/import` means the CLI
  tool is the production path; `--preserve-metadata` is the
  dev↔prod lever; three-step DELETE + orphan sweep cleanup
  pattern documented.

### Changed

- **Worker queue ordering changed to next-due-time.** Previous FIFO
  starved peers with shorter `sync_interval_secs` when a longer-
  interval peer queued a large batch. New ORDER BY balances
  fairness across heterogeneous intervals.
- **`FEDERATION_ALLOW_INSECURE` plumbed through staging compose env.**
  Required for cross-version smoke tests on a staging node without
  full TLS termination.
- **MORPHEUS / APOLLO S-IVB naming locked** — no rename in v3.4.x.
  Both names appear in code, docs, and ops procedures by design;
  see `docs/PANTHEON.md`.

### Verified

- Staging upgraded to v3.4.0, cross-version tested against a
  v3.3.0 primary — `strict` returns 409 with operator-action message;
  `permissive` flip succeeds with 200. FK rollback applied during
  the v3.4 migration audit (issue #1 mnemos-os/mnemos rescoped to
  v3.5).

## [3.4.0] — 2026-04-26

CHARON v0.2 release: full MPF v0.1 sidecar round-trip, plus
staging-deploy infrastructure for the cross-version
proving ground. Forty-four rounds of Codex adversarial review on the
sidecar attachment paths (cross-tenant attack surface, DAG
poisoning, version-DAG divergence, timestamp-shift, commit-hash
collision, conflict-row equality semantics, snapshot-consistent
export under REPEATABLE READ READ ONLY).

### Added

- **CHARON v0.2 sidecar round-trip** — full MPF v0.1 import + export
  with `--preserve-metadata` flag as the dev↔prod lever. Sidecar
  surfaces: `kg_triples`, `documents`, `facts`, `events`,
  `compression_manifest`, `memory_versions`. Tenant-scoped record
  IDs prevent cross-tenant sidecar attachment. Memory-versions
  sidecar requires root + `preserve_owner=true` (architectural
  restriction). Per-surface hard cap on sidecar export to bound
  memory consumption on large catalogs.
- **`docker-compose.staging.yml`** — staging compose,
  Postgres bound to :5433 (host-Postgres collision avoidance),
  pre-init `mnemos` role for fresh DB initialization.
- **v3.4 planning charters + ops doc** — `docs/history/V3_5_CHARTER.md`,
  `docs/history/V3_6_CHARTER.md`, `docs/history/V4_PLAN.md`, `docs/OPERATIONS.md`,
  `docs/PANTHEON.md` (extended with charter-bound sidecar
  ownership rules), `ROADMAP.md` cut.

### Changed

- **`OLLAMA_EMBED_*` env vars renamed to `INFERENCE_EMBED_*`.**
  Ollama is one of several inference backends; the variable name
  was misleading. Old names not honored — operators must update
  env files on upgrade.
- **GUC scope tightened on branch context.** Branch-scoped GUC now
  set within transaction only, parameterized to prevent injection.
  Same fix cherry-picked to v3.3.0 release as `8058666` (pre-v3.4
  audit).

### Audit

- Forty-four-round Codex adversarial review on sidecar paths.
  Closed: cross-tenant DAG-edge attack, shadow-parent attack,
  memory-ID oracle attack (records-loop), commit_hash collision,
  timestamp-shift, DAG-divergence integrity check, existing-memory
  DAG poisoning, no-main-branch import bypass, stale-version DAG
  poisoning, stale memory_branches not cleared before restore,
  version verification ON CONFLICT exact-match,
  `kg_triples` / `compression_manifest` ON CONFLICT exact-match,
  IS-NOT-DISTINCT-FROM semantics in conflict checks, in-envelope
  parents required for newly-inserted records, freshly-inserted vs
  conflict-skipped UUID tracking, JSON sidecars warn without
  `--preserve-metadata`, root-path conflict-row equality extension,
  conflict-row check covers all envelope-bound columns, pre-insert
  validation rejections block sidecar attachment, gated sidecar
  timestamp tolerance on freshness, COALESCE-tolerance for sidecar
  timestamp retries, snapshot-consistent export via REPEATABLE
  READ READ ONLY.

## [3.3.0] — 2026-04-26

Compression-stack settlement, CI policy flip to GitLab, MORPHEUS
slice 2 (real cluster + synthesise), and the docs/history/EVOLUTION.md origin
narrative. Closes the v3.2 compression-stack open question by
retiring ALETHEIA from the default contest.

### Added

- **MORPHEUS slice 2 — real cluster + synthesise phases.** Phase 1
  foundation shipped in v3.3.0-alpha.1; slice 2 adds the cluster
  pass (semantic grouping over the working set) and the synthesise
  pass (LLM-mediated synthesis of cross-memory patterns into
  derived facts). Three audit-log items closed: namespace scope on
  cluster output, cluster introspection endpoint, FastAPI
  deprecation cleanup. 31 tests in `tests/test_knossos_phase1.py` cover
  the phase-1 tool surface (0.46s).
- **`recall_count` + `last_recalled_at` on memory search hits.**
  Every search result increments the recall counter and updates
  the timestamp. Useful for downstream "warmest" / "coldest"
  prioritization queries.
- **`docs/history/EVOLUTION.md`** — five-month development timeline from
  v0.1 design review through v3.2 compression-stack settlement.
  Restructured to put origin story in v1.0 section + ADR block
  for release-gate decisions.
- **GitLab CI** (`.gitlab-ci.yml`) — three stages (`lint`, `test`,
  `build`) running against real Postgres + pgvector service. See
  `~/.claude/rules/gitlab-ci-policy.md` for the full rationale.
- **GitHub `pr-check.yml`** — slim PR-only lint + unit test
  workflow so external contributors get green/red signal on PR
  without maintainer-side GitLab pre-flight.

### Changed

- **`/kg` and `/sessions` routers moved to `/v1/` prefix.** The
  v2 endpoints stayed in place during the v3.0–3.2 transition;
  v3.3 finishes the migration. Old paths return 410 with the new
  path in the response body.
- **ALETHEIA retired from the default compression stack.** The
  going-forward stack is LETHE + ANAMNESIS + APOLLO (APOLLO in
  v3.3+ per ROADMAP.md Apollo Program). ALETHEIA won 0 contests in
  the 2026-04-23 GPU benchmark — its index-list scoring prompt
  doesn't survive instruction-tuned generalist LLMs, and the
  fallback-to-first-N path is strictly inferior to LETHE at lower
  cost. Niche audit found every case where ALETHEIA might
  theoretically win is owned by LETHE (cheaper), ANAMNESIS (better
  fact shape), or APOLLO (schema-typed). `ALETHEIAEngine` now emits
  a DeprecationWarning on construction and is skipped in the
  default contest (`distillation_worker.py` still honors
  `MNEMOS_ALETHEIA_ENABLED=true` for operators who had it opted in,
  but logs a deprecation warning when that gate flips on). The
  engine class stays importable; v4.0 removes it entirely. See
  `docs/benchmarks/compression-2026-04-23.md` for measured rationale
  and the niche audit captured in-session.

### Removed

- **LETHE / ANAMNESIS / ALETHEIA modules and `CompressionManager`
  removed from the active code path.** Engine classes stay
  importable for backward compatibility; the manager is gone. The
  contest harness instantiates engines directly.

### Fixed

- **`install.py` / `installer/db.py` migration loaders include
  v3.2.2 + v3.3 migrations.** Two newer migration files were
  silently absent from the canonical loader.
- **CI pre-creates `mnemos_user` + `mnemos` roles** before applying
  migrations, eliminating a flaky CI failure mode where migrations
  ran before role provisioning completed.

## [3.2.0] — 2026-04-23

Tenancy + observability + ideation-infrastructure release. Rolls in
the v3.1.1 ops-hardening and v3.1.2 Tier-3 tenancy candidates, adds
the full request-correlation/metrics/tracing/logs observability
stack, wires compression artifacts into the hot retrieval paths,
makes the OpenAI-compatible gateway registry-first, lands per-user
namespace tenancy end-to-end (DB column, auth resolution, admin
provisioning API, Tier 3 enforcement on DAG / entities / webhooks),
ships MPF v0.1 export / import, brings the reasoning layer in line
with the public contract (consensus_response / consensus_score /
winning_muse / cost / latency_ms populated from the engine's own
_compute_consensus output), and opens `/v1/consultations` to
operator-driven Custom Query selection across the refreshed
frontier model registry. Queue workers are now self-healing (stale-
running sweep with forward-progress guarantee) and the GPUGuard
circuit breaker handles auto-replacement safely via a probe-identity
handshake. Closes every HIGH finding from the v3.2 memory-OS audit
and the full follow-up Codex re-audit.

### Ops hardening — v3.1.1 candidate

- **Stranded-running queue recovery sweep**
  (`compression/worker_contest.py`, `distillation_worker.py`). The
  v3.1 contest path had a belt-and-suspenders gap: if the
  fresh-connection mark-failed fallback ALSO failed (pool
  exhausted, SIGKILL mid-txn, host reboot), a queue row sat in
  `running` forever because the dequeue only matched `pending`.
  New `_sweep_stale_running()` runs at the top of every batch,
  reclaiming rows stale longer than
  `MNEMOS_CONTEST_STALE_THRESHOLD_SECS` (default 600). Rows below
  retry ceiling go back to `pending`; rows at ceiling go terminal
  `failed` with `stranded_running: ...` marker.

- **Sweep-vs-late-finisher race defense.** `_process_one` opens its
  persist transaction with `SELECT ... FOR UPDATE` against
  `memory_compression_queue` and checks both `status='running'` AND
  `attempts == <dequeue-time value>`. If the sweep reclaimed or
  another worker re-dequeued after reset, the fingerprint mismatches
  and the worker bails cleanly — no duplicate audit rows, no
  overwrite. New `race_abandoned` metric counter.

- **GPUGuard single-probe in HALF_OPEN** (`compression/gpu_guard.py`).
  The circuit breaker's HALF_OPEN state admitted every concurrent
  caller as the probe — thundering herd against a possibly-still-
  broken endpoint. Added `_probe_in_flight` coordination so exactly
  one probe is admitted at a time. Subsequent callers fast-fail
  until the probe resolves via `record_success` / `record_failure`.
  Auto-replacement of a wedged probe is intentionally NOT included
  in v3.1.x — avoiding an identity-tracking handshake that would
  have been needed to prevent late-completion races. Operators
  recover a wedged HALF_OPEN via `reset()`.

- **Richer error metadata in candidate manifests**
  (`compression/contest_store.py`). `persist_contest()` now runs
  every non-winner candidate through `_enriched_manifest()`, which
  preserves engine-authored manifest keys and ADDS a namespaced
  `_audit` block: `reject_reason`, `engine_version`, `error`
  (full exception text, previously lost from the DB), `quality_score`
  on floor rejections, `compression_ratio`, `elapsed_ms`, `gpu_used`.
  Winners are not enriched — their typed columns are authoritative.
  Non-dict engine-authored `_audit` values are preserved under
  `_audit_original` rather than crashing persist.

- **Log-space `speed_factor` to stop multiplicative speed dominance**
  (`compression/contest.py`). Raw linear `fastest_ms/elapsed_ms`
  crushed slow-but-accurate engines — a 10x-slower candidate
  scored 0.1 and multiplied through the composite made
  quality_first weighting unable to recover. Now:
  `factor = clamp(1 + log10(ratio)/2, [SPEED_FACTOR_FLOOR=0.1, 1.0])`.
  10x-slower maps to 0.5, 100x-slower bottoms at the floor. This
  is a scoring-breaking change for the `speed_factor` column;
  existing v3.1.0 rows are on a different scale.

- **Scoring-profile validation** (`compression/contest.py`).
  Custom TOML profiles previously accepted any `float()`-able
  value. Negative weights, 1000x weights, `quality_floor >= 1.0`,
  non-numeric strings, and NaN/Inf all produced surprising
  behavior. New `_validated_profile()` clamps weights to
  `[0.0, 10.0]` and `quality_floor` to `[0.0, 0.99]` with loud
  WARNING logs on every clamp. Explicit NaN/Inf rejection
  (they compare False to any numeric bound and would silently
  poison composite scores for every candidate).

- **`docs/SYSTEM_REQUIREMENTS.md`** — per-tier (Server / Workstation
  / Edge) resource floor reference. CPU / RAM / disk / GPU per
  tier, baseline (Python / Postgres / pgvector), environment
  knobs (`MNEMOS_CONTEST_ENABLED`, `MNEMOS_ALETHEIA_ENABLED`,
  `MNEMOS_CONTEST_STALE_THRESHOLD_SECS`), observed resource
  usage from live deployments as sanity check.

### Tier 3 tenancy rollup — v3.1.2 candidate

- **KG triples carry `owner_id` + `namespace`**
  (`db/migrations_v3_1_2_kg_tenancy.sql`, `api/handlers/kg.py`).
  Previously `kg_triples` had no tenancy columns and the `/kg`
  read/mutate paths had NO owner filter at all — every
  authenticated caller saw every row. Added columns idempotently
  (ADD COLUMN without DEFAULT, backfill from linked memory
  rows via `memories.memory_id` join, residual NULLs → 'default',
  THEN SET DEFAULT + NOT NULL — sequencing matters because
  ADD COLUMN DEFAULT would have made the backfill a no-op).
  Handlers now filter on BOTH owner AND namespace for non-root
  callers; cross-tenant `memory_id` references on create are
  rejected 404 (not 403 — existence is invisible to non-owners).

- **App-layer namespace enforcement on `list_memories` and
  `get_memory`** (`api/handlers/memories.py`). RLS policies from
  v1_multiuser scope `owner_id` + `group_id` but never filter by
  `namespace`. Personal-mode installs with RLS disabled had no
  tenancy filter at all. Non-root callers now get
  `AND namespace = user.namespace` appended to every WHERE
  branch (combined with category/subcategory filters). Root
  bypasses.

- **Owner + namespace pinning on `/memories/search` and
  `/memories/rehydrate`** (`api/handlers/memories.py`,
  `api/lifecycle.py`). `_fts_fetch` and `_vector_search` gained
  an `owner_id` kwarg. Non-root searches force `owner_id =
  user.user_id` and `namespace = user.namespace` regardless of
  the request body. Cross-namespace request from non-root →
  HTTP 403 (explicit rejection rather than silent narrowing).
  Cache key now hashes the EFFECTIVE pinned values, not the
  raw request.

- **Namespace enforcement on mutation precheck paths**
  (`api/handlers/memories.py`). `update_memory`,
  `delete_memory`, and `get_compression_manifests` now check
  BOTH owner AND namespace for non-root callers.

- **Registry-backed `/v1/models`** (`api/handlers/openai_compat.py`).
  Replaces the hardcoded six-entry list with
  `SELECT … FROM model_registry WHERE available AND NOT deprecated
  ORDER BY graeae_weight DESC`. This originally retained a built-in
  fallback list and synthetic `owned_by="Unknown"` detail responses for
  unregistered IDs; v3.5 Slice 8 supersedes that behavior with
  registry-only discovery and 404 on unknown model detail lookup.

### Provider routing + audit fixes — handoff work

- **Provider-unavailability errors now explain the cause**
  (`graeae/engine.py`, `api/handlers/openai_compat.py`).
  `_unavailable()` gained an `error: str` field; `route()` populates
  it for each failure class (provider not registered, missing
  api_key, upstream exception). `/v1/chat/completions` surfaces
  the cause in the 503 detail so operators don't have to tail
  debug logs:
  ```
  HTTP 503 {"detail": "Provider anthropic unavailable: HTTP 401 Unauthorized"}
  ```
  Missing-key case is caught pre-dispatch with a targeted hint
  at the standard env var to set.

- **MNEMOS-native Provider Registry File + env-var fallback**
  (`graeae/api_keys.py`). The key-file loader was too rigid and
  too permissive in the wrong ways: it only accepted the canonical
  `{"llm_providers": {...}}` shape AND logged only a generic
  warning on missing files. Replaced with:
  - Canonical shape only (MNEMOS-owned format, self-contained,
    no symlinks to third-party service key files).
  - Per-provider environment variable fallback using standard
    names every vendor SDK uses — `OPENAI_API_KEY`,
    `ANTHROPIC_API_KEY`, `GEMINI_API_KEY`, `XAI_API_KEY`,
    `GROQ_API_KEY`, `PERPLEXITY_API_KEY`, `TOGETHER_API_KEY`,
    `NVIDIA_API_KEY`. Env vars win when both are set.
  - Search-path order swapped so `~/.config/mnemos/api_keys.json`
    is preferred over the legacy `~/.api_keys_master.json`.
  - `load_api_keys()` → `load_provider_registry()` with a
    backward-compat alias.

- **Refreshed frontier model defaults** (`graeae/engine.py`,
  `api/handlers/openai_compat.py`). v3.1.0 shipped with 2024-era
  model IDs. Updated to current:
  - `openai: gpt-4o → gpt-5.2-chat-latest`
  - `claude: claude-3-5-sonnet-20241022 → claude-opus-4-6`
  - `gemini: gemini-1.5-pro → gemini-3-pro-preview` (URL too)
  - `xai: grok-2-latest → grok-4-1-fast`
  - `perplexity: sonar-pro` (unchanged)
  - `groq: llama-3.3-70b-versatile` (unchanged)

  GPT-5 series requires `temperature=1` (returns 400 on any other
  value). `_query_openai_compatible` now omits the temperature
  field for `gpt-5*` models, matching the existing
  `max_completion_tokens` branching.

- **`graeae_audit_log` schema backfill**
  (`db/migrations_v3_1_2_audit_log_columns.sql`). Databases that
  applied `migrations_v2_versioning.sql` first got the v2 table
  shape; `migrations_v3_graeae_unified.sql` used `CREATE TABLE IF
  NOT EXISTS` so the six new columns (`prompt`, `response_text`,
  `prev_chain_hash`, `model`, `latency_ms`, `cost_usd`) never
  landed. The consultations handler INSERT referenced these by
  name, so `/v1/consultations` returned 503 with "audit trail
  is required" and an `UndefinedColumnError` in the log.
  Added all six via `ALTER TABLE … ADD COLUMN IF NOT EXISTS`.
  All nullable so existing hash-only audit rows aren't
  retroactively invalidated.

- **UUID → str coercion on consultation response**
  (`api/handlers/consultations.py`). asyncpg returns UUID columns
  as `uuid.UUID` objects; `ConsultationResponse.consultation_id`
  is typed `Optional[str]` and pydantic strict mode rejected the
  UUID. One-line coercion at the construction site.

### Tests

Suite: 282 → 295 → 303 → 309 → 317 → 318 → 318 across the series.
All targeted tests green, full suite 0 regressions.

### Deferred to later releases (v3.3+)

- Horizontal scaling past workers=1 — GRAEAE reliability state
  (circuit breaker, rate limiter, semaphores) is process-local, so
  the server is still pinned to single-worker uvicorn. External
  state store (Redis) or session-affinity at the load balancer is
  the path forward.
- Webhook SSRF DNS-rebinding defense — the current allowlist is
  checked once at subscribe time; a malicious DNS TTL could still
  flip to an internal IP between check and delivery. Needs
  per-delivery re-resolution against a pinned IP.
- Federation peer tokens stored plaintext — `federation.py:113`
  still writes tokens in the clear; needs symmetric-encrypt-at-rest
  with operator-supplied key or KMS plugin.
- APOLLO engine (v3.2–v3.4 per ROADMAP.md) — schema-aware dense
  encoding for LLM-to-LLM wire use. S-IC scheduled for v3.3 kickoff.
- Dream state (v3.3 preview / v3.4 real) — divergent-mode ideation
  riding on APOLLO's dense-form substrate. Design scoped in
  `docs/DREAM_STATE_DESIGN.md`.

## [3.1.0] — 2026-04-23

Compression platform release. Adds a plugin `CompressionEngine` ABC open
to operator-registered engines, a competitive per-memory contest across
three built-in engines, and a persisted audit log recording every
winner AND loser per contest with its score and disqualification
reason — not just the chosen output. Extends the v3.0 schema with three
new tables (`memory_compression_queue`, `memory_compression_candidates`,
`memory_compressed_variants`) wired through a GPU circuit breaker that
fast-fails when the inference endpoint is unreachable.

Ships the Tier 1 small-fix unblocks already on master since 2026-04-22
under the v3.1 umbrella; Tier 3 tenancy fixes are explicitly deferred
to v3.1.1; APOLLO (the fourth engine, schema-aware dense encoding for
LLM-to-LLM wire use) is staged across v3.2–v3.4 per `ROADMAP.md`.

### Added

- **Plugin `CompressionEngine` ABC** (`compression/base.py`). Open
  interface for first-party and operator-registered engines. Declares
  `id`, `label`, `version`, `gpu_intent` at class level. One async
  method, `compress(CompressionRequest) -> CompressionResult`. Adapted
  from OpenClaw's `CompactionProvider` pattern (Apache-2.0, credited in
  module docstring).

- **Three engines under the ABC**: LETHEEngine (extractive, CPU),
  ALETHEIAEngine (LLM-assisted token importance, GPU), ANAMNESISEngine
  (LLM fact extraction, GPU). All three compose the existing v3.0
  engines; existing sync callers (manager.py, distillation_engine.py)
  continue to work unchanged.

- **Competitive-selection contest** (`compression/contest.py`). The
  distillation worker runs every eligible engine per memory via
  `asyncio.gather`, scores each candidate via a composite function
  (`quality * ratio_term * speed_factor`, with a quality floor that
  disqualifies damaged output), and picks the highest-scoring survivor.
  Scoring profile configurable via `~/.mnemos/compression_scoring.toml`:
  `balanced` | `quality_first` | `speed_first` | `custom`.

- **Persisted contest audit log** (`compression/contest_store.py`).
  `persist_contest()` writes every candidate (winner AND losers)
  into `memory_compression_candidates` and upserts the winner into
  `memory_compressed_variants` in a single transaction. Operators
  get a full record of what was tried, what scored how, and why each
  engine was or wasn't picked.

- **GPU circuit breaker** (`compression/gpu_guard.py`). Per-endpoint
  three-state breaker (CLOSED → OPEN → HALF_OPEN → CLOSED) tracks
  health of each configured `GPU_PROVIDER_HOST`. `gpu_required`
  engines (ALETHEIA, ANAMNESIS) fast-fail with
  `reject_reason='disabled'` when the circuit is open instead of
  piling doomed requests onto a dead endpoint. Process-local
  registry (v3.2 horizontal-scaling work makes it shared-state).

- **Distillation-worker queue drain** (`compression/worker_contest.py`
  + `distillation_worker.py`). `process_contest_queue()` atomically
  dequeues pending rows via `FOR UPDATE SKIP LOCKED`, runs the
  contest, persists the outcome, transitions the queue row
  `pending → running → done/failed` with an honest rejection-reason
  summary on failure. Runs alongside the existing v3.0 direct-memory
  polling loop; failure-isolated so a contest error doesn't stall
  the legacy path.

- **`GET /v1/memories/{id}/compression-manifests`** endpoint
  (`api/handlers/memories.py`). Returns the current winning variant
  and every historical contest grouped by `contest_id`, with
  scoring fields and reject_reason per engine attempt.
  `?include_content=true` returns full compressed content; default
  is a 200-char preview. RLS-gated via the underlying memories
  table.

- **v3.1 schema** (`db/migrations_v3_1_compression.sql`). Three new
  tables wired idempotently: `memory_compression_queue` (write-time
  task queue), `memory_compression_candidates` (full contest log),
  `memory_compressed_variants` (current winner per memory). Dry-run
  validated against real Postgres.

- **Environment flags**:
  - `MNEMOS_CONTEST_ENABLED` (default `true`) — gates the whole v3.1
    path. Operators who want to run v3.0 behavior exclusively can
    flip to `false`.
  - `MNEMOS_ALETHEIA_ENABLED` (default `false`) — see "Changed"
    below.
  - `MNEMOS_CONTEST_MIN_CONTENT_LENGTH` (default `0` = off) —
    optional threshold below which the worker marks queue rows
    `failed` with `error='too_short'` before running any engine.
    Surfaced by the 2026-04-23 benchmark: ~8% of real production
    memories are short templated blurbs (git commit headers,
    consultation stubs) that cannot be meaningfully compressed under
    any engine at the balanced profile's floor — LETHE returns
    ratio~1.0, ANAMNESIS's rendering inflates past 1.0, contest
    fails "no winner" after burning ANAMNESIS's multi-second GPU
    round-trip. Recommended value `500` for GPU-constrained installs;
    default `0` preserves the full-contest behavior.

- **Admin compression-queue endpoints** (`api/handlers/admin.py`):
  - `POST /admin/compression/enqueue` — enqueue specific memory IDs
    into `memory_compression_queue`. Skips unknown IDs silently
    (reports count in response).
  - `POST /admin/compression/enqueue-all` — bulk enqueue up to
    `limit` (default 500, max 10,000) memories. Default filters to
    memories without an existing variant; `only_uncompressed=false`
    forces re-contest.
  Without these, the v3.1 contest pipeline has no application-layer
  entry point — operators would need manual SQL to exercise it.

- **First real benchmark**:
  `docs/benchmarks/compression-2026-04-23.md`. 464 stratified memories
  from a live corpus (uncompressed only, small/medium/large buckets)
  drained through the contest on a GPU test deployment with
  gemma-4-E4B-it-Q6_K as the judge model. Winner distribution,
  per-category breakdown, ratio histogram, timing histogram per
  engine, outlier cases, and the one real bug the drain surfaced
  and fixed.

- **`ROADMAP.md`**. Committed scope for v3.1 and the v3.2–v3.4
  "Apollo Program" staged rollout. Explicit deferrals with
  rationale.

### Changed

- **ALETHEIA is disabled by default** (`MNEMOS_ALETHEIA_ENABLED=false`).
  The v3.0 engine's index-list scoring prompt ("output comma-separated
  token indices to keep") doesn't survive instruction-tuned chat
  models — tested against Qwen2.5-Coder-7B and gemma-4-E4B-it, both
  return off-spec text the parser can't interpret. Parser falls
  through to first-N truncation with honest `quality_score=0.60`,
  which the balanced profile's 0.70 quality_floor correctly rejects.
  Engine never wins and burns GPU time. Default engine roster is now
  LETHE + ANAMNESIS. Operators with a tuned prompt/model combination
  opt in via the env var. The prompt redesign is v3.x scope.

- **README.md + ROADMAP.md reality-alignment audit**. Stripped APOLLO
  from v3.1 descriptions (moved to v3.2–v3.4). Switched "four engines"
  → "three engines under a plugin ABC". Normalized stale v3.0.0
  language to v3.0 (release line). Removed "on the roadmap" claims
  for integration adapters not actually in the roadmap. Generalized
  specific production-count numbers that would age.

### Fixed

- **Tier 1 unblocks** (already on master as 2026-04-22 commits, now
  under the v3.1 umbrella):
  - MCP stdio server path prefix (`#M31-01`). The published stdio
    MCP server called `/memories*` but the REST router registers
    `/v1/memories*` — nine of fourteen memory tools returned 404
    against a default install.
  - Installer `api_keys` schema alignment (`#M31-04`). Fresh
    auth-enabled installs failed at seed because `installer/db.py`
    wrote columns the current schema no longer has.
  - Admin `create_user` accepts `role='federation'` (`#M31-03`).
    Federation peer onboarding previously required direct SQL writes
    because the admin validator and the v1_multiuser CHECK
    constraint both rejected the role at creation time.

- **`mnemos_version_snapshot()` trigger bytea crash on backslash
  content** (`db/migrations_v3_1_versioning_fix.sql`). The v2
  versioning trigger computed `commit_hash` via direct `text::bytea`
  cast on concatenated memory content. Postgres interprets
  backslash-escape sequences (`\x47`, `\d+`, `\0`, `\n`, `\x1b[...`)
  as bytea escape syntax and rejects the INSERT outright with
  "invalid input syntax for type bytea". Affected any production
  install ingesting memories that contain code, paths, or regex
  patterns — which is most real content. Latent since v2 shipped;
  surfaced by the v3.1 GPU test deployment running real production
  memories. Fix replaces `(text)::bytea` with `convert_to(text,
  'UTF8')` which returns raw UTF-8 bytes without trying to parse
  escape sequences. Idempotent migration; `CREATE OR REPLACE
  FUNCTION` replaces the existing definition in place.

- **Composite-zero winner CHECK-constraint violation**
  (`compression/contest.py`). Short memories where every engine
  scored `composite_score=0` (ratio at or below MIN_CHUNK_RATIO
  or >= 1.0) previously "won" the contest with
  `persist_contest`'s NULL coercion violating
  `mcc_winner_has_output`. Surfaced during the 49-memory GPU
  drain. `run_contest` now requires `composite_score > 0` for
  winner eligibility; zero-composite survivors fall through to
  `reject_reason='inferior'`, and the queue row is marked `failed`
  with an honest "no winner" message rather than silently storing a
  degenerate "winner" variant.

- **ALETHEIA parser returns first-N fallback on unparseable model
  responses** (`compression/aletheia.py`). Pre-existing v3.0 bug
  where the importance-score parser returned empty content when
  zero valid indices survived filtering (as opposed to an actual
  exception). Now explicitly raises on empty-indices → existing
  first-N fallback fires. Compress result reports honest
  `quality_score=0.60` and `method='aletheia_parse_fallback'` when
  fallback is used. Surfaced during live-GPU testing against Qwen
  and gemma; the contest correctly filters the degenerate output
  via the ratio_term floor, but the audit log now accurately shows
  WHAT happened rather than reporting "aletheia" with empty content.

- **`ratio_term` floor below MIN_CHUNK_RATIO** (`compression/contest.py`).
  Scoring function returned `1.0 - ratio` for any ratio, which
  rewarded degenerate empty-output engines (ratio=0) with maximum
  score. Now returns 0 for ratios below `MIN_CHUNK_RATIO` (0.15) or
  at/above 1.0 — empty output and non-compression both score zero.
  Surfaced by live-GPU testing of ALETHEIA.

### Deferred

- **Tier 3 tenancy fixes** — v3.1.1 patch series with migration
  guides and per-fix regression coverage. Covers KG `owner_id`
  column + handler enforcement, namespace enforcement on memory
  paths, application-layer owner filter (defense-in-depth beside
  RLS), and registry-backed `/v1/models` (instead of hardcoded list).
- **APOLLO engine + schema-aware dense encoding** — v3.2–v3.4
  Saturn V-staged rollout per `ROADMAP.md`. Design informed by
  InvestorClaw's consultative-LLM pipeline pattern, not by raw
  Apollo-era telemetry specs.
- **Narration endpoint** (`GET /v1/memories/{id}/narrate`) — v3.2,
  APOLLO's companion read path.
- **Hot-path compression-variant reads** (rehydrate / gateway inject
  / session context serving winner variants instead of raw
  `memories.content`) — v3.2 alongside APOLLO.
- **Judge-LLM quality scoring** replacing engine self-reports —
  v3.2 alongside APOLLO. Today's scoring depends on engines'
  self-reported quality; a real judge would likely shift some
  wins between engines.

## [3.0.1] — 2026-04-22

Patch release fixing three credibility-sensitive defects in the initial
public cut of v3.0.0. No feature changes, no schema changes, safe in-place
upgrade.

### Fixed

- **OpenAI gateway: full conversation history reaches the provider**
  (`api/handlers/openai_compat.py`). The `_route_to_provider` helper used
  by `/v1/chat/completions` and `/sessions/*/messages` previously
  collapsed the request to `messages[-1]["content"]`, silently dropping
  the system prompt, injected memory context, and every prior assistant
  turn before the provider call. A new `_flatten_messages_for_prompt`
  helper serializes the full `messages` array with role boundaries so
  multi-turn chat and session history reach the provider intact. Silent
  regression — no error, just degraded responses — fixed.

- **Docker Compose applies all 11 migrations, not 4**
  (`docker-compose.yml`). The v3.0 Compose file mounted only the first
  four migration files into `docker-entrypoint-initdb.d/`. Fresh Compose
  installs booted without sessions, DAG, consultations audit, webhooks,
  OAuth, federation, or ownership tables — every v3 route 500'd on first
  use. All eleven migration files are now mounted in the canonical
  order (matches `installer/db.py::run_migrations()`).

- **Session compression metrics tightened** (`api/handlers/sessions.py`).
  The session-injection path currently ships raw-slice truncation, not
  real compression; the `compression_ratio` columns on
  `session_messages` and `session_memory_injections` now write `NULL`
  rather than placeholder constants. Real ratios are populated in v3.1
  once compression is wired into the session path.

### Also

- Internal renaming: compression mode aliases in `compression/lethe.py`
  and `compression/distillation_engine.py` updated to accurate
  descriptors. No behavior change; source-tree honesty pass.

## [3.0.0] — 2026-04-22

First public release.

MNEMOS has been in daily production use since December 2025, backing multiple
active agentic systems. This is the first cut shipped as open source — a
single unified FastAPI service covering memory, multi-LLM consensus
reasoning, DAG versioning, provider routing, and an OpenAI-compatible
gateway.

### What's in

**Unified API under `/v1/*`**

- **Consultations** (`/v1/consultations`) — GRAEAE multi-LLM consensus
  reasoning with cited memory artifacts and a tamper-evident SHA-256
  hash-chained audit log. Memory-injection tracking per consultation via
  `consultation_memory_refs`. Atomic persistence: consultation row, audit
  entry, and memory refs commit in a single transaction; audit-write
  failure aborts the consultation.
- **Memories** (`/v1/memories`) — CRUD, semantic + FTS search, DAG
  versioning (git-like: `log`, `branch`, `merge`, `revert`), three-tier
  compression pipeline (LETHE CPU / ALETHEIA GPU / ANAMNESIS archival)
  with a written quality manifest on every transformation.
- **Providers** (`/v1/providers`) — unified catalog, health tracking,
  task-aware model recommendation. Falls back to static config when the
  model-registry table is empty (fresh-install friendly).
- **OpenAI-compatible gateway** (`POST /v1/chat/completions`,
  `GET /v1/models`) — drop-in for OpenAI SDK consumers with automatic
  provider routing and optional memory injection.
- **Sessions** (`/sessions`) — stateful multi-turn chat with memory
  injection at turn boundaries.
- **Webhooks** (`/v1/webhooks`) — HMAC-SHA256-signed outbound event
  delivery. SSRF-hardened URL validation at both subscription and
  dispatch time (loopback, private, link-local, cloud-metadata endpoints
  all rejected). Durable retry log replayed on restart (1m / 5m / 30m /
  2h backoff; `abandoned` after four attempts).
- **OAuth / OIDC** (`/auth/oauth/*`) — browser login via Google, GitHub,
  Azure AD, or any generic OIDC provider (Keycloak, Authentik, Auth0,
  Okta). DB-backed sessions, hourly GC, `email_verified` required for
  cross-provider account linking. Coexists with API-key Bearer auth.
- **Federation** (`/v1/federation/*`) — pull-based cross-instance memory
  sync. Per-memory opt-in via `permission_mode` (others-read bit).
  Admin-only peer management, `federation`-role `/feed` endpoint,
  loop-prevention via `federation_source`.
- **Knowledge graph** (`/kg/triples`, `/kg/timeline/{subject}`) —
  temporal triple store with `valid_from` / `valid_until` windows.
- **Per-owner multi-tenant isolation** on memories, consultations,
  state, journal, entities. Root-only override for cross-owner
  operations.

**Infrastructure and tooling**

- Python 3.11+, PostgreSQL + pgvector, asyncpg.
- Body size limit enforced as streaming ASGI middleware (chunked-upload
  safe, default 5 MB, `MAX_BODY_BYTES` configurable).
- Rate limiter keyed on socket peer by default; honours `X-Forwarded-For`
  when `RATE_LIMIT_TRUST_PROXY=true`.
- Distillation worker supervised with exponential-backoff restart
  (cap 5 min).
- TLS enforced on federation peer URLs (opt-out via
  `FEDERATION_ALLOW_INSECURE`).
- CI runs under `uv` with a reproducible `.venv`. Ruff-clean tree.
- Installer CLI (`mnemos-install`) shipped as a `[project.scripts]`
  entry point so `pip install mnemos-os` gives you a working install
  binary without needing the source tree.
- All eleven SQL migrations ride inside the wheel as `db/*.sql`
  package data — accessible at runtime via
  `importlib.resources.files("db")`.

**Integrations**

- Drop-in hooks, skills, and MCP configs for Claude Code, OpenClaw,
  ZeroClaw, and Hermes. Each framework gets SKILL.md + MCP config +
  enforcement snippet; Claude Code also includes idempotent install /
  uninstall scripts.
- IBM Docling integration for PDF / DOCX / HTML / MD / PPTX / TXT
  import (`tools/docling_import.py`).
- Generic bulk-import helper (`tools/memory_import.py`).
- MCP tools for DAG versioning and the model optimizer (stdio MCP server).

### Security posture

- Tamper-evident SHA-256 hash chain on every consultation.
  `audit/verify` walks the chain from genesis; rate-limited 5/min,
  `audit` list 30/min.
- Consultation row + audit entry + memory refs commit atomically.
  Audit-write failure aborts the consultation with 503.
- Webhook URL validation blocks loopback, RFC1918 private, link-local,
  multicast, reserved, cloud-metadata endpoints (Google / AWS / Azure /
  Alibaba / Tencent / IPv6 variants). Async DNS resolution so a slow
  resolver can't freeze the ASGI worker.
- Webhook payloads HMAC-SHA256 signed per subscription. Delivery log
  retained after soft-delete for audit.
- OAuth cookie `Secure` flag honours `X-Forwarded-Proto` behind a
  trusted proxy (`OAUTH_TRUST_PROXY=true`). Sessions DB-backed,
  revocable.
- OAuth account-linking requires `email_verified=true` from the
  provider (strict — the string `"false"` does not count as verified).
- DAG merge wrapped in a single transaction held under
  `pg_advisory_xact_lock` keyed on `(memory_id, target_branch)` so
  concurrent merges cannot produce orphan commits or duplicate version
  numbers.
- Memory `owner_id` / `namespace` override on create requires
  `role='root'`.
- Explicit `owner_id = $2` filter on memory PATCH / DELETE as
  defense-in-depth beyond RLS.

### License

Apache License 2.0 — see [`LICENSE`](./LICENSE). Contributions accepted
under the Developer Certificate of Origin (DCO), see
[`CONTRIBUTING.md`](./CONTRIBUTING.md).

## 2026-11-18 — Verification round 2 (hv/ty-mnemos-api-routes-tunnels-20261105)

Rebuilt branch `hv/ty-mnemos-api-routes-tunnels-20261105` (head `bdbd91e5`) onto
the rewritten master (`1faee712`). The verification regression reported at old
head `e84e7dac` — 20 tests failing on the branch but passing on master — is
fully resolved by this rebuild:

- **CF-24 search-namespace test** (`test_no_search_key_namespace_remains_in_any_of_the_five_modules`):
  master commit `0d5028c2` reworded the `mnemos:search:*` docstring in
  `mnemos/api/routes/admin.py`, removing the literal namespace the static check
  forbids.
- **Import-hygiene suite** (10 tests in
  `tests/test_characterisation_suite_import_hygiene.py`): master commit
  `0d5028c2` dropped the untracked `.scratch/prev_streaming_test.py` references
  and the `BASELINE_BEFORE_AFTER.txt` pin test that depended on scratch files
  never tracked in git.
- **Doc internal-detail scan** (`test_no_internal_infrastructure_detail_in_docs`):
  master commit `0d5028c2` redacted the internal remote name from three refresh
  docs.
- **Morpheus cluster / replay / cross-owner / user-namespace tests**: verified
  passing on both base (`c2d79dbe`) and head (`bdbd91e5`) — not regressions.

All 20 named tests pass on the rebuilt head. The branch's intended delta
(tunnel route docstring refinement + characterisation tests) is preserved
exactly; no unrelated files were touched.
