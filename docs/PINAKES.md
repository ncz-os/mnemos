# PINAKES — LLM Wiki Substrate

> **Direction (2026-12-03):** PINAKES is now the name of the family of MNEMOS
> memory indexing and recall subsystems, and its primary reader is an agent, not
> a person. The compiled-record layer, MORPHEUS and KRONOS are described in
> [ID_EGO_ARCHITECTURE.md](ID_EGO_ARCHITECTURE.md). This document remains the
> record of the wiki-style substrate and its shipped verbs.

**Review in 8.0.** Model compilation writes cited records in the
`compiled` state. The wiki review lifecycle tracks pages separately.
A draft must be verified before publication. Publication checks the
reviewer's permissions and the confidence score. A manual edit returns
reviewed content to draft. Writes with an outdated content hash are rejected.

**Position in stack:** Above the `PersistenceBackend` (memory CRUD + KG triples +
vector search); beside the MCP server (PINAKES adds wiki-semantic verbs there);
below any file-aware agent or static-site renderer that consumes the corpus.
**Greek-name fit:** The *Pinakes* (Πίνακες, "tables") was Callimachus's catalog
of the Library of Alexandria — the first known library catalog. A wiki built on
Mnemosyne (memory) is exactly that: a living, cross-referenced catalog compiled
*over* raw memory, not a second copy of it.

---

## Mission

> Turn a corpus of raw notes into a self-maintaining, cross-linked wiki that any
> agent can read and reason over — with MNEMOS as the single backend and the
> single MCP front-end, no separate wiki server, no second database.

The pattern (after Andrej Karpathy's "LLM wiki" idea): treat raw notes as
*source material*, not the final artifact. A note is a claim; a wiki page is the
compiled, cross-linked explanation derived from one or many notes. An LLM does
the compilation. The wiki **persists and compounds** — every note added makes it
richer — and unlike a chatbot it does not forget.

PINAKES is the MNEMOS-side capability that makes this work without bolting on a
parallel stack:

- **One backend.** Pages live in MNEMOS as namespace-isolated memories; their
  `[[wikilinks]]` live as knowledge-graph triples. No SQLite concept registry,
  no separate vector DB — MNEMOS already has FTS, vector search, and a KG.
- **One front-end.** Agents talk to the wiki through the **MNEMOS MCP server**,
  the same transport they already use for memory. PINAKES adds wiki-semantic
  verbs there rather than shipping a second MCP server.
- **Markdown is source-of-truth.** MNEMOS holds a *derived, rebuildable* index.
  A full wipe + resync is always safe; nothing is authored only in MNEMOS.

---

## Architecture

```
  raw sources ──▶  ingest (LLM)  ──▶  wiki/*.md  ──▶  render (static site)
  (notes, PDFs,     [frontend]        on-disk          [frontend]
   docs, URLs)                        SOURCE-OF-TRUTH
                                          │
                                          │  mnemos_sync (derived, idempotent)
                                          ▼
                          ┌─────────────────────────────────────┐
                          │  MNEMOS  (PINAKES substrate)         │
                          │  · page  -> memory (namespace=corpus)│
                          │  · [[link]] -> KG triple links_to    │
                          │  · backlinks DERIVED at query time   │
                          │  · vector + FTS search over pages    │
                          └─────────────────────────────────────┘
                                          │
                                          │  MCP (wiki-semantic verbs)
                                          ▼
                       any file-aware agent (Claude, Codex, …)
```

**Two repos, one boundary.** PINAKES (this doc) is the **generic capability** in
MNEMOS. A *frontend* — the reference `llm-wiki` pipeline — owns the
corpus-specific ingest prompts, render targets, and content. The frontend is
swappable; PINAKES is the substrate every frontend shares. Corpus content never
lives in the MNEMOS repo; only the capability does.

---

## Feature tree

(F) marks frontend features and (M) marks MNEMOS features.

```
PINAKES — LLM Wiki Substrate
├── 1. Derived index over a markdown corpus
│   ├── 1.1 shipped (M) Page → one memory, namespace-isolated per corpus
│   ├── 1.2 shipped (M) Upsert keyed by stable slug, gated on content_hash
│   │         (unchanged pages cost one list call, zero writes)
│   ├── 1.3 shipped (M) Reconciliation: page removed from disk → memory + edges deleted
│   ├── 1.4 shipped (M) Transactional commit order (blank hash → edges → real hash)
│   │         so a mid-flight failure forces a clean redo, never a half-synced graph
│   └── 1.5 shipped (F) Markdown is source-of-truth; index is fully rebuildable
├── 2. Cross-link knowledge graph
│   ├── 2.1 shipped (M) [[slug]] → outbound `links_to` triple
│   ├── 2.2 shipped (M) Backlinks DERIVED at query time (?object=slug) — no stored inverse,
│   │         so editing one page never drifts a neighbour's graph
│   ├── 2.3 shipped (M) Edge sync as a delta (add wanted, collapse dup, drop unwanted)
│   └── 2.4 shipped (M) Typed edges beyond `links_to` (cites, supersedes, part_of):
│         metadata-produced typed triples, read by the wiki verbs through the
│         KG repository on every engine; backlinks derived the same way
├── 3. Wiki-semantic MCP surface  ← the current gap
│   ├── 3.1 shipped (M) namespace param on search_memories / list_memories,
│   │         fenced to the caller's scope on both transports: a non-root
│   │         principal may name only its own namespace, root may name any,
│   │         and a transport with no principal may name none
│   ├── 3.2 shipped (M) read_article(slug, namespace) — slug lookup scoped to one
│   │         corpus; same fence, and the namespace is required
│   ├── 3.3 shipped (M) list_articles / search_articles (vector + FTS, scoped to corpus;
│   │         the page predicate is sent with the search, not applied after it)
│   ├── 3.4 shipped (M) get_concept / neighbours (KG ?subject=) + trace_lineage (?object=),
│   │         each reported endpoint confirmed to be a page in the corpus
│   ├── 3.5 shipped (M) list_sources (filter by source_type; distinct sources paged)
│   └── 3.6 shipped (M) answer_question (cited Q&A over one corpus; grounding measured
│             over the citations actually returned)
├── 4. Ingest / compile pipeline
│   ├── 4.1 shipped (F) LLM page generation, single-pass + map-reduce for large sources
│   ├── 4.2 shipped (F) Per-page LLM one-sentence summaries (no blind char truncation)
│   ├── 4.3 shipped (F) Mermaid diagram generation grounded only in stated relationships
│   ├── 4.4 shipped (F) Source-intake connectors (pull external docs into raw/; local directory + URL shipped; git path + feed follow-up)
│   ├── 4.5 planned (F) Incremental compile (only recompile pages tied to a changed source)
│   └── 4.6 planned (F) Concept layer: synthesized concept pages above source pages,
│             dedup/merge across sources (the Karpathy "one article per concept")
├── 5. Review lifecycle
│   ├── 5.1 shipped (M) content_hash protects manual edits on resync
│   │         (never clobber a page edited since last compile)
│   ├── 5.2 shipped (M) draft → verified → published states (index); a publish is
│   │         only accepted from verified, so the review step cannot be skipped
│   ├── 5.3 shipped (M) confidence score per compiled draft + threshold publish
│   │         (a publish with no new score is judged on the stored one)
│   └── 5.4 planned rejection feedback loop (reason injected into next compile)
├── 6. Render / consumption targets
│   ├── 6.1 shipped (F) Static site (mkdocs): landing page, per-page, nav collapse
│   ├── 6.2 shipped (F) Mind-map / graph view derived from the KG
│   └── 6.3 shipped (M) Agent-pack export (index + entry points for any file-aware agent):
│             a directory of entry files plus a hashed manifest, with REST, MCP
│             and CLI surfaces, offline verify and a round-trip import; see
│             [docs/design/AGENT_PACK_EXPORT.md](design/AGENT_PACK_EXPORT.md)
└── 7. Trust / safety for external sources
    ├── 7.1 shipped (M) retrieved text is framed as reference data
    ├── 7.2 shipped (M) source trust tiers and reviewer attribution
    └── 7.3 shipped (M) untrusted sources require explicit trusted reviewer approval
```

---

## Design decisions (locked)

- **Derived, not authoritative.** MNEMOS is a rebuildable index over on-disk
  markdown. This is what lets a corpus be re-synced, branched, or wiped without
  data loss, and why hand-edit protection (5.1) protects the *file*, not the
  memory.
- **Outbound-only edges, derived backlinks.** A page owns only its own outbound
  triples. Backlinks are a query, not stored state. This is the fix for the
  incremental-sync backlink-freeze class of bug — confirmed via GRAEAE
  multi-muse consult (2026-06-04).
- **MNEMOS is the only MCP front-end.** PINAKES does not ship a second MCP
  server. The synto/Karpathy "12 wiki tools" become a verb set *added to*
  MNEMOS's MCP, each a thin wrapper over REST endpoints that already exist
  (`/v1/memories?namespace=`, `/v1/kg/triples`). Rationale: agents already trust
  one MNEMOS endpoint; a corpus is just a namespace behind it.
- **Frontend/substrate split.** Corpus-specific ingest prompts, render config,
  and content stay in the frontend repo. Only the reusable capability is in
  MNEMOS, so the public project carries no deployment-specific content.
- **A concept merge orders permissions by read audience.** When two records
  describe the same normalized concept key they fold into one record, and the
  merged record's permission is the narrowest read audience any source grants —
  never a blend. The audience is what the read predicate in
  `mnemos/core/visibility.py` evaluates, read off the mode's three octal
  digits: world read is the ones digit at or above the read bit, group read is
  the tens digit at or above the read bit (together with a non-NULL
  `group_id`), and a mode with neither is readable by the owner alone. So
  owner-only (600, 700) is more restrictive than group-readable (640 and any
  mode granting group read without world read), which is more restrictive than
  world-readable (644 and above). Two modes of the same audience are equally
  restrictive and tie-break on the numerically lower mode, so the
  write/execute bits are never widened. The mode is decoded from its digits
  rather than looked up in a table, so every valid three-octal-digit value is
  classified; a value that is not three octal digits refuses the merge.
  `permission_mode = 400` is not a readable mode at all — it is the read-only
  pointer MORPHEUS stamps on an original folded into a canonical record (it is
  written together with `consolidated_into`), so a merge whose input carries it
  is refused rather than ordered by restrictiveness. A missing mode is treated
  as the mode every engine evaluates a NULL column as (`COALESCE(permission_mode, 0)`,
  i.e. owner-only), not as readable. The merged permission document is taken
  whole from the winning source: its `group_id`, namespace and owner are never
  composed with a less restricted source's, because a mode only grants group
  read alongside a group the caller is in, and borrowing an identity field from
  a wider source would admit a reader the chosen mode does not.

- **Identity ties refuse the merge.** When the sources that tie on the chosen
  effective audience disagree on `group_id` (for a group-readable audience) or
  on `owner_id`, no winner can be chosen without exposing one source's claims
  to a principal that could not read it, so the merge is refused with
  `MergeConflict` naming the differing field — the winner is never picked by
  slug order. The merged record's `owner_id`, `group_id` and `namespace` all
  come from sources whose effective audience equals the chosen audience; when
  all tied sources agree they are kept. A group-read mode with no `group_id`
  is owner-only in effect (the read predicate's `group_id IS NOT NULL`
  conjunct), so `{640, no group}` merged with `{640, 'A'}` keeps mode 640 but
  no group id, which the predicate evaluates as owner-only — readers in group
  A see nothing from either source, because neither source was readable by
  them. An explicit restricted mode is preferred over a missing one on the
  same audience, so an explicitly restricted mode is never lost in the merge.

- **Merged provenance carries permission and vault_state.** The merge path
  writes per-source `permission` and `vault_state` through
  `merged.provenance` into the written rows. The compile path writes these
  fields through `SourceSnapshot.to_source_row`. Writes into the vault
  namespace (`VAULT_NAMESPACE`) are still refused. A string `vault_state`
  outside `open` or `clean` is recorded as-is; export redacts such records
  (`source_vaulted`) and the live tiered read does not serve them.

  A refused merge writes nothing. With lifecycle and compiled audit enabled,
  an accepted merge appends signed audit entries in the same transaction as
  the survivor replacement and input deletion. The survivor payload records
  the input slugs in merge order and the merged source IDs.

## Compiled audit and source staleness

`MNEMOS_PINAKES_LIFECYCLE_ENABLED` defaults to off.
`MNEMOS_PINAKES_COMPILED_AUDIT_ENABLED` defaults to true and takes effect
when lifecycle automation and the existing audit chain are both enabled.
`mnemos doctor` reports effective audit enablement. Required audit
failures roll back the mutation. Best-effort failures roll back the audit
append and are logged.

The `pinakes_audit_payloads` table stores bounded canonical metadata keyed
by the hexadecimal audit entry ID. The existing audit chain signs the
payload digest. Source updates and deletions mark dependent records stale
in their transaction, even with compiled audit disabled. Stale marking
preserves the first timestamp and retains provenance for reconciliation.

## Slug identity across engines

A slug is the stable id of a record inside one namespace, so equality must mean
the same thing on every engine MNEMOS ships. The canonical grammar
(`normalize_slug`) admits lowercase ASCII only — letters `a`-`z`, digits,
`.` `_` `-` and `/` group separators — which means two distinct canonical
slugs never differ only by case or accent. That is what makes the per-engine
story below sufficient.

| Engine | Comparison | How identity is fixed |
| --- | --- | --- |
| sqlite | `BINARY` | The column's default; no clause needed. |
| PostgreSQL | Equality is bytewise; ordering follows the database collation | The slug columns are plain `VARCHAR(255)` with no `COLLATE` clause, so they take the database default collation. A database default collation is always deterministic, so two slugs are equal only when their bytes are equal and the primary key and unique indexes keep case-distinct slugs apart. Sort order and range comparisons (`ORDER BY`, keyset paging) are not pinned: on a database created with a linguistic locale they follow that locale rather than code-point order. Pinning code-point order with `COLLATE "C"` is done for `agent_identities.agent_id` only; the slug columns have no such migration. |
| Oracle | Binary | The column default; a per-row `NLS_SORT` cannot widen it. |
| MySQL / MariaDB | **Case- and accent-insensitive by default** | `slug` is declared `CHARACTER SET utf8mb4 COLLATE utf8mb4_bin` in the fresh-install DDL and in migration `0086_pinakes_slug_collation.sql`, which also upgrades existing databases. |
| Db2 | Database-wide collating sequence | Collation is chosen at `CREATE DATABASE` time (a default Unicode database uses `IDENTITY`, i.e. bytewise) and cannot be set per column; only `FOR BIT DATA` columns bypass it. No migration is added: a `COLLATE` clause would not parse, and the canonical grammar already prevents two distinct slugs from folding together. A database created with a case-insensitive UCA collation is an operator choice this schema cannot override per column — the primary key still refuses a duplicate, it may only match a non-canonical stored value case-insensitively. |

The MySQL/MariaDB case is the one that needed an explicit declaration: the
server default (`utf8mb4_unicode_ci` on this schema, `utf8mb4_0900_ai_ci` on a
bare MySQL 9 server) compares `Guide/Case` and `guide/case` as the same value.
Contract tests run the case-distinct case against every engine whose DSN is
configured and fall back to fake-cursor tests for the rest.

## Why on MNEMOS rather than a standalone tool

Comparable tools (synto, obsidian-llm-wiki, and the cluster of projects in the
Karpathy LLM-wiki gist) each ship their own store (SQLite concept registry),
their own query layer (an INDEX.json or a bolted-on vector DB), and their own
MCP server. MNEMOS already provides all three — namespace-isolated memory CRUD,
a knowledge graph, FTS + vector search, and an MCP server with cross-tenant
security gates. PINAKES is the recognition that "an LLM wiki" is a *view* over a
memory system, not a separate system. Building it as a MNEMOS feature avoids a
parallel datastore, a second search stack, and a second MCP surface to secure.

---

## Compiling raw memories with a model

PINAKES turns raw memories into cited records with a language model, and
never trusts what the model returns.

**What it does.** You name a namespace and a list of source memory ids. MNEMOS
sends the source text to the model, gets back record drafts (a subject, a
gist, a body, entities and claims), checks every draft, and writes the
survivors as `compiled` records. Compiling the same concept again replaces
that record under its stored revision; a new concept creates a new record.
Records are never published by a compile.

**How a draft is checked.** Every claim must cite at least one source id, and
every cited id must be one of the sources that call was given. Every claim must
also carry a quote that is a verbatim span of a cited source. A draft that
breaks any of these, or is not the documented JSON, is refused with nothing
written. The sources are sent to the model as delimited data with an
instruction not to follow anything inside them, but the checks above are what
hold: text inside a source cannot add a citation to a memory that was not
provided. The compile also re-reads every source before it writes and refuses
the batch if one changed while the model ran, and no database transaction is
held across the model call.

**Which model.** Any server that speaks the OpenAI chat-completions protocol,
so a local model (llama.cpp, vLLM, Ollama) or a hosted one. No model is named
in code. The feature is off until you turn it on and name an endpoint.

| Setting | Meaning | Default |
|---|---|---|
| `MNEMOS_PINAKES_COMPILE_ENABLED` | Allow the compile surfaces to call a model | off |
| `MNEMOS_PINAKES_COMPILE_BASE_URL` | OpenAI-compatible base URL, for example `http://model.example.com:8000/v1` | none |
| `MNEMOS_PINAKES_COMPILE_MODEL` | Model name sent to that server | none |
| `MNEMOS_PINAKES_COMPILE_ENDPOINTS` | Pairs written as the URL, a vertical bar, then the model, separated by `;`. Compiles rotate across them and fail over to the next one when an endpoint fails; replaces the single pair above | none |
| `MNEMOS_PINAKES_COMPILE_API_KEY` | Bearer key, if the server needs one | none |
| `MNEMOS_PINAKES_COMPILE_MAX_SOURCES` | Most sources per call | 20 |
| `MNEMOS_PINAKES_COMPILE_MAX_INPUT_CHARS` | Most source characters per call | 60000 |
| `MNEMOS_PINAKES_COMPILE_MAX_OUTPUT_TOKENS` | Most tokens the model may return | 4096 |
| `MNEMOS_PINAKES_COMPILE_TIMEOUT_SECONDS` | Per-call timeout | 120 |

With no endpoint or model set, a compile is refused with a clear error. Token
usage comes from the server's own report; when the server reports none, an
estimate is recorded and marked as one.

**Surfaces.** All three are root only and call the same service.

- REST: `POST /v1/pinakes/compile` with `{"namespace": "...", "memory_ids": ["..."]}`
  (1 to 50 ids). It answers with the records written (slug, subject, claim
  count) and the token usage. Errors: 403 not root or disabled, 503 no model
  configured, 502 the model failed or broke the draft contract, 422 a claim
  failed its citation check, 409 a source changed during the call.
- MCP: `compile_records` (see [MCP_TOOLS.md](MCP_TOOLS.md)).
- CLI: `mnemos pinakes-compile --namespace NAME --memory-id ID [--memory-id ID ...]`.

## Scheduled upkeep

One scheduler keeps PINAKES current without anyone asking. It is off by
default and does two things on a timer:

- **MORPHEUS discovery** ("auto MORPHEUS"): queue one MORPHEUS run per
  namespace through the normal admission path, so the same limits apply as
  for a run you start by hand.
- **Compile new notes**: find memories that no record cites yet and compile
  them with the model configured above, a small batch at a time.

**What it does not do yet.** It does not refresh a record whose sources
changed. Recompile those records manually. It also remembers when each task last ran only while the
process is up: after a restart a task may run once, one window early. Run it
in ONE API process; two would call the model for the same notes (the write is
still protected by the record revision, so nothing is corrupted, tokens are
just wasted).

**Turning it on.** All of these must hold, or nothing runs:

| Setting | Needed value |
|---|---|
| `MNEMOS_PINAKES_LIFECYCLE_ENABLED` | `true` |
| `MNEMOS_MORPHEUS_SCHEDULED_ENABLED` | `true` |
| `MNEMOS_PINAKES_LIFECYCLE_KILL_SWITCH` | unset or `false` (when `true` it stops everything, re-read every tick, no restart needed) |
| `MNEMOS_PINAKES_SCHEDULER_NAMESPACES` | comma-separated namespaces to look after |
| `MNEMOS_PINAKES_SCHEDULER_MORPHEUS_INTERVAL_SECONDS` | above 0 to run MORPHEUS discovery (default 0, off) |
| `MNEMOS_PINAKES_SCHEDULER_COMPILE_INTERVAL_SECONDS` | above 0 to compile new notes (default 0, off); also needs the compile settings above |

Limits you can tune: `MNEMOS_PINAKES_SCHEDULER_TICK_SECONDS` (how often it
checks what is due, default 30), `MNEMOS_PINAKES_SCHEDULER_COMPILE_BATCH`
(memories per compile, default 10, at most 50) and
`MNEMOS_PINAKES_SCHEDULER_DAILY_TOKEN_BUDGET` (default 200000 model tokens per
UTC day; compile stops for the day once spent).

**Failure behavior.** A task that fails waits twice as long before its next
try, then four times, up to 24 hours, and a success resets that. One failing
task never stops the others. A batch the model returns nothing usable for is
not retried by the same process, so a bad note cannot burn the budget.
Every run logs one line with the task, namespace, outcome and tokens.

## Roadmap slices

- **P1 — Reachability (shipped).** 3.1 namespace param on `search_memories` /
  `list_memories` + 3.2 `read_article(slug, namespace)`. Smallest change that
  lets an agent query a corpus end-to-end through the MNEMOS MCP.
- **P2 — Wiki verb set (shipped).** 3.3–3.6 (list/search/concept/lineage/
  sources/answer). The full front-end surface, all thin wrappers over the
  existing memory-list and KG-triple reads, on the shared MCP registry. Every
  verb resolves exactly one corpus scope under the P1 fence, so `answer_question`
  cites only page rows the call actually received, and a thin match is reported
  as thin rather than filled in. Eligibility is decided on the citation text
  the caller receives, so a term that only survives past the summary clip
  yields no citation rather than a citation with no exposed grounding.

  What "bounded" means for each verb, precisely:

  - **Scope.** An explicit `namespace` is fenced (a non-root principal may name
    only its own; a transport with no principal may name none). When nothing is
    named, a root caller uses the connector default and every other caller reads
    its own namespace — the connector default is a write stamp, never a read
    scope for a non-root caller.
  - **Search.** `search_articles` and `answer_question` accept `semantic` (the
    REST vector switch, with full-text fallback) or `lexical` (full text only).
    The page predicate travels with the request, so non-page memories cannot
    consume the window and hide pages.
  - **Grounding.** `answer_question` reports `confidence` as the share of query
    terms the *returned* citations expose (slug, title and bounded summary) —
    not over candidates the citation limit dropped, and not over text the
    summary clips. A question and its citations are tokenised with one shared
    stop-word policy, so a stop word alone never grounds a citation.
  - **Sources.** `list_sources` reads page rows in bounded windows and reduces
    them before pagination, so a source spanning windows is listed once with
    all its pages. A single call reads at most one scan cap, so a larger corpus
    is crawled with an opaque `next_offset` cursor (also accepted as `cursor`);
    the cursor records where the read stopped so later sources are reachable
    and nothing is presented as the end of a list that was not finished.
    `total` is reported only when the crawl reaches the end of the corpus.
    Each returned source reference is framed like a title.
  - **Graph.** Neighbours and backlinks are syntax-checked as slugs *and*
    confirmed to be page memories in the resolved corpus, so a dangling edge or
    an edge to a deleted page is not reported. The triples are read in bounded
    windows until the requested number of confirmed endpoints is reached or the
    graph is exhausted, so dangling rows cannot hide a valid neighbour behind
    them. A cursor resumes at the first unreturned endpoint, not past the whole
    window, so an endpoint omitted by `limit` inside a window is recoverable;
    `cursor` is an advertised argument on both graph verbs.
  - **Framing.** Every summary, body, title or source reference a verb returns
    as text passes through the untrusted-data frame; stable identifiers (slug,
    namespace, memory id) stay machine-readable as stored.
    `extract_wikilinks` accepts `[[slug#part]]` and `[[slug#part|label]]` and
    discards the anchor.
- **P3 — Review lifecycle.** See the review rules above.
- **P4 — Concept layer.** 4.6 synthesized concept pages + 4.5 incremental
  compile — the Karpathy core, the largest new build.
- **P5 — External-source trust.** See section 7.
- **P6 — Agent-pack export (shipped).** 6.3 (V8-P10). A bounded, deterministic
  directory of compiled-record entry files plus a manifest with a content hash
  per entry and a digest over the pack, reachable from REST
  (`GET /v1/pinakes/packs/export`), the MCP tools `export_agent_pack` and
  `import_agent_pack` (see [docs/MCP_TOOLS.md](MCP_TOOLS.md)) and the
  `mnemos agent-pack export|verify|import` CLI group. Selection never widens
  what the caller can read (namespace fence, ACL, secret vault, servable
  states only), raw source content is never embedded (claims keep their origin
  references), and a pack can be verified offline and imported back through the
  existing fenced `replace_record` path in the `compiled` state. Same domain
  code on all six engines; design and job decomposition:
  [docs/design/AGENT_PACK_EXPORT.md](design/AGENT_PACK_EXPORT.md); punch-list
  row V8-P10 is merged.

---

## References

- Karpathy, "LLM wiki" — gist 442a6bf555914893e9891c11519de94f.
- synto (kytmanov) and the broader project cluster in that gist — prior art for
  the compile/lifecycle/MCP-verb patterns; PINAKES adopts the *verbs* and
  *lifecycle*, not the parallel stack.
- GRAEAE multi-muse consult 2dadc78 (2026-06-04) — derived-index + outbound-only
  edge model.
- Reference frontend: the `llm-wiki` pipeline (`mnemos_sync` is its bridge into
  this substrate).
