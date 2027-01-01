# NCZ MNEMOS MCP tools

MNEMOS exposes its memory, knowledge-graph, versioning, model, consultation,
deletion-log, and observability surfaces as MCP (Model Context Protocol)
tools. Both transports serve the **same canonical registry** —
`TOOL_REGISTRY` in `mnemos/mcp/tools/__init__.py` — so a memory written
through one transport is queryable through the other.

This page lists every registered tool, its parameters copied from the input
schema, and its write-tool status.

The tables mirror the declared registry schema (`parameters` in
`TOOL_REGISTRY`). That is not the schema the transports advertise:
`tool_input_schema()` widens every parameter whose handler default is `None`
into `string | null`, so an explicit JSON `null` validates and dispatches
fine — both omitting the key and sending `null` mean “no value”. A Default
column value is shown only when the declared schema carries a `default`;
`—` means the schema declares none. That is not the same as “the handler has
no default”: several handlers default arguments in their own signatures
(for example `log_memory.branch` defaults to `"main"` in
`mnemos/mcp/tools/dag.py`, an omitted `branch_memory.from_commit` resolves
to the memory's `"main"` HEAD, and the `recommend_model` handler carries the
`cost_budget=10.0` / `quality_floor=0.7` budgets). Handler-side defaults such
as these are noted in the prose under the relevant tools.

## Transports

| Transport | Run command | Endpoints / framing |
|---|---|---|
| stdio | `mnemos serve mcp-stdio` (`mnemos/mcp/stdio.py`) | JSON-RPC over stdin/stdout; the client spawns the process directly. Backend defaults to `http://localhost:5002`; override with the `MNEMOS_BASE` env var. |
| HTTP/SSE | `mnemos serve mcp-http` (`mnemos/mcp/http.py`) | Streamable HTTP on `POST`, `GET`, and `DELETE /mcp`; SSE on `GET /sse` with messages via `POST /messages/`. CLI defaults: host `0.0.0.0`, port `5003`. The standalone `python3 mnemos/mcp/http.py` entry point (`main`) defaults to `--host 127.0.0.1 --port 5004`. |

The two defaults differ on purpose: the CLI command is what an operator runs
on a host, so it binds `0.0.0.0:5003`; running the module bare keeps the
loopback `127.0.0.1:5004`.

Client configuration examples:

- stdio bridge: [docs/connectors/README.md](connectors/README.md) — “If you already have MNEMOS running locally and just want stdio MCP”
- ChatGPT Pro Developer Mode (remote OAuth 2.1 gateway): [docs/connectors/chatgpt-pro-developer-mode.md](connectors/chatgpt-pro-developer-mode.md)
- Codex CLI: [docs/connectors/codex-cli.md](connectors/codex-cli.md)
- Per-surface guides (Claude Code, Cursor, Cline, Continue, etc.): [docs/connectors/](connectors/)
- Local integration examples: `integrations/claude-code`, `integrations/openclaw`, `integrations/zeroclaw`, `integrations/hermes`

## Authentication

- **stdio**: unauthenticated by default. The client passes the backend API
  key via the `MNEMOS_API_KEY` environment variable; tools call the REST
  backend with that bearer token.
- **HTTP/SSE**: bearer-token auth is switched by
  `MNEMOS_MCP_AUTH_ENABLED`. Unset, it follows the REST auth setting
  (`MNEMOS_AUTH_ENABLED`, else the profile default: `server` on;
  `edge` / `personal` / `dev` off). When enabled, clients must send
  `Authorization: Bearer <token>` on the SSE handshake. Per-user token
  issuance uses `MNEMOS_MCP_TOKENS=user:api_key[,user:api_key]`; the legacy
  single-token `MNEMOS_MCP_TOKEN` is still supported. When disabled, no
  token is required or read — trusted networks only.

## Read-only replica behaviour

The write tools listed in `_WRITE_TOOLS` (`mnemos/mcp/tools/__init__.py`)
are rejected with the machine-readable `replica_read_only` failure when
`MNEMOS_REPLICA_MODE` (`auto` / `on` / `off`, default `auto`) puts the node
into replica mode (`mnemos/core/replica_mode.py`). Read tools continue
unchanged.

Write tools (`_WRITE_TOOLS`): `update_memory`, `supersede_memory`, `unsupersede_memory`, `create_memory`,
`delete_memory`, `kg_create_triple`, `update_triple`, `delete_triple`,
`bulk_create_memories`, `branch_memory`, `checkout_memory`, `log_memory`,
`graeae_consult`, `import_agent_pack`, `compile_records`, `intake_register_source`,
`intake_unregister_source`, `intake_pull_source`, and (opt-in) `hive_job_create`.

`diff_memory_commits` is **not** a write tool: its handler only reads two
commit rows and diffs them in process.

## Tool groups

The canonical registry is 48 tools. Six appear only when the matching optional
extra is installed (`pantheon` for the two `pantheon_*` tools, `graeae` for
the two `graeae_*` tools, `kronos` for the two `kronos_*` tools);
`_filter_unavailable_tools` in `mnemos/mcp/tools/__init__.py` removes them
from the registry at startup when the extra is absent, so a default deployment
exposes 42–48 tools. Setting `MNEMOS_MCP_HIVE_TOOLS` adds 3 opt-in Hive job
tools (`hive_job_list`, `hive_job_get`, `hive_job_create`), up to 51 tools.

| Group | Module | Tools |
|---|---|---|
| Memory | `mnemos/mcp/tools/memory.py` | `search_memories`, `update_memory`, `supersede_memory`, `unsupersede_memory`, `get_memory`, `create_memory`, `delete_memory`, `list_memories`, `get_stats`, `bulk_create_memories`, `read_article` |
| PINAKES wiki | `mnemos/mcp/tools/pinakes.py` | `list_articles`, `search_articles`, `get_concept`, `trace_lineage`, `list_sources`, `get_source_trust`, `attribute_source`, `answer_question`, `read_records`, `export_agent_pack`, `import_agent_pack`, `compile_records` |
| Knowledge graph | `mnemos/mcp/tools/kg.py` | `kg_create_triple`, `kg_search`, `kg_timeline`, `update_triple`, `delete_triple` |
| Versioning (DAG) | `mnemos/mcp/tools/dag.py` | `log_memory`, `branch_memory`, `diff_memory_commits`, `checkout_memory`, `list_memory_versions`, `get_memory_version`, `verify_memory_lineage` |
| Models | `mnemos/mcp/tools/models.py` | `recommend_model`, `pantheon_list_models`*, `pantheon_route_explain`* |
| Consultations | `mnemos/mcp/tools/graeae.py` | `graeae_consult`*, `graeae_get_consultation`* |
| Deletion log | `mnemos/mcp/tools/deletions.py` | `list_deletions` |
| Source intake | `mnemos/mcp/tools/intake.py` | `intake_list_sources`, `intake_get_source`, `intake_pull_source`, `intake_register_source`, `intake_unregister_source` |
| Observability (KRONOS) | `mnemos/mcp/tools/kronos.py` | `kronos_anomalies`*, `kronos_forecast`* |
| Hive jobs (opt-in) | `mnemos/mcp/tools/hive.py` | `hive_job_list`†, `hive_job_get`†, `hive_job_create`† |

\* Only registered when the matching optional extra is installed.  
† Only registered when `MNEMOS_MCP_HIVE_TOOLS` is enabled.

The two PINAKES wiki tools `export_agent_pack` and `import_agent_pack`
are the MCP surface of the agent-pack export (V8-P10, PINAKES 6.3): the
REST routes under `/v1/pinakes/packs/`, the offline verify command and
the `mnemos agent-pack` CLI group are described in
[docs/design/AGENT_PACK_EXPORT.md](design/AGENT_PACK_EXPORT.md), and the
roadmap row is 6.3 in [docs/PINAKES.md](PINAKES.md).

<!-- BEGIN GENERATED TOOLS -->

### Memory tools

## `search_memories`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `exclude_superseded` | boolean | no | False |
| `query` | string | yes | — |
| `limit` | integer | no | 10 |
| `category` | string | no | — |
| `subcategory` | string | no | — |
| `tags` | array[string] | no | — |
| `mode` | string (`'semantic', 'lexical'`) | no | `semantic` |
| `semantic` | boolean | no | — |
| `namespace` | string | no | — |
| `receipt` | boolean | no | False |
Search MNEMOS memories. Defaults to SEMANTIC (vector) search so natural-language queries match by meaning; set `mode='lexical'` for exact full-text token matching. Returns ranked results. Set `exclude_superseded=true` to return current memories only. Superseded memories carry a banner in the text output.

**Write tool:** no. **Extra:** none.

```json
{"name": "search_memories", "arguments": {"query": "release plan", "limit": 5}}
```

## `supersede_memory`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
| `superseded_by` | string | yes | — |
| `reason` | string | no | — |

Mark a memory as replaced by another memory. The original stays available with
its history. Both memories must be writable by the caller in the same namespace.

**Write tool:** yes. **Extra:** none.

## `unsupersede_memory`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |

Clear a memory's replacement pointer, including one set by consolidation.

**Write tool:** yes. **Extra:** none.

## `update_memory`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
| `content` | string | no | — |
| `category` | string | no | — |
| `subcategory` | string | no | — |
| `tags` | array[string] | no | — |
| `metadata` | object | no | — |
| `origin` | object | no | — |
| `citations` | array[object] | no | — |
| `permission_mode` | integer | no | — |
Partially update an existing memory. Supply only the fields you want to change.

**Write tool:** yes. **Extra:** none.

```json
{"name": "update_memory", "arguments": {"memory_id": "mem_123", "category": "decisions"}}
```

## `get_memory`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
| `format` | string (`'prose', 'dense'`) | no | — |
Retrieve a single memory by its ID (`mem_xxxxxxxxxxxx`). Default response is the JSON memory object. Optional `format='prose'` returns the framed prose-narrated body (human-readable), `format='dense'` returns the framed APOLLO compressed variant — both intended for clients that want to feed the compressed form straight to a downstream LLM without round-tripping through JSON.

**Write tool:** no. **Extra:** none.

```json
{"name": "get_memory", "arguments": {"memory_id": "mem_123", "format": "prose"}}
```

## `create_memory`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `content` | string | yes | — |
| `category` | string \| null | no | `facts` |
| `subcategory` | string | no | — |
| `tags` | array[string] | no | — |
| `metadata` | object | no | — |
| `origin` | object | no | — |
| `citations` | array[object] | no | — |
| `permission_mode` | integer | no | — |
Store a new memory in MNEMOS.

**Write tool:** yes. **Extra:** none.

```json
{"name": "create_memory", "arguments": {"content": "Deploy at 09:00 UTC", "category": "facts"}}
```

## `delete_memory`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
Delete a memory by ID.

**Write tool:** yes. **Extra:** none.

```json
{"name": "delete_memory", "arguments": {"memory_id": "mem_123"}}
```

## `list_memories`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `exclude_superseded` | boolean | no | False |
| `category` | string | no | — |
| `subcategory` | string | no | — |
| `tags` | array[string] | no | — |
| `limit` | integer | no | 20 |
| `offset` | integer | no | 0 |
| `metadata_eq` | object | no | — |
| `namespace` | string | no | — |
List memories with optional category/subcategory filter, exact metadata match (e.g. `metadata_eq={"job_id": "J-1"}`) and pagination. Set `exclude_superseded=true` to list current memories only.

**Write tool:** no. **Extra:** none.

```json
{"name": "list_memories", "arguments": {"category": "facts", "limit": 10, "metadata_eq": {"job_id": "J-1"}}}
```

## `read_article`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `slug` | string | yes | — |
| `namespace` | string | yes | — |

Read one PINAKES wiki article by its slug. A corpus is a namespace; each article is one memory in it keyed by slug. `namespace` is required because a slug is unique only inside one corpus. Returns `{found: false}` when the corpus holds no such article; a namespace outside the caller's scope is refused, and a transport with no authenticated principal (stdio) cannot name one, so it cannot call this tool.

**Write tool:** no. **Extra:** none.

```json
{"name": "read_article", "arguments": {"slug": "guides/onboarding", "namespace": "handbook"}}
```

## `list_articles`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `namespace` | string | no | — |
| `limit` | integer | no | 20 |
| `offset` | integer | no | 0 |
| `source_type` | string | no | — |

List the pages of one PINAKES corpus. A corpus is a namespace; each page is one memory in it keyed by slug. The namespace is fenced to the caller's scope (a non-root principal may name only its own, a transport with no principal may name none). When none is named, a root caller uses the connector default and every other caller reads its own namespace; a transport with no principal reads no corpus. `source_type` narrows the read to pages compiled from one kind of source. Each article's summary is returned inside the untrusted-data frame.

**Write tool:** no. **Extra:** none.

```json
{"name": "list_articles", "arguments": {"namespace": "handbook", "limit": 20}}
```

## `search_articles`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `query` | string | yes | — |
| `namespace` | string | no | — |
| `limit` | integer | no | 10 |
| `mode` | string (`'semantic', 'lexical'`) | no | `semantic` |

Vector + full-text search over one corpus, never across corpora. `mode` maps onto the REST search contract: `semantic` embeds the query and falls back to full text when the embedder is unavailable, `lexical` runs full text only. Any other value is refused. The page predicate is sent with the request, so only page memories in the resolved corpus are returned and non-page memories cannot occupy the result window. Each article's summary is returned inside the untrusted-data frame.

**Write tool:** no. **Extra:** none.

```json
{"name": "search_articles", "arguments": {"namespace": "handbook", "query": "access request"}}
```

## `get_concept`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `slug` | string | yes | — |
| `namespace` | string | no | — |
| `cursor` | string | no | — |
| `edge_types` | array[string] | no | — |

Read one PINAKES page and its outbound neighbours (`links_to` by default; `edge_types` may add `cites`/`supersedes`/`part_of`). Neighbours are derived from the page's own outbound edges, so editing one page never drifts a neighbour's graph. The triples are read in bounded windows until the confirmed neighbours are collected or the graph is exhausted, and each reported neighbour is confirmed to be a page in the resolved corpus, so a dangling edge or an edge to a deleted page is not reported and cannot hide a valid neighbour. `truncated` is true when the read stopped at a cap or the limit; `next_cursor` is an opaque continuation that resumes at the first unreturned neighbour, so nothing omitted by the read is lost. Returns `{found: false}` when the resolved corpus holds no such page.

**Write tool:** no. **Extra:** none.

```json
{"name": "get_concept", "arguments": {"slug": "guides/onboarding", "namespace": "handbook"}}
```

## `trace_lineage`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `slug` | string | yes | — |
| `namespace` | string | no | — |
| `limit` | integer | no | 50 |
| `cursor` | string | no | — |
| `edge_types` | array[string] | no | — |

List the pages that link *to* a page (backlinks). Backlinks are a query over page-edge triples (`links_to` by default, `edge_types` may add typed edges), not stored state. The target page must exist inside the resolved corpus first. The triples are read in bounded windows until `limit` confirmed backlinks are collected or the graph is exhausted, and each reported source is confirmed to be a page in that corpus, so a dangling backlink is not reported and cannot hide a valid one. `truncated` is true when the read stopped at a cap or the limit; `next_cursor` is an opaque continuation that resumes at the first unreturned backlink, so a window holding more confirmed backlinks than `limit` does not drop the rest.

**Write tool:** no. **Extra:** none.

```json
{"name": "trace_lineage", "arguments": {"slug": "guides/onboarding", "namespace": "handbook"}}
```

## `list_sources`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `namespace` | string | no | — |
| `source_type` | string | no | — |
| `limit` | integer | no | 50 |
| `offset` | integer | no | 0 |
| `cursor` | string | no | — |

List the raw sources one corpus was compiled from, reduced to one entry per source with the pages it produced. The page rows are read in bounded windows and reduced before pagination, so `offset` skips distinct sources into the current window: a source whose pages span several windows is listed once with every page it produced. A single call reads at most one scan cap, so a larger corpus is crawled with the opaque `next_offset` cursor (pass it back as `cursor`); the cursor records where the read stopped, so sources past the first scan window are still reachable. `total` is reported only when the crawl reaches the end of the corpus; until then `truncated` is set. Each returned source reference is framed like a title.

**Write tool:** no. **Extra:** none.

```json
{"name": "list_sources", "arguments": {"namespace": "handbook", "source_type": "pdf"}}
```

## `answer_question`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `question` | string | yes | — |
| `namespace` | string | no | — |
| `limit` | integer | no | 4 |
| `mode` | string (`'semantic', 'lexical'`) | no | — |

Answer a question over one corpus, citing only the pages the call actually read. `mode` maps onto the REST search contract exactly as it does on `search_articles` (`semantic` or `lexical`; any other value is refused), and the page predicate is sent with the request so non-page memories cannot hide pages that cover the question. Each citation carries the page's slug, namespace and a bounded summary inside the untrusted-data frame; `confidence` is the share of question terms the returned citations expose, so a candidate the citation limit dropped, or a term that only appears in the clipped part of a body, does not count as grounding. Returns `{found: false}` when no page in the corpus covers the question instead of inventing an answer.

**Write tool:** no. **Extra:** none.

```json
{"name": "answer_question", "arguments": {"namespace": "handbook", "question": "how are access requests approved"}}
```

## `read_records`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `namespace` | string | no | — |
| `budget` | integer | no | 2000 |
| `tier` | integer | no | — |
| `state` | string (`'compiled', 'verified', 'published'`) | no | — |
| `limit` | integer | no | 200 |

Read compiled records in one PINAKES corpus under a caller-supplied token budget. Tier 0 is the index (titles and ids), tier 1 adds the one-line summaries, and tier 2 returns the full cited records — body, claims with their source memory ids, and provenance. The response states the tier served, the tokens used against the budget, and the items cut; token counting is deterministic and engine-neutral, so the same rows and the same budget always produce the same result on every engine. The namespace is fenced to the caller's scope exactly as the other wiki verbs fence it; `truncated` is true when the record window stopped before the corpus. `found` is true when the resolved corpus holds a servable record — served as items or named in the cut list — so a corpus whose every servable record was cut is reported found with its cuts named, not as an empty corpus. Returns `{found: false}` when the resolved corpus holds no servable record.

**Write tool:** no. **Extra:** none.

```json
{"name": "read_records", "arguments": {"namespace": "handbook", "budget": 4000}}
```

## `export_agent_pack`

| Parameter | Type | Required | Default |
|---|---|---|---|
| `namespace` | string | no | — |
| `tier` | integer | no | — |
| `state` | string | no | — |
| `limit` | integer | no | — |

Export one PINAKES corpus. Entries are returned inline up to 1,000,000 bytes; larger packs return the manifest and measured size with CLI/REST guidance.

**Write tool:** no. **Extra:** none.

```json
{"name": "export_agent_pack", "arguments": {"namespace": "handbook", "tier": 2}}
```

## `compile_records`

| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_ids` | array[string] | yes | — |
| `namespace` | string | no | — |

Compile raw memories into cited PINAKES records with the model the operator configured (see [PINAKES compile](PINAKES.md#compiling-raw-memories-with-a-model)). Root only. Refused unless `MNEMOS_PINAKES_COMPILE_ENABLED` is on and a model endpoint is configured. At most 50 ids per call. Records land as `compiled`, never published.

**Write tool:** yes. **Extra:** none.

```json
{"name": "compile_records", "arguments": {"memory_ids": ["mem_1", "mem_2"], "namespace": "handbook"}}
```

## `import_agent_pack`

| Parameter | Type | Required | Default |
|---|---|---|---|
| `manifest` | object | yes | — |
| `entries` | array[object] | yes | — |
| `namespace` | string | no | — |

Import an agent pack after verifying its manifest and entry contents. The namespace is fenced to the caller's scope.

**Write tool:** yes. **Extra:** none.

```json
{"name": "import_agent_pack", "arguments": {"manifest": {}, "entries": []}}
```

## `get_source_trust`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `slug` | string | yes | — |
| `namespace` | string | no | — |

Report the source trust tier recorded for one PINAKES page and whether it may publish. The answer is a decision about the page's *source*, not its content: the tier, the reviewer provenance behind it (if any), and the stable reason code the publish gate would return. A tier claim carried in page text never counts. Returns `{found: false}` when the page is not in the corpus.

**Write tool:** no. **Extra:** none.

```json
{"name": "get_source_trust", "arguments": {"namespace": "handbook", "slug": "guides/onboarding"}}
```

## `attribute_source`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `slug` | string | yes | — |
| `tier` | string (`'external', 'imported', 'internal', 'curated'`) | yes | — |
| `namespace` | string | no | — |
| `source` | string | no | — |
| `source_type` | string | no | — |

Plan a source trust-tier attribution for one PINAKES page. The tier is validated the same way the compiler path validates it: a page's first trusted tier must be an identified reviewer's attestation, and a raise moves one tier at a time. Returns `recorded: false` with a stable reason code on refusal; an accepted plan returns `persisted: false`, because the verb reports a decision and the write is the review lifecycle's.

**Write tool:** no. **Extra:** none.

```json
{"name": "attribute_source", "arguments": {"namespace": "handbook", "slug": "guides/onboarding", "tier": "imported"}}
```

## `get_stats`
| Parameter | Type | Required | Default |
|---|---|---|---|
| *(none)* | — | — | — |
Get MNEMOS system stats: total memories, breakdown by category, compression.

**Write tool:** no. **Extra:** none.

```json
{"name": "get_stats", "arguments": {}}
```

## `bulk_create_memories`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memories` | array[object] | yes | — |
Create multiple memories in a single call.

**Write tool:** yes. **Extra:** none.

```json
{"name": "bulk_create_memories", "arguments": {"memories": [{"content": "note A"}, {"content": "note B", "category": "tasks"}]}}
```

### Knowledge graph tools

## `kg_create_triple`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `subject` | string | yes | — |
| `predicate` | string | yes | — |
| `object` | string | yes | — |
| `subject_type` | string | no | — |
| `object_type` | string | no | — |
| `valid_from` | string | no | — |
| `valid_until` | string | no | — |
| `memory_id` | string | no | — |
| `confidence` | number | no | 1.0 |
Add a knowledge graph triple (subject -> predicate -> object).

**Write tool:** yes. **Extra:** none.

```json
{"name": "kg_create_triple", "arguments": {"subject": "Alice", "predicate": "works_at", "object": "NCZ"}}
```

## `kg_search`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `subject` | string | no | — |
| `predicate` | string | no | — |
| `object` | string | no | — |
| `subject_type` | string | no | — |
| `object_type` | string | no | — |
| `limit` | integer | no | 50 |
Search knowledge graph triples.

**Write tool:** no. **Extra:** none.

```json
{"name": "kg_search", "arguments": {"subject": "Alice"}}
```

## `kg_timeline`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `subject` | string | yes | — |
| `limit` | integer | no | 100 |
Get the chronological history of an entity.

**Write tool:** no. **Extra:** none.

```json
{"name": "kg_timeline", "arguments": {"subject": "Alice"}}
```

## `update_triple`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `triple_id` | string | yes | — |
| `subject` | string | no | — |
| `predicate` | string | no | — |
| `object` | string | no | — |
| `subject_type` | string | no | — |
| `object_type` | string | no | — |
| `valid_until` | string | no | — |
| `confidence` | number | no | — |
Partially update a KG triple by ID. Supply only the fields to change.

**Write tool:** yes. **Extra:** none.

```json
{"name": "update_triple", "arguments": {"triple_id": "t_1", "confidence": 0.9}}
```

## `delete_triple`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `triple_id` | string | yes | — |
Delete a KG triple by ID.

**Write tool:** yes. **Extra:** none.

```json
{"name": "delete_triple", "arguments": {"triple_id": "t_1"}}
```

### Versioning (DAG) tools

## `log_memory`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
| `branch` | string | no | — |
| `limit` | integer | no | — |
Walk commit DAG from branch HEAD to root.

**Write tool:** yes. **Extra:** none.

```json
{"name": "log_memory", "arguments": {"memory_id": "mem_123", "branch": "main"}}
```

## `branch_memory`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
| `name` | string | yes | — |
| `from_commit` | string | no | — |
Create new branch from HEAD or specific commit. `from_commit` is optional in
the handler signature (`from_commit: str | None = None`): omitted, the new
branch is cut from the memory's `main` HEAD. The declared registry schema
lists it as a plain `string`, while the served schema (`tool_input_schema()`)
widens it to `string | null`: both omitting the key and sending `null`
explicitly mean “no value”.

**Write tool:** yes. **Extra:** none.

```json
{"name": "branch_memory", "arguments": {"memory_id": "mem_123", "name": "audit"}}
```

## `diff_memory_commits`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
| `commit_a` | string | yes | — |
| `commit_b` | string | yes | — |
Generate unified diff between two commits.

**Write tool:** no (read-only; reads two commit rows and diffs them in process). **Extra:** none.

```json
{"name": "diff_memory_commits", "arguments": {"memory_id": "mem_123", "commit_a": "abc1234", "commit_b": "def5678"}}
```

## `checkout_memory`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
| `commit_hash` | string | yes | — |
Fetch commit content and metadata by hash.

**Write tool:** yes. **Extra:** none.

```json
{"name": "checkout_memory", "arguments": {"memory_id": "mem_123", "commit_hash": "abc1234"}}
```

Each successful read is recorded in the caller's journal under the `memory.checkout` topic, with the version read, the head version at that moment and a `stale` flag. `get_memory_version` and the matching REST routes are recorded the same way. List the entries with `GET /journal?topic=memory.checkout`.

## `list_memory_versions`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
| `branch` | string | no | — |
List version snapshots for a memory on a branch (oldest first). `branch`
defaults to `"main"` in the handler signature; the input schema declares no
default, so the Default column stays empty.

**Write tool:** no. **Extra:** none.

```json
{"name": "list_memory_versions", "arguments": {"memory_id": "mem_123"}}
```

## `get_memory_version`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
| `version_num` | integer | yes | — |
| `branch` | string | no | — |
Fetch one version snapshot by version number. As on `list_memory_versions`,
`branch` defaults to `"main"` in the handler signature; the input schema
declares no default.

**Write tool:** no. **Extra:** none.

```json
{"name": "get_memory_version", "arguments": {"memory_id": "mem_123", "version_num": 2}}
```

## `verify_memory_lineage`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `memory_id` | string | yes | — |
| `entries` | boolean | no | False |
Verify the lineage of one memory end to end: audit chain signatures and links, Merkle inclusion in sealed windows, signed origin, and version contiguity. Read-only; returns a structured report with `verified`, `failures` and `warnings` (the same report as `GET /v1/audit/lineage`, see [AUDIT_CHAIN.md](AUDIT_CHAIN.md)). `entries: true` also lists every chain entry. Needs the audit chain to be on.

**Write tool:** no. **Extra:** none.

```json
{"name": "verify_memory_lineage", "arguments": {"memory_id": "mem_123"}}
```

### Model tools

## `recommend_model`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `task_type` | string | yes | — |
| `cost_budget` | number | no | — |
| `quality_floor` | number | no | — |
Query model optimizer for cost-aware recommendation. The handler signature
carries the budget defaults the input schema does not: `cost_budget=10.0`
(max $/MTok) and `quality_floor=0.7` (minimum quality score).

**Write tool:** no. **Extra:** none.

```json
{"name": "recommend_model", "arguments": {"task_type": "code_generation", "cost_budget": 2.0}}
```

## `pantheon_list_models`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `filter_capabilities` | array[string] | no | — |
| `filter_tier` | string | no | — |
| `max_cost` | number | no | — |
List PANTHEON models with extended capability, tier, cost, and health metadata.

**Write tool:** no. **Extra:** `pantheon`.

```json
{"name": "pantheon_list_models", "arguments": {"filter_tier": "budget"}}
```

## `pantheon_route_explain`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `messages` | array[object] | yes | — |
| `model_or_alias` | string | yes | — |
Explain how PANTHEON resolves a model name or alias for supplied messages.

**Write tool:** no. **Extra:** `pantheon`.

```json
{"name": "pantheon_route_explain", "arguments": {"messages": [{"role": "user", "content": "hi"}], "model_or_alias": "auto:reasoning"}}
```

### Consultation tools

## `graeae_consult`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `prompt` | string | yes | — |
| `category` | string | no | — |
| `muses` | array[string] | no | — |
| `mode` | string | no | — |
Consult GRAEAE multi-provider consensus engine. Submits a reasoning consultation to the GRAEAE engine in-process (same as the `/v1/consultations` HTTP route) and returns a synthesis with per-muse outputs. Supports all consultation modes: auto, single, debate, majority, all, local, external. When `muses` is specified, only those providers are queried.

**Write tool:** yes. **Extra:** `graeae`.

```json
{"name": "graeae_consult", "arguments": {"prompt": "Choose the schema for v2", "category": "architecture_design"}}
```

## `graeae_get_consultation`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `consultation_id` | string | yes | — |
| `section` | string (`'all', 'source', 'quorum', 'synthesis', 'muses'`) | no | — |
| `page` | integer | no | — |
| `page_size` | integer | no | — |
Recall a past GRAEAE consultation verbatim, classified into source / quorum / synthesis / muses and paged, so a prior `graeae_consult` response that was truncated can be retrieved in full. One record per page; read `total_pages` and walk the pages of the section you need (synthesis is usually the one truncated). Owner-scoped: you only see your own consultations.

**Write tool:** no. **Extra:** `graeae`.

```json
{"name": "graeae_get_consultation", "arguments": {"consultation_id": "c_123", "section": "synthesis"}}
```

### Deletion log tools

## `list_deletions`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `from_ts` | string | yes | — |
| `to_ts` | string | yes | — |
| `owner_id` | string | no | — |
| `page` | integer | no | 1 |
List GDPR deletion-log audit rows. Requires a root token (`role == "root"`); non-root callers are rejected. `owner_id` is optional in the handler signature (`owner_id: str | None = None`): omitted, no owner filter is applied. The declared registry schema lists it
as a plain `string`, while the served schema (`tool_input_schema()`) widens
it to `string | null`: both omitting the key and sending `null` explicitly
mean “no value”.

**Write tool:** no. **Extra:** none.

```json
{"name": "list_deletions", "arguments": {"from_ts": "2026-11-01T00:00:00Z", "to_ts": "2026-12-01T00:00:00Z"}}
```

### Source intake tools

## `intake_list_sources`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `namespace` | ['string', 'null'] | no | — |
| `limit` | integer | no | — |
List registered intake sources in the caller's namespace.

**Write tool:** no. **Extra:** none.

```json
{"name": "intake_list_sources", "arguments": {"limit": 20}}
```

## `intake_get_source`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `source_id` | string | yes | — |
Get one registered intake source and its pull state.

**Write tool:** no. **Extra:** none.

```json
{"name": "intake_get_source", "arguments": {"source_id": "docs-feed"}}
```

## `intake_pull_source`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `source_id` | string | yes | — |
Pull a registered source now. Refused while the intake kill switch is off.

**Write tool:** yes. **Extra:** none.

```json
{"name": "intake_pull_source", "arguments": {"source_id": "docs-feed"}}
```

## `intake_register_source`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `source_id` | string | yes | — |
| `connector` | string | yes | — |
| `config` | object | yes | — |
| `namespace` | ['string', 'null'] | no | — |
Register a source for a connector. The local directory connector requires a root principal.

**Write tool:** yes. **Extra:** none.

```json
{"name": "intake_register_source", "arguments": {"source_id": "docs-feed", "connector": "single_url", "config": {"url": "https://example.test/doc.md"}}}
```

## `intake_unregister_source`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `source_id` | string | yes | — |
Unregister a source. Memories already written stay.

**Write tool:** yes. **Extra:** none.

```json
{"name": "intake_unregister_source", "arguments": {"source_id": "docs-feed"}}
```

### Observability (KRONOS) tools

## `kronos_anomalies`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `namespace` | string | yes | — |
Detect recall-pattern anomalies for a namespace.

**Write tool:** no. **Extra:** `kronos`.

```json
{"name": "kronos_anomalies", "arguments": {"namespace": "default"}}
```

## `kronos_forecast`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `namespace` | string | yes | — |
| `hours_ahead` | integer | no | 24 |
Forecast recall load for a namespace. `hours_ahead` is bounded to 1..720
(`MCP_KRONOS_HOURS_AHEAD_MAX = 24 * 30`) and defaults to 24 in both the
handler signature and the input schema.

**Write tool:** no. **Extra:** `kronos`.

```json
{"name": "kronos_forecast", "arguments": {"namespace": "default", "hours_ahead": 48}}
```

<!-- END GENERATED TOOLS -->

## Regenerating this document

The parameter tables are rendered from the live `TOOL_REGISTRY` by
`scripts/gen_mcp_tools_doc.py`:

```bash
python3 scripts/gen_mcp_tools_doc.py --check   # fail if docs/MCP_TOOLS.md lists the wrong tool names
python3 scripts/gen_mcp_tools_doc.py           # rewrite the generated sections
```

`tests/test_mcp_tools_doc.py` runs the same comparison and fails if any
registered tool is missing from this page, or if this page names a tool
that is not registered.
