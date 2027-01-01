# MNEMOS Connectors — experimental

> **Status: experimental.** This subsystem is published for power users and
> developers who want MNEMOS as a memory layer behind their existing agent
> tooling (Claude Desktop, Claude Code, ChatGPT Pro Developer Mode, Cursor,
> Codex CLI). Defaults are off; configuration is opt-in; surface area is
> intentionally narrow. APIs may change between minor releases without a
> deprecation cycle until the surface is promoted to `stable` in a later
> release. The `mnemos.mcp` package keeps stdio and HTTP registry parity, but
> broad remote connector packaging remains experimental.

To connect a client to a MNEMOS server over the internet, start with
[Connect an AI client](../CONNECT_AN_AI_CLIENT.md). The per-client pages below
cover local and remote configuration in detail.

For surfaces without native MCP support, the `mnemos-bridge-*` adapter
packages provide structured Python integration. The connector docs in this directory
provide the configuration snippets; the bridge packages provide the runtime
glue.

## Audience

MNEMOS is a power-user / developer memory operating system. The connector
work makes its existing MCP surface usable from agent surfaces beyond
Claude Code (the original deployment target). It does not target
non-technical end users — that's a different problem space.

If you fit this profile, the connectors are for you:

- You run MNEMOS yourself (homelab, dev box, NAS, cloud VM, or a fleet
  alongside the rest of your infra).
- You use multiple coding agents day-to-day (Claude, ChatGPT Pro,
  Cursor, Codex) and want them to share memory.
- You're comfortable with concepts like reverse tunnels, bearer auth,
  TLS termination, and editing config files.

If you're looking for a one-click consumer memory app: that's not what
MNEMOS is. We recommend [MemPalace](https://github.com/mempalace/mempalace)
for the local-first single-user Claude-Desktop experience; MNEMOS is
deliberately scaled differently. The two compose via the
[KNOSSOS bridge](../KNOSSOS.md) when you want both.

## Signed agent credentials

MNEMOS can optionally authenticate MCP and REST requests with enrolled
Ed25519 agent identities. The feature is off by default and must be enabled
with `MNEMOS_AGENT_IDENTITY_ENABLED=true` in both the server and stdio bridge
process environments. The bridge checks the setting before signing, and the
server checks it before verifying. The stdio bridge signs each REST leg when
`MNEMOS_AGENT_ID` and `MNEMOS_AGENT_KEY_FILE` are
set; protect the key file so only its owner can read it. HTTP/SSE accepts
the same `Authorization: Agent` protocol from a signing client. Each
identity is enrolled and managed by a bearer-authenticated root through the
admin API, and its scopes can only narrow the enrolled principal's rights.

The shipped signing support applies to the local stdio bridge. The ChatGPT
connector and other clients that do not implement request signing continue
to use their documented OAuth or bearer authentication. See the [operator
setup](../INSTALL.md#optional-signed-agent-identities) and the
[Codex CLI notes](./codex-cli.md#signed-agent-stdio) for configuration.

## Canonical MCP tool surface

Every connector below talks to the same MCP tool registry. Use
these EXACT names when building per-tool allow/deny lists in the
host agent's config (Cline ``autoApprove``, ChatGPT custom
connector permissions, etc.) — partial matches don't fire.

Source of truth: ``mnemos/mcp/tools/{memory,pinakes,kg,dag,models,graeae,deletions,intake,kronos}.py``,
or the ordered list at ``_TOOL_ORDER`` in ``mnemos/mcp/tools/__init__.py``.

**48 tools total; some are capability-filtered.** The registry constant
``_TOOL_ORDER`` in ``mnemos/mcp/tools/__init__.py`` is the count every
other doc (SPECIFICATION.md, KNOSSOS.md) is pinned to, and the
extra-gated tools live in it too. ``pantheon_list_models``,
``pantheon_route_explain``, ``graeae_consult``, and
``graeae_get_consultation`` require the ``pantheon``/``graeae`` extras;
``kronos_anomalies`` and ``kronos_forecast`` require the ``kronos`` extra.
Any of the 6 not installed on a given deployment is removed from the
registry at startup, so two correctly-configured instances on the same
version can legitimately expose 42–48 tools.

Tools marked **write** below are the ``_WRITE_TOOLS`` set in
``mnemos/mcp/tools/__init__.py``; everything else in the registry is read.

**Read tools (safe to auto-approve on any key) — 30:**

| Tool                       | Surface   | Purpose                                  |
|----------------------------|-----------|--------------------------------------------|
| ``search_memories``        | memory    | Full-text + vector search                |
| ``list_memories``          | memory    | Paginated list, optionally scoped        |
| ``get_memory``             | memory    | Fetch by id                              |
| ``list_articles``          | pinakes   | Pages of one corpus, paged               |
| ``search_articles``        | pinakes   | Vector + FTS search inside one corpus    |
| ``get_concept``            | pinakes   | Page plus its outbound neighbours        |
| ``trace_lineage``          | pinakes   | Pages that link to a page (backlinks)    |
| ``list_sources``           | pinakes   | Raw sources one corpus was built from    |
| ``answer_question``        | pinakes   | Cited answer over one corpus             |
| ``read_article``           | pinakes   | One page's body by slug                  |
| ``read_records``           | pinakes   | Read compiled records under a token budget |
| ``export_agent_pack``      | pinakes   | Export an agent pack                     |
| ``get_source_trust``       | pinakes   | Source tier + publish decision for a page|
| ``attribute_source``       | pinakes   | Plan a source-tier attribution (reviewer)|
| ``get_stats``              | memory    | Operator stats (counts, namespaces)      |
| ``kg_search``              | kg        | Subject/predicate/object KG search       |
| ``kg_timeline``            | kg        | Temporal KG query                        |
| ``diff_memory_commits``    | dag       | Diff between two commits                 |
| ``list_memory_versions``   | dag       | List version snapshots on a branch       |
| ``get_memory_version``     | dag       | Fetch one version snapshot by number     |
| ``verify_memory_lineage``  | dag       | Verify one memory's lineage (read-only)  |
| ``recommend_model``        | models    | Provider/model catalog query             |
| ``list_deletions``         | deletions | List pending deletion requests           |
| ``intake_list_sources``    | intake    | List source-intake sources               |
| ``intake_get_source``      | intake    | Read one intake source                   |
| ``pantheon_list_models``   | pantheon  | List models — needs the `pantheon` extra |
| ``pantheon_route_explain`` | pantheon  | Explain routing — needs the `pantheon` extra |
| ``graeae_get_consultation``| graeae    | Fetch a prior consultation — needs the `graeae` extra |
| ``kronos_anomalies``       | kronos    | Recall-pattern anomaly detection — needs the `kronos` extra |
| ``kronos_forecast``        | kronos    | Recall-load forecast — needs the `kronos` extra |

**Write tools (require approval; see per-connector guidance) — 18 (plus opt-in ``hive_job_create``):**

| Tool                    | Surface  | Action / guard                           |
|-------------------------|----------|------------------------------------------|
| ``create_memory``       | memory   | INSERT new row                           |
| ``update_memory``       | memory   | UPDATE existing row by id                |
| ``supersede_memory``    | memory   | Mark one memory superseded by another    |
| ``unsupersede_memory``  | memory   | Clear supersession on a memory           |
| ``delete_memory``       | memory   | DELETE existing row by id (DAG tombstone)|
| ``bulk_create_memories``| memory   | INSERT N new rows                        |
| ``kg_create_triple``    | kg       | INSERT new KG triple                     |
| ``update_triple``       | kg       | UPDATE existing KG triple. **No ``kg_`` prefix in MCP registry.** |
| ``delete_triple``       | kg       | DELETE existing KG triple. **No ``kg_`` prefix in MCP registry.** |
| ``branch_memory``       | dag      | INSERT new branch on a memory's DAG      |
| ``checkout_memory``     | dag      | Fetch commit by hash (GET; records a `memory.checkout` journal entry; classified in `_WRITE_TOOLS`) |
| ``log_memory``          | dag      | Walk commit DAG from branch HEAD (GET; classified in `_WRITE_TOOLS`) |
| ``graeae_consult``      | graeae   | Run a consultation — needs the `graeae` extra |
| ``compile_records``     | pinakes  | Compile memories into cited records (root) |
| ``import_agent_pack``   | pinakes  | Import an agent pack                     |
| ``intake_register_source``   | intake | Register a source                     |
| ``intake_unregister_source`` | intake | Unregister a source                   |
| ``intake_pull_source``  | intake   | Pull a source                            |

The ``kg_``-prefix asymmetry on ``update_triple`` / ``delete_triple``
vs the rest of the KG tools is a registry quirk — autoApprove /
deny-list configs match exact names, so listing ``kg_delete_triple``
does NOTHING while leaving ``delete_triple`` available.

``branch_memory`` creates a branch row; ``checkout_memory`` and ``log_memory``
read commit/log endpoints via GET (``checkout_memory`` also records a journal
entry) and are both listed in ``_WRITE_TOOLS``, whereas ``diff_memory_commits``
is read-only despite the "DAG" naming.

**Optional Hive job tools (off by default).** A deployment that also
runs a GRAEAE Hive bus can serve three job tools from
``mnemos/mcp/tools/hive.py``. They are not part of ``_TOOL_ORDER`` and
are listed only when ``MNEMOS_MCP_HIVE_TOOLS=1`` and ``MNEMOS_HIVE_URL``
are set. They use the same MCP authentication (bearer or OAuth) as every
other tool.

| Tool                | Kind  | Purpose                                              |
|---------------------|-------|------------------------------------------------------|
| ``hive_job_list``   | read  | List jobs; filter by status, project or repo         |
| ``hive_job_get``    | read  | Read one job by its full id (prefixes are refused)   |
| ``hive_job_create`` | write | Submit a job; root role only                         |

Submission limits, enforced by the server: the repo must be on
``MNEMOS_MCP_HIVE_REPOS`` (``*`` allows any repo; empty disables submission), the kind on
``MNEMOS_MCP_HIVE_KINDS`` (default ``build:zeroclaw,build:codex``),
``head_branch`` and ``base_branch`` are required, a host pin needs a
``pin_reason``, priority is capped at ``MNEMOS_MCP_HIVE_MAX_PRIORITY``
(default 50), and the description is capped at 64 KB. The server appends
the job rules (MNEMOS_MCP_HIVE_BRIEF_RULES overrides the default text)
and the submitting principal to the description,
and submits as one registered ``mnemos`` agent. ``MNEMOS_HIVE_TOKEN`` is
sent as ``X-Hive-Token`` when the bus requires a shared secret.

The MCP server may add tools across releases; for the live count
run ``python3 -c 'from mnemos.mcp.tools import TOOL_REGISTRY;
print(len(TOOL_REGISTRY))'`` in the deployed environment, or
inspect each agent's MCP-server panel after registration.

**Important: the ``mnemos_`` UI prefix some agents add (e.g.,
Cursor's tool drawer shows ``mnemos_search_memories``) is
display-only.** The autoApprove / deny-list configs all match
EXACT registry names — strip the prefix when configuring.

Full per-tool parameter reference: [docs/MCP_TOOLS.md](../MCP_TOOLS.md).

## Surfaces supported

| Agent surface | Transport | Status | Notes |
|---|---|---|---|
| **Coding agents** |  |  |  |
| Claude Code | stdio MCP | ✅ stable | The original target; works out of the box |
| Cursor | stdio MCP or HTTP/SSE | ✅ stable | Cursor's MCP support is mature |
| Codex CLI (OpenAI) | stdio MCP or HTTP/SSE | 🧪 experimental | Codex 0.125.0+ has MCP; we test against 0.126.0-alpha.1 |
| Cline (formerly Claude Dev) | stdio MCP or HTTP/SSE | 🧪 experimental | VS Code extension, autonomous-edit loop. Cline v3.x |
| Continue.dev | stdio MCP or HTTP/SSE | 🧪 experimental | Continue v0.9+ has MCP support |
| Aider | HTTPS REST | 🧪 experimental | REST-direct workflow; no native MCP client config here |
| [Zed](./zed.md) | HTTP/SSE MCP | 🧪 experimental | Native MCP via `mcp_servers` in Zed `0.169+` |
| [GitHub Copilot Chat](./copilot-chat.md) | HTTP/SSE via VS Code participant API | 🧪 experimental | Partial MCP shape; richer OpenAI-compatible bridge path planned |
| **Generalist chat** |  |  |  |
| ChatGPT Pro Developer Mode (web) | HTTP/SSE | 🧪 experimental | Requires the Pro / Team / Enterprise / Edu tier with Developer Mode enabled, plus a public HTTPS URL pointing at your MNEMOS |
| ChatGPT Custom GPT (Actions) | HTTPS REST | 🧪 experimental | Plus and above. OpenAPI spec via `mnemos dump-openapi --target gpt-actions`; Bearer auth; sync request/response (no streaming). [Connector guide](./openai-custom-gpt.md). |
| Claude Desktop | stdio MCP or HTTP/SSE | ✅ stable (stdio) / 🧪 experimental (HTTP) | Stdio for local; HTTP/SSE if you want the same MNEMOS to back multiple machines |
| **Local runners** |  |  |  |
| [Ollama](./ollama.md) | OpenAI-compatible tool-call | 🧪 experimental | Uses `mnemos-bridge-openai` adapter; no native MCP |
| [LM Studio](./lm-studio.md) | OpenAI-compatible tool-call | 🧪 experimental | Local server on `http://localhost:1234/v1`; no native MCP |
| [vLLM](./vllm.md) | OpenAI-compatible tool-call | 🧪 experimental | Requires `--enable-auto-tool-choice` and a per-model parser |
| OpenWebUI | HTTPS REST / OpenAI-compatible tools | 🧪 experimental | REST/OpenAI-compatible tool-call and Functions setup; no MCP |
| **Frameworks** |  |  |  |
| [LangChain](./langchain.md) | MCP adapter over HTTP/SSE | 🧪 experimental | `langchain-mcp-adapters` loads MNEMOS tools into agents |
| [LlamaIndex](./llamaindex.md) | MCP adapter over HTTP/SSE | 🧪 experimental | `llama-index-tools-mcp` exposes MNEMOS tools to LlamaIndex workflows |

## Available connectors

### Coding agents

- [Claude Code](./claude-code.md) — `~/.claude.json` local stdio MCP pointing
  at the REST API on `:5002` (no SSH required), plus remote HTTP/SSE notes.
- [Cursor](./cursor.md) — `~/.cursor/mcp.json` setup and restart guidance.
- [Codex CLI](./codex-cli.md) — `codex mcp add mnemos` plus
  `~/.codex/config.toml` for Codex `0.125.0+` (LAN stdio); OAuth 2.1 remote
  gateway setup for Codex off-LAN, requires Developer Mode.
- [Cline](./cline.md) — VS Code Cline MCP settings with read-only
  auto-approve guidance.
- [Continue.dev](./continue.md) — `~/.continue/config.json` MCP server setup.
- [Aider](./aider.md) — REST-direct workflow for Aider, which has no native
  MCP client config here.
- [Zed](./zed.md) — native MCP via `mcp_servers` in `settings.json`.
- [GitHub Copilot Chat](./copilot-chat.md) — VS Code participant API path
  with known partial-MCP limitations.

### Generalist chat

- [ChatGPT Pro Developer Mode](./chatgpt-pro-developer-mode.md) — HTTP/SSE
  custom connector setup through a public HTTPS URL.
- [OpenAI Custom GPT (Actions)](./openai-custom-gpt.md) — OpenAPI Actions
  setup for sync REST-over-HTTPS.
- [Claude Desktop](./claude-desktop.md) — Desktop config paths for macOS,
  Windows, and Linux with stdio MCP JSON.

### Local runners

- [Ollama](./ollama.md) — OpenAI-compatible tool-call path through the
  `mnemos-bridge-openai` adapter.
- [LM Studio](./lm-studio.md) — local OpenAI-compatible server at
  `http://localhost:1234/v1`.
- [vLLM](./vllm.md) — `--enable-auto-tool-choice` with per-model parser
  configuration.
- [OpenWebUI](./openwebui.md) — REST/OpenAI-compatible tool-call and
  Functions setup; no MCP.

### Frameworks

- [LangChain](./langchain.md) — `langchain-mcp-adapters`
  `MultiServerMCPClient` to MNEMOS SSE.
- [LlamaIndex](./llamaindex.md) — `llama-index-tools-mcp` `McpToolSpec` to
  MNEMOS SSE.

## Quick start

### If you already have MNEMOS running locally and just want stdio MCP

For Claude Code, Claude Desktop, Cursor, or Codex CLI on the same
machine as MNEMOS — no tunnel needed, the agent spawns MNEMOS's MCP
server as a child process. See the per-surface guides:

- [Claude Code](./claude-code.md)
- [Claude Desktop](./claude-desktop.md)
- [Cursor](./cursor.md)
- [Codex CLI](./codex-cli.md)
- [Continue.dev](./continue.md)
- [Cline (VS Code)](./cline.md)

### If you want ChatGPT to talk to your MNEMOS

Two distinct paths depending on the user's tier and what they need:

- **MCP / SSE — ChatGPT Pro Developer Mode (Pro / Team / Enterprise / Edu).**
  Streaming MCP transport, full tool registry, Bearer auth on the
  SSE handshake. ChatGPT's web app needs a public HTTPS URL — it
  can't spawn local processes. You expose MNEMOS's MCP HTTP/SSE
  endpoint via a tunnel, register it as a Custom Connector,
  paste the bearer token. See:
  - [ChatGPT Pro Developer Mode](./chatgpt-pro-developer-mode.md) —
    full walkthrough including manual tunnel setup and the
    `mnemos-tunnel-setup` helper script, which drives the
    `/admin/tunnels/*` routes to open a `cloudflared` or `ngrok` tunnel
    and print connector config in one step.

- **Custom GPT (Actions) — Plus and above.** Sync REST-over-HTTPS
  consuming an OpenAPI 3.x spec. Use this when the user is on a
  tier that doesn't have Developer Mode but wants to expose MNEMOS
  as a Custom GPT tool. The new `mnemos dump-openapi --target
  gpt-actions` CLI emits an OpenAI-Actions-compatible artifact
  with descriptions truncated to OpenAI's documented limits. See:
  - [OpenAI Custom GPT (Actions)](./openai-custom-gpt.md) — full
    walkthrough from spec generation through GPT Builder upload.

### Mobile / laptop tether to a home or SOHO MNEMOS

The v4 `edge` profile runs a single-tenant SQLite-backed MNEMOS locally and
tethers to your authoritative
MNEMOS on a server via federation. Same MCP surface, offline-tolerant,
conflict resolution via the existing version DAG. Power users can also use SSH
port-forwarding or Tailscale to point a local agent at a remote MNEMOS; the MCP
server does not care which transport delivers the bytes.

## Smoke testing

Automated connector smoke coverage lives in
`tests/test_connector_smoke.py`. It launches the documented stdio MCP
subcommand for Claude Code, Claude Desktop, Cursor, Codex CLI,
Continue.dev, and Cline, plus the HTTP/SSE bridge used by ChatGPT
Pro Developer Mode. The tests use a loopback mock MNEMOS REST backend,
send MCP `tools/list`, assert the registry matches `TOOL_REGISTRY`, then call
`search_memories` with a benign query and verify the success envelope.

Run the connector smoke directly:

```bash
python -m pytest tests/test_connector_smoke.py -q
```

Run it with the normal pre-release suite:

```bash
python -m pytest tests/ -q --ignore=tests/test_live_e2e.py
lint-imports --config pyproject.toml
```

Manual stdio verification for Claude Code, Claude Desktop, Cursor,
Codex CLI, Continue.dev, and Cline:

```bash
export MNEMOS_BASE=http://localhost:5002
export MNEMOS_API_KEY=<your bearer token>
mnemos serve mcp-stdio
```

The stdio process must keep stdout reserved for JSON-RPC frames; errors
and diagnostics go to stderr. In the host agent, look for the `mnemos`
server in the MCP panel or `/mcp` output with status `connected` or
`ready`, then ask it to search MNEMOS for `smoke test`.

Manual HTTP/SSE verification for ChatGPT Pro Developer Mode:

```bash
export MNEMOS_BASE=http://localhost:5002
export MNEMOS_API_KEY=<backend bearer token>
export MNEMOS_MCP_AUTH_ENABLED=true   # bearer auth is off by default outside the server profile
export MNEMOS_MCP_TOKENS="alice:<connector bearer token>:<backend bearer token>"
mnemos serve mcp-http --host 127.0.0.1 --port 5004
```

Expected bridge checks:

```bash
curl http://localhost:5004/healthz
curl http://localhost:5004/sse
curl -H "Authorization: Bearer <connector bearer token>" http://localhost:5004/sse
```

The first command returns `ok`; the unauthenticated SSE request returns
401 with `WWW-Authenticate: Bearer realm="mnemos-mcp"`; the authenticated
SSE request opens a `text/event-stream`. In logs, look for `MNEMOS MCP
HTTP/SSE listening`, `Bearer principals configured`, and `MNEMOS backend`.

## Why we publish these as experimental

Three reasons:

1. **The remote-MCP story is new** in the broader ecosystem. ChatGPT
   Pro Developer Mode landed recently; Codex CLI's MCP shipped in
   0.125; Claude Desktop's HTTP transport is in flux. Anything we
   publish here may need changes when upstream surfaces stabilize.
2. **The audience is narrow on purpose**. We're not going to spend
   2026 building an installer-app for the consumer market — that's a
   different product with a different operations footprint. The
   connectors targeting that market (a hosted SaaS, a desktop app)
   are out of scope. See [`ROADMAP.md`](../../ROADMAP.md).
3. **We are not trying to displace MemPalace, OpenWebUI, Mem0, Letta,
   Graphiti, or Cognee**. Each of those serves a real audience well.
   MNEMOS exists for users who outgrew them or whose workload —
   multi-tenant, production-data-rate, schema-extensible, audit-and-
   rollback grade — was never their target. Connector publication is
   about making MNEMOS easy to wire into the agent surfaces that
   people in our audience already use, not about market displacement.

## The pantheon gives gifts

The subsystem names are Greek on purpose. MNEMOS (memory itself, the
mother of the Muses), GRAEAE (the three grey sisters who shared one
eye — multi-LLM consensus across providers), APOLLO and ARTEMIS
(twin deities — the two active compression engines; APOLLO does
schema-aware dense encoding for LLM-to-LLM wire use, ARTEMIS does
CPU-only extractive compression with identifier preservation), CHARON (the
ferryman between worlds — memory portability across schemas),
KNOSSOS (the palace at Crete where Linear A/B tablets first
institutionalised writing-as-memory — the MemPalace-compatible MCP
shim), MORPHEUS (the god of dreams who shapes — the dream-state
synthesiser). Each name maps to a function. The convention isn't
decoration; it's how we keep the architecture's intent legible
across releases.

In the mythology, the gods give gifts. Prometheus brought fire.
Demeter brought grain. Athena brought olive cultivation and weaving.
Each was specific, each was useful, each strengthened the mortal
world rather than diminishing the giver. KNOSSOS and CHARON sit in
that lineage:

- **KNOSSOS** is a phase-1 portal into MNEMOS's storage substrate that
  speaks MemPalace's tool vocabulary (wings, rooms, drawers,
  and KG basics today; tunnels and diaries remain deferred) byte-for-byte
  where implemented. Existing MemPalace-targeting
  agents — every Claude Code prompt, every harness — keep working
  when their owner's workload outgrows what file-backed local-first
  storage can handle. No migration, no code changes in the agent.
- **CHARON** is the ferryman between memory systems with different
  schemas. The adapters in `mnemos/tools/adapters/` carry data across from
  MemPalace, Mem0, Letta, Graphiti, and Cognee without losing
  provenance. MPF (Memory Portability Format) is the envelope; each
  adapter is a translator between a foreign schema and the envelope.

Both are interop gifts, not weapons. The goal is composability —
operators who run MemPalace alongside MNEMOS get to use both. CHARON
adapters move data without forcing rewrites. The two-way bridges
matter more than any single system winning.

This isn't just framing. The pantheon brings tools, AND it picks up
its hammer when the upstream needs work. We contribute back to
projects we touch, file issues for bugs we encounter through
KNOSSOS/CHARON testing, and propose fixes where maintainers are
open to them. Public evidence:

- **OpenClaw** (`openclaw/openclaw`):
  [PR #70224](https://github.com/openclaw/openclaw/pull/70224) —
  critical gateway fix, merged 2026-04-22. Contributor status as
  @ncz-os.
- **Zeroclaw**: provider-config + backend work in
  [ncz-os/zeroclaw](https://github.com/ncz-os/zeroclaw); ongoing.
- **Hermes Agent**: design-inspiration credit on the zterm-family
  side; PRs scoped where the runtime intersects MNEMOS's MCP surface.
- **MemPalace, Mem0, Letta, Graphiti, Cognee**: bug reports and
  goodwill PRs as we encounter issues testing the CHARON adapters
  against real instances. The first wave of upstream MemPalace
  contributions and KNOSSOS bridge RFC re-engagement remain staged work. See
  `ROADMAP.md`.

We'll grow this list as PRs land. The principle is simple: when
KNOSSOS or CHARON adapters surface bugs in upstream memory systems,
we file them, we propose fixes, and where the maintainers are open
to it, we ship the fix as a PR. That's the contract.

## Stability commitments

While `experimental`:

- Endpoints under `/admin/tunnels/*` are **implemented** (root auth plus
  the `MNEMOS_TUNNELS_ENABLED` host opt-in, since they publish a local
  port to the public internet). They open **ephemeral** tunnels only —
  `cloudflared` quick tunnels and `ngrok` agent tunnels, both with URLs
  that change on restart. Cloudflare **Named** tunnels, which give the
  stable URL this page recommends for anything long-lived, are still a
  manual `cloudflared` setup and are not managed by these routes. While
  `experimental`, the request/response shapes may be renamed or
  restructured in any minor release. The manual `mnemos serve mcp-http` +
  tunnel path documented in each connector page works today regardless.
- Default ports (5003 for the MCP HTTP/SSE bridge) may change.
- Bearer auth remains supported as a legacy path. The MCP edge also now
  exposes a full OAuth 2.1 authorization server — discovery, dynamic client
  registration, authorization-code + PKCE S256, refresh tokens, bearer-JWT
  validation — documented in
  [ChatGPT Pro Developer Mode](./chatgpt-pro-developer-mode.md#setup--oauth-21-path)
  and [Codex CLI](./codex-cli.md#setup--remote-oauth-21-gateway-codex-on-another-machine-or-chatgpt-desktopmobile).
  Static tokens and OAuth JWTs pass through the same authorization/audit path.
- The `mnemos-tunnel-setup` script's argument shape and config-file
  location (`~/.mnemos/tunnel.toml`) may change.

When the connector subsystem promotes to `stable` in a later release,
those guarantees flip — semver applies, deprecation cycles apply.
