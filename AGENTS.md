# AGENTS.md — machine-readable install guide for MNEMOS

This file lets an automated agent install/deploy MNEMOS for an operator given a
**requested set of modules**, deterministically. Human guide: [docs/INSTALL.md](docs/INSTALL.md).

The pip package is `mnemos-core`. `mnemos` is an **image** name, not a pip
package — never run `pip install mnemos` or `pip install mnemos-os`.

---

## Governing rule — ABC-first persistence

MNEMOS has an **ABC persistence layer** for storage. It is not a style
preference; it is the contract that makes "six backends" a real claim instead
of five backends plus one and a half. Work must respect both layers:

1. **Repository ABCs** declared in `mnemos/persistence/base.py` (`MemoryRepository`,
   `KGRepository`, `VersionRepository`, `CompressionRepository`, `WebhookRepository`,
   and the rest — see the file).
2. **A per-backend facade** — `SqliteBackend`, `PostgresBackend`, `OracleBackend`,
   `Db2Backend`, `MysqlBackend`, `MariadbBackend` — which owns those
   repositories and advertises capability through its `supports_*` flags.

> A new or repaired storage capability is delivered as:
> **ABC method → implementation on all six backends → facade exposure →
> route calls the ABC.**
>
> Raw `_lc._pool` access outside `mnemos/persistence/` is the defect, not the
> shortcut. `require_postgres_pool_or_503` is a symptom of the same mistake and
> is removed **by routing through the ABC**, never by deleting the guard.

This is enforced in CI by a ratchet guard — `lint:abc-first` runs
`python3 scripts/check_abc_first_guard.py` against the committed per-file
baseline `tests/abc_first_baseline.json`. The guard fails when an
in-baseline file's raw `_lc._pool` count goes **UP** or a **new** file gains
one; it never fails on a reduced count. Remove a reference, then re-run the
script with `--regen` to record the lower count. The rule is enforced by the script itself.

The same CI pattern enforces the outbound-policy split (CROSS-T23): every
outbound `httpx.AsyncClient` in shipped code must be built by a policy
factory in `mnemos/core/safe_http.py` (`make_untrusted_client` for untrusted
peers, `make_provider_client` for operator-configured endpoints). `lint:outbound-policy`
runs `python3 scripts/check_outbound_policy_guard.py` against the committed
per-file baseline `tests/outbound_policy_baseline.json`. It fails when an
in-baseline file's client-construction count goes **UP** or a **new** file
gains one; a reduced count never fails — prune it with `--prune FILE` (or
`--regen`) so the removal is recorded.

---

## Module registry

```yaml
# id -> how to obtain it. Subsystems share the mnemos.* namespace and are
# external subsystems are runtime-gated; CHARON portability and STYX are core.
modules:
  core:       { dist: mnemos-core,     extra: null,       kind: kernel,   arch: [amd64, arm64] }
  graeae:     { dist: mnemos-graeae,   extra: graeae,     kind: router,   arch: [amd64, arm64] }
  pantheon:   { dist: mnemos-pantheon, extra: pantheon,   kind: router,   arch: [amd64, arm64] }
  knemon:     { dist: mnemos-knemon,   extra: knemon,     kind: router,   arch: [amd64, arm64] }
  charon:     { dist: mnemos-core,     extra: null,       kind: core-router, arch: [amd64, arm64], note: "first-party MIF/MPF portability, ingest, adapters, and STYX; Docling conversion needs the docling extra" }
  stiphos:    { dist: mnemos-stiphos,  extra: null,       kind: service,  arch: [amd64, arm64], port: 8080, note: "separate service, not in the everything image" }

backends:           # selected at RUNTIME via MNEMOS_DATABASE_DSN, not by image
  sqlite:   { driver: aiosqlite, extra: sqlite, dsn: "sqlite:////data/mnemos.db", arch: [amd64, arm64], default: true, note: "pre-installed in mnemos-enterprise; bare-metal pip installs require the sqlite extra (aiosqlite + sqlite-vec)" }
  postgres: { driver: asyncpg,  dsn: "postgres://USER:PASS@HOST:5432/DB", arch: [amd64, arm64] }
  oracle:   { driver: oracledb, extra: oracle, dsn: "oracle://USER:PASS@HOST:1521/SERVICE", arch: [amd64, arm64], thin: true }
  db2:      { driver: ibm_db,   extra: db2,    dsn: "db2://USER:PASS@HOST:50000/DB", arch: [amd64], note: "no arm64 Linux wheel exists and the sdist fails to build there; every other backend, including oracle, is arm64-clean (verified 2026-09-10, O6N, incl. a live query against a real production Oracle DB)" }
  mysql:    { driver: aiomysql, extra: mysql,  dsn: "mysql://USER:PASS@HOST:3306/DB", arch: [amd64, arm64] }
  mariadb:  { driver: aiomysql, extra: mysql,  dsn: "mariadb://USER:PASS@HOST:3306/DB", arch: [amd64, arm64] }

accelerators:       # OPTIONAL embedder accel; default is portable CPU llama-cpp
  openvino: { extra: openvino, arch: [amd64] }          # Intel x86-only
  cuda:     { extra: cuda,     arch: [amd64, arm64] }    # needs PyTorch CUDA index
  amd:      { extra: amd,      arch: [amd64] }           # ROCm, linux-only

images:
  mnemos-enterprise: { ref: "ghcr.io/ncz-os/mnemos-enterprise", contains: [core, graeae, pantheon, knemon, charon, oracle, mysql], contains_amd64_only: [db2], arch: [amd64, arm64], port: 5002, note: "the ONLY published container image (operator directive 2026-09-10) — a single multi-arch OCI manifest under one tag, not two images; docker/podman pull automatically resolves the right platform layer. The mysql driver (aiomysql) also serves the mariadb backend. Db2 support is present on the amd64 layer only — see the db2 backend note above." }
```

`mnemos-core`, `mnemos`, and `mnemos-stiphos` container images were retired
2026-09-10 (operator directive: one image, one version, fleet-wide — no
image-variant sprawl). The `mnemos-core` **pip package** still exists and is
unaffected; only the separately-published *container images* were removed.
`stiphos` has no container image at all now — it is pip-only (see below).

`mnemos-enterprise` itself is a single multi-arch manifest (amd64 + arm64)
under one tag as of 2026-09-10 — this is standard OCI tooling (the same
mechanism `postgres:16`/`python:3.11-slim` use), not two separate images.
`docker pull`/`podman pull ghcr.io/ncz-os/mnemos-enterprise:latest` transparently
fetches the layer matching the puller's own architecture. The one asymmetry:
the arm64 layer omits the Db2 driver (`ibm_db` has no arm64 Linux wheel and
its sdist build fails there) — every other backend, including Oracle, is
identical on both architectures.

---

## Decision procedure

Given `requested` (a set of module ids) and `backend` (one backend id) and
`deploy` (`container` | `pip`) and `arch` (`amd64` | `arm64`):

```
1. VALIDATE ARCH
   - if backend.arch excludes arch  -> ERROR: backend unsupported on arch
     (notably: db2 is amd64-only — including inside the container, see step 2)
   - if any requested accelerator excludes arch -> drop it + warn
   - deploy == container works on BOTH amd64 and arm64; there is no arch
     restriction on choosing the container path itself.

2. IF deploy == container (any arch):
   a. image = mnemos-enterprise. There is no other choice — it contains
      every module (core, graeae, pantheon, knemon, charon) and every
      backend driver except Db2 on arm64 (oracle and mysql/mariadb are
      present on both arches), so it is always correct regardless of
      `requested`/`backend`, including plain SQLite.
   b. if backend == db2 and arch == arm64 -> ERROR: the Db2 driver is
      amd64-only even inside this image (no arm64 Linux wheel exists).
      Either pick a different backend or deploy on amd64.
   c. if "stiphos" in requested -> pip-install it as a SEPARATE service
      alongside the container (no stiphos image exists — see step 3's
      stiphos line, which applies here too).
   d. Before starting, follow "Choosing the embedding model" below.
      Pass any existing model settings with --env-file or -e.
      For a new install with authentication on (the container default), generate
      and keep a 32+ character MNEMOS_API_KEY so startup registers it as the
      first root API key while api_keys is empty (ignored once any key exists):
      run: export MNEMOS_API_KEY=$(openssl rand -hex 32)
           docker run -p 5002:5002 -v mnemos-data:/data \
            -e MNEMOS_DATABASE_DSN='<backends[backend].dsn>' \
            -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
            ghcr.io/ncz-os/mnemos-enterprise:latest
        (omit the MNEMOS_DATABASE_DSN line to use the default SQLite backend;
        the same command works unmodified on amd64 or arm64 — docker/podman
        resolve the right platform layer automatically. Running with
        authentication off on a non-loopback bind requires both
        MNEMOS_AUTH_ENABLED=false and MNEMOS_ALLOW_UNAUTHENTICATED_NETWORK_BIND=1.)

3. IF deploy == pip (bare metal / no-container, any arch):
   - extras = [ modules[m].extra for m in requested if m not in {core,stiphos} and extra ]
            + [ backends[backend].extra if present ]
   - if arch == arm64: ensure 'openvino' is NOT in extras; prefer extra "server", which does not pull openvino.
   - Install core from the canonical GitLab checkout first:
     python -m pip install -e '.[sqlite]' (or include backends[backend].extra for another backend).
   - Install requested add-ons from their GitLab URLs in dependency order (graeae, knemon, pantheon). CHARON is already in core.
   - Public PyPI names are not published; module extras alone cannot bootstrap these packages.
   - if "stiphos" in requested: ALSO pip install 'mnemos-stiphos[mcp] @ git+https://gitlab.com/ncz-os/mnemos-stiphos.git' and run it as a separate service.
```

---

## Canonical recipes

For `docker run`, pass any operator settings with `--env-file` or `-e` before the
image name. Keep a volume mounted at `/data` for the local model cache. On a new
install with authentication on, set `MNEMOS_API_KEY` (32+ characters) and keep
it in a shell variable; startup registers it as the first root API key while
`api_keys` is empty and ignores it once any key exists.

```bash
export MNEMOS_API_KEY=$(openssl rand -hex 32)

# Everything, SQLite (amd64 or arm64 — same command either way; docker
# resolves the right platform layer automatically):
docker run -p 5002:5002 -v mnemos-data:/data \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:latest

# Everything on PostgreSQL
docker run -p 5002:5002 \
  -e MNEMOS_DATABASE_DSN='postgres://mnemos:pass@db:5432/mnemos' \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:latest

# Everything on Oracle (thin) — works on amd64 and arm64
docker run -p 5002:5002 \
  -e MNEMOS_DATABASE_DSN='oracle://MNEMOS:pass@ora:1521/ORCLPDB1' \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:latest

# Db2 — amd64 ONLY, even in this container (no arm64 Linux wheel for ibm_db)
docker run --platform linux/amd64 -p 5002:5002 \
  -e MNEMOS_DATABASE_DSN='db2://MNEMOS:pass@db2:50000/MNEMOS' \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:latest

# MariaDB 11.7+ (aiomysql driver also serves this) — amd64 and arm64
docker run -p 5002:5002 \
  -e MNEMOS_DATABASE_DSN='mariadb://mnemos:pass@mariadb:3306/mnemos' \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:latest

# Bare metal / no-container install (any arch) — pip, not a container.
# kernel + SQLite + reasoning + routing, arm64-safe (no openvino):
git clone https://gitlab.com/ncz-os/mnemos
cd mnemos
python -m pip install -e '.[sqlite]'
pip install 'git+https://gitlab.com/ncz-os/graeae.git'
pip install 'git+https://gitlab.com/ncz-os/knemon.git'
pip install 'git+https://gitlab.com/ncz-os/pantheon.git'

# pip: everything + enterprise drivers
# After installing core and add-ons above, install architecture-compatible
# driver extras from the checkout: `.[enterprise]` pulls `db2` unconditionally
# (amd64 only); on arm64 install `.[oracle,mysql]` instead.
python -m pip install -e '.[enterprise]'       # amd64
python -m pip install -e '.[oracle,mysql]'     # arm64

# Hive service (stiphos) — pip-only, no container image exists. Run
# alongside a container deployment above or a bare pip install, either way.
pip install 'mnemos-stiphos[mcp] @ git+https://gitlab.com/ncz-os/mnemos-stiphos.git'
```

---

## Client connectivity (ask the operator)

After the module/image/backend is deployed, ASK the operator how they want
to connect their AI clients before finishing setup — do not silently pick
one. Two modes, not mutually exclusive:

1. **LAN / local stdio MCP bridge** — the client and MNEMOS are on the same
   machine or LAN, no public exposure needed. Covers Claude Code, Claude
   Desktop, Cursor, Codex CLI, and Codex desktop when it's on the same
   network as MNEMOS. The client spawns `mnemos serve mcp-stdio` as a child
   process; a bearer token is the only credential. See
   [docs/connectors/README.md — "If you already have MNEMOS running locally"](docs/connectors/README.md#if-you-already-have-mnemos-running-locally-and-just-want-stdio-mcp).

2. **Remote OAuth 2.1 gateway** — for ChatGPT (web/mobile/desktop) or Codex
   away from the LAN. Requires **Developer Mode** enabled on the operator's
   OpenAI account (ChatGPT → Settings → Connectors → Advanced → Enable
   Developer Mode — a one-time, account-wide toggle Codex shares), a public
   HTTPS endpoint (Cloudflare Tunnel — operator-verified with ChatGPT and
   Codex, stable URL, API-scriptable — or ngrok, faster to try but the free
   tier rotates the URL), and `MNEMOS_OAUTH_ISSUER` /
   `MNEMOS_OAUTH_ADMIN_PASSPHRASE` / `MNEMOS_DATABASE_DSN` set before
   starting `mnemos serve mcp-http --port 5004` (the CLI default is `5003`,
   whereas `mnemos remote status` probes `5004`). Full walkthrough:
   [docs/connectors/chatgpt-pro-developer-mode.md](docs/connectors/chatgpt-pro-developer-mode.md),
   Codex-specific notes in
   [docs/connectors/codex-cli.md](docs/connectors/codex-cli.md).

Ask which mode(s) the operator wants, then follow only the relevant guide —
don't stand up a public tunnel for an operator who only wanted local stdio.

### Connecting a remote client

Follow [docs/CONNECT_AN_AI_CLIENT.md](docs/CONNECT_AN_AI_CLIENT.md) end to end
and do not improvise the steps; it is the entry point for remote setup. The
short version, in order:

1. Expose the MCP edge (port 5004) through a tunnel or reverse proxy. If the
   tunnel is a systemd unit, give it `PartOf=mnemos-api.service`, not
   `BindsTo=`, or it stays down after the server restarts.
2. Set `MNEMOS_OAUTH_ISSUER` to the public HTTPS origin and
   `MNEMOS_OAUTH_ADMIN_PASSPHRASE`, then restart the API.
3. Run `mnemos remote status`. It must exit 0 before you tell the operator
   anything works. Each failing check prints its fix. Add `--json` to parse it.
4. Run `mnemos remote connect-info <client>` (`claude-code`, `claude-ai`,
   `chatgpt`, `codex`, `cursor` or `generic`) and give the operator the printed
   steps. Do not write the steps from memory.

Which credential goes where, because mixing them up is the common failure:

- OAuth clients (Claude Code, claude.ai, ChatGPT, Cursor over HTTP) sign in
  once on the consent page with the **admin passphrase**. They never use the
  static bearer token, and the consent page rejects it with a message saying so.
- Clients that send a fixed `Authorization: Bearer` header use the static
  token, `MNEMOS_MCP_TOKEN`.
- Never print either value to the operator's screen or log. `mnemos remote
  status` reports only whether each is configured.

If the connector URL returns 404, check the exact path: it is
`<public URL>/mcp` unless the operator set `MNEMOS_MCP_EXTRA_PATHS`. Remote
approval without typing a passphrase into a browser is a proposal only, see
[docs/design/REMOTE_APPROVAL.md](docs/design/REMOTE_APPROVAL.md); it is not
implemented.

---

## Agent memory (ask the operator)

Connecting an agent only gives it the tools. It does not make the agent search
memory before it works or save what it learns. Do this step after the client
connects, and do not skip it: it is the difference between an agent that has
MNEMOS and one that uses it.

ASK the operator which agent or app they use, then follow only that row:

| Agent | What to do |
|---|---|
| Claude Code | Run `integrations/claude-code/install.sh` (session hooks), set `MNEMOS_BASE` in `~/.claude/mnemos-hooks.config`, restart Claude Code. |
| Codex | Run `integrations/codex/install.sh`, set `MNEMOS_BASE` in `~/.codex/mnemos-hooks.config`, start Codex and run `/hooks` to trust the two hooks, then append `integrations/codex/AGENTS.md.snippet` to the repository `AGENTS.md`. |
| ChatGPT or claude.ai | Neither has hooks. Have the operator paste `integrations/chatgpt/custom-instructions.md` into Custom instructions, a Project's instructions, or a Custom GPT. |
| OpenClaw or ZeroClaw | Append the bundle's `AGENTS.md.snippet` to the repository `AGENTS.md` and register the skill, see `integrations/openclaw/` or `integrations/zeroclaw/`. |
| Hermes | Follow `integrations/hermes/README.md` (skill file, `hermes skills enable mnemos --global`). |
| Cursor, or any other agent or app | Use the generic MCP config in `integrations/generic-mcp/` (stdio, header-token HTTP or OAuth) and put its `AGENTS.md.snippet` in the agent's rules or system prompt. |

The hook scripts use the REST API, so they need `MNEMOS_BASE` and, when
authentication is on, `MNEMOS_API_KEY`. The OAuth passphrase that remote MCP
clients use does not apply to them. Each installer edits only the agent's own
hook file after backing it up, is safe to re-run, and has an `uninstall.sh`.
Tell the operator what it will change before running it.

To verify, ask the agent to store a short note, start a new session, and ask
for it back. Do not report the agent as set up until that works.

---

## PINAKES compile model (ask the operator)

PINAKES compiled records and the scheduled upkeep call an OpenAI-compatible
model, and they do nothing until one is configured. After install, ASK the
operator whether they want compiled records, and which model server to use;
do not invent an endpoint, and do not enable compile with no model behind it.

1. **One server:** set `MNEMOS_PINAKES_COMPILE_ENABLED=true`,
   `MNEMOS_PINAKES_COMPILE_BASE_URL` (for example `http://host:8000/v1`) and
   `MNEMOS_PINAKES_COMPILE_MODEL`; add `MNEMOS_PINAKES_COMPILE_API_KEY` only if
   that server needs one.
2. **Several servers (recommended for a backlog):** set
   `MNEMOS_PINAKES_COMPILE_ENDPOINTS` to `url|model` pairs separated by `;`.
   Compiles rotate across them and fall over to the next when one fails.
3. **Scheduled upkeep (optional, off by default):** set
   `MNEMOS_PINAKES_SCHEDULER_NAMESPACES` and a compile interval
   (`MNEMOS_PINAKES_SCHEDULER_COMPILE_INTERVAL_SECONDS` above 0), and a MORPHEUS
   interval if wanted. Run it in one API process only. Check the daily token
   budget with the operator.

A local or LAN model keeps source text on the operator's network; ask before
pointing it at a hosted service. Restart the API after changing these, then
confirm with the compile status in [docs/PINAKES.md](docs/PINAKES.md).

---

## Configuration (ask the operator)

Anything that needs a value only the operator knows is asked, never guessed
and never filled with an example. The full list of settings, their defaults
and TOML keys is [docs/CONFIGURATION.md](docs/CONFIGURATION.md). It is
generated from `mnemos/core/config.py`: after you add or change a setting, run
`python scripts/generate_configuration_reference.py` and commit the result.
`tests/test_configuration_docs.py` fails when the file is stale, when a new
settings section has no group in `docs/configuration_groups.toml`, or when this
file names a variable the reference does not document.

Ask about these before finishing setup. Each line says what to ask and which
setting it fills.

- **Backend and database.** Which backend and where it lives:
  `MNEMOS_DATABASE_DSN` (and `MNEMOS_PERSISTENCE_BACKEND` if it is not implied
  by the DSN). Secrets go in the environment or an env file, not in the repo.
- **Profile.** `MNEMOS_PROFILE` (`server`, `edge` or `dev`; `personal` is an
  old name for `edge`) sets the backend and whether API auth is on by default.
  Ask which fits the host.
- **API access.** Whether REST auth is on (`MNEMOS_AUTH_ENABLED`) — on a new
  install with auth on, `MNEMOS_API_KEY` (32+ characters) registers as the
  first root API key while `api_keys` is empty and is ignored once any key
  exists; running with auth off on a non-loopback bind also requires
  `MNEMOS_ALLOW_UNAUTHENTICATED_NETWORK_BIND=1`. If the operator wants a fixed
  bearer token for header clients, set `MNEMOS_MCP_TOKEN`.
- **Client connectivity.** See "Client connectivity" above. For remote clients
  set `MNEMOS_OAUTH_ISSUER` to the public HTTPS origin and
  `MNEMOS_OAUTH_ADMIN_PASSPHRASE`. OAuth clients enter the passphrase once on
  the consent page; they never use the bearer token. To serve the MCP endpoint
  at another path, `MNEMOS_MCP_EXTRA_PATHS`.
- **Embedding model.** Ask before the first start of a new store; see
  "Choosing the embedding model" below. An existing store keeps its model: do
  not set a model or a width for it, unless the server stops and asks which
  model produced its vectors. Never guess that answer; ask the operator. Keep
  the settings a store already runs with (a custom file or endpoint). Changing
  to another model of the same width needs `mnemos db reembed`, not a setting
  alone.
- **Compiled records.** See "PINAKES compile model" above.
- **Document import (Docling).** Ask whether the operator wants documents
  converted into memories. If yes, install the extra from the checkout on the
  host that does the conversion (`python -m pip install -e '.[docling]'`;
  large, downloads models on first use) and, if conversions should run in
  parallel on that host, set `MNEMOS_DOCLING_MAX_CONCURRENCY` (default 1).
  The bare-metal unattended installer (`mnemos install --unattended`) reads
  `MNEMOS_INSTALL_DOCLING`. Details: [docs/DOCLING.md](docs/DOCLING.md).
- **Reasoning providers.** Which model providers the operator has keys for.
  Keys come from the operator; never write one into a file in the repo.
- **Federation and NATS.** Only if the operator runs more than one node:
  `MNEMOS_FEDERATION_ENABLED`, `MNEMOS_NATS_URL`.

After changing any setting, restart the API and confirm with `curl -fsS http://localhost:5002/health`
(and `mnemos doctor` for installed extras and hardware accelerators).

### Choosing the embedding model

Show the operator this table, recommend `bge-m3`, and let them decide. The
choice fixes the store's model and the width of its vectors. Changing later to
a model of the same width needs `mnemos db reembed`; a model of another width
needs a new store and an import. Set the answer as `MNEMOS_EMBED_MODEL`.

| `MNEMOS_EMBED_MODEL` | For | Against |
|---|---|---|
| `bge-m3` (default) | Multilingual. 8192-token context. 1024 dimensions. MIT license. | 635 MB download. Slower on a CPU. Larger vectors take more storage. |
| `nomic-embed-text-v1.5` | 146 MB download. Faster on a CPU and lighter on memory. 768 dimensions, 25% fewer vector components. Apache-2.0 license. | English only. |
| `endpoint` | Any model, on a GPU or another machine; one server can serve several MNEMOS nodes. | Another service to run and keep up: while it is down, memories are stored without a vector and searches are lexical. Text leaves this host if the server is remote. |

The embedder takes up to 8000 characters per text by default
(`MNEMOS_EMBED_MAX_CHARS`). The first two models run inside NCZ MNEMOS.
Ask whether the host may download from Hugging Face before starting the
container or service. The server checks the download's SHA-256 and keeps
the file. Persist `/data` across container replacements even with an external
database. For offline setup, verify the file and place it in
`MNEMOS_EMBED_MODEL_DIR` (`/data/models` in the image) before startup.
See [Offline](docs/EMBEDDING_MODEL.md#offline).

The server checks the local file's width and embeds waiting memories once
its download finishes. Run
`mnemos db backfill-embeddings --apply` by hand for memories stored without a
vector at other times: while an endpoint or a custom model file was not
available, or by an import that carried no usable vectors.

For `endpoint`, ask for `MNEMOS_EMBED_HTTP_URL` and `MNEMOS_EMBED_HTTP_MODEL`.
Set `MNEMOS_EMBEDDING_DIM` for an unknown model or a new store using shortened
vectors. Suggest one of these servers if the operator has none. Both
serve the OpenAI-compatible `/v1/embeddings`:

- **llama.cpp**: small, mature, runs GGUF files on a CPU or GPU.
- **hanzo server** (`hanzo-engine`): runs the original model files without a
  GGUF conversion. `bge-m3` needs a build newer than release 1.7.116.

Commands and settings for both are in
[docs/EMBEDDING_MODEL.md](docs/EMBEDDING_MODEL.md). Check
`embedding_model_state` with `curl -fsS http://localhost:5002/health`.
A new download goes from `downloading` to `ready`. A cached file can be
`ready` immediately. For `error`, check the server log. The field is null
with `endpoint` and does not verify that server.

---

## Verification

```bash
docker exec <ctr> mnemos doctor        # lists host accelerators and installed extras/bundles
curl -fsS http://localhost:5002/health # live backend, DB health, and embedding state
curl -fsS http://localhost:8080/health # stiphos
```

`mnemos doctor` reports host accelerators and installed optional extras/bundles
(it does not connect to the database or check `docling`; check `docling` with
`python -c "import docling"`). Use `GET /health` for live backend and database
health. Routes for absent subsystems return HTTP 503 with the exact install
guidance to enable them.

---

## Hard rules

- Use "NCZ MNEMOS" in user-facing text (titles, first mentions, banners). Machine names
  stay `mnemos`; see `docs/BRAND.md`.
- `mnemos-core` is the only pip-installable base; `mnemos`/`mnemos-os` are NOT pip packages.
- Backend = runtime `MNEMOS_DATABASE_DSN`, never a rebuild.
- `mnemos-enterprise` is the ONLY published container image (operator directive
  2026-09-10 — one image, one version, fleet-wide). It is a single multi-arch
  manifest (amd64 + arm64) under one tag — `docker pull` on either arch
  resolves the correct layer automatically. There is no lean/core/everything
  image anymore, and no separate enterprise-only tier to opt out of — every
  container deployment gets the full driver set (Oracle, MySQL/MariaDB,
  Postgres, SQLite on both arches; Db2 on amd64 only) regardless of which
  backend you actually run.
- Db2 needs amd64 specifically — `ibm_db` has no arm64 Linux wheel and its
  sdist build fails there (verified 2026-09-10). Everything else in the image
  is arch-symmetric. `docker run --platform linux/amd64 ...` if you need to
  force the amd64 layer from an arm64 host for a Db2 deployment.
- Anyone who wants a smaller footprint than the full enterprise image, or to
  run on bare metal without a container at all: use the `pip` path
  (`mnemos-core[...]`). This is the ONLY way to run MNEMOS without the full
  driver set, on any arch — it is not an arm64-specific fallback anymore.
- STIPHOS has no container image at all; it is pip-only (`mnemos-stiphos`),
  run as a separate service alongside any deployment. Never expect it on
  port 5002.
- On arm64, never install the `openvino` accelerator. The `full` extra does not pull it.
- MariaDB has no extra of its own: it is wire-compatible with `aiomysql`, so
  install the `mysql` extra and use a `mariadb://` DSN.
- Keep exactly ONE version tag live on ghcr.io/ncz-os/mnemos-enterprise at a
  time (plus its `latest`/`sha-*` aliases). When cutting a new release,
  delete the old version's package version from ghcr.io — both the tagged
  multi-arch index and its untagged per-platform + attestation children —
  rather than just superseding it with a new tag. This is a manual step;
  `.github/workflows/release-images.yml` does not automate it.
