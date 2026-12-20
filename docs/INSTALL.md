# MNEMOS Install Guide

MNEMOS ships as a memory kernel (`mnemos-core`) plus a set of **separate,
optional subsystem distributions** that contribute to the same `mnemos.*`
PEP 420 namespace and are **runtime-gated** — if a subsystem isn't installed,
its routes/MCP tools are simply not mounted (and return HTTP 503 with the exact
install command, never an import crash).

There are two ways to deploy: **pre-built container images** (turnkey) or
**`pip install`** (compose your own). Pick one.

---

## 1. Container images (recommended)

**One image is published**: `ghcr.io/ncz-os/mnemos-enterprise`.

| Image | Contains | Arch | Pull |
|---|---|---|---|
| `ghcr.io/ncz-os/mnemos-enterprise` | **Everything**: core (including CHARON/STYX) + GRAEAE + PANTHEON + KNEMON in one API process, plus rclone and the Oracle / MySQL / MariaDB / Db2 drivers | `amd64` + `arm64` (Db2 driver on the amd64 layer only) | `docker pull ghcr.io/ncz-os/mnemos-enterprise:8.0.0` |

The build is still OCI-layered internally -- `Dockerfile.core` and
`Dockerfile.everything` are separate BuildKit Bake targets built `FROM` one
another -- but those intermediate layers are passed between targets as
in-memory named contexts and are **never pushed or tagged** as their own
packages. See `.github/workflows/release-images.yml` and
[RELEASE_CHECKLIST.md](RELEASE_CHECKLIST.md). The `ghcr.io/ncz-os/mnemos` and
`ghcr.io/ncz-os/mnemos-core` packages were last published at 6.2.5 and are
removed from the registry; `ghcr.io/ncz-os/mnemos-enterprise` is the only image.

> **Db2 is the only amd64 restriction.** The published manifest is a real
> multi-arch OCI index (verified: `7.0.0` resolves to `linux/amd64` and
> `linux/arm64`), and Oracle/MySQL/MariaDB work on both. `ibm_db` has no
> reliable arm64 wheel, so Db2 support is present on the amd64 layer only.
> Other arches (Power/`ppc64le`, LinuxONE/`s390x`) are available on request
> with sponsor-provided build + CI resources, because the native drivers need
> validation on that hardware.

> **STIPHOS has no container image.** It is pip-only (`mnemos-stiphos`) and
> runs as its own service on its own port; see the pip section below.

### Run the everything image (SQLite, zero config)

```bash
docker run --rm -p 5002:5002 -v mnemos-data:/data ghcr.io/ncz-os/mnemos-enterprise:8.0.0
# → http://localhost:5002/health
```

### Run against an external database (runtime backend selection)

The backend is chosen by `MNEMOS_DATABASE_DSN` at runtime — no rebuild:

```bash
# PostgreSQL + pgvector
docker run -p 5002:5002 \
  -e MNEMOS_DATABASE_DSN='postgres://user:pass@host:5432/mnemos' \
  ghcr.io/ncz-os/mnemos-enterprise:8.0.0

# Oracle Database 26ai (thin mode — no extra driver install needed)
docker run -p 5002:5002 \
  -e MNEMOS_DATABASE_DSN='oracle://MNEMOS:pass@host:1521/ORCLPDB1' \
  ghcr.io/ncz-os/mnemos-enterprise:8.0.0

# IBM Db2 — amd64 layer only (the ibm_db driver has no arm64 wheel)
docker run -p 5002:5002 \
  -e MNEMOS_DATABASE_DSN='db2://MNEMOS:pass@host:50000/MNEMOS' \
  ghcr.io/ncz-os/mnemos-enterprise:latest

# MariaDB 11.7+ — native vector search in the FREE Community edition
# (VEC_DISTANCE_COSINE + HNSW VECTOR INDEX; no extension needed). Uses the
# aiomysql driver (enterprise image). The default open-source / self-hosted
# vector backend for the MySQL family.
docker run -p 5002:5002 \
  -e MNEMOS_DATABASE_DSN='mariadb://mnemos:pass@host:3306/mnemos' \
  ghcr.io/ncz-os/mnemos-enterprise:latest

# MySQL 9.0+ — VECTOR_DISTANCE ships only in Enterprise/HeatWave (NOT
# Community; verified absent through 9.3). For open-source MySQL-family
# vector search, use MariaDB above.
docker run -p 5002:5002 \
  -e MNEMOS_DATABASE_DSN='mysql://mnemos:pass@host:3306/mnemos' \
  ghcr.io/ncz-os/mnemos-enterprise:latest
```

> **Choosing a backend.** Every backend self-provisions its full schema on
> first connect (DSN + `MNEMOS_EMBEDDING_DIM`, no installer step). For
> vector/semantic workloads the **recommended default is PostgreSQL +
> pgvector** — the most mature and predictable vector store with the broadest
> managed-service support. **MariaDB** is the best *open-source MySQL-family*
> choice (built-in vectors, no extension, free Community edition — unlike MySQL
> Community which has no `VECTOR_DISTANCE`), but its vector engine is new
> (11.4/11.7+) and less battle-tested at scale than pgvector. SQLite + sqlite-vec
> is the zero-dependency edge/dev default; Oracle 26ai and IBM Db2 12.1.5 target
> enterprise/big-iron deployments.

### Read-only monitoring key

The `monitor` role can read only `GET /stats` and `GET /v1/federation/status`.
Create a user with `POST /admin/users` and `{"id":"dashboard","display_name":"Dashboard","role":"monitor"}`, then create its API key with `POST /admin/users/{id}/apikeys`. Store the returned key in the monitoring system's secret store.

Monitor credentials have aggregate status access only. They cannot use MCP
tools or memory access. The legacy `operator` role remains accepted for
existing users and API keys; its HTTP route permissions remain unchanged.

### Optional signed agent identities

Signed agent authentication is off by default. To enable it, set
`MNEMOS_AGENT_IDENTITY_ENABLED=true` on the MNEMOS API process and choose a
deployment-specific `MNEMOS_AGENT_AUDIENCE` (the default is `mnemos`). Keep
the audience value the same on the server and each signer. A signed request
uses an enrolled Ed25519 public key, a timestamp, a unique nonce, and a
signature over the method, decoded path, canonical query, body hash, and
audience. The private key stays on the agent host.

Use a bearer-authenticated root account to manage identities through the
admin API. `POST /admin/agents` enrolls an identity; `GET /admin/agents`
lists identities for a principal; `PUT /admin/agents/{agent_id}` rotates its
key; and `DELETE /admin/agents/{agent_id}` revokes it. Enrollment and rotation
require a proof signed by the corresponding private key. Follow the request
schemas in the OpenAPI document for the wire fields. A signed agent, even one
acting as root, cannot call these credential-management routes.

An identity acts as its enrolled principal, with optional `read`, `write`,
`delete`, and `admin` scopes narrowing that principal's rights. Start with
only the scopes the agent needs. Revoked identities cannot be reused; enroll
a new id when replacing one. A missing or invalid signature, expired or
revoked identity, stale timestamp, or replayed nonce is refused without
falling back to a bearer credential.

The shipped MCP stdio bridge can sign its REST requests when
`MNEMOS_AGENT_IDENTITY_ENABLED=true` is set in both the bridge process and
MNEMOS server environments, and `MNEMOS_AGENT_ID` and
`MNEMOS_AGENT_KEY_FILE` identify its enrolled identity and owner-only private
key file. The bridge setting is required because the bridge checks it before
signing; the server setting enables verification. See the [connector
notes](connectors/README.md#signed-agent-credentials).
The HTTP/SSE service accepts signed requests from clients that implement the
same protocol. ChatGPT's built-in connector does not sign requests and
continues to use the documented OAuth or bearer setup.

### Run the STIPHOS hive service (separate process)

STIPHOS ships no container image. Install it alongside any deployment and run
it as its own service on its own port:

```bash
pip install mnemos-stiphos
# → http://localhost:8080/health
```

---

## 2. pip install (compose your own)

The PyPI/installable package is **`mnemos-core`** (there is no `mnemos-os`
dist — `mnemos` is the *image* name, not a pip package). Subsystems are
separate distributions pulled in via extras:

```bash
# kernel only (SQLite)
pip install 'mnemos-core[sqlite]'

# kernel + reasoning
pip install 'mnemos-core[graeae]'

# everything (matches the API layer) — installs the three add-on dists
pip install 'mnemos-core[server]'

# everything + enterprise drivers
pip install 'mnemos-core[full,enterprise]'
```

> **Do not use `[full]` on arm64 hosts** — `full` no longer pulls the
> Intel-only `openvino` accelerator. Use `[server]` (which is
> `nats,persephone,pantheon,knemon,graeae`) for an arch-neutral
> everything install, and add accelerators per host (`[openvino]`/`[cuda]`/`[amd]`)
> only where supported.

### Subsystem → distribution map

| Extra | Pulls distribution | Subsystem |
|---|---|---|
| `pantheon` | `mnemos-pantheon` | PANTHEON model catalog/facade |
| `knemon` | `mnemos-knemon` | KNEMON cost/model routing + ledger |
| `graeae` | `mnemos-graeae` | GRAEAE multi-muse reasoning bus |
| `docling` | Docling libraries | Optional document conversion; CHARON routes/tools and STYX are already in core |
| `oracle` | `oracledb` | Oracle Database 26ai backend (thin) |
| `db2` | `ibm_db` | IBM Db2 12.1.5 backend |
| `mysql` | `aiomysql` | MySQL 9.0+ backend (Enterprise/HeatWave for vectors) |
| `mysql` | `aiomysql` | **MariaDB 11.7+** backend too — same `aiomysql` driver; use a `mariadb://` DSN. Vector search is in the free Community edition (no extra driver). |

STIPHOS (the hive) is the standalone **`mnemos-stiphos`** distribution — it is
NOT an extra of core and is NOT in the everything image; install/run it
separately:

```bash
pip install 'mnemos-stiphos[mcp]'
uvicorn mnemos.hive_mind.service:app --host 0.0.0.0 --port 8080
```

### Bundles

| Bundle | Expands to |
|---|---|
| `edge` | `aiosqlite`, `sqlite-vec` |
| `server` | `nats`, `persephone`, `pantheon`, `knemon`, `graeae` |
| `ml` | `morpheus`, `kronos`, `apollo`, `artemis`, `hot` |
| `full` | `server` + ML + `edge` + all three add-on dists |
| `enterprise` | `oracle`, `db2`, `mysql` |

### Adding a subsystem later

```bash
pip install 'mnemos-core[docling]'  # optional heavy document conversion
systemctl restart mnemos
mnemos doctor                        # reports installed extras/bundles
```

---

## Backend selection precedence

Highest precedence first:

1. `MNEMOS_DATABASE_DSN` (preferred — single DSN, scheme picks the backend)
2. Per-backend env vars: `ORACLE_DSN`, `DB2_DSN`, `PG_HOST`/`PG_DATABASE`/…
3. `MNEMOS_PERSISTENCE_BACKEND` / `PG_BACKEND` (`postgres`|`sqlite`|`oracle`|`db2`|`mysql`|`mariadb`)
4. `MNEMOS_PROFILE` defaults (`server` → postgres, `edge`/`dev` → sqlite)

DSN scheme detection:

| Scheme | Backend |
|---|---|
| `postgres://…` / `postgresql://…` | PostgreSQL + pgvector |
| `oracle://…` / `oracle+oracledb://…` | Oracle Database 26ai |
| `db2://…` / `ibm_db://…` | IBM Db2 12.1.5 |
| `mysql://…` | MySQL 9.0+ |
| `mariadb://…` | MariaDB 11.7+ |
| `sqlite:///…` | SQLite + sqlite-vec |

---

## Enterprise backends (Oracle Database 26ai + IBM Db2 12.1.5)

Both implement the same `PersistenceBackend` ABC (EPIMONE,
`mnemos/persistence/base.py`) and are exercised by `tests/test_persistence_parity.py`.

### Oracle Database 26ai

The `oracledb` driver is **thin mode by default** — no Oracle Instant Client
required, so Oracle works on the plain `mnemos` everything image (and on arm64).
Vector column is `VECTOR(768, FLOAT32)`; index is HNSW INMEMORY NEIGHBOR GRAPH
(requires Database In-Memory). Migration set:
`mnemos/db_migrations/migrations_oracle/`.

Pool tuning env (Oracle eng review, 2026-05-21):

- `MNEMOS_ORACLE_POOL_MIN` (default `2`), `MNEMOS_ORACLE_POOL_MAX` (default `10`),
  `MNEMOS_ORACLE_POOL_INCREMENT` (default `1`)
- `MNEMOS_ORACLE_STMT_CACHE_SIZE` (default `20`)
- `MNEMOS_ORACLE_POOL_ACQUIRE_TIMEOUT` (default `60`)
- `MNEMOS_ORACLE_PDB` — issues `ALTER SESSION SET CONTAINER=<pdb>` when DSN points at CDB$ROOT
- `MNEMOS_ORACLE_DRCP=YES` — Database Resident Connection Pooling (`cclass='MNEMOS'`, `purity=SELF`)
- `MNEMOS_ORACLE_THICK=YES` — `oracledb.init_oracle_client()` before pool creation (needs Instant Client)
- `MNEMOS_VECTOR_DIM_MAX` (default `4096`) — embedding-dim cap on the vector search path

### IBM Db2 12.1.5

Needs the `mnemos-enterprise` image (or `pip install 'mnemos-core[db2]'` on a
host with the Db2 CLI driver). `Db2Backend` runs on Db2 Oracle Compatibility
Mode and overrides `semantic_search` with native Db2 SQL so the DiskANN index
engages. Vector column `VECTOR(768, FLOAT32)`; `VECTOR_DISTANCE(..., EUCLIDEAN)`
+ `FETCH APPROX FIRST K ROWS ONLY`.

- `db2set DB2_VECTOR_INDEXING=YES` (then `db2stop && db2start`) is **required**
  before the DiskANN index can be created/engaged. `mnemos doctor` surfaces this
  via `Db2Backend.is_vector_indexing_enabled`.
- `MNEMOS_DB2_VECTOR_INDEX`: `approx` (default, engages DiskANN) | `exact` (parity/debug)

See [docs/db2-eap-recipe-2026-05-20.md](db2-eap-recipe-2026-05-20.md) and
[docs/db2-oracle-ee-test-plan.md](db2-oracle-ee-test-plan.md).

---

## Migrating between backends (CHARON)

Core's CHARON MPF export is backend-agnostic and lossless for native rows:

```bash
# 1. Export from the current backend
mnemos export --format mpf --out /tmp/mnemos-backup.mpf.json
# 2. Point at the new DSN (driver must be installed — enterprise image for Db2)
export MNEMOS_DATABASE_DSN='oracle://MNEMOS:pass@host:1521/service_name'
# 3. Apply migrations on the new backend
mnemos install --profile server
# 4. Import
mnemos import --from mpf /tmp/mnemos-backup.mpf.json
```

See [docs/MEMORY_EXPORT_FORMAT.md](MEMORY_EXPORT_FORMAT.md).

---

## Running without tokens on a trusted LAN

The MCP HTTP/SSE edge (`mnemos serve mcp-http`, port 5004) uses the same
on/off rule as the REST API, so a home or lab deployment needs no tokens and
has none to leak.

| Variable | Values | Default |
|---|---|---|
| `MNEMOS_AUTH_ENABLED` | `true` / `false` | profile: `server` on; `edge`, `personal`, `dev` off. Images built from `Dockerfile.core` (and so the everything/enterprise images on top of it), `Dockerfile.split` and `Dockerfile.oracle` set it to `true` |
| `MNEMOS_MCP_AUTH_ENABLED` | `true` / `false` (also `1`/`0`, `yes`/`no`, `on`/`off`) | unset: same as the resolved `MNEMOS_AUTH_ENABLED` |
| `MNEMOS_MCP_TOKENS` / `MNEMOS_MCP_TOKEN` | bearer tokens | required only while MCP auth is on |

The rule, in order:

1. `MNEMOS_MCP_AUTH_ENABLED` set (or `[mcp] auth_enabled` in config.toml):
   that value wins.
2. Otherwise MCP auth equals REST auth: `MNEMOS_AUTH_ENABLED` if set, else
   the profile default.

Any other value of `MNEMOS_MCP_AUTH_ENABLED` is a configuration error and
the process does not start.

With MCP auth **off**:

- the server starts with no token configured; `MNEMOS_MCP_TOKEN(S)` are not
  read, so leave them unset;
- `/mcp`, `/sse`, `/messages/` and `/mcp/events/stream` accept every request.
  An `Authorization` header is ignored, so a client still configured with an
  old token keeps working;
- every caller gets the legacy single-token identity: no MCP user, the
  process `MNEMOS_API_KEY` (if set) as the backend identity, namespace and
  role from that key (or `default` / `user` without one);
- `/health`, `/healthz`, `/.well-known/*` and `/oauth/*` behave as before.
  OAuth needs bearer auth on to mean anything, so leave it unconfigured;
- startup logs one WARNING, for example
  `MCP HTTP/SSE auth DISABLED by MNEMOS_MCP_AUTH_ENABLED=false (trusted network only)`.

With MCP auth **on**, nothing changes: a token (or a complete OAuth setup)
is required, the server refuses to start without one, and requests without a
valid bearer get 401.

Turn it on explicitly (`MNEMOS_MCP_AUTH_ENABLED=true`) before you publish
port 5004 through a tunnel, reverse proxy or port forward. Off means anyone
who can reach the port can read and write memories. See
[docs/REMOTE_ACCESS.md](REMOTE_ACCESS.md) for tunnel, VPN/Tailscale, and
reverse-proxy exposure patterns.

Upgrading: an `edge`/`personal`/`dev` deployment that relied on
`MNEMOS_MCP_TOKEN(S)` while REST auth was off now runs the MCP edge without
auth. Set `MNEMOS_MCP_AUTH_ENABLED=true` to keep the old behaviour.

## For agents

Machine-readable install instructions (which dist/image to choose for a
requested module set, with copy-paste commands) live in
[`AGENTS.md`](../AGENTS.md) at the repo root.

OAuth providers must return an immutable subject (`sub`, GitHub `id`, or Azure
`oid`). Email-only identities require provider configuration updates and fresh
authentication. Existing email-derived identities are not automatically linked
to a replacement subject; reconcile them through an administrator-approved
account migration before enabling the updated provider.
