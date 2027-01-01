# NCZ MNEMOS Install Guide

Choose the enterprise container or install `mnemos-core` from source with
pip. CHARON and STYX ship in core. GRAEAE, KNEMON and PANTHEON are
separate distributions included in the container. See the
[production guide](DEPLOY_PRODUCTION.md) for upgrades and rollback.

---

## 1. Container images (recommended)

**One image is published**: `ghcr.io/ncz-os/mnemos-enterprise`.

| Image | Contains | Arch | Pull |
|---|---|---|---|
| `ghcr.io/ncz-os/mnemos-enterprise` | **Everything**: core (including CHARON/STYX) + GRAEAE + PANTHEON + KNEMON in one API process, plus rclone and the Oracle / MySQL / MariaDB / Db2 drivers | `amd64` + `arm64` (Db2 driver on the amd64 layer only) | `docker pull ghcr.io/ncz-os/mnemos-enterprise:8.1.1` |

The build is still OCI-layered internally -- `Dockerfile.core` and
`Dockerfile.everything` are separate BuildKit Bake targets built `FROM` one
another -- but those intermediate layers are passed between targets as
in-memory named contexts and are **never pushed or tagged** as their own
packages. See `.github/workflows/release-images.yml` and
[RELEASE_CHECKLIST.md](RELEASE_CHECKLIST.md). The `ghcr.io/ncz-os/mnemos` and
`ghcr.io/ncz-os/mnemos-core` packages were last published at 6.2.5 and are
removed from the registry; `ghcr.io/ncz-os/mnemos-enterprise` is the only image.

> The image supports amd64 and arm64. Only the amd64 build includes Db2.

> **STIPHOS has no container image.** It is pip-only (`mnemos-stiphos`) and
> runs as its own service on its own port; see the pip section below.

### Run the enterprise image with SQLite

The container starts with authentication on. On a new install, passing a 32+
character `MNEMOS_API_KEY` registers it as the first root API key while the
`api_keys` table is empty (and does nothing once any key exists). Keep it in a
shell variable so you can pass it in requests:

```bash
export MNEMOS_API_KEY=$(openssl rand -hex 32)
docker run --rm -p 127.0.0.1:5002:5002 -v mnemos-data:/data \
  -e MNEMOS_DATABASE_DSN=sqlite:////data/mnemos.db \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:8.1.1
# → http://localhost:5002/health
```

### Run against an external database (runtime backend selection)

The backend is chosen by `MNEMOS_DATABASE_DSN` at runtime — no rebuild. Pass
`-e MNEMOS_API_KEY="$MNEMOS_API_KEY"` on a new install to bootstrap the first
root API key:

```bash
export MNEMOS_API_KEY=$(openssl rand -hex 32)

# PostgreSQL + pgvector
docker run -p 127.0.0.1:5002:5002 \
  -e MNEMOS_DATABASE_DSN='postgres://user:pass@db.example.com:5432/mnemos' \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:8.1.1

# Oracle Database 26ai (thin mode — no extra driver install needed)
docker run -p 127.0.0.1:5002:5002 \
  -e MNEMOS_DATABASE_DSN='oracle://MNEMOS:pass@db.example.com:1521/ORCLPDB1' \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:8.1.1

# IBM Db2 — amd64 layer only (the ibm_db driver has no arm64 wheel)
docker run -p 127.0.0.1:5002:5002 \
  -e MNEMOS_DATABASE_DSN='db2://MNEMOS:pass@db.example.com:50000/MNEMOS' \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:latest

# MariaDB 11.7+ — native vector search in the FREE Community edition
# (VEC_DISTANCE_COSINE + HNSW VECTOR INDEX; no extension needed). Uses the
# aiomysql driver (enterprise image). The default open-source / self-hosted
# vector backend for the MySQL family.
docker run -p 127.0.0.1:5002:5002 \
  -e MNEMOS_DATABASE_DSN='mariadb://mnemos:pass@db.example.com:3306/mnemos' \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:latest

# MySQL 9.0+ — VECTOR_DISTANCE ships only in Enterprise/HeatWave (NOT
# Community; verified absent through 9.3). For open-source MySQL-family
# vector search, use MariaDB above.
docker run -p 127.0.0.1:5002:5002 \
  -e MNEMOS_DATABASE_DSN='mysql://mnemos:pass@db.example.com:3306/mnemos' \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:latest
```

For the 8.0 test configurations, see the [storage table](../README.md#storage-tested-for-80).
MySQL Community lacks `VECTOR_DISTANCE`. MariaDB supports native vector search.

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

## 2. pip install (compose your own)

Use a Python 3.13 or newer virtual environment. Install the base distribution
from GitLab. Public package names alone cannot install the add-ons.

```sh
git clone --branch v8.1.1 https://gitlab.com/ncz-os/mnemos.git
cd mnemos
python -m pip install -e '.[sqlite]'
```

For the optional reasoning and routing stack, use the commits recorded in
[the release lock file](../.github/addons.lock.json). Run this loop from
the checkout in a POSIX shell.

```sh
for addon in graeae knemon pantheon; do
  revision=$(python -c 'import json,sys; print(json.load(open(".github/addons.lock.json"))[sys.argv[1]])' "$addon") || break
  python -m pip install "git+https://gitlab.com/ncz-os/$addon.git@$revision" || break
done
```

Add driver extras from the same checkout, for example
`python -m pip install -e '.[mysql]'` for MySQL or MariaDB. Db2 and the
optional OpenVINO accelerator require amd64. The `full` bundle excludes OpenVINO.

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

### Run the STIPHOS hive service (separate process)

Install STIPHOS separately for either deployment path.

```sh
python -m pip install 'mnemos-stiphos[mcp] @ git+https://gitlab.com/ncz-os/mnemos-stiphos.git'
uvicorn mnemos.hive_mind.service:app --host 127.0.0.1 --port 8080
```

### Bundles

| Bundle | Expands to |
|---|---|
| `edge` | `aiosqlite`, `sqlite-vec` |
| `server` | `nats`, `persephone`, `pantheon`, `knemon`, `graeae` |
| `ml` | `morpheus`, `kronos`, `apollo`, `artemis`, `hot` |
| `full` | `server` + ML + `edge` + `knossos` (`interop`) + all three add-on dists |
| `enterprise` | `oracle`, `db2`, `mysql` |

### Adding a subsystem later

```bash
python -m pip install -e '.[docling]'  # optional heavy document conversion
systemctl restart mnemos
python -c "import docling"             # verify Docling is importable (mnemos doctor does not check docling)
mnemos doctor                          # reports host accelerators and installed extras/bundles
```

---

## Embedding model

The model is downloaded on the first start and is not part of the image. Keep
`/data` on a volume so it is downloaded once. A new store uses `bge-m3`; set
`MNEMOS_EMBED_MODEL` before the first start to choose another. An existing
store keeps the model it has. Choices, offline installs and moving to another
model: [docs/EMBEDDING_MODEL.md](EMBEDDING_MODEL.md).

---

## Backend selection precedence

Highest precedence first:

1. `MNEMOS_DATABASE_DSN` (preferred — single DSN, scheme picks the backend)
2. Explicit backend name (`MNEMOS_PERSISTENCE_BACKEND` or `PG_BACKEND`)
3. `ORACLE_DSN` or `DB2_DSN`
4. Explicit PostgreSQL connection settings
5. Configured backend other than `auto`, then an implicit DSN scheme
6. Profile defaults (PostgreSQL for server, SQLite for edge or dev)

DSN scheme detection:

| Scheme | Backend |
|---|---|
| `postgres://…` / `postgresql://…` | PostgreSQL + pgvector |
| `oracle://…` / `oracle+oracledb://…` | Oracle Database 26ai |
| `db2://…` / `ibm_db2://…` / `db2+ibm_db://…` | IBM Db2 12.1.5 |
| `mysql://…` | MySQL 9.0+ |
| `mariadb://…` | MariaDB 11.7+ |
| `sqlite:///…` | SQLite + sqlite-vec |

---

## Enterprise backends (Oracle Database 26ai + IBM Db2 12.1.5)

Both implement the same `PersistenceBackend` ABC (EPIMONE,
`mnemos/persistence/base.py`) and are exercised by `tests/test_persistence_parity.py`.

### Oracle Database 26ai

The `oracledb` driver is **thin mode by default** — no Oracle Instant Client
required, so Oracle works on `ghcr.io/ncz-os/mnemos-enterprise` (both amd64 and
arm64). The vector column is `VECTOR({{embedding_dim}}, FLOAT32)` (default
`1024` for `bge-m3`). MNEMOS creates no Oracle vector index DDL (Oracle semantic
search runs as an exact cosine scan). Migration set:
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

Needs the `mnemos-enterprise` image (or `python -m pip install -e '.[db2]'` on a
host with the Db2 CLI driver). `Db2Backend` runs on Db2 Oracle Compatibility
Mode and overrides `semantic_search` with native Db2 SQL so the DiskANN index
engages. Vector column `VECTOR({{embedding_dim}}, FLOAT32)` (default `1024`);
`VECTOR_DISTANCE(..., EUCLIDEAN)` + `FETCH APPROX FIRST K ROWS ONLY`.

- `db2set DB2_VECTOR_INDEXING=YES` (then `db2stop && db2start`) is **required**
  before the DiskANN index can be created/engaged. `Db2Backend.open()` probes
  this registry setting at startup and exposes `Db2Backend.is_vector_indexing_enabled`.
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
export MNEMOS_DATABASE_DSN='oracle://MNEMOS:pass@db.example.com:1521/service_name'
# 3. Apply migrations on the new backend
mnemos db ensure-schema
# 4. Import
mnemos import --from mpf /tmp/mnemos-backup.mpf.json
```

See [docs/MEMORY_EXPORT_FORMAT.md](MEMORY_EXPORT_FORMAT.md).

---

## Running without tokens on a trusted LAN

The MCP HTTP/SSE edge (`mnemos serve mcp-http` — CLI default port `5003`; pass
`--port 5004` when pairing with `MNEMOS_MCP_PORT` / `mnemos remote status`)
uses the same on/off rule as the REST API, so a home or lab deployment needs no
tokens and has none to leak.

When running the REST API with authentication off (`MNEMOS_AUTH_ENABLED=false`)
on a non-loopback bind — including inside a container, which starts uvicorn
directly on `0.0.0.0` — you must also set
`MNEMOS_ALLOW_UNAUTHENTICATED_NETWORK_BIND=1`. Without it, startup refuses to
expose an unauthenticated root-equivalent API to the network.

| Variable | Values | Default |
|---|---|---|
| `MNEMOS_AUTH_ENABLED` | `true` / `false` | profile: `server` on; `edge`, `personal`, `dev` off. Images built from `Dockerfile.core` (and so the enterprise image on top of it), `Dockerfile.split` and `Dockerfile.oracle` set it to `true` |
| `MNEMOS_ALLOW_UNAUTHENTICATED_NETWORK_BIND` | `1` / `true` / `yes` | unset (required alongside `MNEMOS_AUTH_ENABLED=false` for non-loopback or container binds) |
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
the MCP edge port (`5003` CLI default, or `5004` with `--port 5004`) through a
tunnel, reverse proxy or port forward. Off means anyone
who can reach the port can read and write memories. See
[docs/REMOTE_ACCESS.md](REMOTE_ACCESS.md) for tunnel, VPN/Tailscale, and
reverse-proxy exposure patterns.

Upgrading: an `edge`/`personal`/`dev` deployment that relied on
`MNEMOS_MCP_TOKEN(S)` while REST auth was off now runs the MCP edge without
auth. Set `MNEMOS_MCP_AUTH_ENABLED=true` to keep the old behavior.

## For agents

Machine-readable install instructions (which dist/image to choose for a
requested module set, with copy-paste commands) live in
[`AGENTS.md`](../AGENTS.md) at the repo root.

OAuth providers must return an immutable subject (`sub`, GitHub `id`, or Azure
`oid`). Email-only identities require provider configuration updates and fresh
authentication. Existing email-derived identities are not automatically linked
to a replacement subject; reconcile them through an administrator-approved
account migration before enabling the updated provider.
