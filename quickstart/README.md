# NCZ MNEMOS quickstart for free database backends

Persistent, semantically-searchable **agent memory** on a **free database** — no proprietary
vector store, no cloud lock-in. One mnemos image runs on any of four free, officially-published
databases with a native vector type; an AI coding agent (Claude, Cursor, Codex, …) reads and
writes this memory over **MCP**.

Self-contained and CPU-only: pick a backend, two commands, and you have durable cross-session
memory on a laptop. This is also the reference deployment for the *"mnemos on Db2 12.1.5"* IBM
TechXchange write-up — **we lead with Db2** (see why in [`docs/BACKENDS.md`](docs/BACKENDS.md)).

---

## Backends (pick one — all free, all official containers)

| Profile | Engine | Why |
|---|---|---|
| **`db2`** | IBM Db2 Community Edition | **Recommended** — native `VECTOR` + vector index, fewest CE limits |
| `oracle` | Oracle AI Database 26ai **Free** | AI Vector Search (EE-eval note in BACKENDS.md) |
| `postgres` | PostgreSQL + pgvector | pure open source, most familiar |
| `mariadb` | MariaDB 11.7+ | pure open source, no vendor tiers |

Same `ghcr.io/ncz-os/mnemos-enterprise` image for all (it carries every backend's driver);
shared CPU **bge-m3** embedder (1024-dim). No GPU.

## Prerequisites
Docker + Docker Compose · ~6 GB RAM free (Db2/Oracle first-boot is the heavy part) · no GPU.

**Embeddings run on CPU** — the bundled `embed` service is llama.cpp serving **bge-m3** (1024-dim).
On first boot it **downloads the GGUF model** (`gpustack/bge-m3-GGUF:Q8_0`, ~600 MB from Hugging
Face), so the very first store may wait ~1–2 min for the embedder to finish loading; it's cached
for subsequent runs. No GPU or embedding API key required. (To use your own OpenAI-compatible
embedder instead, such as another llama.cpp or a hanzo server, set the endpoint URL, model name, and
output width together. See `.env.example`.)

## Run it

Copy `.env.example` to `.env`. Set `DB_PASSWORD` for the chosen database and
set `MNEMOS_API_KEY` to a bearer token (32+ characters) generated with
`openssl rand -hex 32`. On a new install with authentication on, the server
registers `MNEMOS_API_KEY` as the first root API key while the `api_keys` table
is empty (and ignores it once any key exists). Every profile uses that key for
authenticated REST requests.

```bash
docker compose --profile db2 up -d      # or: oracle | postgres | mariadb
./scripts/init-db2-vectors.sh           # Db2 ONLY, one-time (enable Db2 VECTOR datatype + vector indexing)
curl -s localhost:5002/health           # {"status":"healthy",...}
```

Switching backends: `docker compose --profile <old> down`, then `--profile <new> up -d`.

## Prove it (store → semantic recall) — same for every backend

Set `MNEMOS_API_KEY` in your shell to the same value as in `.env`.

```bash
curl -s localhost:5002/v1/memories -H 'content-type: application/json' \
  -H "Authorization: Bearer $MNEMOS_API_KEY" \
  -d '{"content":"mnemos stores agent memory in a free database with a native vector type","category":"reference"}'

# NOTE: the field is  "semantic": true  (NOT mode:"semantic")
curl -s localhost:5002/v1/memories/search -H 'content-type: application/json' \
  -H "Authorization: Bearer $MNEMOS_API_KEY" \
  -d '{"query":"where does mnemos keep memory","limit":3,"semantic":true}'
```

You get the memory back with a relevance score — served by the backend's native vector search.

---

## The one config rule (applies to every backend)

mnemos is configured entirely by environment (see `docker-compose.yml`). The rule that decides
whether vector recall works at all:

> **`MNEMOS_EMBEDDING_DIM` must equal the embedder's output dimension.** The env var is
> `MNEMOS_EMBEDDING_DIM` (legacy alias `PG_EMBEDDING_DIM`). bge-m3 → `1024`,
> nomic-embed-text → `768`. Unset, the width follows the configured embedding model
> (bge-m3 → `1024`). **`MNEMOS_DATABASE_EMBEDDING_DIM` is NOT a recognized key** — set
> it and the width silently falls back to the model default, the schema builds
> `VECTOR(1024)` (or whatever the model implies), and every store against a mismatched
> embedder fails with a vector-dimension cast error.

Per-backend DSNs, the Db2/Oracle vector-mode specifics, and the Oracle-EE licensing note are in
[`docs/BACKENDS.md`](docs/BACKENDS.md). The search field is the boolean **`semantic: true`**
(an unknown `mode` is silently ignored → keyword results). Default relevance floor `0.65`.

Point at an **external** database (drop the DB service from compose): set
`MNEMOS_DATABASE_DSN` accordingly — mnemos self-provisions its schema on first connect.

## Next
- **Wire your AI agent** → [`docs/AGENTS.md`](docs/AGENTS.md) (Claude Code · Cursor · Codex, over MCP).
- **Import memory / documents** → [`docs/MIF-MIGRATION.md`](docs/MIF-MIGRATION.md)
  (MIF portable-memory + IBM Docling document ingestion).

## License / provenance
mnemos is open source (`gitlab.com/ncz-os/mnemos`). Db2 CE (`LICENSE=accept`), Oracle AI Database 26ai Free,
PostgreSQL, and MariaDB are all free under their respective licenses.
