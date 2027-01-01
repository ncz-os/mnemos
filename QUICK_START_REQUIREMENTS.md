# MNEMOS Quick Start Requirements

**Applies to**: current v8.1.1 release line
**TL;DR**: Python 3.13+ for package installs, or no host Python at all if you
run the container image. Use SQLite for `edge`/`dev`, or PostgreSQL 16 for
`server` — plus Redis only if you run more than one worker.
**Full Details**: See `SYSTEM_REQUIREMENTS.md`

---

## Container (Fastest Deploy)

```bash
export MNEMOS_API_KEY=$(openssl rand -hex 32)
docker run -p 5002:5002 -v mnemos-data:/data \
  -e MNEMOS_API_KEY="$MNEMOS_API_KEY" \
  ghcr.io/ncz-os/mnemos-enterprise:8.1.1
```

SQLite-backed, no host Python. On a new install with authentication on (the
container default), `MNEMOS_API_KEY` (32+ characters) is registered as the
first root API key while `api_keys` is empty (and ignored once any key exists).
Keep it in `$MNEMOS_API_KEY` to authenticate requests. Pin an exact version
(`:8.1.1`) to keep a fleet on identical code. To run with authentication off on
a non-loopback bind, set both `MNEMOS_AUTH_ENABLED=false` and
`MNEMOS_ALLOW_UNAUTHENTICATED_NETWORK_BIND=1`.

**Total Time**: ~2 minutes

---

## Bare Metal Python Package

### Install (Ubuntu 22.04 LTS)

```bash
# 1. Python (2 minutes)
sudo apt update && sudo apt install -y python3.13 python3.13-venv python3.13-dev

# 2. System dependencies (1 minute)
sudo apt install -y git curl build-essential libpq-dev

# 3. MNEMOS package from the GitLab checkout (2 minutes; not published on PyPI)
git clone --branch v8.1.1 https://gitlab.com/ncz-os/mnemos.git
cd mnemos
python3.13 -m venv ~/.venvs/mnemos
source ~/.venvs/mnemos/bin/activate
python -m pip install -e '.[edge]'

# 4. SQLite-backed dev profile (bind loopback because dev disables auth)
mnemos install --profile dev
mnemos serve --profile dev --host 127.0.0.1
```

For a production `server` profile, add PostgreSQL + pgvector. Add Redis too if
you intend to run more than one worker — the rate-limit and circuit-breaker
counters are process-local without it:

```bash
sudo apt install -y postgresql-16 postgresql-16-pgvector postgresql-client redis-server
git clone --branch v8.1.1 https://gitlab.com/ncz-os/mnemos.git
cd mnemos
python3.13 -m venv venv
source venv/bin/activate
python -m pip install -e '.[server,redis]'
export MNEMOS_PROFILE=server
export RATE_LIMIT_STORAGE_URI=redis://localhost:6379/1
mnemos install --profile server
mnemos serve --profile server
```

**Total Time**: ~15 minutes
**Cost**: Free (if self-hosted)

---

## Docker (Easiest to Deploy)

### Install (Any OS with Docker)

```bash
# 1. Install Docker (5-10 minutes)
curl -fsSL https://get.docker.com | sh
sudo usermod -aG docker $USER

# 2. Clone and configure (5 minutes)
git clone --branch v8.1.1 https://gitlab.com/ncz-os/mnemos.git
cd mnemos
cp .env.example .env
# Required: set a non-empty MNEMOS_API_KEY (32+ chars, e.g. openssl rand -hex 32)
# in .env or export it in your shell before starting Compose.
export MNEMOS_API_KEY=$(openssl rand -hex 32)

# 3. Start (2 minutes)
docker compose up -d

# 4. Verify
docker compose logs mnemos
curl http://localhost:5002/health
```

**Total Time**: ~15 minutes
**Cost**: Free (if self-hosted)

For existing Docker volumes, `docker compose up -d` starts NCZ MNEMOS,
which verifies embedding compatibility before applying the ordered
migrations.

---

## Minimum Hardware

| Component | Minimum | Why |
|-----------|---------|-----|
| CPU | 2 cores | Asyncio tasks, database threads |
| RAM | 4 GB | Python (500MB) + PostgreSQL (1GB) + OS (2.5GB) |
| Disk | 10 GB | Schema (50MB) + data + buffer |
| OS | Linux/macOS/Windows | Python 3.13+ support |

**Viable**: Raspberry Pi 4 (4GB), ASUS NUC, old laptop
**Recommended**: ASUS NUC i5 or better for production

---

## Required Services

```
PostgreSQL 15+
├─ Extensions: pgvector, pgcrypto, uuid-ossp
├─ Port: 5432 (local or remote)
└─ Storage: 10GB+ (depends on data)

Python 3.13+
└─ asyncio, FastAPI, asyncpg, uvicorn

LLM Provider (optional — only needed for GRAEAE consultations; core memory + in-process embeddings need none)
├─ Together AI (free tier: $5/month)
├─ Groq (free tier: unlimited, rate-limited)
├─ OpenAI (pay-as-you-go, ~$0.01-0.10 per query)
├─ Anthropic (pay-as-you-go, ~$0.01-0.10 per query)
└─ Perplexity (pay-as-you-go, ~$0.01-0.10 per query)
```

---

## Configuration (5 Minutes)

**Minimal Setup**:
```bash
# .env
PG_HOST=localhost                    # PostgreSQL server
PG_DATABASE=mnemos                   # Database name
PG_USER=mnemos_user                  # Database user
PG_PASSWORD=mnemos_local             # Database password
MNEMOS_API_KEY=<openssl rand -hex 32> # 32+ chars; registers as first root key on a new install

# Optional LLM Provider (only for GRAEAE consultations)
# TOGETHER_API_KEY=xxx               # OR
# GROQ_API_KEY=xxx                   # OR
# OPENAI_API_KEY=xxx                 # etc.
```

**Optional**:
```bash
GPU_PROVIDER_HOST=http://localhost             # For local LLM (APOLLO fallback)
GPU_PROVIDER_PORT=8000                         # Port for GPU_PROVIDER_HOST
RATE_LIMIT_STORAGE_URI=redis://localhost:6379/1  # Shared rate-limit/circuit-breaker state (multi-worker only)
RATE_LIMIT_ENABLED=true                        # For rate limiting
```

---

## Network Requirements

```
Outbound (MNEMOS to LLM):
  ✅ 443/tcp to api.together.ai OR api.groq.com OR provider
  ✅ 1-10 Mbps bandwidth
  ✅ <500ms latency (OK for up to 2s)

Inbound (Clients to MNEMOS):
  ✅ 5002/tcp (required)
  ✅ Open to world or restricted IPs

Database:
  ✅ 5432/tcp from MNEMOS to PostgreSQL
  ✅ Can be on same machine or remote
```

---

## Performance Expectations

| Task | Time | Notes |
|------|------|-------|
| `/health` check | 10-20ms | Always fast |
| Store memory | 50-200ms | Disk write speed |
| Search memories | 100-500ms | Index size dependent |
| Run consultation | 2-5s | LLM API latency dominates |

---

## Verification (5 minutes)

```bash
# 1. Check Python
python3.13 --version
# Expected: Python 3.13.x or higher

# 2. Check PostgreSQL
psql -U mnemos_user -d mnemos -c "SELECT 1;"
# Expected: returns 1

# 3. Check LLM API
curl https://api.together.ai/status 2>/dev/null | grep -q "ok" && echo "✓ Together AI reachable"
curl https://api.groq.com 2>/dev/null | grep -q "html" && echo "✓ Groq reachable"

# 4. Check MNEMOS
curl http://localhost:5002/health | jq '.version'
# Expected: matches the checked-out tag or branch build
```

---

## Cost Estimates

### Self-Hosted (Bare Metal or VPS)

| Scale | Hardware | Cost/Month | Notes |
|-------|----------|-----------|-------|
| Dev | Old laptop | $0 | Free if you own hardware |
| Small | Raspberry Pi 4 | $0 | Free, just buy Pi once ($100) |
| Medium | VPS 4GB | $20-30 | DigitalOcean, Linode, AWS |
| Large | VPS 16GB | $100-200 | Multiple servers, database replicas |

### LLM Provider (Per Month, Assuming 1000 queries)

| Provider | Free Tier | Cost/1000 queries |
|----------|-----------|-------------------|
| Groq | ✅ Unlimited (rate-limited) | $0 |
| Together AI | ✅ $5 credit | $5-20 |
| OpenAI | ❌ No free | $10-30 |
| Anthropic | ❌ No free | $10-30 |

---

## Scaling Path

```
Development (Single Machine)
├─ Cost: $0-30/month
├─ Hardware: 4GB RAM, 2 cores
├─ Supports: 10K memories
└─ Example: Raspberry Pi or old laptop

Small Production (Single VPS)
├─ Cost: $30-50/month
├─ Hardware: 8GB RAM, 4 cores, 50GB SSD
├─ Supports: 100K memories
└─ Example: DigitalOcean Standard, Linode 8GB

Medium Production (PostgreSQL + Replicas)
├─ Cost: $200-400/month
├─ Hardware: Multiple servers, 16GB RAM each
├─ Supports: 1M memories
└─ Example: AWS RDS + EC2 instances

Large Production (Distributed System)
├─ Cost: $500+/month
├─ Hardware: Load balancer, multiple API servers, database cluster
├─ Supports: 10M+ memories, high availability
└─ Example: Kubernetes cluster, managed database service
```

---

## Troubleshooting

**"ModuleNotFoundError: No module named 'fastapi'"**
```bash
pip install -e .
# or: pip install -r requirements.txt
```

**"psql: error: connection to server at "localhost"**
```bash
# PostgreSQL not running
sudo systemctl start postgresql  # Linux
brew services start postgresql  # macOS
docker compose up postgres      # Docker
```

**"MNEMOS_API_KEY not set"**
```bash
export MNEMOS_API_KEY=$(openssl rand -hex 32)
# or add to .env file (32+ characters)
```

**"Port 5002 already in use"**
```bash
lsof -i :5002
kill -9 <PID>
# or use a different port: mnemos serve --profile dev --host 127.0.0.1 --port 5003
```

**"Connection timeout to api.together.ai"**
```bash
# Check internet: ping 8.8.8.8
# Check firewall: curl https://api.together.ai
# Check API key: grep TOGETHER_API_KEY .env
```

---

## Next Steps

1. **Review Full Requirements**: `SYSTEM_REQUIREMENTS.md` (detailed info)
2. **Deploy**: Choose bare metal or Docker above
3. **Configure**: Edit `.env` with your API keys
4. **Verify**: Run verification commands above
5. **Test**: `curl http://localhost:5002/health`
6. **Use**: See `DEPLOYMENT.md` for usage examples

---

## Files to Read

| File | Purpose |
|------|---------|
| `SYSTEM_REQUIREMENTS.md` | Complete system requirements (this expanded version) |
| `DEPLOYMENT.md` | How to deploy to production |
| `docs/OPERATIONS.md` | Runbooks and verification via `mnemos doctor` / `/health` |
| `.env.example` | Configuration template |
| `README.md` | General project info |

---

## Support

- **Issues**: https://gitlab.com/ncz-os/mnemos/-/issues
- **Documentation**: https://gitlab.com/ncz-os/mnemos#readme
- **Community**: Discord/Slack (if applicable)

---

**Version**: v8.1.1
