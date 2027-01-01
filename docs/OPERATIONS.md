# NCZ MNEMOS Operations — Multi-Node Deployment & Maintenance

**Status:** Canonical (v8.1.1 production line)
**Audience:** Operators, SREs, release engineers
**Scope:** Continuous operation and maintenance of MNEMOS production + staging + test clusters

---

## 1. Overview

This document specifies the operational practices for running MNEMOS across multiple physical nodes. MNEMOS ships as split Python distributions (`mnemos-core` plus optional add-on distributions such as `mnemos-graeae`, `mnemos-knemon`, and `mnemos-pantheon`, bundled together in `ghcr.io/ncz-os/mnemos-enterprise`); production deployment spans at least three tiers — production (pg-host + gpu-host), staging (oracle-host), and test (ephemeral docker-compose + test database). The topology is fronted by a load balancer (nginx on nas-host), backed by a replicated PostgreSQL cluster (pgha-primary + pgha-standby), and capable of federation (peer-to-peer memory sync with sister MNEMOS deployments).

This doc covers:
- Topology and roles (what runs where)
- Release cadence and promotion path (feature → staging → production)
- Schema migrations (safe sequencing, idempotency, replication)
- Backup and disaster recovery
- Monitoring and alerting (current state + required additions)
- Blue-green deployment pattern (how to upgrade prod zero-downtime)
- Drift detection (catching version skew and stale containers)
- Federation health (peer heartbeat, detection of silent failures)

What this doc does NOT cover:
- Application code (see `ROADMAP.md` for forward-looking scope)
- High-level architecture (see `README.md` and `docs/MEMORY_ARCHITECTURE.md`)
- User-facing API (see `API_DOCUMENTATION.md` (root) and `docs/SPECIFICATION.md`)

**Version placeholders:** shell examples use `$MNEMOS_VERSION` for the release being
deployed; prose and tables use `<current-version>`. Resolve it from the checkout:

```bash
MNEMOS_VERSION=$(python -c "from mnemos._version import __version__; print(__version__)")
```

---

## 2. Topology

### 2.1 Diagram and physical nodes

```
                        nas-host
                         nginx LB
                         :80/:443
                      ____|____
                     /         \
                    /           \
              pg-host          gpu-host
              prod             dark prod / GPU host
              pg16 primary     standby + inference
              pgha-primary     + GPU inference (ports 8080/8081)
                    |
                    | replication
                    |
                pgha-standby
                (gpu-host pg16)


              oracle-host
              staging / restore-drill target
              Runs latest cut during release drills
              GPU calls proxy to gpu-host
```

### 2.2 Per-node roles

| Host | IP | OS | CPU | RAM | GPU | Role | MNEMOS version | Status |
|---|---|---|---|---|---|---|---|---|
| **pg-host** | <host> | Ubuntu 22.04 | 12-core | 30GB | — | Primary (prod, pg16) + GRAEAE + CNXN | current stable tag | ✅ Operational |
| **gpu-host** | <host> | Debian 12 | 24-core | 125GB | yes | Secondary/dark prod (pg16 standby) + GPU inference | current stable tag | ✅ Operational |
| **oracle-host** | <host> | Debian 12 | 4-core | 60GB | — | Staging + restore-drill target | latest cut / release drills | ✅ Used for drills |
| **nas-host** | <host> | TrueNAS | — | — | — | NFS + git origin (planned: LB) | nginx 1.26 (TrueNAS UI proxy only) | ✅ Running |

### 2.3 Network & authentication

> **Load-balancer prerequisite:** The nginx running on nas-host is the TrueNAS web UI proxy, **NOT** a MNEMOS HTTP load balancer — its `proxy_pass` entries route to TrueNAS middleware on loopback. Until a real LB is stood up in front of MNEMOS, clients hit pg-host `<host>:5002` directly and gpu-host `:5003` runs as *dark prod* (up but not externally routed). A real LB is a **prerequisite** for the blue-green deploy pattern in §4 to work as written; without one, "drain a node" means "stop sending it traffic from clients you control" — there is no upstream pool to manipulate.

- **External (planned):** nas-host nginx LB listens on :80 (http) and :443 (https); backends are pg-host + gpu-host on private :5002 + :5003. Status: NOT YET CONFIGURED.
- **External (today):** Clients hit pg-host `<host>:5002` directly. No fronting LB.
- **Internal:** Backends communicate directly with each other via private IP; no SSH tunneling needed
- **Database:** PostgreSQL unix-socket on same host; replication via TCP between pg-host and gpu-host
- **Auth:** Bearer token in `Authorization: Bearer <token>` header; token validation done by FastAPI dependency `get_current_user` in `mnemos/api/dependencies.py`
- **Federation:** Peer-to-peer sync uses HTTP + bearer tokens; same auth model as client API

---

## 3. Three-tier version policy

Production MNEMOS runs on a **canary + ratchet** model: new features bake in staging before any production promotion.

| Tier | Host(s) | Version target | Stability | Deployment source |
|---|---|---|---|---|
| **Prod** | pg-host + gpu-host | latest stable tag (`v<current-version>`) | GA, no alpha/beta | git tag, N+1 weeks after staging bake |
| **Staging** | oracle-host | *latest cut* / next release branch | alpha/rc, real federation | release branch, merged + tagged |
| **Test** | docker-compose + mnemos-test-pg on gpu-host | *feature branches* | ephemeral, parallel | PR builds via CI, cleaned up post-merge |

**Promotion path:**
```
feature branch (local dev)
    ↓ (git push)
master (alpha tag + CI) → deploy oracle-host
    ↓ (1–2 weeks bake with real federation + load)
stable tag → blue-green upgrade pg-host + gpu-host → both prod
    ↓ (ongoing)
oracle-host continues to lead (tests features for next release)
```

**Version skew tolerance:** Prod nodes may be at different versions for up to 2 hours during a blue-green upgrade (one node rolling). Staging may lag prod by 1–2 weeks. Test is ephemeral (no SLA).

---

## 4. Release workflow

### 4.1 Merge to master (alpha stage)

When a feature branch is merged to master:
1. CI runs (lint + unit tests + integration tests on the gpu-host pg16 test instance)
2. On success, tag `v<major>.<minor>.<patch>-alpha.<N>` (i.e. `v$MNEMOS_VERSION-alpha.<N>`)
3. Push the tag to every configured git remote (canonical forge + mirrors)
4. Changelog updated in `CHANGELOG.md` with link to alpha tag
5. Pushing a `vX.Y.Z` tag triggers `.github/workflows/release-images.yml`, which builds
   amd64 + arm64 and publishes the single supported container package,
   `ghcr.io/ncz-os/mnemos-enterprise`, as a tagged multi-arch manifest. The core and
   everything layers are intermediate build stages and are never pushed.

### 4.2 Deploy to oracle-host (staging bake)

After alpha tag, deploy to staging:
```bash
# On oracle-host via SSH
TAG="v$MNEMOS_VERSION-alpha.1"
ssh root@<host> "
  cd /opt/mnemos && \
  git fetch origin $TAG && \
  git checkout $TAG && \
  pip install -e . && \
  systemctl restart mnemos
"

# Verify
curl http://<host>:5002/health
# Expected: HTTP 200, "status": "healthy", and "version" equal to the tag just deployed
```

Staging runs for 1–2 weeks. During this period:
- Federation sync is tested (oracle-host pulls from pg-host and vice versa)
- Real-world query patterns exercised
- Any regressions caught before production

### 4.3 Tag stable + blue-green deploy (production)

When staging is ready, tag stable:
```bash
git tag -a "v$MNEMOS_VERSION" -m "MNEMOS v$MNEMOS_VERSION — stable" <sha>
for remote in $(git remote); do
  git push "$remote" "v$MNEMOS_VERSION"
done
```

Then deploy the application builds in order. For a schema change, schedule a
write pause across both nodes and their workers. Keep writes paused from the
pre-upgrade backup through the smoke checks and the rollback decision. Capture
the recovery set in §5.3 before applying migrations.
Stop at any failed step. Keep traffic and workers paused until the upgrade
or the recovery procedure below has been verified.

**Phase 1: Drain pg-host from LB**
```bash
# On nas-host nginx
ssh root@<host> "
  # Edit /etc/nginx/sites-enabled/mnemos-upstream (or equivalent)
  # Change pg-host entry from 'up' to 'down' (comment it out)
  nginx -s reload
  # Verify: curl http://localhost/ routes only to gpu-host
"
```

**Phase 2: Upgrade pg-host**
```bash
# On pg-host
ssh root@<host> "
  set -e
  # Upgrade
  cd /opt/mnemos
  git fetch origin v$MNEMOS_VERSION
  git checkout v$MNEMOS_VERSION
  pip install -e .

  # Run migrations (see §5 for safety checks)
  python -m mnemos.installer --upgrade

  # Restart
  systemctl restart mnemos

  # Verify
  curl -fsS http://localhost:5002/health
"
```

**Phase 3: Smoke test pg-host**
```bash
# List memories while writes are paused. Search updates recall counters.
curl -fsS "http://<host>:5002/v1/memories?limit=5" \
  -H "Authorization: Bearer $TOKEN"
# Check the count and visible records against the expected access for this user.
```

**Phase 4: Rejoin pg-host to LB**
```bash
ssh root@<host> "
  nginx config: re-enable pg-host entry
  nginx -s reload
"
```

**Phase 5: Repeat for gpu-host**
```bash
# Drain gpu-host, upgrade the application, wait for WAL replay and smoke-test.
# Apply migrations on the primary only (see §5.4).
# Rejoin the load balancer before resuming writes on the upgraded deployment.
```

**Rollback after a schema change**

NCZ MNEMOS has no general in-place database downgrade.

1. Stop application traffic, background workers and federation writes on
   both nodes. Preserve the upgraded database and logs for recovery.
2. Account for writes after the backup. Record any maintenance or test writes
   made during the pause. If writes have resumed, capture the later changes
   and agree which to replay or recover before restoring the backup.
3. Restore the verified pre-upgrade database or volume on the primary, then
   restore its matching configuration and keys and deploy the previous build.
4. Recover the standby from the same pre-upgrade recovery point or re-seed it
   from the restored primary. Verify replication follows the restored primary
   and has caught up before allowing either node to serve traffic.
5. Verify health, authenticated reads and the expected access and data state
   on both nodes. Rejoin the load balancer and resume workers and writes.

---

## 5. Schema migration cadence

### 5.1 Idempotency requirement

Every migration must be **safely re-runnable without data loss or corruption**. This means:

- `CREATE TABLE IF NOT EXISTS` (never bare `CREATE TABLE`)
- `CREATE INDEX IF NOT EXISTS` (never bare `CREATE INDEX`)
- `CREATE OR REPLACE FUNCTION` (never `CREATE FUNCTION` without `OR REPLACE`)
- For column additions: `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` (PostgreSQL 10+)
- For column drops: wrap in a function with exception handling, or use conditional logic

**Validation:** Prove idempotency before shipping a migration — apply it twice against a
test database and confirm schema and data are unchanged the second time. Migrations such
as `mnemos/db_migrations/migrations_charon_trigger_guard.sql` are written to this
standard and are safe to re-run.

### 5.2 Migration execution

For bare-metal or systemd deployments with a local installer-managed
PostgreSQL database, run the complete upgrade from the target build using the
deployment's configured database settings:

```bash
python -m mnemos.installer --upgrade
```

The installer runs the database preflight and ordered migrations with the
local PostgreSQL superuser. For a DSN-managed deployment, use the target
build's `mnemos db ensure-schema` with the service configuration and a schema
owner connection. Existing Docker volumes follow the preflight and startup
sequence in [Production deployment](DEPLOY_PRODUCTION.md).

### 5.3 Pre-migration backup (mandatory)

Before any production migration, pause writes and save the exact running
build or image digest, service configuration and keys with the matching
database backup or volume snapshot. Keep the recovery set accessible to the
operators restoring both nodes.

```bash
# Full dump to NFS (preserves both schema and data)
set -eo pipefail
DUMP=/mnt/backups/mnemos/pre-v$MNEMOS_VERSION-$(date +%Y%m%d_%H%M%S).sql.gz
pg_dump -U postgres mnemos | gzip > "$DUMP"

# Verify dump
gunzip -t "$DUMP"
# (should exit 0 with no errors)
```

Verify that the backup restores into an isolated database and that the
previous build can read it with the saved configuration and keys. Record the
backup's recovery point and the standby recovery plan before proceeding.

### 5.4 Replication and migration propagation

MNEMOS uses **streaming replication** from pg-host (primary) to gpu-host (standby). Schema changes propagate **automatically via WAL** — the standby does not apply migrations independently.

Consequence: After upgrading pg-host to a new version with a new migration:
1. pg-host runs the migration (superuser-privileged)
2. Changes enter the WAL stream
3. gpu-host replays the WAL through the migration's commit
4. Upgrade and validate the standby application against the migrated schema

Do not attempt to run a migration directly on the standby.

### 5.5 Trigger replacement migration (same-memory parent guard)

The complete runner in §5.2 installs the current snapshot function from
`0102_version_snapshot_live_parent.sql`. Check its installed definition in
the service's database and schema:

```sql
SELECT pg_get_functiondef('mnemos_version_snapshot()'::regprocedure);
```

Compare the definition with migration `0102`, including the same-memory
parent checks and the INSERT branch that advances the main version number
when recreating a memory with retained history.

### 5.6 `MN001` / HTTP 409 branch reconciliation

`MN001` means the trigger found broken branch state while resolving the
parent for an UPDATE or DELETE. The API maps it to HTTP 409 through
`handle_trigger_pgerror` (`mnemos/core/visibility.py`).

Causes:

- `memory_branches` row is missing for the memory + branch.
- `memory_branches.head_version_id` is `NULL`.
- `head_version_id` points at a `memory_versions.id` from another memory.
- The branch row disappeared before the trigger could advance HEAD.

Inspection query:

```sql
SELECT
  mb.memory_id,
  mb.name,
  mb.head_version_id,
  mv.memory_id AS head_memory_id,
  mv.version_num,
  mv.commit_hash
FROM memory_branches mb
LEFT JOIN memory_versions mv ON mv.id = mb.head_version_id
WHERE mb.memory_id = '<memory_id>'
ORDER BY mb.name;
```

Reconciliation procedure:

1. Confirm the intended branch and memory ID from the failing request or logs.
2. If the branch row is missing, reconstruct it only from a
   `memory_versions` row with the same `memory_id`.
3. If `head_version_id` is `NULL`, set it to the highest intended
   visible version for that branch and memory.
4. If `head_memory_id != memory_id`, do not keep the foreign pointer.
   Choose a same-memory version row or quarantine the branch until the
   restore/import that created the pointer is understood.
5. Retry the original write after the branch row resolves to a
   same-memory version.

Do not repair by reusing another memory's version ID. The trigger raises
`MN001` precisely so corrupt ancestry surfaces instead of being hidden by
the next normal write.

---

## 6. Backup and disaster recovery

### 6.1 Automated daily backup

Daily automated backup at **03:00 UTC** to nas-host NFS:

```bash
# Cron on pg-host (or nas-host as a separate job)
0 3 * * * pg_dump -U postgres mnemos | gzip > \
  /mnt/backups/mnemos/daily-$(date +\%Y\%m\%d-\%H\%M\%S).sql.gz && \
  find /mnt/backups/mnemos/ -name 'daily-*.sql.gz' -mtime +30 -delete
```

**Retention:** 30 days rolling (oldest backup is ~29 days old at any given time).

### 6.2 Pre-migration snapshot (explicit)

In addition to daily backup, take an explicit snapshot before any production migration:

```bash
# Named for traceability
pg_dump -U postgres mnemos | gzip > \
  /mnt/backups/mnemos/<version>-pre-<datestamp>.sql.gz
```

### 6.3 Restore procedure (quarterly drill)

Run the restore drill quarterly and before any high-risk schema work. The full
dev↔prod MPF procedure is in `docs/RESTORE-DRILL.md`; the short form below restores a
dump to the staging host.

To restore from backup to oracle-host (test/staging host):

```bash
# 1. Get latest backup
BACKUP=$(ls -t /mnt/backups/mnemos/daily-*.sql.gz | head -1)

# 2. Verify integrity
gunzip -t $BACKUP

# 3. Create test database on oracle-host
ssh root@<host> "createdb -U postgres mnemos_restore_test"

# 4. Restore
ssh root@<host> \
  "gunzip < $BACKUP | psql -U postgres -d mnemos_restore_test"

# 5. Verify app can read (point a staging instance at mnemos_restore_test)
curl -fsS "http://<host>:5002/v1/memories?limit=5" \
  -H "Authorization: Bearer $TOKEN"

# 6. Cleanup
ssh root@<host> "dropdb -U postgres mnemos_restore_test"
```

### 6.4 Important: HA is NOT backup

The pgha-primary/pgha-standby replication layer is **failover**, not **backup**. If corruption is silently written to primary, the standby replicates it. Backups are essential.

---

## 7. Monitoring and alerting

### 7.1 Current state

**Existing monitoring:**
- Grafana + Prometheus + cAdvisor on pg-host
- Per-node `/health` endpoint (returns JSON status + version)
- Optional structured JSON logging via `structlog` (install `.[structlog]` and set `MNEMOS_STRUCTURED_LOGS=true`; plain stdlib logging to stdout → journalctl / docker logs is the default)
- Request-ID correlation via `mnemos/core/observability.py` (soft-optional deps)

**Current gaps:**
- No Slack/Signal/PagerDuty wiring (manual eyeball only)
- No automated alerting on `/health` failures
- No monitoring of replication lag
- No drift detection (version skew between prod nodes)
- No federation peer heartbeat detection

### 7.2 Required alerts (planned)

| Alert | Condition | Action | Severity |
|---|---|---|---|
| **Backend down** | Any node `/health` returns non-200 for >2min | Page on-call | P1 |
| **Replication lag** | `pg_replication_slots` lag >30s | Warn | P2 |
| **Version skew** | Prod nodes at different versions >2h | Warn | P2 |
| **Multiple containers** | Node running 2+ MNEMOS containers | Error (fix immediately) | P1 |
| **Version drift** | Node version ≠ declared target >24h | Warn | P2 |

### 7.3 Health check implementation

Each MNEMOS node exports `/health`:

```bash
curl -H "Authorization: Bearer <token>" \
  http://<host>:5002/health
```

Response (JSON):
```json
{
  "status": "healthy",
  "version": "8.1.1",
  "profile": "server",
  "database_connected": true,
  "distillation_worker": "healthy"
}
```

**Monitoring interval:** 30 seconds (detect failures within ~1 minute).

### 7.4 Dashboard: "What version is running where?"

Simple dashboard (Grafana or custom HTML) that queries each node's `/health` and shows:

```
pg-host:      <current-version>   (prod target)
gpu-host:     <current-version>   (dark prod / GPU host)
oracle-host:  next cut            (staging / restore-drill target)
```

Update frequency: 5 minutes (sufficient for drift detection).

---

## 8. LB drain and rejoin

### 8.1 nas-host nginx configuration

The MNEMOS upstream pool is not yet provisioned (see the load-balancer prerequisite in
§2.3). Stand it up in this shape:

```nginx
upstream mnemos_backends {
    # server <host>:5002 max_fails=2 fail_timeout=10s;  # down (draining)
    server <host>:5003;                                  # up
}

server {
    listen 80;
    location / {
        proxy_pass http://mnemos_backends;
        proxy_connect_timeout 5s;
        proxy_read_timeout 10s;
    }
}
```

### 8.2 Drain procedure

To remove a node from load balancer (e.g., for maintenance):

```bash
# 1. Comment out the node's upstream entry (or mark 'down')
ssh root@<host> "
  sed -i 's/^server <host>:5002/# server <host>:5002/' \
    /etc/nginx/sites-enabled/mnemos-upstream
  nginx -s reload
"

# 2. Verify: health probe succeeds and nginx logs route only to gpu-host
curl -fsS http://<host>/health -v
# (confirm upstream address in nginx access log or an nginx-injected upstream header)

# 3. Wait for existing connections to drain (30–60 sec)
sleep 60

# 4. Proceed with maintenance (upgrade, restart, etc.)
```

### 8.3 Rejoin procedure

After maintenance:

```bash
# 1. Verify node is healthy
curl -H "Authorization: Bearer $TOKEN" \
  http://<host>:5002/health
# Expected: 200 OK, "status": "healthy"

# 2. Re-enable in nginx upstream
ssh root@<host> "
  sed -i 's/^# server <host>:5002/server <host>:5002/' \
    /etc/nginx/sites-enabled/mnemos-upstream
  nginx -s reload
"

# 3. Verify: health probes succeed and nginx routes to both upstreams
for i in {1..5}; do
  curl -fsS http://<host>/health | jq '{status, version, role}'
done
# Check nginx access logs (or an nginx add_header X-Upstream $upstream_addr;) to confirm both pg-host and gpu-host served requests
```

### 8.4 Alternative: health-check-driven drain

Instead of explicit manual drain, nginx can auto-detect failures via health checks:

```nginx
upstream mnemos_backends {
    server <host>:5002 max_fails=2 fail_timeout=10s check interval=5000 rise=2 fall=3;
    server <host>:5003 max_fails=2 fail_timeout=10s check interval=5000 rise=2 fall=3;
}
```

With this config, if a node's `/health` returns non-200 three times in a row, nginx stops routing to it automatically. This requires `ngx_http_upstream_check_module`, which is not part of a stock nginx build — confirm it is compiled in before relying on it.

---

## 9. Drift detection

### 9.1 Problem

Version drift is silent: nothing in the deploy path compares what a node is actually
running against what it is declared to run. The two failure shapes to detect are a node
whose `/health` version differs from its declared target, and a node running more than
one MNEMOS container at once (a leftover dev artifact on a second port still answering
traffic and holding resources).

### 9.2 Solution: weekly version check

Implement `scripts/ops/version_check.sh`:

```bash
#!/bin/bash
# Check each node's version vs. declared target
set -uo pipefail

: "${MNEMOS_VERSION:?set to the declared stable version, e.g. from mnemos/_version.py}"
PG_HOST_DECLARED="$MNEMOS_VERSION"
GPU_HOST_DECLARED="$MNEMOS_VERSION"
ORACLE_HOST_DECLARED="next-cut"

PG_HOST_ACTUAL=$(curl -s http://<host>:5002/health | jq -r .version)
GPU_HOST_ACTUAL=$(curl -s http://<host>:5003/health | jq -r .version)

if [[ "$PG_HOST_ACTUAL" != "$PG_HOST_DECLARED" ]]; then
  echo "DRIFT: pg-host actual=$PG_HOST_ACTUAL, declared=$PG_HOST_DECLARED"
  logger -t mnemos-drift "pg-host version mismatch"
fi

if [[ "$GPU_HOST_ACTUAL" != "$GPU_HOST_DECLARED" ]]; then
  echo "DRIFT: gpu-host actual=$GPU_HOST_ACTUAL, declared=$GPU_HOST_DECLARED"
  logger -t mnemos-drift "gpu-host version mismatch"
fi
```

**Run:** Weekly via cron (e.g., `0 8 * * 1` Monday morning).

### 9.3 Container cleanup

Quarterly, audit running containers on each node and retire stale ones:

```bash
# On gpu-host (find stale MNEMOS containers, running and exited)
docker ps -a --format 'table {{.Names}}\t{{.Status}}\t{{.Image}}' | grep mnemos

# A stale artifact looks like a dev container from a superseded release still
# present alongside the prod one:
#   mnemos-<old-version>-dev   Exited (137) 3 weeks ago   ghcr.io/ncz-os/mnemos-enterprise:<old-version>

# Remove the container, then the image it pinned:
docker rm mnemos-<old-version>-dev
docker rmi ghcr.io/ncz-os/mnemos-enterprise:<old-version>
```

---

## 10. GitHub platform incident response

If the project's GitHub account becomes unreachable for pushes, run this diagnostic before assuming rate-limit / billing / outage:

| Check | Result if T&S-restricted |
|---|---|
| `curl -H "Authorization: token $GH_TOKEN" https://api.github.com/rate_limit` | All headroom unused — NOT rate-limit |
| `curl -H "Authorization: token $GH_TOKEN" https://api.github.com/user` | 200 OK — auth still works |
| `curl https://api.github.com/users/<account>` (no auth) | 404 even though account exists — the tell |
| GitHub UI banner | "Plan upgrades blocked" + future-dated "reset" → enforcement, not billing |

The combination `rate-limit-clean + auth-works + public-404` = T&S account-hide. NOT rate-limit, NOT billing.

**Resolution path:**
1. Open a platform-enforcement escalation through an established contact; routine billing or quota issues go through https://support.github.com/ first
2. Continue development on GitLab + the NFS bare repos for the duration (NEVER create new GitHub repos, branches, or gists during the window — that confirms the abuse heuristic)
3. Resume GitHub pushes only after the restriction is lifted

Escalation goodwill is finite — reserve the channel for genuine platform enforcement. Independently, keep push cadence modest (a handful of PRs per upstream per day, paced force-pushes) so the heuristic is never tripped in the first place.

---

## 11. Federation health

### 11.1 Architecture

Federation (peer-to-peer memory sync) is specified in `mnemos/api/routes/federation.py`. Key points:

- Each MNEMOS node maintains a `federation_peers` table (schema in `mnemos/db_migrations/migrations_v3_federation.sql`)
- Sync is **pull-based:** node A asks node B for updates since the last sync point
- Compound-cursor pagination over `(updated, id)` (not full-dump on every sync)
- Schema-compat preflight, restore drills, and the stable compound cursor are
  validated; peer heartbeat and per-peer ACL remain future work
- NATS carries federation *nudges*, not content; the authorized HTTP feed
  (`GET /v1/federation/feed`) remains the transfer path. See
  `docs/NATS_OPERATIONS.md` for subject layout and account scoping.

### 11.2 What happens when a peer is unreachable

Currently: the worker (`federation_worker_loop` in `mnemos/domain/federation.py`)
polls for due peers every 60 seconds, syncs each peer on its configured
`sync_interval_secs` (default `300` seconds / 5 minutes), and backs off retries
for unreachable peers. **No active heartbeat.**

Risk: Silent failure — if a peer goes down, the primary only detects it on the
next scheduled sync pass.

### 11.3 Required: Peer heartbeat detection

Implement lightweight heartbeat check in `mnemos/domain/federation.py`:

```python
async def check_peer_health(peer_url: str, token: str, timeout: int = 5) -> bool:
    """Return True if peer is responsive, False otherwise."""
    try:
        async with make_untrusted_client(timeout=timeout) as client:
            response = await client.get(
                f"{peer_url}/health",
                headers={"Authorization": f"Bearer {token}"}
            )
            return response.status_code == 200
    except Exception:
        return False
```

Wire into `federation_worker_loop` (`mnemos/domain/federation.py`):

```python
# Inside federation_worker_loop()
if not await check_peer_health(peer["url"], peer["token"]):
    logger.warning("peer %s unreachable; escalate", peer["name"])
    # Alert + metric increment
```

---

## 12. Pre-flight checklist for any production change

Use this checklist before **any** deployment, upgrade, or migration on pg-host or gpu-host:

- [ ] **Version state:** Confirm current version on each prod node
  ```bash
  curl -H "Authorization: Bearer $TOKEN" \
    http://<host>:5002/health | jq .version
  ```

- [ ] **Replication lag:** Verify replication is current (<30s lag)
  ```bash
  psql -U postgres -d mnemos -c \
    "SELECT slot_name, restart_lsn, confirmed_flush_lsn FROM pg_replication_slots;"
  ```

- [ ] **Pre-change backup:** Pause writes across the deployment and take a
  database backup or volume snapshot. Save the matching configuration and keys.
  ```bash
  pg_dump -U postgres mnemos | gzip > \
    /mnt/backups/mnemos/pre-<version>-<date>.sql.gz
  ```

- [ ] **Rollback path verified:** Record the previous build or image digest,
  verify the matching recovery set by restoring it in isolation, and document
  how to recover writes after the backup and re-seed or recover the standby.
  ```bash
  # Save for rollback — the tag currently deployed, before the upgrade:
  ROLLBACK_TAG=$(git -C /opt/mnemos describe --tags --abbrev=0)
  ```

- [ ] **Migration path selected:** Run the complete upgrade in §5.2 and
  check the installed snapshot function in §5.5. For Docker, confirm
  migrations completed in the server startup logs.
  ```bash
  docker compose logs mnemos
  ```

- [ ] **LB has healthy peer:** Verify the OTHER prod node is healthy and receiving traffic
  ```bash
  curl -H "Authorization: Bearer $TOKEN" \
    http://<host>:5003/health
  ```

- [ ] **Notification sent:** Inform any on-call + relevant teams (Slack, Signal, etc. — currently manual)

- [ ] **Scheduled outside peak:** Confirm no major known user activity (check calendar, ask stakeholders)
  - Typical low-activity windows: 02:00–06:00 UTC, weekend

---

## 13. Deployment artifacts (planned)

The following three shell scripts codify operational patterns and reduce manual error. **Current status:** Not yet written (specifications follow).

### 13.1 `scripts/ops/version_check.sh`

**Purpose:** Detect version drift between actual and declared.

**Inputs:** `PG_HOST_DECLARED`, `GPU_HOST_DECLARED` (environment vars or config file).

**Outputs:** Logs mismatches to syslog `mnemos-drift` tag.

**Success criteria:**
- [ ] Runs without errors
- [ ] Detects if prod node is >1 version behind declared target
- [ ] Detects if staging node is ahead of prod by >2 weeks
- [ ] Can be run by non-root user (reads `/health`, no privileged operations)
- [ ] CI test: run against mock `/health` responses, verify alert detection

### 13.2 `scripts/ops/migration_apply.sh`

**Purpose:** Safe migration wrapper (backup → apply → smoke → rollback on fail).

**Inputs:** target build, deployment configuration and recovery set location.

**Outputs:** Success/failure message, rollback point saved.

**Sequence:**
1. Pause writers and verify the matching recovery set in §5.3.
2. Run the complete upgrade in §5.2 on the primary.
3. Check the snapshot function and run authenticated read checks.
4. If a check fails, keep traffic paused and follow the recovery procedure in §4.3.
5. Log the result to syslog `mnemos-migration`.

**Success criteria:**
- [ ] Idempotent (can be re-run without additional data loss)
- [ ] Keeps writes paused until the deployment or recovery is verified
- [ ] Uses the configured backend's ordered migration runner
- [ ] Confirms backup viability before applying

### 13.3 `scripts/ops/blue_green_deploy.sh`

**Purpose:** Codifies blue-green upgrade of a single prod node (pg-host or gpu-host).

**Inputs:** node IP, new version tag, LB IP, token.

**Outputs:** Upgrade success/failure, rejoin to LB.

**Sequence:**
1. Drain node from LB (via ssh to nas-host nginx)
2. Take pre-upgrade backup
3. Upgrade MNEMOS code + deps (git checkout, pip install)
4. Run `migration_apply.sh` on the primary only. Wait for WAL replay on the standby.
5. Restart systemd unit or docker container
6. Smoke test (curl `/health`)
7. Rejoin LB
8. Wait 2 minutes, verify traffic flowing

**Success criteria:**
- [ ] Coordinates the primary and standby during a schema change
- [ ] Keeps traffic paused on smoke failure until recovery is verified
- [ ] Idempotent (safe to re-run if partial failure)
- [ ] Works for both systemd (pg-host) and docker (gpu-host) deployments
- [ ] End-to-end test: upgrade oracle-host successfully, then pg-host in lower env

---

## 14. Open questions and known gaps

| Item | Status | Impact | Owner | Target |
|---|---|---|---|---|
| MNEMOS LB upstream on nas-host | ⏳ Not provisioned | No upstream pool to drain; blue-green is manual | ops | Next cycle |
| Health-check probe interval/timeout | ⏳ Unconfirmed | Unknown whether nginx can auto-detect backend failure | ops | Next cycle |
| Stale container cleanup on gpu-host | ⏳ Planned | Superseded dev containers hold GPU memory | ops | Quarterly pass |
| Restore drill | ✅ Documented and exercised | Repeat quarterly; not a substitute for backup monitoring | ops | Quarterly |
| Slack/Signal alerting | ⏳ Not wired | On-call relies on manual checking | ops | Next release |
| Federation peer heartbeat | ⏳ No detection | Silent failure if peer unreachable >1h | dev | Next release |
| oracle-host deployment | ✅ Used for restore/schema drills | Keep as staging proving ground | ops+dev | Ongoing |
| Version check script | ⏳ Not written | Drift detection manual-only | ops | Next release |
| Migration wrapper script | ⏳ Not written | No safe migration automation | ops | Next release |
| Blue-green deploy script | ⏳ Not written | Prod upgrades manual-only | ops | Next release |

---

## 15. Cross-references

- **Feature roadmap:** `docs/history/V3_5_CHARTER.md`, `docs/history/V3_6_CHARTER.md`, `docs/history/V4_PLAN.md` (historical planning docs)
- **Architecture:** `README.md`, `docs/MEMORY_ARCHITECTURE.md`, `docs/SPECIFICATION.md`
- **API docs:** `API_DOCUMENTATION.md` (root) + the live FastAPI OpenAPI spec at `/docs` on a running instance
- **Database:** `mnemos/db_migrations/migrations_*.sql` and `mnemos/db_migrations/migrations_sqlite/` (schema changes), `mnemos/installer/db.py` (canonical migration order)
- **Observability:** `docs/OBSERVABILITY.md`, `mnemos/core/observability.py` (request-ID middleware, Prometheus, OTEL)
- **Federation:** `mnemos/api/routes/federation.py` (peer sync logic), `docs/NATS_OPERATIONS.md` (substrate, subjects, account scoping)
- **HA and replication:** `docs/HA_AUTOMATION.md` (Patroni), `docs/STREAMING_REPLICATION.md` (primary/standby)
- **Restore drill:** `docs/RESTORE-DRILL.md`
- **Release process:** `docs/RELEASE_CHECKLIST.md`

---

## 16. Source intake

Source intake pulls documents into the raw memory layer. SQLite, PostgreSQL,
MySQL, MariaDB, Oracle and Db2 use the same registration, pull-state and
content-hash contract. The shipped connectors are `local_directory` and
`single_url`; git-path and feed connectors are a specified follow-up and are not
available to register.

Intake is disabled by default. Set `MNEMOS_SOURCE_INTAKE_ENABLED=on` in the
service environment and restart MNEMOS before registering a source or making
a manual pull. When disabled, scheduled work does not run and manual pulls
are refused. The setting is a global kill switch; each source also has an
`enabled` flag.

Use the REST routes under `/v1/intake`, the MCP tools
`intake_list_sources`, `intake_get_source`, `intake_pull_source`,
`intake_register_source`, and `intake_unregister_source`, or the CLI:

```bash
mnemos intake status
mnemos intake list
mnemos intake register --connector local_directory --config '{"path":"/data/docs","glob":"*.md"}'
mnemos intake pull <source_id>
```

Register only paths readable by the MNEMOS service account. Directory reads
are bounded and reject traversal and symlinks. URL sources must be credential-
free HTTP(S) URLs; the fetch applies the configured time, size, redirect and
address-class bounds. Review the resulting source state and audit chain when
investigating a pull. Unchanged content is deduplicated by content hash, and
each ingested memory carries its source origin.

**Status:** Delivered on all six persistence backends. Git-path and feed
connectors remain specified follow-up work.

## Appendix: Command quick-reference

### Health and status

```bash
# pg-host health
curl -H "Authorization: Bearer $TOKEN" http://<host>:5002/health | jq .

# gpu-host prod health
curl -H "Authorization: Bearer $TOKEN" http://<host>:5003/health | jq .

# Replication lag
psql -U postgres -d mnemos -c \
  "SELECT slot_name, restart_lsn FROM pg_replication_slots;"
```

### Containers (gpu-host)

```bash
# List all containers
ssh <user>@<host> "docker ps --format 'table {{.Names}}\t{{.Status}}\t{{.Image}}'"

# Logs for a container
ssh <user>@<host> "docker logs -f <container-name>"

# Stop a container
ssh <user>@<host> "docker stop <container-name>"
```

### Database operations

```bash
# Manual backup
pg_dump -U postgres mnemos | gzip > backup-$(date +%Y%m%d).sql.gz

# List backups on nas-host
ssh <user>@<host> "ls -lh /mnt/backups/mnemos/"

# Restore from backup
gunzip < backup.sql.gz | psql -U postgres -d mnemos

# Run the complete upgrade for an installer-managed local PostgreSQL database
python -m mnemos.installer --upgrade
```

### Load balancer (nas-host)

```bash
# Reload nginx config
ssh root@<host> "nginx -s reload"

# Check nginx status
ssh root@<host> "systemctl status nginx"

# View nginx error log
ssh root@<host> "tail -f /var/log/nginx/error.log"
```

### Systemd (pg-host)

```bash
# Restart MNEMOS
sudo systemctl restart mnemos

# Check status
sudo systemctl status mnemos

# View journal
sudo journalctl -u mnemos -f
```

---

**Maintained by:** Operations team
**Status:** Active, current for the v8.1.1 production line
