"""Database setup and migration operations for MNEMOS mnemos.installer."""

from __future__ import annotations

import json
import os
import re
import secrets
import subprocess
import sys
from pathlib import Path

from mnemos.persistence.vector_tuning import hnsw_index_options_fragment

from .wizard import Config, default_components_for_profile


def _validate_identifier(value: str, name: str = "identifier") -> str:
    """Reject anything that is not a safe SQL identifier (letters/digits/underscore/hyphen)."""
    import re

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_\-]{0,62}", value):
        raise ValueError(f"Unsafe SQL {name} '{value}': must match [A-Za-z_][A-Za-z0-9_-]{{0,62}}")
    return value


def _run(
    cmd: list[str],
    timeout: int = 60,
    input_text: str | None = None,
    env: dict | None = None,
    input: str | None = None,
) -> tuple[int, str, str]:
    """Run a command, return (returncode, stdout, stderr). Never raises."""
    import os as _os

    merged_env = _os.environ.copy()
    if env:
        merged_env.update(env)
    stdin_text = input if input is not None else input_text
    try:
        r = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            input=stdin_text,
            env=merged_env,
        )
        return r.returncode, r.stdout.strip(), r.stderr.strip()
    except subprocess.TimeoutExpired:
        return 1, "", "timeout"
    except Exception as exc:
        return 1, "", str(exc)


def _profile_uses_sqlite(profile: str) -> bool:
    return profile in {"edge", "dev"}


def _psql_superuser(sql: str, dbname: str = "postgres", timeout: int = 30) -> tuple[int, str, str]:
    """Run SQL as the postgres superuser via sudo.

    Uses `-v ON_ERROR_STOP=1` so psql exits non-zero on the first SQL
    error. Without this flag psql continues past non-fatal errors and
    can exit 0 even when DDL failed — letting run_migrations() report
    'OK' on partial schema drift. Codex round-20 HIGH.
    """
    return _run(
        [
            "sudo",
            "-u",
            "postgres",
            "psql",
            "-d",
            dbname,
            "-X",
            "-f",
            "-",
            "--no-password",
            "-A",
            "-t",
            "-v",
            "ON_ERROR_STOP=1",
        ],
        timeout=timeout,
        input=sql,
    )


def _migration_timeout_seconds() -> int:
    """Time allowed for one migration file (``MNEMOS_MIGRATION_TIMEOUT_SECONDS``, default 120).

    A large version history makes some rewrites slower than the default.
    """
    raw = os.environ.get("MNEMOS_MIGRATION_TIMEOUT_SECONDS", "").strip()
    return int(raw) if raw.isdecimal() and int(raw) > 0 else 120


def _psql_superuser_file(filepath: str, dbname: str, timeout: int | None = None) -> tuple[int, str, str]:
    """Run a SQL file as postgres superuser.

    Uses `-v ON_ERROR_STOP=1` so psql exits non-zero on the first SQL
    error in the file. Without this, a CREATE/ALTER failure mid-file
    would emit a warning and continue, leaving partial schema while
    psql reports success. Codex round-20 HIGH.
    """
    from mnemos.db_migrations import postgres_replay_sql

    with open(filepath, encoding="utf-8") as f:
        sql = postgres_replay_sql(Path(filepath), f.read())
    return _run(
        ["sudo", "-u", "postgres", "psql", "-d", dbname, "-f", "-", "--no-password", "-v", "ON_ERROR_STOP=1"],
        timeout=timeout if timeout is not None else _migration_timeout_seconds(),
        input=sql,
    )


def verify_connection(config: Config) -> bool:
    """Verify we can connect to the target database."""
    if _profile_uses_sqlite(config.profile):
        return Path(config.sqlite_path).expanduser().exists()

    env = os.environ.copy()
    env["PGPASSWORD"] = config.db_password

    pg_env = {"PGPASSWORD": config.db_password}
    rc, out, err = _run(
        [
            "psql",
            "-h",
            config.db_host,
            "-p",
            str(config.db_port),
            "-U",
            config.db_user,
            "-d",
            config.db_name,
            "-c",
            "SELECT 1",
            "-A",
            "-t",
        ],
        timeout=10,
        env=pg_env,
    )
    if rc == 0:
        return True

    # Fallback: try via asyncpg if available
    try:
        import asyncio

        import asyncpg

        async def _check() -> bool:
            conn = await asyncpg.connect(
                host=config.db_host,
                port=config.db_port,
                user=config.db_user,
                password=config.db_password,
                database=config.db_name,
                timeout=10,
            )
            await conn.close()
            return True

        return asyncio.run(_check())
    except Exception:
        pass

    return False


async def _sqlite_stored_vectors(db_path: Path):
    """Inspect the existing store without opening it for provisioning."""
    from mnemos.persistence.sqlite import SqliteBackend
    from mnemos.persistence.stored_width import read_stored_vectors

    backend = SqliteBackend(db_path, None)
    try:
        await backend.open_existing()
        return await read_stored_vectors(backend)
    finally:
        await backend.close()


def _postgres_stored_vectors(config: Config):
    """Inspect the same local database and role used by the migration files."""
    from mnemos.core.embedding_identity import vector_space
    from mnemos.persistence.stored_width import StoredVectors

    # psql conditionals keep absent tables out of the parser on older stores.
    rc, out, err = _psql_superuser(
        r"""
\set QUIET 1
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT to_regclass('memories') IS NOT NULL AS has_store,
       to_regclass('memory_embedding_models') IS NOT NULL AS has_models,
       to_regclass('embedding_store_claim') IS NOT NULL AS has_claim \gset
\if :has_store
SELECT json_build_object('type', format_type(atttypid, atttypmod),
                         'rows', EXISTS (SELECT 1 FROM memories),
                         'vectors', EXISTS (SELECT 1 FROM memories WHERE embedding IS NOT NULL))
  FROM pg_attribute WHERE attrelid = 'memories'::regclass AND attname = 'embedding' AND NOT attisdropped;
\if :has_models
SELECT json_build_object('models', json_agg(DISTINCT jsonb_build_array(e.model, e.model_version)))
  FROM memory_embedding_models e JOIN memories m ON m.id = e.memory_id
 WHERE m.deleted_at IS NULL AND m.archived_at IS NULL AND m.embedding IS NOT NULL;
\if :has_claim
SELECT json_build_object('claim', vector_space) FROM embedding_store_claim
 WHERE claim_id = 1 AND EXISTS (SELECT 1 FROM memory_embedding_models);
\endif
\endif
\else
SELECT '{"empty":true}';
\endif
COMMIT;
""",
        dbname=config.db_name,
        timeout=_migration_timeout_seconds(),
    )
    if rc:
        raise RuntimeError(f"could not inspect the PostgreSQL store: {err.strip()}")
    state = {}
    for line in out.splitlines():
        if line.startswith("{"):
            state.update(json.loads(line))
    if state.get("empty"):
        return StoredVectors()
    shape = re.fullmatch(r"vector\((\d+)\)", state.get("type", ""))
    if not shape:
        raise RuntimeError("could not determine the width of memories.embedding")
    spaces = {vector_space(name, version) or str(name) for name, version in state.get("models") or []}
    return StoredVectors(
        width=int(shape[1]) if state["rows"] else None,
        populated=state["vectors"],
        claim=state.get("claim"),
        spaces=tuple(sorted(spaces)),
    )


def embedding_width_error(width: int, *, defer_implicit: bool = False) -> str | None:
    """Validate a width supplied by the operator or inherited from a database."""
    from mnemos.core import config
    from mnemos.core.embedding_identity import can_have_width
    from mnemos.core.embedding_presets import preset_of_width

    if width <= 0:
        return "The embedding width must be a positive integer."
    implicit = config.embed_local_model_is_implicit()
    problem = config.embed_model_choice_error(defer_implicit=defer_implicit, store_width=width)
    if problem:
        return problem
    pin = config.embed_space_model_env()
    if pin and not can_have_width(pin, width):
        return f"MNEMOS_EMBED_SPACE_MODEL={pin} does not support the database width of {width}"
    if implicit:
        # The installer may run before llama.cpp is installed. The server
        # selects the local preset from the database width.
        fits = preset_of_width(width) is not None
    else:
        fits = config.embed_producer_fits(width)
    if not fits:
        return (
            f"The selected embedding model cannot produce {width} dimensions. Choose a compatible "
            "MNEMOS_EMBED_MODEL or configure the matching model file or endpoint (docs/EMBEDDING_MODEL.md)."
        )
    return None


def _adopt_embedding_width(config: Config, width: int) -> None:
    if problem := embedding_width_error(width):
        raise ValueError(problem)
    config.embedding_dim = width


def _check_existing_vectors(config: Config, stored, *, sqlite: bool = False) -> None:
    """Apply the server's model checks before any migration or ownership changes."""
    from mnemos.core import config as settings
    from mnemos.core.embedding_presets import preset_of_width
    from mnemos.core.lifecycle import _refuse_contradiction, _space_of_store

    width = getattr(config, "embedding_dim", 768)
    if not getattr(config, "embedding_dim_stated", True) and stored.width is not None:
        _adopt_embedding_width(config, stored.width)
        width = config.embedding_dim
    elif problem := embedding_width_error(width):
        raise ValueError(problem)
    if sqlite or stored.populated or stored.claim:
        stored.refuse_width(width, "the requested embedding width")
    space = None
    if stored.populated or stored.claim:
        space = _space_of_store(stored, width, maintenance=False)
        if settings.embed_local_model_is_implicit():
            # The installer has not set a process-wide width. Resolve the
            # local preset from this database, just as the server will.
            preset = preset_of_width(width)
            if preset is None:
                raise RuntimeError("Set the embedding model that produced this store (docs/EMBEDDING_MODEL.md).")
            producer = preset.name
        else:
            producer = settings.embed_producer_model_env() or settings.embed_model_reference()
        _refuse_contradiction(stored, width, space, producer)
    if settings.embed_local_model_selected():
        import asyncio

        from mnemos.runtime.embedder import verify_gguf_space

        asyncio.run(
            verify_gguf_space(space, required_width=width, model_path=settings.embed_model_path_env(store_width=width))
        )


def setup_sqlite_database(config: Config) -> bool:
    """Create and migrate the SQLite database through the SQLite backend.

    Uses ``config.embedding_dim`` (collected at install time from
    MNEMOS_EMBEDDING_DIM, or carried over from a prior install) to size
    the vec0 virtual table. The same value gets persisted to config.toml
    and the systemd env file so subsequent service starts see the same
    dim — without that, CREATE VIRTUAL TABLE IF NOT EXISTS would be a
    no-op and the wrong-dim runtime would silently degrade.
    """
    import asyncio
    from types import SimpleNamespace

    from mnemos.persistence.sqlite import SqliteBackend

    db_path = Path(config.sqlite_path).expanduser()
    try:
        from mnemos.persistence.stored_width import StoredVectors

        stored = asyncio.run(_sqlite_stored_vectors(db_path)) if db_path.is_file() else StoredVectors()
        _check_existing_vectors(config, stored, sqlite=True)
    except Exception as exc:
        print(f"[db] ERROR checking SQLite store: {exc}", file=sys.stderr)
        return False
    embedding_dim = getattr(config, "embedding_dim", 768)
    print(f"[db] Initializing SQLite database at {db_path} (embedding dim: {embedding_dim})...")

    settings_shim = SimpleNamespace(database=SimpleNamespace(embedding_dim=embedding_dim))

    async def _setup() -> bool:
        backend = SqliteBackend(db_path, settings_shim)
        try:
            await backend.open()
            print(f"[db] SQLite database ready. sqlite-vec loaded: {backend.vec_loaded}")
            return True
        finally:
            await backend.close()

    try:
        return asyncio.run(_setup())
    except Exception as exc:
        print(f"[db] ERROR initializing SQLite database: {exc}", file=sys.stderr)
        return False


# #187: removed `pgvector_installed` — defined but never called.
# Verified across mnemos/+tests/+docs/+scripts/+systemd/+console_
# scripts. Installer __main__ imports run_migrations / setup_*
# / create_api_key / verify_connection from this module but NOT
# pgvector_installed. The pgvector extension is installed
# unconditionally during `setup_database` via the `CREATE
# EXTENSION IF NOT EXISTS vector` SQL — no probing variant
# needed.


def setup_database(config: Config, info) -> bool:
    """Create the database user, database, and extensions. Idempotent."""

    # The setup helpers (_psql_superuser) shell out to `sudo -u postgres
    # psql -d <dbname>` with no `-h`/`-p`/`-U`/PGPASSWORD. That auth shape
    # only works against the LOCAL postgres on default port 5432. A
    # config that points at a remote db_host (e.g. cfg.db_host=10.0.0.5)
    # would otherwise mutate the LOCAL postgres of the same dbname
    # before run_migrations()'s remote-rejection guard ever runs,
    # leaving stray users/dbs/extensions on the wrong cluster.
    #
    # Round-18: guards are UNCONDITIONAL on profile. Profile is a
    # deployment-shape signal, not a DB-backend signal — operators
    # can set MNEMOS_PROFILE=edge while [database].backend="postgres"
    # with a remote host, and the legacy "personal" canonicalizes to
    # edge while the underlying config is postgres. Profile-gating
    # let those configs through; always check.
    if not _is_local_postgres_host(getattr(config, "db_host", "localhost")):
        print(
            f"[db] ERROR cfg.db_host = {config.db_host!r} is not a local "
            f"postgres. setup_database() uses sudo -u postgres psql with "
            f"no -h/-p; it cannot create users/databases/extensions on a "
            f"remote host without silently mutating the LOCAL postgres "
            f"of the same name. Run --install on the host that owns the "
            f"DB (where psql peer-auth works), or use a DSN-aware setup "
            f"tool. Refusing to proceed before any local mutations.",
            file=sys.stderr,
        )
        return False

    # Same defense for non-default port on localhost. The psql helpers
    # don't pass -p, so localhost:5433 silently targets the default
    # local cluster on 5432. Unconditional on profile (round-18).
    # Round-38 MEDIUM: don't fold falsy values (e.g. 0) into the
    # default 5432 — that would let an explicit port=0 bypass the
    # non-default-port guard. Treat None as absent → default; treat
    # any other value as explicit so the guard fires correctly.
    raw_port = getattr(config, "db_port", None)
    db_port_int = 5432 if raw_port is None else int(raw_port)
    if db_port_int != 5432:
        print(
            f"[db] ERROR cfg.db_port = {db_port_int} but the installer "
            f"only supports the default Postgres port (5432). The setup "
            f"helpers (sudo -u postgres psql -d <db>) don't pass -p, so "
            f"a non-default port silently mutates the local 5432 cluster "
            f"instead. Use a DSN-aware setup tool, or run Postgres on "
            f"5432 for the installer-driven setup path.",
            file=sys.stderr,
        )
        return False

    try:
        role = f'"{_validate_identifier(config.db_user, "db_user")}"'
        database = f'"{_validate_identifier(config.db_name, "db_name")}"'
    except ValueError as exc:
        print(f"[db] ERROR: {exc}", file=sys.stderr)
        return False

    print(f"[db] Setting up database '{config.db_name}' as user '{config.db_user}'...")

    # 1. Create stable roles referenced by the migration grants. ``mnemos`` is
    # the group role; ``mnemos_user`` remains a compatibility grant target when
    # the operator chooses a different application login.
    role_sql = (
        "DO $$ BEGIN "
        "  IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'mnemos') THEN "
        "    CREATE ROLE mnemos NOLOGIN; "
        "  END IF; "
        + (
            "  IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'mnemos_user') THEN "
            "    CREATE ROLE mnemos_user NOLOGIN; "
            "  END IF; "
            if config.db_user != "mnemos_user"
            else ""
        )
        + "END $$;"
    )
    rc, _, err = _psql_superuser(role_sql)
    if rc != 0:
        print(f"[db] ERROR creating migration roles: {err}", file=sys.stderr)
        return False

    # Create user (idempotent via DO block)
    escaped_pw = config.db_password.replace("'", "''")
    create_user_sql = (
        f"DO $$ BEGIN "
        f"  IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = '{config.db_user}') THEN "
        f"    CREATE USER {role} WITH PASSWORD '{escaped_pw}'; "
        f"  ELSE "
        f"    ALTER ROLE {role} LOGIN PASSWORD '{escaped_pw}'; "
        f"  END IF; "
        f"END $$;"
    )
    rc, _, _ = _psql_superuser(create_user_sql)
    if rc != 0:
        print("[db] ERROR creating user", file=sys.stderr)
        return False
    print(f"[db] User '{config.db_user}' ready.")

    if config.db_user != "mnemos":
        rc, _, err = _psql_superuser(f"GRANT mnemos TO {role}")
        if rc != 0:
            print(f"[db] ERROR granting mnemos role membership: {err}", file=sys.stderr)
            return False
    if config.db_user != "mnemos_user":
        rc, _, err = _psql_superuser(f"GRANT mnemos_user TO {role}")
        if rc != 0:
            print(f"[db] ERROR granting mnemos_user role membership: {err}", file=sys.stderr)
            return False

    # 2. Create database (idempotent)
    rc, out, _ = _psql_superuser(f"SELECT 1 FROM pg_database WHERE datname='{config.db_name}'")
    if out.strip() != "1":
        rc, out, err = _psql_superuser(f"CREATE DATABASE {database} OWNER {role}")
        if rc != 0:
            print(f"[db] ERROR creating database: {err}", file=sys.stderr)
            return False
        print(f"[db] Database '{config.db_name}' created.")
    else:
        print(f"[db] Database '{config.db_name}' already exists.")

    # 3. Grant privileges
    rc, _, err = _psql_superuser(
        f"GRANT ALL PRIVILEGES ON DATABASE {database} TO {role}",
        dbname="postgres",
    )
    if rc != 0:
        print(f"[db] WARNING granting privileges: {err}", file=sys.stderr)

    # 4. Create vector extension
    rc, _, err = _psql_superuser(
        "CREATE EXTENSION IF NOT EXISTS vector",
        dbname=config.db_name,
    )
    if rc != 0:
        print(f"[db] WARNING: pgvector extension not available: {err}", file=sys.stderr)
        print("[db] Install with: apt install postgresql-16-pgvector (or your pg version)")
    else:
        print("[db] pgvector extension ready.")

    # 5. Create pgcrypto extension
    rc, _, err = _psql_superuser(
        "CREATE EXTENSION IF NOT EXISTS pgcrypto",
        dbname=config.db_name,
    )
    if rc != 0:
        print(f"[db] WARNING: pgcrypto extension not available: {err}", file=sys.stderr)
    else:
        print("[db] pgcrypto extension ready.")

    # 6. Grant schema privileges to app user
    rc, _, err = _psql_superuser(
        f"GRANT ALL ON SCHEMA public TO {role}",
        dbname=config.db_name,
    )
    if rc != 0:
        print(f"[db] WARNING: schema grant failed: {err}", file=sys.stderr)

    return True


def _is_local_postgres_host(host: str) -> bool:
    """psql via `sudo -u postgres` only authenticates on the local socket
    when no `-h` is passed. The helpers in this module don't pass
    -h/-p/-U/PGPASSWORD. Anything else must be rejected before
    migrations run.

    Round-47 HIGH: whitespace-only values (e.g. "   ") are NOT
    treated as local. Runtime passes the unstripped host through to
    asyncpg, so a whitespace host is an explicit (broken) target —
    NOT the default socket.

    Round-48 HIGH: also reject any host with leading/trailing
    whitespace. Same wrong-cluster mutation class.

    Round-49 HIGH: reject explicit `127.0.0.1` / `::1`. Runtime
    connects via asyncpg using TCP for these values, while
    `sudo -u postgres psql -d <db>` (no -h) connects via the local
    SOCKET. On a host running multiple Postgres clusters where
    socket and TCP listeners hit different instances, the
    installer's socket-based psql can mutate one DB while runtime
    targets a different one over TCP. Until the migration runner
    is TCP/DSN-aware, only empty/None and "localhost" are safe —
    explicit IPs imply a TCP intent the installer cannot honor.
    """
    if host is None or host == "":
        return True  # truly unset → local default socket
    # Round-48: reject any value that differs from its stripped form.
    if host != host.strip():
        return False  # padded — explicit invalid, treat as non-local
    h = host.lower()
    if h == "":
        return False  # whitespace-only (handled by != strip above too)
    # Round-49: only "localhost" is acceptable for the socket-based
    # migration runner. 127.0.0.1 / ::1 imply TCP intent.
    return h == "localhost"


_MIGRATION_GROUP_BY_NAME: dict[str, str] = {
    "migrations_v3_webhooks.sql": "webhooks",
    "migrations_v3_5_webhook_retry_terminal_state.sql": "webhooks",
    "migrations_v3_5_webhook_attempt_lease.sql": "webhooks",
    "migrations_v3_5_webhook_writer_revision.sql": "webhooks",
    "migrations_v3_5_webhook_status_updated_at.sql": "webhooks",
    "migrations_v3_5_webhook_superseded_marker.sql": "webhooks",
    "migrations_v3_5_webhook_attempt_unique.sql": "webhooks",
    "migrations_v3_5_webhook_succeeded_unique.sql": "webhooks",
    "migrations_v3_5_webhook_succeeded_terminal_trigger.sql": "webhooks",
    "migrations_v3_federation.sql": "federation",
    "migrations_v3_4_federation_compat.sql": "federation",
    "migrations_v5_2_0_nats_outbox_idempotency.sql": "nats",
    "migrations_v3_1_compression.sql": "compression",
    "migrations_v3_5_session_compression_ratio_drop.sql": "compression",
    "migrations_v3_5_session_compression_legacy_drop.sql": "compression",
    "migrations_v4_2_compression_candidates_nullable_tokens.sql": "compression",
    "migrations_v4_2_compression_dag.sql": "compression",
    "migrations_v3_3_morpheus.sql": "morpheus",
    "migrations_v3_3_morpheus_namespace.sql": "morpheus",
    "migrations_v4_2_morpheus_consolidate.sql": "morpheus",
    "migrations_v4_2_morpheus_extract.sql": "morpheus",
    "migrations_v5_0_consolidated_at.sql": "morpheus",
    "migrations_v5_0_morpheus_extract_run_memories.sql": "morpheus",
    "migrations_v5_4_1_morpheus_extract_failures.sql": "morpheus",
    "migrations_v4_2_persephone.sql": "persephone",
    "migrations_v5_0_2_artemis_dedup.sql": "artemis",
    "migrations_v4_2_pantheon_routing_audit.sql": "pantheon",
    "0001_core_schema.sql": "core",
    "0002_graeae.sql": "core",
    "0003_api_keys.sql": "core",
    "0004_oauth_providers.sql": "core",
    "0005_oauth_identities.sql": "core",
    "0006_oauth_sessions.sql": "core",
    "0007_groups.sql": "core",
    "0008_user_groups.sql": "core",
    "0009_morpheus_runs.sql": "morpheus",
    "0010_hive_mind.sql": "hive",
    "0010_morpheus_extract_run_memories.sql": "morpheus",
    "0011_hive_mind_extended_columns.sql": "hive",
    "0011_mcp_audit_log.sql": "core",
    "0012_pantheon_routing_audit.sql": "pantheon",
    "0013_nats_dispatch_log.sql": "nats",
    "0014_entities.sql": "core",
    "0015_journal.sql": "core",
    "0016_memory_archive.sql": "persephone",
    "0017_memory_compression_queue.sql": "compression",
    "0018_session_memory_injections.sql": "core",
    "0019_deletion_requests.sql": "core",
    "0020_compression_quality_log.sql": "compression",
    "0021_hive_agents.sql": "hive",
    "0022_hive_jobs.sql": "hive",
    "0023_hive_messages.sql": "hive",
    "0024_hive_events.sql": "hive",
    "0025_hive_cache.sql": "hive",
    "0026_hive_worker_kind_stats.sql": "hive",
    "0027_hive_scheduled_jobs.sql": "hive",
    "0028_federation_peers_copy_embeddings.sql": "federation",
    "0029_memory_audit_chain.sql": "core",
    "0030_memory_audit_roots.sql": "core",
    "0031_memory_category_decay.sql": "core",
    "0036_hive_agents_subscription_pools.sql": "hive",
    "0040_memory_compression_queue_parity.sql": "compression",
    "0041_knemon_tier_assignments.sql": "core",
    "0042_knemon_baseline_tables.sql": "core",
    "0044_model_registry_pricing.sql": "core",
    "0045_consolidated_into.sql": "core",
    "0046_graeae_soft_delete_ownership.sql": "core",
    "0047_sessions_chat_columns.sql": "core",
    "0049_model_registry_sync_log.sql": "core",
    "0050_lifecycle_workers.sql": "persephone",
    "0051_lifecycle_schema_parity.sql": "core",
    "0052_graeae_audit_chain_algo.sql": "core",
    "0053_mcp_oauth.sql": "core",
    "0061c_morpheus_runs_parity.sql": "morpheus",
    "0061d_morpheus_phase_parity.sql": "morpheus",
    "0062_federation_journal.sql": "federation",
    "0063_version_recreation.sql": "core",
    "0064_federation_journal_dialects.sql": "federation",
    "0066_webhook_repository_parity.sql": "webhooks",
    "0067_federation_sync_counters.sql": "federation",
    "0068_federation_journal_narrow_trigger.sql": "federation",
    "0069_federation_sync_skipped_deleted.sql": "federation",
    "0070_memory_metadata_eq_index.sql": "core",
    "0071_federation_replica_health.sql": "federation",
    "0072_federation_journal_metadata_only.sql": "federation",
    "0105_federation_publication_scope.sql": "federation",
    "0073_model_registry_repository_phase2.sql": "core",
    "0074_model_registry_phase2_schema_repair.sql": "core",
    "0080_pinakes_source_metadata.sql": "core",
    "0081_federation_peer_power_managed.sql": "federation",
    "0083_morpheus_run_leases.sql": "morpheus",
    "0085_memory_audit_actor.sql": "core",
}


def migration_group_for_file(mig_path: Path) -> str:
    return _MIGRATION_GROUP_BY_NAME.get(mig_path.name, "core")


def scoped_migration_files(migration_files: list[Path], migration_groups: set[str]) -> list[Path]:
    return [mig_path for mig_path in migration_files if migration_group_for_file(mig_path) in migration_groups]


def _component_set(raw_components) -> set[str]:
    if isinstance(raw_components, str):
        values = raw_components.split(",")
    else:
        values = raw_components or ()
    return {str(component).strip().lower() for component in values if str(component).strip()}


def selected_migration_components(config: Config) -> set[str]:
    """Return active components that should scope Postgres migrations.

    No component selection preserves the historical full-chain behavior unless
    the profile-service manifest is explicitly managed. In that managed-profile
    case, use the profile's default component bundle as the migration boundary.
    """
    components = _component_set(getattr(config, "selected_components", ()))
    if components:
        return components
    if getattr(config, "profile_services_enabled", False):
        return _component_set(default_components_for_profile(getattr(config, "profile", "")))
    return set()


def selected_migration_groups(config: Config) -> set[str]:
    """Return migration component groups needed for an installer selection."""
    components = selected_migration_components(config)
    if not components:
        return {
            "core",
            "webhooks",
            "federation",
            "nats",
            "compression",
            "morpheus",
            "persephone",
            "artemis",
            "pantheon",
            "hive",
        }
    groups = {"core"}
    if components & {"server", "nats", "full"}:
        groups.update({"webhooks", "federation", "nats"})
    if components & {"server", "nats", "persephone", "ml", "full"}:
        groups.add("persephone")
    if components & {"ml", "morpheus", "apollo", "artemis", "full"}:
        groups.update({"compression", "morpheus"})
    if components & {"ml", "artemis", "full"}:
        groups.update({"artemis", "persephone"})
    if components & {"pantheon", "full"}:
        groups.add("pantheon")
    if components & {"hive", "full"}:
        groups.add("hive")
    return groups


def run_migrations(config: Config) -> bool:
    """Run SQL migration files in order. Idempotent.

    Use runtime order. The Compose bootstrap list and numbered migration
    groups below also serve as a required-file manifest for packaged installs.
    """
    # Round-50 finding 2: validate db_name as a bare identifier BEFORE
    # any psql invocation. Without this, libpq treats values like
    # `host=127.0.0.1 port=5433 dbname=mnemos` or `postgres://...` as
    # full connection strings — bypassing the host/port/DSN/url
    # refusals and connecting to an arbitrary cluster. setup_database
    # has had this check since the original slice; run_migrations
    # was missing it.
    try:
        _validate_identifier(config.db_name, "db_name")
    except ValueError as exc:
        print(f"[db] ERROR: {exc}", file=sys.stderr)
        return False

    # The migration helpers (`_psql_superuser`, `_psql_superuser_file`)
    # use `sudo -u postgres psql -d <dbname>` and never pass
    # -h/-p/-U/PGPASSWORD. That works for a local install but would
    # silently target a LOCAL postgres of the same name when
    # cfg.db_host is remote — running migrations against the wrong DB
    # while the running service points elsewhere. Refuse early.
    #
    # Round-18: guards are UNCONDITIONAL on profile. --upgrade calls
    # run_migrations(cfg) without checking profile, and operators can
    # set MNEMOS_PROFILE=edge while [database].backend="postgres" with
    # a remote host. Profile-gating let those configs reach
    # _psql_superuser_file and silently mutate the local cluster.
    # Always check.
    if not _is_local_postgres_host(getattr(config, "db_host", "localhost")):
        print(
            f"[db] ERROR cfg.db_host = {config.db_host!r} is not a local "
            f"postgres. The installer's migration runner only authenticates "
            f"via local socket / 127.0.0.1; it cannot run migrations against "
            f"a remote host. Run --upgrade on the host that owns the DB, or "
            f"use a DSN-aware migration tool. Refusing to proceed before "
            f"any migration/config patching.",
            file=sys.stderr,
        )
        return False

    # Same defense for non-default port on localhost. Unconditional
    # on profile (round-18).
    # Round-38 MEDIUM: don't fold falsy values (e.g. 0) into the
    # default 5432 — that would let an explicit port=0 bypass the
    # non-default-port guard. Treat None as absent → default; treat
    # any other value as explicit so the guard fires correctly.
    raw_port = getattr(config, "db_port", None)
    db_port_int = 5432 if raw_port is None else int(raw_port)
    if db_port_int != 5432:
        print(
            f"[db] ERROR cfg.db_port = {db_port_int} but the installer "
            f"only supports the default Postgres port (5432). The "
            f"migration helpers (sudo -u postgres psql -d <db>) don't "
            f"pass -p, so a non-default port would silently target the "
            f"default-port cluster on the same host. Use a DSN-aware "
            f"migration tool, or run Postgres on 5432 for the "
            f"installer-driven upgrade path.",
            file=sys.stderr,
        )
        return False

    repo_path = Path(__file__).resolve().parents[2]
    migration_groups = selected_migration_groups(config)
    selected_components = selected_migration_components(config)

    from mnemos.db_migrations import postgres_bootstrap_paths
    from mnemos.persistence.schema import postgres_migration_paths

    numbered_dir = repo_path / "mnemos" / "db_migrations" / "migrations"
    required = set(postgres_bootstrap_paths())
    required.update(numbered_dir / name for name in _MIGRATION_GROUP_BY_NAME if name[0].isdigit())
    migration_files = postgres_migration_paths()
    if selected_components:
        required = set(scoped_migration_files(list(required), migration_groups))
        unscoped_count = len(migration_files)
        migration_files = scoped_migration_files(migration_files, migration_groups)
        print(f"[db] Selected migration groups: {', '.join(sorted(migration_groups))}")
        print(
            f"[db] Applying {len(migration_files)} of {unscoped_count} "
            "ordered migrations for selected components/profile."
        )

    selected = set(migration_files)
    for path in sorted(required | selected):
        if path not in selected or not path.is_file():
            print(f"[db] ERROR: Missing required migration {path.name}", file=sys.stderr)
            return False

    try:
        _check_existing_vectors(config, _postgres_stored_vectors(config))
        if not 1 <= getattr(config, "embedding_dim", 768) <= 2000:
            raise ValueError("the PostgreSQL embedding width must be between 1 and 2000")
    except Exception as exc:
        print(f"[db] ERROR checking PostgreSQL store: {exc}", file=sys.stderr)
        return False
    if not _record_postgres_objects(config, migration_files):
        return False

    print("[db] Running migrations...")

    # Round-21: fail FAST on the first migration error. The migration
    # order is documented as load-bearing (v2 expects v1 tables, v3.1
    # expects v3, etc.) so applying later migrations on top of a
    # failed early one creates ambiguous schema drift that the
    # operator can't cleanly recover from. Combined with round-20's
    # ON_ERROR_STOP=1 inside psql, the first error returns False
    # immediately — no partial-apply window.
    for mig_path in migration_files:
        print(f"[db] Applying {mig_path.name}...", end=" ")
        rc, out, err = _psql_superuser_file(str(mig_path), config.db_name)
        if rc != 0:
            print("FAILED")
            print(
                f"[db] ERROR in {mig_path.name}:\n{err}\n"
                f"[db] Aborting before applying later migrations — "
                f"order is load-bearing. Inspect the failed migration, "
                f"fix the root cause (schema drift, locked table, "
                f"missing extension), and re-run --upgrade. The DB "
                f"may be partially migrated through "
                f"{mig_path.name.replace('.sql', '')}.",
                file=sys.stderr,
            )
            return False
        print("OK")

    if not _align_postgres_ownership(config, migration_files):
        return False

    # Postgres parallel of the SQLite embed-dim story: reconcile the
    # pgvector column and ANN index against the configured dim even when
    # it is the default. The DSN-aware runtime path performs the same
    # operation on backend.open(); this host-local installer helper remains
    # for legacy `mnemos install --upgrade`.
    embedding_dim = getattr(config, "embedding_dim", 768)
    return _alter_postgres_embedding_dim(config, embedding_dim)


_FUNCTION_SIGNATURE_RE = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(?:public\.)?\"?(\w+)\"?\s*\(([^)]*)\)",
    re.IGNORECASE | re.MULTILINE,
)
_TYPE_ALIASES = {"int": "integer", "int4": "integer", "int8": "bigint", "bool": "boolean"}
_OWNERSHIP_ARGUMENT_TYPES = {"text", "integer", "bigint", "boolean"}


def _created_function_signatures(sql: str) -> set[str]:
    """``name(type, ...)`` of every function ``sql`` creates, as ``oidvectortypes`` writes it."""
    found = set()
    for name, arguments in _FUNCTION_SIGNATURE_RE.findall(sql):
        types = []
        for argument in filter(None, (part.strip() for part in arguments.split(","))):
            words = re.split(r"\s+DEFAULT\s+|=", argument, flags=re.IGNORECASE)[0].split()
            if words and words[0].upper() in {"IN", "INOUT", "VARIADIC"}:
                words = words[1:]
            kind = " ".join(words[1:] if len(words) > 1 else words).lower()
            kind = _TYPE_ALIASES.get(kind, kind)
            # The installer writes these signatures inside a psql DO block.
            # Only recognized catalog type names can enter its literal list.
            if kind not in _OWNERSHIP_ARGUMENT_TYPES:
                raise ValueError(f"Unsupported argument type in migration function {name}")
            types.append(kind)
        found.add(f"{name.lower()}({', '.join(types)})")
    return found


_CREATED_RELATION_RE = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:UNLOGGED\s+)?(?:MATERIALIZED\s+)?(TABLE|VIEW|SEQUENCE|FUNCTION)\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?(?:public\.)?\"?(\w+)\"?",
    re.IGNORECASE | re.MULTILINE,
)


#: What existed before an upgrade began. On retry the difference includes
#: both partially applied migrations and any intervening schema changes.
_BASELINE = "public.mnemos_upgrade_baseline"

#: Every relation and function of the schema by catalog identity, which an
#: overload or a re-created object of the same name does not share.
_SCHEMA_OBJECTS = (
    "SELECT 'pg_class'::regclass::oid AS catalog, oid AS object FROM pg_class\n"
    "  WHERE relnamespace = 'public'::regnamespace\n"
    "UNION ALL SELECT 'pg_proc'::regclass::oid, oid FROM pg_proc WHERE pronamespace = 'public'::regnamespace"
)


def _ownership_candidates(migration_files: list[Path]) -> tuple[str, str]:
    """Identify migration objects and their eligibility for ownership transfer."""
    names: dict[str, set[str]] = {"relation": set(), "function": set()}
    for path in migration_files:
        sql = path.read_text(encoding="utf-8")
        for kind, name in _CREATED_RELATION_RE.findall(sql):
            if kind.upper() != "FUNCTION":
                names["relation"].add(name.lower())
        names["function"] |= _created_function_signatures(sql)
    arrays = {
        kind: "ARRAY[" + ", ".join(f"'{name}'" for name in sorted(found)) + "]::text[]" for kind, found in names.items()
    }
    created = f"NOT EXISTS (SELECT 1 FROM {_BASELINE} b WHERE b.catalog = '%s'::regclass AND b.object = %s.oid)"
    relations = (
        "SELECT c.oid::regclass AS name, c.relkind, c.relowner AS owner,\n"
        f"    ({created % ('pg_class', 'c')} AND pg_get_userbyid(c.relowner) = current_user\n"
        "      AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid\n"
        "        AND (d.deptype = 'e' OR (c.relkind = 'S' AND d.deptype IN ('a', 'i'))))) AS eligible\n"
        "    FROM pg_class c\n"
        "    WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p', 'v', 'm', 'S')\n"
        f"      AND c.relname = ANY ({arrays['relation']})\n"
    )
    functions = (
        "SELECT p.oid::regprocedure AS name, p.proowner AS owner,\n"
        f"    ({created % ('pg_proc', 'p')} AND pg_get_userbyid(p.proowner) = current_user\n"
        "      AND NOT p.prosecdef) AS eligible FROM pg_proc p\n"
        "    WHERE p.pronamespace = 'public'::regnamespace AND p.prokind = 'f'\n"
        "      AND p.proname || '(' || oidvectortypes(p.proargtypes) || ')'\n"
        f"        = ANY ({arrays['function']})\n"
    )
    return relations, functions


def _record_postgres_objects(config: Config, migration_files: list[Path]) -> bool:
    """Record the schema, or require reconciliation before replaying ambiguous DDL."""
    relations, functions = _ownership_candidates(migration_files)
    rc, _, err = _psql_superuser(
        "DO $$\n"
        "DECLARE\n"
        f"  baseline oid := to_regclass('{_BASELINE}');\n"
        "  pending text;\n"
        "BEGIN\n"
        "  IF baseline IS NULL THEN\n"
        f"    CREATE TABLE {_BASELINE} AS {_SCHEMA_OBJECTS};\n"
        f"    REVOKE ALL ON {_BASELINE} FROM PUBLIC;\n"
        "  ELSIF (SELECT pg_get_userbyid(relowner) <> current_user FROM pg_class WHERE oid = baseline) THEN\n"
        f"    RAISE EXCEPTION '{_BASELINE} was not written by this installer; remove it and run the upgrade again';\n"
        "  ELSIF EXISTS (SELECT 1 FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner\n"
        "                WHERE c.oid = to_regclass('public.memories') AND NOT r.rolsuper) THEN\n"
        "    SELECT string_agg(name, ', ' ORDER BY name) INTO pending FROM (\n"
        f"      SELECT name::text AS name FROM ({relations}) rel WHERE eligible\n"
        f"      UNION ALL SELECT name::text FROM ({functions}) fn WHERE eligible\n"
        "    ) candidates;\n"
        "    IF pending IS NOT NULL THEN\n"
        "      RAISE EXCEPTION 'Review ownership before retrying the interrupted upgrade. Verify %', pending;\n"
        "    END IF;\n"
        # Include objects whose eligibility can change during replay.
        f"    INSERT INTO {_BASELINE} SELECT * FROM ({_SCHEMA_OBJECTS}) current_objects\n"
        f"      EXCEPT SELECT catalog, object FROM {_BASELINE};\n"
        "  END IF;\n"
        "END;\n"
        "$$;",
        dbname=config.db_name,
    )
    if rc != 0:
        print(f"[db] ERROR: could not record the objects of this database:\n{err}", file=sys.stderr)
        return False
    return True


def _align_postgres_ownership(config: Config, migration_files: list[Path]) -> bool:
    """Give the objects these migrations created to the role that owns the schema.

    The migrations run here as the cluster superuser, but the server replays
    them at startup as its own role, and only an owner may alter a table. A
    database whose ``memories`` table belongs to an ordinary role keeps one
    owner for the whole schema. Only an object that a migration names and that
    was not there before the upgrade began changes hands. One that was there
    keeps its owner, whatever its name, and is listed when the server will not
    be able to alter it. Where the superuser owns ``memories``, nothing changes.
    """
    relations, functions = _ownership_candidates(migration_files)
    rc, _, err = _psql_superuser(
        "DO $$\n"
        "DECLARE\n"
        "  target oid; item record; kept text;\n"
        "BEGIN\n"
        "  SELECT r.oid INTO target FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner\n"
        "   WHERE c.oid = to_regclass('public.memories') AND NOT r.rolsuper;\n"
        "  IF target IS NOT NULL THEN\n"
        f"  FOR item IN SELECT * FROM ({relations}) rel WHERE eligible\n"
        "  LOOP\n"
        "    EXECUTE format('ALTER %s %s OWNER TO %s', CASE item.relkind WHEN 'v' THEN 'VIEW'\n"
        "        WHEN 'm' THEN 'MATERIALIZED VIEW' WHEN 'S' THEN 'SEQUENCE' ELSE 'TABLE' END, item.name, target::regrole);\n"
        "  END LOOP;\n"
        f"  FOR item IN SELECT * FROM ({functions}) fn WHERE eligible\n"
        "  LOOP\n"
        "    EXECUTE format('ALTER FUNCTION %s OWNER TO %s', item.name, target::regrole);\n"
        "  END LOOP;\n"
        "  SELECT string_agg(format('%s %s (owner %s)', kind, name, owner::regrole), ', ' ORDER BY kind, name)\n"
        "    INTO kept FROM (\n"
        f"      SELECT 'relation' AS kind, name::text AS name, owner FROM ({relations}) rel\n"
        f"      UNION ALL SELECT 'function', name::text, owner FROM ({functions}) fn\n"
        "    ) objects WHERE NOT pg_has_role(target, owner, 'USAGE');\n"
        "  IF kept IS NOT NULL THEN\n"
        "    RAISE WARNING 'role % cannot alter the following migration objects: %', target::regrole, kept;\n"
        "  END IF;\n"
        "  END IF;\n"
        f"  DROP TABLE {_BASELINE};\n"
        "END;\n"
        "$$;",
        dbname=config.db_name,
    )
    if rc != 0:
        print(f"[db] ERROR: could not give the new tables to the owner of memories:\n{err}", file=sys.stderr)
        return False
    if "WARNING" in err:
        print(
            f"[db] {err}\n[db] Review these objects and reconcile their ownership before starting NCZ MNEMOS.",
            file=sys.stderr,
        )
    return True


def _alter_postgres_embedding_dim(config: Config, embedding_dim: int) -> bool:
    """Re-size `memories.embedding` to vector(<dim>) and ensure HNSW index.

    Idempotent: queries the actual stored dim via `format_type(atttypid, atttypmod)`
    and short-circuits if the column already matches. Resize only while the
    table holds no vectors. A populated store keeps its width.

    Postgres-specific constraints:
    - pgvector HNSW indexes over the ``vector`` type support up to 2000
      dimensions. Larger dims need halfvec/no-ANN strategy work that is not
      wired into the baseline yet.
    """
    try:
        # HNSW/vector ceiling. Larger dims would need halfvec/no-ANN index strategy
        # (not currently wired into the migration baseline). Fail closed —
        # don't accept a config the schema can't actually serve.
        if not 1 <= embedding_dim <= 2000:
            print(
                f"[db] ERROR MNEMOS_EMBEDDING_DIM={embedding_dim} out of supported "
                "range [1, 2000] for pgvector HNSW index (used by the "
                "baseline idx_memories_embedding). Larger dims need a different "
                "ANN strategy (halfvec / no-ANN index) that is not currently "
                "wired into migrations. Refusing to proceed — accepting this "
                "would persist embedding_dim into config while leaving the DB "
                "schema at vector(768), causing runtime cosine comparisons to "
                "fail.",
                file=sys.stderr,
            )
            return False

        # Check the actual stored column type first — idempotency. If it
        # already matches, this is a no-op even when rows exist.
        rc, out, err = _psql_superuser(
            "SELECT format_type(atttypid, atttypmod) "
            "FROM pg_attribute "
            "WHERE attrelid = 'memories'::regclass "
            "AND attname = 'embedding';",
            dbname=config.db_name,
        )
        if rc != 0:
            print(f"[db] ERROR reading the embedding width: {err.strip()}", file=sys.stderr)
            return False
        current_type = out.strip()
        if not re.fullmatch(r"vector\(\d+\)", current_type):
            print("[db] ERROR reading the embedding width of memories.embedding", file=sys.stderr)
            return False
        if current_type != f"vector({embedding_dim})" and not getattr(config, "embedding_dim_stated", True):
            # Nothing states a width: a store that holds memories keeps its own.
            rc, out, err = _psql_superuser("SELECT EXISTS (SELECT 1 FROM memories);", dbname=config.db_name)
            if rc != 0:
                print(f"[db] ERROR reading memories: {err.strip() or '(no detail)'}", file=sys.stderr)
                return False
            if "t" in out.split():
                embedding_dim = int(current_type[len("vector(") : -1])
                if not 1 <= embedding_dim <= 2000:
                    raise ValueError("the PostgreSQL embedding width must be between 1 and 2000")
                _adopt_embedding_width(config, embedding_dim)
                print(f"[db] keeping the vector width of this database ({embedding_dim})")
        target_type = f"vector({embedding_dim})"
        if current_type == target_type:
            print(f"[db] memories.embedding already at {target_type}; ensuring HNSW index")
            return _ensure_postgres_embedding_hnsw_index(config)

        # Type mismatch. The COUNT and ALTER must run under one ACCESS
        # EXCLUSIVE lock — separate sessions race against any concurrent
        # writer that inserts a row between our COUNT and our ALTER, and
        # the ALTER ... USING NULL would silently clear that row.
        #
        # Wrap the whole sequence in a plpgsql DO block: lock first, count
        # second, ALTER iff zero, RAISE EXCEPTION otherwise. The exception
        # rolls back the lock + the (not-yet-issued) ALTER. The fail-closed
        # behavior is enforced by postgres itself rather than by Python
        # parsing of psql output.
        plpgsql = (
            "DO $$\n"
            "DECLARE\n"
            "  cnt INTEGER;\n"
            "BEGIN\n"
            "  LOCK TABLE memories IN ACCESS EXCLUSIVE MODE;\n"
            "  SELECT COUNT(*) INTO cnt FROM memories WHERE embedding IS NOT NULL;\n"
            "  IF cnt > 0 THEN\n"
            "    RAISE EXCEPTION 'MNEMOS_EMBED_DIM_REFUSE: memories.embedding has % "
            "non-null rows at the existing width. Keep this width or migrate to a new store.', cnt;\n"
            "  END IF;\n"
            "  DROP INDEX IF EXISTS idx_memories_embedding;\n"
            "  ALTER TABLE memories ALTER COLUMN embedding TYPE {target_type} USING NULL;\n"
            "END;\n"
            "$$;"
        ).format(target_type=target_type)

        print(f"[db] Resizing memories.embedding from {current_type or 'baseline'} to {target_type}...", end=" ")
        rc, _, err = _psql_superuser(plpgsql, dbname=config.db_name)
        if rc != 0:
            print("FAILED")
            err_text = err.strip()
            # plpgsql RAISE surfaces our marker so we can render the operator-
            # facing recovery instructions instead of a raw psql error.
            if "MNEMOS_EMBED_DIM_REFUSE" in err_text:
                # Try to extract the row count from the error.
                import re as _re

                m = _re.search(r"has (\d+) non-null rows", err_text)
                rows_str = m.group(1) if m else "non-zero"
                print(
                    f"[db] ERROR memories.embedding is {current_type or 'unknown'} "
                    f"with {rows_str} non-null rows. Cannot re-size to "
                    f"{target_type} in place. Stop writers, back up the database, export a full bundle "
                    "and import it into a new store. See docs/EMBEDDING_MODEL.md.",
                    file=sys.stderr,
                )
            else:
                print(
                    f"[db] ERROR resizing embedding column: {err_text or '(no detail)'}",
                    file=sys.stderr,
                )
            return False
        print("OK")
        return _ensure_postgres_embedding_hnsw_index(config)
    except Exception as exc:
        print(f"[db] ERROR in _alter_postgres_embedding_dim: {exc}", file=sys.stderr)
        return False


def _ensure_postgres_embedding_hnsw_index(config: Config) -> bool:
    """Ensure idx_memories_embedding is an HNSW cosine index."""
    try:
        rc, out, err = _psql_superuser(
            "SELECT am.amname "
            "FROM pg_class idx "
            "JOIN pg_index i ON i.indexrelid = idx.oid "
            "JOIN pg_am am ON am.oid = idx.relam "
            "WHERE idx.relname = 'idx_memories_embedding';",
            dbname=config.db_name,
        )
        if rc != 0:
            print(f"[db] ERROR checking embedding index: {err.strip() or '(no detail)'}", file=sys.stderr)
            return False
        if out.strip() == "hnsw":
            print("[db] idx_memories_embedding already uses HNSW")
            return True

        print("[db] Rebuilding idx_memories_embedding as HNSW...", end=" ")
        # F-8 (2026-10-31): declare the HNSW build parameters explicitly
        # (m / ef_construction) so the index is reproducible rather than
        # silently taking whatever the extension defaults were on the
        # day the index was built.
        rc, _, err = _psql_superuser(
            "DROP INDEX IF EXISTS idx_memories_embedding; "
            "CREATE INDEX IF NOT EXISTS idx_memories_embedding "
            f"ON memories USING hnsw (embedding vector_cosine_ops){hnsw_index_options_fragment()};",
            dbname=config.db_name,
            timeout=120,
        )
        if rc != 0:
            print("FAILED")
            print(f"[db] ERROR rebuilding embedding index: {err.strip() or '(no detail)'}", file=sys.stderr)
            return False
        print("OK")
        return True
    except Exception as exc:
        print(f"[db] ERROR in _ensure_postgres_embedding_hnsw_index: {exc}", file=sys.stderr)
        return False


def _create_api_key_sqlite(config: Config, raw_key: str, key_hash: str, key_prefix: str) -> str | None:
    """Mint the installer's API key on a SQLite (edge/dev profile) install.

    Goes through the same ``OAuthRepository.create_api_key`` the admin
    route uses rather than hand-rolling a third INSERT, so there is one
    definition of the api_keys write per backend. The SQLite backend is
    opened exactly the way ``setup_sqlite_database`` opens it, which also
    replays the migration list -- that is what guarantees the 'default'
    root user row exists (migrations_v7_0_default_user_seed_sqlite.sql)
    for api_keys.user_id to join against.

    Before this existed, ``create_api_key`` had four driver paths and all
    four were Postgres-only, so `mnemos install` on an edge profile
    printed four connection failures and returned None -- the operator
    finished the install with no usable credential.
    """
    import asyncio
    from types import SimpleNamespace

    from mnemos.persistence.sqlite import SqliteBackend

    db_path = Path(config.sqlite_path).expanduser()
    settings_shim = SimpleNamespace(database=SimpleNamespace(embedding_dim=getattr(config, "embedding_dim", 768)))

    async def _create() -> None:
        backend = SqliteBackend(db_path, settings_shim)
        try:
            await backend.open()
            async with backend.transactional() as tx:
                await backend.oauth.create_api_key(
                    tx,
                    user_id="default",
                    key_hash=key_hash,
                    key_prefix=key_prefix,
                    label="installer-generated",
                )
        finally:
            await backend.close()

    try:
        asyncio.run(_create())
    except Exception as exc:
        print(f"[db] SQLite create_api_key failed: {exc}", file=sys.stderr)
        return None
    print("[db] API key created via the SQLite backend.")
    return raw_key


def create_api_key(config: Config) -> str | None:
    """Create an initial API key. Returns the raw key string, or None on failure.

    SQLite (edge/dev) profiles are served by ``_create_api_key_sqlite``
    above, through the backend-neutral OAuth repository.

    The Postgres paths below keep their own driver-fallback chain rather
    than routing through the repository: the installer runs before the
    application's lifecycle exists, so there is no PostgresBackend or
    asyncpg pool to borrow, and the fallbacks (psycopg / psycopg2 / psql)
    exist precisely to cope with hosts where the default driver is
    unavailable.

    NOTE (enterprise-backend gap): the installer's Config models only
    sqlite vs postgres -- Oracle, MySQL, MariaDB and Db2 are not
    represented in its profile model at all, so `mnemos install` cannot
    provision a key on them. Those backends now have a working
    ``create_api_key`` in the repository layer and can mint keys through
    POST /admin/users/{user_id}/apikeys once the server is up; teaching
    the installer about them is separate work.

    Connection-driver preference order (codex round-2 finding,
    2026-05-01):

      1. asyncpg (Apache-2.0; default mnemos dep). Honors
         host/port/user/password from the operator's Config —
         works against remote Postgres + auth-enabled installs.
      2. psycopg / psycopg2 (LGPL-3.0; OPTIONAL — operators install
         separately if they want this path). Same connection shape
         as asyncpg but sync API.
      3. psql CLI (operator's external binary; not bundled with
         mnemos). Assumes local sudo passwordless access — last
         resort, often fails on remote / managed Postgres.

    Pre-2026-05-01 the chain was psycopg → psycopg2 → psql, and the
    psycopg drop in v4.2.0a12 left auth-enabled remote installs with
    no working path. asyncpg ships in default mnemos and works for
    every install shape.
    """
    raw_key = "mnemos_" + secrets.token_hex(32)
    import hashlib

    key_hash = hashlib.sha256(raw_key.encode()).hexdigest()
    key_prefix = raw_key[:8]

    if _profile_uses_sqlite(config.profile):
        return _create_api_key_sqlite(config, raw_key, key_hash, key_prefix)

    # 1. asyncpg path (default; works against any Postgres + auth)
    try:
        import asyncio

        import asyncpg as _asyncpg

        async def _create() -> None:
            conn = await _asyncpg.connect(
                host=config.db_host,
                port=int(config.db_port) if config.db_port else None,
                database=config.db_name,
                user=config.db_user,
                password=config.db_password,
            )
            try:
                # Schema per db/migrations_v1_multiuser.sql:
                # api_keys(id, user_id, key_hash, key_prefix, label,
                #          created_at, last_used, revoked)
                await conn.execute(
                    """
                    INSERT INTO api_keys (user_id, key_hash, key_prefix, label)
                    VALUES ($1, $2, $3, $4)
                    ON CONFLICT (key_hash) DO NOTHING
                    """,
                    "default",
                    key_hash,
                    raw_key[:8],
                    "installer-generated",
                )
            finally:
                await conn.close()

        asyncio.run(_create())
        print("[db] API key created via asyncpg.")
        return raw_key
    except Exception as _exc:
        print(f"[db] asyncpg create_api_key failed: {_exc}", file=sys.stderr)

    # 2. psycopg path (LGPL — only fires when operator has it
    # installed separately; not pulled by default mnemos).
    try:
        import psycopg

        conn_str = (
            f"host={config.db_host} port={config.db_port} "
            f"dbname={config.db_name} user={config.db_user} "
            f"password={config.db_password}"
        )
        with psycopg.connect(conn_str) as conn:
            with conn.cursor() as cur:
                # Schema per db/migrations_v1_multiuser.sql:
                # api_keys(id, user_id, key_hash, key_prefix, label, created_at, last_used, revoked)
                # user_id references users(id) — the 'default' root user
                # is seeded by the same migration.
                cur.execute(
                    """
                    INSERT INTO api_keys (user_id, key_hash, key_prefix, label)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (key_hash) DO NOTHING
                    """,
                    ("default", key_hash, raw_key[:8], "installer-generated"),
                )
            conn.commit()
        print("[db] API key created via psycopg.")
        return raw_key
    except Exception as _exc:
        print(f"[db] psycopg create_api_key failed: {_exc}", file=sys.stderr)

    # 3. psycopg2 path (LGPL — same posture as psycopg above).
    try:
        import psycopg2

        conn = psycopg2.connect(
            host=config.db_host,
            port=config.db_port,
            dbname=config.db_name,
            user=config.db_user,
            password=config.db_password,
        )
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO api_keys (user_id, key_hash, key_prefix, label)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (key_hash) DO NOTHING
            """,
            ("default", key_hash, raw_key[:8], "installer-generated"),
        )
        conn.commit()
        cur.close()
        conn.close()
        print("[db] API key created via psycopg2.")
        return raw_key
    except Exception as _exc:
        print(f"[db] psycopg2 create_api_key failed: {_exc}", file=sys.stderr)

    # 4. psql CLI fallback — operator's external binary, assumes
    # local sudo passwordless access to a postgres role. Last
    # resort; remote / managed Postgres deployments fall through
    # to None at the bottom of the function.
    import re as _re

    if not _re.fullmatch(r"[0-9a-f]{64}", key_hash):
        print("[db] ERROR: unexpected key_hash format", file=sys.stderr)
        return None
    # raw_key[:8] is the display prefix. We reject anything in it that
    # isn't alphanumeric or `-`/`_` since we're interpolating into a SQL
    # string (the psycopg paths parameterize; this psql-CLI fallback
    # does not).
    key_prefix = raw_key[:8]
    if not _re.fullmatch(r"[A-Za-z0-9_-]{1,8}", key_prefix):
        print("[db] ERROR: unexpected key_prefix format", file=sys.stderr)
        return None
    sql = (
        f"INSERT INTO api_keys (user_id, key_hash, key_prefix, label) "
        f"VALUES ('default', '{key_hash}', '{key_prefix}', 'installer-generated') "
        f"ON CONFLICT (key_hash) DO NOTHING;"
    )
    rc, _, err = _psql_superuser(sql, dbname=config.db_name)
    if rc == 0:
        print("[db] API key created via psql CLI.")
        return raw_key

    # Check if api_keys table even exists — may not be needed for personal profile
    rc2, out2, _ = _psql_superuser("SELECT to_regclass('public.api_keys')", dbname=config.db_name)
    if "api_keys" not in out2:
        print("[db] No api_keys table found — skipping key creation (personal profile).")
        return None

    print(f"[db] WARNING: Could not create API key: {err}", file=sys.stderr)
    return None
