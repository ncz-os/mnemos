"""Check bootstrap manifests, migration files, and Compose order."""

from __future__ import annotations

import hashlib
import sqlite3
from pathlib import Path

import pytest

from mnemos.db_migrations import postgres_bootstrap_paths
from mnemos.persistence.sqlite import SQLITE_MIGRATION_FILES


def _bootstrap_names():
    return [path.name for path in postgres_bootstrap_paths()]


EXPECTED_MIGRATIONS = _bootstrap_names()
EXPECTED_SQLITE_MIGRATIONS = SQLITE_MIGRATION_FILES


def test_historical_migration_order():
    # Digest the original prefix so new entries can be appended.
    for names, count, digest in (
        (_bootstrap_names(), 84, "40e0484b899457ae26ad98c2db74f4bb8679233799447e1e38a4e33c9c31d756"),
        (SQLITE_MIGRATION_FILES, 84, "e1f7b3363e2e30a95342f1469d29c64d834245e95c9340d46d39c3238b48355a"),
    ):
        assert hashlib.sha256("\n".join(names[:count]).encode()).hexdigest() == digest


MASTER_POSTGRES_NUMBERED_ORDER = [
    "0021_hive_agents.sql",
    "0032_usage_ledger.sql",
    "0033_subscription_plans.sql",
    "0034_usage_ledger_session_tracking.sql",
    "0035_subscription_plans_date_aware.sql",
    "0036_hive_agents_subscription_pools.sql",
    "0037_deepseek_direct_provider_seed.sql",
    "0038_oauth_sessions_consultations.sql",
    "0039_knemon_dispatch_rule_refresh.sql",
    "0039_subscription_plan_current_limits.sql",
    "0043_memory_acl.sql",
    "0048_memory_versions_visibility.sql",
    "0054_memory_tags.sql",
    "0065_api_keys_key_prefix.sql",
    "0067_memory_index_hygiene.sql",
    "0075_pinakes_review_lifecycle.sql",
    "0082_pinakes_compiled_records.sql",
    "0083_morpheus_run_leases.sql",
    "0084_agent_identities.sql",
    "0090_agent_identity_agent_id_collation.sql",
    "0091_source_intake.sql",
    "0092_retrieval_weight.sql",
    "0093_pinakes_schedule_store.sql",
    "0094_pinakes_compiled_audit.sql",
    "0096_memory_embedding_models.sql",
    "0098_embedding_vector_space.sql",
    "0101_memory_version_groups_cleared.sql",
    "0102_version_snapshot_live_parent.sql",
    "0104_embedding_store_claim.sql",
]


def test_manifest_numbered_order_matches_master():
    actual = [name for name in _bootstrap_names() if name[0].isdigit()]
    assert actual == MASTER_POSTGRES_NUMBERED_ORDER, (
        "manifest loader numbered order differs from origin/master: "
        f"missing {set(MASTER_POSTGRES_NUMBERED_ORDER) - set(actual)}, "
        f"extra {set(actual) - set(MASTER_POSTGRES_NUMBERED_ORDER)}\n"
        f"expected: {MASTER_POSTGRES_NUMBERED_ORDER}\nactual: {actual}"
    )


def test_installer_db_migration_list_includes_usage_ledger():
    installer_db_list = _bootstrap_names()

    assert "0032_usage_ledger.sql" in installer_db_list
    assert installer_db_list.index("0032_usage_ledger.sql") > installer_db_list.index(
        "migrations_v5_3_5_model_registry_capabilities_gin.sql"
    )


def test_usage_ledger_migration_grants_runtime_roles():
    repo_root = Path(__file__).resolve().parents[1]
    usage_ledger_sql = (repo_root / "mnemos/db_migrations/migrations/0032_usage_ledger.sql").read_text()
    model_registry_sql = (repo_root / "mnemos/db_migrations/migrations_model_registry.sql").read_text()

    assert "GRANT SELECT, INSERT, UPDATE, DELETE ON model_registry TO mnemos_user;" in model_registry_sql
    assert "GRANT SELECT, INSERT, UPDATE, DELETE ON model_registry TO mnemos;" in model_registry_sql
    assert "GRANT SELECT, INSERT ON usage_ledger TO mnemos_user;" in usage_ledger_sql
    assert "GRANT USAGE, SELECT ON SEQUENCE usage_ledger_id_seq TO mnemos_user;" in usage_ledger_sql
    assert "GRANT SELECT, INSERT ON usage_ledger TO mnemos;" in usage_ledger_sql
    assert "GRANT USAGE, SELECT ON SEQUENCE usage_ledger_id_seq TO mnemos;" in usage_ledger_sql


def test_mcp_oauth_migration_grants_runtime_role_least_privilege():
    repo_root = Path(__file__).resolve().parents[1]
    oauth_sql = (repo_root / "mnemos/db_migrations/migrations_v5_4_0_mcp_oauth.sql").read_text()

    assert "IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'mnemos_user')" in oauth_sql
    assert "GRANT SELECT, INSERT ON oauth_mcp_clients TO mnemos_user" in oauth_sql
    assert "GRANT SELECT, INSERT, UPDATE ON oauth_mcp_authorization_codes TO mnemos_user" in oauth_sql
    assert "GRANT SELECT, INSERT, UPDATE ON oauth_mcp_tokens TO mnemos_user" in oauth_sql
    assert "GRANT SELECT, INSERT ON oauth_mcp_signing_keys TO mnemos_user" in oauth_sql


def test_morpheus_extract_failure_migration_grants_runtime_role() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    failure_sql = (repo_root / "mnemos/db_migrations/migrations_v5_4_1_morpheus_extract_failures.sql").read_text()

    assert "IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'mnemos_user')" in failure_sql
    assert "GRANT SELECT, INSERT, UPDATE, DELETE ON morpheus_extract_failures TO mnemos_user" in failure_sql


def test_subscription_plan_current_limits_deletes_superseded_claude_future_rows():
    repo_root = Path(__file__).resolve().parents[1]
    migration_paths = [
        repo_root / "mnemos/db_migrations/migrations/0039_subscription_plan_current_limits.sql",
        repo_root / "mnemos/db_migrations/migrations_oracle/0039_subscription_plan_current_limits.sql",
        repo_root / "mnemos/db_migrations/migrations_db2/0039_subscription_plan_current_limits.sql",
        repo_root / "mnemos/db_migrations/migrations_sqlite/0039_subscription_plan_current_limits.sql",
    ]

    for path in migration_paths:
        sql = path.read_text()
        assert "DELETE FROM subscription_plans" in sql, path
        assert "claude_max_interactive_post_jun15" in sql, path
        assert "agent_sdk_credit_pool_post_jun15" in sql, path
        assert "2026-05-27" not in sql, path


def test_subscription_plan_current_limits_pin_current_codex_and_claude_caps():
    repo_root = Path(__file__).resolve().parents[1]
    expected_fragments = {
        "mnemos/db_migrations/migrations/0039_subscription_plan_current_limits.sql": [
            "monthly_usd = 20, msg_cap = 15, msg_window_seconds = 18000",
            "effective_from = DATE '2026-05-01', effective_until = NULL",
            "WHERE provider = 'openai' AND plan_name = 'chatgpt_plus'",
            "monthly_usd = 200, msg_cap = 375, msg_window_seconds = 18000",
            "effective_until = DATE '2026-05-31'",
            "WHERE provider = 'openai' AND plan_name = 'chatgpt_pro'",
            "('openai', 'chatgpt_pro_100_codex_promo', 'subscription', 100, 160, 18000",
            "DATE '2026-05-01', DATE '2026-05-31', 'interactive', 'chatgpt_pro_100_codex')",
            "('openai', 'chatgpt_pro_100_codex', 'subscription', 100, 80, 18000",
            "DATE '2026-06-01', NULL, 'interactive', 'chatgpt_pro')",
            "('openai', 'chatgpt_pro_200_codex', 'subscription', 200, 300, 18000",
            "('anthropic', 'claude_max_100', 'subscription', 100, 225, 18000",
            "DATE '2026-05-28', NULL, 'interactive', NULL)",
            "('anthropic', 'claude_max_200', 'subscription', 200, 900, 18000",
        ],
        "mnemos/db_migrations/migrations_oracle/0039_subscription_plan_current_limits.sql": [
            "monthly_usd = 20, msg_cap = 15, msg_window_seconds = 18000",
            "effective_from = DATE '2026-05-01', effective_until = NULL",
            "WHERE provider = 'openai' AND plan_name = 'chatgpt_plus'",
            "monthly_usd = 200, msg_cap = 375, msg_window_seconds = 18000",
            "effective_until = DATE '2026-05-31'",
            "WHERE provider = 'openai' AND plan_name = 'chatgpt_pro'",
            "'chatgpt_pro_100_codex_promo' plan_name, 'subscription' auth_method, 100 monthly_usd, 160 msg_cap",
            "DATE '2026-05-01' effective_from, DATE '2026-05-31' effective_until",
            "UNION ALL SELECT 'openai', 'chatgpt_pro_100_codex', 'subscription', 100, 80, 18000",
            "DATE '2026-06-01', NULL, 'interactive', 'chatgpt_pro'",
            "UNION ALL SELECT 'openai', 'chatgpt_pro_200_codex', 'subscription', 200, 300, 18000",
            "UNION ALL SELECT 'anthropic', 'claude_max_100', 'subscription', 100, 225, 18000",
            "DATE '2026-05-28', NULL, 'interactive', NULL",
            "UNION ALL SELECT 'anthropic', 'claude_max_200', 'subscription', 200, 900, 18000",
        ],
        "mnemos/db_migrations/migrations_db2/0039_subscription_plan_current_limits.sql": [
            "monthly_usd = 20, msg_cap = 15, msg_window_seconds = 18000",
            "effective_from = DATE('2026-05-01'), effective_until = NULL",
            "WHERE provider = 'openai' AND plan_name = 'chatgpt_plus'",
            "monthly_usd = 200, msg_cap = 375, msg_window_seconds = 18000",
            "effective_until = DATE('2026-05-31')",
            "WHERE provider = 'openai' AND plan_name = 'chatgpt_pro'",
            "('openai', 'chatgpt_pro_100_codex_promo', 'subscription', 100, 160, 18000",
            "DATE('2026-05-01'), DATE('2026-05-31'), 'interactive', 'chatgpt_pro_100_codex')",
            "('openai', 'chatgpt_pro_100_codex', 'subscription', 100, 80, 18000",
            "DATE('2026-06-01'), NULL, 'interactive', 'chatgpt_pro')",
            "('openai', 'chatgpt_pro_200_codex', 'subscription', 200, 300, 18000",
            "('anthropic', 'claude_max_100', 'subscription', 100, 225, 18000",
            "DATE('2026-05-28'), NULL, 'interactive', NULL)",
            "('anthropic', 'claude_max_200', 'subscription', 200, 900, 18000",
        ],
        "mnemos/db_migrations/migrations_sqlite/0039_subscription_plan_current_limits.sql": [
            "'openai', 'chatgpt_plus', 'subscription', 20, 15, 18000",
            "'2026-05-01', NULL, 'interactive', NULL)",
            "'openai', 'chatgpt_pro', 'subscription', 200, 375, 18000",
            "'2026-05-01', '2026-05-31', 'interactive', 'chatgpt_pro_200_codex')",
            "'openai', 'chatgpt_pro_100_codex_promo', 'subscription', 100, 160, 18000",
            "'2026-05-01', '2026-05-31', 'interactive', 'chatgpt_pro_100_codex')",
            "'openai', 'chatgpt_pro_100_codex', 'subscription', 100, 80, 18000",
            "'2026-06-01', NULL, 'interactive', 'chatgpt_pro')",
            "'openai', 'chatgpt_pro_200_codex', 'subscription', 200, 300, 18000",
            "'anthropic', 'claude_max_100', 'subscription', 100, 225, 18000",
            "'2026-05-28', NULL, 'interactive', NULL)",
            "'anthropic', 'claude_max_200', 'subscription', 200, 900, 18000",
        ],
    }

    for migration, fragments in expected_fragments.items():
        sql = " ".join((repo_root / migration).read_text().split())
        for fragment in fragments:
            assert " ".join(fragment.split()) in sql, (migration, fragment)


def test_sqlite_subscription_plan_current_limits_final_state():
    repo_root = Path(__file__).resolve().parents[1]
    migration = (
        repo_root / "mnemos/db_migrations/migrations_sqlite/0039_subscription_plan_current_limits.sql"
    ).read_text()
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row

    conn.executescript(migration)
    conn.execute(
        """
        INSERT INTO subscription_plans (
          provider, plan_name, auth_method, monthly_usd, msg_cap,
          msg_window_seconds, reset_anchor, notes, effective_from,
          effective_until, path_kind, parent_plan_id
        ) VALUES
          ('anthropic', 'claude_max_interactive_post_jun15', 'subscription', 100, 225,
           18000, 'rolling', 'stale interactive split', '2026-06-15', NULL,
           'interactive', 'claude_max_100'),
          ('anthropic', 'agent_sdk_credit_pool_post_jun15', 'subscription', 0, NULL,
           NULL, 'monthly', 'stale SDK credit split', '2026-06-15', NULL,
           'sdk_credit_pool', 'claude_max_100')
        """
    )

    conn.executescript(migration)
    rows = conn.execute(
        """
        SELECT provider, plan_name, monthly_usd, msg_cap, msg_window_seconds,
               effective_from, effective_until, path_kind, parent_plan_id
        FROM subscription_plans
        WHERE provider IN ('openai', 'anthropic')
        """
    ).fetchall()
    plans = {(row["provider"], row["plan_name"]): dict(row) for row in rows}

    assert ("anthropic", "claude_max_interactive_post_jun15") not in plans
    assert ("anthropic", "agent_sdk_credit_pool_post_jun15") not in plans
    assert plans[("anthropic", "claude_max_100")]["msg_cap"] == 225
    assert plans[("anthropic", "claude_max_100")]["effective_until"] is None
    assert plans[("anthropic", "claude_max_200")]["monthly_usd"] == 200
    assert plans[("anthropic", "claude_max_200")]["msg_cap"] == 900
    assert plans[("openai", "chatgpt_plus")]["msg_cap"] == 15
    assert plans[("openai", "chatgpt_pro")]["effective_until"] == "2026-05-31"
    assert plans[("openai", "chatgpt_pro_100_codex_promo")]["msg_cap"] == 160
    assert plans[("openai", "chatgpt_pro_100_codex")]["effective_from"] == "2026-06-01"
    assert plans[("openai", "chatgpt_pro_200_codex")]["msg_cap"] == 300

    usage_columns = {row["name"] for row in conn.execute("PRAGMA table_info(usage_ledger)")}
    assert {"session_id", "request_count", "plan_window_id", "path_kind", "subscription_amortized"} <= usage_columns


def test_every_migration_list_entry_exists_on_disk():
    missing = [path for path in postgres_bootstrap_paths() if not path.is_file()]
    assert not missing, f"Missing PostgreSQL migration files: {missing}"


def test_every_sqlite_migration_list_entry_exists_on_disk():
    repo_root = Path(__file__).resolve().parents[1]
    missing = [
        name
        for name in SQLITE_MIGRATION_FILES
        if not (repo_root / "mnemos" / "db_migrations" / "migrations_sqlite" / name).exists()
    ]
    assert not missing, f"SQLite migration entries reference files that don't exist: {missing}."


def _extract_docker_compose_migrations(compose_path: Path) -> list[str]:
    """Pull migration filenames from docker-compose volume
    mounts. Each mount looks like:
      - ./mnemos/db_migrations/migrations_*.sql:/docker-entrypoint-initdb.d/NN-name.sql
    """
    text = compose_path.read_text()
    out: list[str] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line.startswith("- ./mnemos/db_migrations/"):
            continue
        if "/docker-entrypoint-initdb.d/" not in line:
            continue
        # `- ./mnemos/db_migrations/<file>.sql:/docker-entrypoint-initdb.d/...`
        host_path = line.split(":", 1)[0]  # `- ./mnemos/db_migrations/<file>.sql`
        host_path = host_path.removeprefix("- ").strip()
        name = Path(host_path).name
        if not (name.startswith("migrations") or host_path.startswith("./mnemos/db_migrations/migrations/")):
            continue
        out.append(name)
    return out


def test_docker_compose_migration_lists_match_installer():
    """Both Compose stacks must mount the bootstrap manifest in order."""
    repo_root = Path(__file__).resolve().parents[1]
    installer_list = _bootstrap_names()
    for compose_name in ("docker-compose.yml", "docker-compose.staging.yml"):
        compose_list = _extract_docker_compose_migrations(repo_root / compose_name)
        assert installer_list == compose_list, f"{compose_name} differs from the PostgreSQL bootstrap manifest"


@pytest.mark.parametrize("compose_name", ["docker-compose.yml", "docker-compose.staging.yml"])
def test_compose_leaves_existing_volume_migrations_to_server_startup(compose_name):
    import yaml

    root = Path(__file__).resolve().parents[1]
    services = yaml.safe_load((root / compose_name).read_text())["services"]
    assert "postgres-upgrade" not in services
    assert services["mnemos"]["command"] == ["mnemos", "serve"]
    assert services["mnemos"]["depends_on"] == {"postgres": {"condition": "service_healthy"}}
    env = services["mnemos"]["environment"]
    assert env["MNEMOS_PROFILE"] == "server"
    assert env["MNEMOS_AUTH_ENABLED"] == "true"
    assert env["MNEMOS_API_KEY"].startswith("${MNEMOS_API_KEY:?")
    for service in services.values():
        for mount in service.get("volumes", ()):
            if isinstance(mount, str) and "./mnemos/db_migrations/" in mount:
                assert ":/docker-entrypoint-initdb.d/" in mount


def _extract_trigger_delete_branch(sql: str) -> str:
    try:
        return sql.split("ELSIF TG_OP = 'DELETE' THEN", 1)[1].split(
            "\n    IF TG_OP = 'DELETE' THEN",
            1,
        )[0]
    except IndexError as exc:
        raise AssertionError("could not isolate mnemos_version_snapshot DELETE branch") from exc


def test_v3_5_trigger_delete_branch_advances_head_to_delete_snapshot():
    """trg_memory_version_delete is live on this branch.

    The DELETE branch must capture the inserted tombstone id and move
    memory_branches.head_version_id to it, or /log and reconciliation
    callers stay pinned to the pre-delete version.
    """
    repo_root = Path(__file__).resolve().parents[1]
    sql = (repo_root / "mnemos" / "db_migrations" / "migrations_v3_5_trigger_same_memory_parent.sql").read_text()
    delete_branch = _extract_trigger_delete_branch(sql)
    compact = " ".join(delete_branch.split())

    assert "dead code" not in sql.lower()
    assert "AND mv.memory_id = mb.memory_id" in compact
    assert ("_by, 'delete', _commit_hash, _branch, _parent_version ) RETURNING id INTO _new_version_id") in compact
    assert (
        "UPDATE memory_branches SET head_version_id = _new_version_id WHERE memory_id = OLD.id AND name = _branch"
    ) in compact


# ─── F18: GitLab CI migration path references must resolve on disk ──────────
#
# The pre-fix GitLab CI referenced a top-level ``db/`` directory for
# migration paths. That directory has not existed in this repo for
# several versions — the canonical paths are under
# ``mnemos/db_migrations/``. The fix swaps both ``test:integration``
# and ``test:persistence-parity`` to call
# ``scripts/ci_apply_postgres_migrations.py`` which resolves the
# installer's canonical list (the same one this test file pins) and
# applies via psql, FAILING on any missing path.
#
# This regression guard parses ``.gitlab-ci.yml`` to confirm the
# conditional-database CI jobs no longer reference the stale ``db/``
# prefix, and that the new helper script is invoked.


def _read_gitlab_ci_yaml() -> str:
    repo_root = Path(__file__).resolve().parents[1]
    return (repo_root / ".gitlab-ci.yml").read_text()


def test_gitlab_ci_no_longer_references_stale_db_top_level_dir():
    """F18 regression guard: the conditional-database CI jobs
    (test:integration, test:persistence-parity) must NOT reference the
    stale ``db/`` migration prefix. The previous inline lists hit
    non-existent paths and either silently skipped (integration) or
    hard-failed (parity) — inconsistent failure modes for the same
    stale-path bug.

    Specifically, scan ``.gitlab-ci.yml`` for any EXECUTABLE line (not
    a comment) of the form ``db/<migration_basename>`` (where
    ``<migration_basename>`` is one of the names in
    ``EXPECTED_MIGRATIONS``). Such a reference is the regression: it
    points at a path that doesn't exist in the repo and would either
    silently skip (if guarded by ``[ -f "$f" ]``) or hard-fail.
    """
    text = _read_gitlab_ci_yaml()
    repo_root = Path(__file__).resolve().parents[1]
    # Sanity check the test premise: the stale directory is indeed
    # absent from the working tree.
    stale = repo_root / "db"
    assert not stale.exists(), (
        "Test premise broken: this repo somehow has a top-level db/ directory; the F18 fix may not apply"
    )

    stale_references: list[tuple[int, str]] = []
    for lineno, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        # Skip pure comments and the documentation that explains the
        # F18 fix (which deliberately mentions the old `db/<name>`
        # form to describe the bug being fixed).
        if stripped.startswith("#"):
            continue
        # Match any executable reference that prefixes a known
        # migration basename with ``db/`` (the old layout).
        for name in _bootstrap_names():
            if f"db/{name}" in stripped:
                stale_references.append((lineno, stripped))

    assert not stale_references, (
        "F18 regression: .gitlab-ci.yml still references stale "
        "``db/<name>`` paths that do not exist on disk. Switch to "
        "scripts/ci_apply_postgres_migrations.py (or update the inline "
        "list) and remove every such reference. Offending lines:\n"
        + "\n".join(f"  L{ln}: {s}" for ln, s in stale_references)
    )


def test_gitlab_ci_uses_canonical_migration_helper_for_db_jobs():
    """F18 regression guard: the conditional-database CI jobs must
    invoke the canonical helper
    (``scripts/ci_apply_postgres_migrations.py``) instead of inline
    path globs. The helper is the single source of truth for what
    migrations to apply and hard-fails on any missing path."""
    text = _read_gitlab_ci_yaml()

    # The canonical migration helper must be referenced at least once
    # from the conditional-database CI jobs (test:integration and
    # test:persistence-parity are both behind ``RUN_DB_TESTS=true``).
    assert "ci_apply_postgres_migrations.py" in text, (
        "F18 fix not wired: .gitlab-ci.yml does not invoke "
        "scripts/ci_apply_postgres_migrations.py. The conditional-database "
        "CI jobs must route through this helper instead of inline "
        "``db/migrations*.sql`` globs."
    )

    # The helper must exist on disk.
    repo_root = Path(__file__).resolve().parents[1]
    helper = repo_root / "scripts" / "ci_apply_postgres_migrations.py"
    assert helper.exists(), f"missing helper at {helper}"


def test_canonical_migration_helper_fails_on_missing_paths():
    """F18 regression guard: the canonical CI helper must FAIL — not
    silently skip — when a referenced migration path does not exist on
    disk. Silently skipping a real check is strictly worse than a hard
    error, which is the failure mode this helper exists to prevent.

    Pin via a synthetic installer that lists one real path and one
    missing path; the helper must exit non-zero with both missing
    paths reported.
    """
    import subprocess
    import sys
    import tempfile

    with tempfile.NamedTemporaryFile(mode="w", suffix=".py", delete=False, prefix="fake_installer_") as f:
        # Reference one definitely-missing path.
        f.write(
            "def run_migrations(config):\n"
            "    migration_files = [\n"
            "        '/repo/mnemos/db_migrations/DEFINITELY_MISSING_PATH.sql',\n"
            "        '/repo/mnemos/db_migrations/migrations/9999_nope.sql',\n"
            "    ]\n"
            "    return migration_files\n"
        )
        fake = f.name

    try:
        result = subprocess.run(
            [
                sys.executable,
                "scripts/ci_apply_postgres_migrations.py",
                "--dsn",
                "postgresql://nobody:nobody@127.0.0.1:1/nobody",
                "--installer",
                fake,
            ],
            capture_output=True,
            text=True,
            cwd=Path(__file__).resolve().parents[1],
        )
        assert result.returncode != 0, (
            "F18 regression: ci_apply_postgres_migrations.py must FAIL "
            "non-zero on missing paths. Got exit 0 with stdout:\n" + result.stdout
        )
        combined = result.stdout + result.stderr
        assert "DEFINITELY_MISSING_PATH.sql" in combined, (
            "F18 regression: helper must NAME the missing path so the CI "
            "log makes the regression obvious. Got:\n" + combined
        )
        assert "9999_nope.sql" in combined, (
            "F18 regression: helper must also catch numbered-series "
            "migrations under mnemos/db_migrations/migrations/. Got:\n" + combined
        )
    finally:
        Path(fake).unlink()


@pytest.mark.parametrize("dockerfile", ["Dockerfile", "Dockerfile.core", "Dockerfile.full"])
def test_images_carry_no_model_and_leave_its_choice_open(dockerfile):
    text = (Path(__file__).resolve().parents[1] / dockerfile).read_text()
    assert ".gguf" not in text
    assert "MNEMOS_EMBED_MODEL_DIR=/data/models" in text
    for setting in ("MNEMOS_EMBEDDING_DIM=", "MNEMOS_EMBED_MODEL_PATH=", "MNEMOS_EMBED_MODEL="):
        assert setting not in text


def _extract_ci_multi_worker_heredoc() -> str:
    """Return the CI multi-worker ``docker-compose.multi-worker.ci.yml`` text.

    The file is written by a ``cat > ... <<'YAML'`` heredoc inside the
    ``test:multi-worker`` job, so slice between the job key and the
    ``      YAML`` delimiter — and assert that delimiter actually exists,
    rather than silently using ``str.split(..., 1)[0]`` on a missing marker.
    """
    text = _read_gitlab_ci_yaml()
    job_head, delimiter, job_tail = text.partition("test:multi-worker:")
    assert delimiter, ".gitlab-ci.yml has no test:multi-worker job"
    head, delimiter, tail = job_tail.partition("      YAML")
    assert delimiter, "test:multi-worker job has no closing '      YAML' heredoc delimiter"
    return head


def _canonical_initdb_mounts(source: str, source_name: str, root: Path) -> list[str]:
    """Extract ``docker-entrypoint-initdb.d`` mounts from one stack only.

    ``test:multi-worker`` runs ``docker compose -f docker-compose.yml -f
    docker-compose.multi-worker.ci.yml`` — never the staging file — so the
    base stack and the staging stack must each be validated on their own.
    Merging them into one dict hides a mount missing from the base: the
    staging entry backfills the dict and the test still passes. Returns the
    container target paths in mount order, and asserts each target appears
    exactly once in this stack (no silent overwrite).
    """
    import re

    mounts: dict[str, str] = {}
    for path, target in re.findall(r"^\s*- \./(\S+):/docker-entrypoint-initdb.d/([^:\s]+)", source, re.M):
        assert (root / path).is_file()
        assert target not in mounts, (
            f"{source_name}: container target {target!r} mounted more than once "
            f"(first {mounts[target]}, then {Path(path).name})"
        )
        mounts[target] = Path(path).name
    return [mounts[key] for key in sorted(mounts)]


def test_multi_worker_uses_canonical_postgres_bootstrap():
    """The CI multi-worker smoke must bootstrap exactly the installer list.

    The CI job runs ``docker compose -f docker-compose.yml -f
    docker-compose.multi-worker.ci.yml`` — the base file plus the CI
    override, never the staging file — so ``docker-compose.yml`` alone
    must carry the full canonical bootstrap (role-seeding script plus the
    installer migration list).

    ``docker-compose.staging.yml`` is also a REQUIRED repository file:
    the other guards in this suite
    (``test_docker_compose_migration_lists_match_installer`` and
    ``test_compose_leaves_existing_volume_migrations_to_server_startup``) read it
    unconditionally, so this guard does too. It is validated as an
    independent stack, never merged with the base into one dict where a
    staging-only mount could backfill a missing base entry.
    """
    import re

    from mnemos.persistence.schema import postgres_migration_paths

    root = Path(__file__).resolve().parents[1]
    migration_dir = root / "mnemos/db_migrations/migrations"
    installer = _bootstrap_names()
    expected = ["0_init_roles_staging.sql", *installer]

    base = _canonical_initdb_mounts((root / "docker-compose.yml").read_text(), "docker-compose.yml", root)
    assert base == expected, (
        "docker-compose.yml (the base stack the CI multi-worker job actually "
        f"loads) has drifted from the installer list.\n"
        f"  expected ({len(expected)}): {expected}\n"
        f"  docker-compose.yml ({len(base)}): {base}\n"
        f"  missing: {[n for n in expected if n not in base]}\n"
        f"  extra:   {[n for n in base if n not in expected]}"
    )
    staging = _canonical_initdb_mounts(
        (root / "docker-compose.staging.yml").read_text(), "docker-compose.staging.yml", root
    )
    assert staging == expected, (
        "docker-compose.staging.yml (validated independently — CI never loads it "
        f"with the base) has drifted from the installer list.\n"
        f"  expected ({len(expected)}): {expected}\n"
        f"  docker-compose.staging.yml ({len(staging)}): {staging}\n"
        f"  missing: {[n for n in expected if n not in staging]}\n"
        f"  extra:   {[n for n in staging if n not in expected]}"
    )

    # The CI override (docker-compose.multi-worker.ci.yml) only resets
    # ports, adds redis/smoke services, and overrides the mnemos
    # command/environment — it contributes no initdb mounts. Parsing the
    # heredoc proves the job text is well-formed and lets a future CI
    # override that DOES add a mount be caught by the same check.
    ci = _extract_ci_multi_worker_heredoc()
    ci_mounts = _canonical_initdb_mounts(ci, "docker-compose.multi-worker.ci.yml (CI heredoc)", root)
    assert ci_mounts == [], f"CI multi-worker override unexpectedly adds initdb mounts: {ci_mounts}"

    runtime = {path.resolve() for path in postgres_migration_paths()}
    assert set(migration_dir.glob("*.sql")) <= runtime
    sql = "\n".join(path.read_text() for path in runtime)
    ddl = re.sub(r"--[^\n]*", "", sql)
    tables = set(re.findall(r"CREATE TABLE (?:IF NOT EXISTS )?(\w+)", ddl, re.I))
    assert {
        "memories",
        "memory_versions",
        "memory_branches",
        "memory_acl",
        "memory_tags",
        "webhook_subscriptions",
        "webhook_deliveries",
        "memory_audit_chain",
        "usage_ledger",
        "federation_changes",
    } <= tables
    assert re.search(r"CREATE TRIGGER fed_journal_insert\s+AFTER INSERT ON memories", ddl, re.I)


def test_postgres_runtime_order_runs_legacy_then_every_numbered_migration_in_order():
    """Numbered migrations listed in the bootstrap manifest must not run
    ahead of 0001: the runtime order is the legacy manifest entries, then
    every numbered file in filename order."""
    from mnemos.db_migrations import postgres_bootstrap_paths
    from mnemos.persistence.schema import postgres_migration_paths

    names = [path.name for path in postgres_migration_paths()]
    legacy = [path.name for path in postgres_bootstrap_paths() if not path.name[:1].isdigit()]
    assert names[: len(legacy)] == legacy
    numbered = names[len(legacy) :]
    assert numbered and all(name[:1].isdigit() for name in numbered)
    assert numbered == sorted(numbered)
