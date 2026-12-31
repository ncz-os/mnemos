#!/usr/bin/env python3
"""
Migration parity checker — mnemos-migration-parity-ci-gate.

For mnemos-prod-working multi-backend persistence, schema-mutating
migrations must land on ALL three primary backends:

  mnemos/db_migrations/migrations/           ← PostgreSQL
  mnemos/db_migrations/migrations_oracle/    ← Oracle
  mnemos/db_migrations/migrations_db2/       ← IBM Db2

A SQLite parity dir exists for the edge profile but is not enforced
by this gate (edge profile is single-tenant, lighter contract).

Modes:

  --mode staged   pre-commit hook: look at git index, fail if a newly
                  added .sql under any one of the 3 dirs is missing a
                  matching basename in the other two.

  --mode diff     CI gate: look at git diff against CI_MERGE_REQUEST_DIFF_BASE_SHA
                  (GitLab MR) or origin/main (fallback), fail if a newly
                  added .sql in any of the 3 dirs lacks parity.

  --mode full     CI safety net: walk all 3 dirs, fail if any file has
                  no matching basename in the others. This is now a hard
                  gate: all historical drift has been backfilled.

Defaults to --mode staged (env override: MIGRATION_PARITY_MODE).

Backend-specific migration numbering is not globally synchronized. The
EXEMPTIONS registry below records the few missing basenames whose schema
change is deliberately engine-specific or is already delivered by an
equivalent migration under that backend's own basename. Each entry names the
missing backend and explains the equivalent migration or engine behavior.

Rationale: the audit-persistence gap that surfaced 2026-05-23
(GRAEAE consultations existed in PG, missing from Oracle, broke
/v1/consultations with 503 audit-trail-required) is what this gate
prevents. Every new mutation lands on all backends or commit/PR red.

Old flat-file PG migrations (mnemos/db_migrations/migrations_v*.sql) are
NOT covered — they predate the parity contract. New migrations go
in mnemos/db_migrations/migrations/ with the basename convention
NNNN_topic.sql (4-digit zero-padded sequence + snake_case topic).
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

# Three parity-required backends — keys are display labels, values are dirs
BACKENDS = {
    "pg": REPO / "mnemos" / "db_migrations" / "migrations",
    "oracle": REPO / "mnemos" / "db_migrations" / "migrations_oracle",
    "db2": REPO / "mnemos" / "db_migrations" / "migrations_db2",
}

# basename -> missing backend -> documented reason for the backend-specific
# basename/behavior. Keep this narrow: exemptions suppress only the exact
# backend gap named here; all other missing files still fail the gate.
EXEMPTIONS: dict[str, dict[str, str]] = {
    "0100_memory_versions_branch_number.sql": {
        "pg": "PostgreSQL indexes main uniquely and checks imported numbers on other branches under the branch lock. "
        "Earlier duplicates require reconciliation (CHANGELOG known issues).",
    },
    "0078_model_registry_oracle_phase2.sql": {
        "pg": "Oracle-only repair: PG phase-2 constraints are in 0073/0074.",
        "db2": "Oracle-only repair: Db2 phase-2 schema is provided by 0073/0074.",
    },
    "0079_morpheus_run_leases.sql": {
        "pg": "PostgreSQL equivalent is 0083_morpheus_run_leases.sql; its sequence advanced independently.",
    },
    "0082_pinakes_compiled_records.sql": {
        "db2": "Db2 equivalent is 0086_pinakes_compiled_records.sql; its sequence advanced independently.",
    },
    "0083_morpheus_run_leases.sql": {
        "oracle": "Oracle equivalent is 0079_morpheus_run_leases.sql.",
        "db2": "Db2 equivalent is 0079_morpheus_run_leases.sql.",
    },
    "0083_webhook_repository.sql": {
        "pg": "PostgreSQL webhook lifecycle shape is in 0066_webhook_repository_parity.sql.",
        "oracle": "Oracle webhook lifecycle shape is in 0066_webhook_repository_parity.sql.",
    },
    "0084_agent_identities.sql": {
        "oracle": "Oracle equivalent is 0085_agent_identities.sql.",
        "db2": "Db2 equivalent is 0088_agent_identities.sql.",
    },
    "0084_sessions_session_id_exclude_null.sql": {
        "pg": "Db2-only unique-index repair: PostgreSQL unique indexes allow multiple NULL session_id values.",
        "oracle": "Db2-only unique-index repair: Oracle unique indexes allow multiple NULL session_id values.",
    },
    "0085_agent_identities.sql": {
        "pg": "PostgreSQL equivalent is 0084_agent_identities.sql.",
        "db2": "Db2 equivalent is 0088_agent_identities.sql.",
    },
    "0085_consultation_memory_refs_null_memory.sql": {
        "pg": "Db2-only unique-index repair: PostgreSQL unique indexes allow repeated keys containing NULL.",
        "oracle": "Db2-only unique-index repair: Oracle unique indexes allow repeated keys containing NULL.",
    },
    "0085_memory_audit_actor.sql": {
        "oracle": "Oracle equivalent is 0086_memory_audit_actor.sql.",
        "db2": "Db2 equivalent is 0089_memory_audit_actor.sql.",
    },
    "0086_memory_audit_actor.sql": {
        "pg": "PostgreSQL equivalent is 0085_memory_audit_actor.sql.",
        "db2": "Db2 equivalent is 0089_memory_audit_actor.sql.",
    },
    "0086_pinakes_compiled_records.sql": {
        "pg": "PostgreSQL equivalent is 0082_pinakes_compiled_records.sql.",
        "oracle": "Oracle equivalent is 0082_pinakes_compiled_records.sql.",
    },
    "0088_agent_identities.sql": {
        "pg": "PostgreSQL equivalent is 0084_agent_identities.sql.",
        "oracle": "Oracle equivalent is 0085_agent_identities.sql.",
    },
    "0089_memory_audit_actor.sql": {
        "pg": "PostgreSQL equivalent is 0085_memory_audit_actor.sql.",
        "oracle": "Oracle equivalent is 0086_memory_audit_actor.sql.",
    },
    "0092_retrieval_weight.sql": {
        "db2": "Retrieval-weight storage is not yet wired for Db2 (it opts out via _supports_retrieval_weight_persistence = False).",
    },
    "0102_version_snapshot_live_parent.sql": {
        "oracle": "PostgreSQL trigger function only: Oracle versions are written by the application.",
        "db2": "PostgreSQL trigger function only: Db2 versions are written by the application.",
    },
    "0107_consolidation_target_width.sql": {
        "pg": "Oracle and Db2 column widening: PostgreSQL ids and consolidated_into are unbounded TEXT.",
    },
    "0095_deletion_log_timestamps.sql": {
        "pg": "Db2-only column widening: PostgreSQL deletion_log time columns are TIMESTAMPTZ already.",
        "oracle": "Db2-only column widening: an Oracle DATE column already carries the time of day.",
    },
}


def staged_basenames() -> set[str]:
    """Newly-added .sql basenames under any of the 3 backend dirs (git index)."""
    try:
        out = subprocess.check_output(
            ["git", "diff", "--cached", "--name-only", "--diff-filter=A"],
            cwd=REPO,
            text=True,
        )
    except subprocess.CalledProcessError as e:
        raise SystemExit(f"[parity] git diff failed: {e}") from e
    bases: set[str] = set()
    for line in out.splitlines():
        for be_dir in BACKENDS.values():
            rel = be_dir.relative_to(REPO)
            if line.startswith(f"{rel}/") and line.endswith(".sql"):
                bases.add(Path(line).name)
                break
    return bases


def diff_basenames() -> set[str]:
    """Newly-added .sql basenames under any of the 3 backend dirs (MR/PR diff)."""
    base = os.environ.get("CI_MERGE_REQUEST_DIFF_BASE_SHA") or "origin/main"
    try:
        out = subprocess.check_output(
            ["git", "diff", "--name-only", "--diff-filter=A", f"{base}...HEAD"],
            cwd=REPO,
            text=True,
        )
    except subprocess.CalledProcessError as e:
        raise SystemExit(f"[parity] git diff against {base} failed: {e}") from e
    bases: set[str] = set()
    for line in out.splitlines():
        for be_dir in BACKENDS.values():
            rel = be_dir.relative_to(REPO)
            if line.startswith(f"{rel}/") and line.endswith(".sql"):
                bases.add(Path(line).name)
                break
    return bases


def full_inventory() -> set[str]:
    """Every .sql basename committed under any of the 3 dirs."""
    bases: set[str] = set()
    for be_dir in BACKENDS.values():
        if not be_dir.is_dir():
            continue
        for f in be_dir.glob("*.sql"):
            bases.add(f.name)
    return bases


def check(basenames: set[str]) -> list[str]:
    """Return list of failure messages — empty if parity holds."""
    failures = []
    for base in sorted(basenames):
        missing = []
        for be_name, be_dir in BACKENDS.items():
            if not (be_dir / base).exists():
                reason = EXEMPTIONS.get(base, {}).get(be_name)
                if reason:
                    continue
                missing.append(f"{be_dir.relative_to(REPO)}/{base}")
        if missing:
            failures.append(f"{base} missing in: {', '.join(missing)}")
    return failures


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument(
        "--mode",
        choices=("staged", "diff", "full"),
        default=os.environ.get("MIGRATION_PARITY_MODE", "staged"),
        help="staged = pre-commit hook (git index); diff = CI MR/PR diff; full = check all 3 directories.",
    )
    args = parser.parse_args()

    if args.mode == "staged":
        bases = staged_basenames()
        if not bases:
            print("[parity] no new migrations staged — OK")
            return 0
        print(f"[parity] checking {len(bases)} staged migration(s): {sorted(bases)}")
    elif args.mode == "diff":
        bases = diff_basenames()
        if not bases:
            print("[parity] no new migrations in MR diff — OK")
            return 0
        print(f"[parity] checking {len(bases)} new migration(s) in diff: {sorted(bases)}")
    else:  # full
        bases = full_inventory()
        if not bases:
            print("[parity] no migrations found in the backend directories", file=sys.stderr)
            return 1
        print(f"[parity] full inventory: {len(bases)} migration basename(s)")

    failures = check(bases)
    if failures:
        print("", file=sys.stderr)
        print(f"[parity] FAIL — {len(failures)} migration(s) lack parity:", file=sys.stderr)
        for f in failures:
            print(f"  {f}", file=sys.stderr)
        print("", file=sys.stderr)
        print("Check migrations/, migrations_oracle/ and migrations_db2/ under mnemos/db_migrations/.", file=sys.stderr)
        print("Add the missing files (translated for the target backend) or", file=sys.stderr)
        print("rename the additions so all 3 carry the same basename.", file=sys.stderr)
        return 1

    for base in sorted(bases):
        for be_name, reason in sorted(EXEMPTIONS.get(base, {}).items()):
            if not (BACKENDS[be_name] / base).exists():
                print(f"[parity] documented {be_name} exception for {base}: {reason}")

    print(f"[parity] OK — {len(bases)} migration(s) have parity across pg/oracle/db2")
    return 0


if __name__ == "__main__":
    sys.exit(main())
