import re
from pathlib import Path


def read_manifest(path: Path) -> list[str]:
    """Return migration manifest entries, skipping blanks and comments."""
    entries: list[str] = []
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        entry = raw_line.strip()
        if not entry or entry.startswith("#"):
            continue
        entries.append(entry)
    return entries


def postgres_bootstrap_paths() -> list[Path]:
    directory = Path(__file__).resolve().parent
    return [directory / entry for entry in read_manifest(directory / "postgres_manifest.txt")]


def postgres_replay_sql(path: Path, sql: str) -> str:
    """Keep the installed snapshot and journal definitions during replay.

    The older definitions are needed during bootstrap. Once 0101 has run,
    only 0102 should publish the function, even if a later startup stops early.
    Leave the other statements and transaction boundaries in each file intact.
    """
    if path.name in {
        "0062_federation_journal.sql",
        "0064_federation_journal_dialects.sql",
        "0068_federation_journal_narrow_trigger.sql",
        "0072_federation_journal_metadata_only.sql",
    }:
        definitions = re.compile(
            r"^(?:CREATE OR REPLACE FUNCTION fed_journal_\w+\(\).*?\n\$\$;"
            r"|DROP TRIGGER IF EXISTS fed_journal_\w+[^\n]+;\nCREATE TRIGGER fed_journal_\w+[^\n]+;)",
            re.MULTILINE | re.DOTALL,
        )
        return definitions.sub(
            lambda match: (
                "DO $journal_replay$ BEGIN\n"
                "IF COALESCE(strpos((SELECT prosrc FROM pg_proc "
                "WHERE oid = to_regprocedure('fed_journal_insert_fn()')), 'secret_vaulted'), 0) = 0 THEN\n"
                + match[0] + "\nEND IF; END; $journal_replay$;"
            ),
            sql,
        )
    if path.name not in {
        "migrations_v2_versioning.sql",
        "migrations_v3_1_versioning_fix.sql",
        "migrations_v3_2_2_version_snapshot_new_values.sql",
        "migrations_v3_5_trigger_same_memory_parent.sql",
        "0063_version_recreation.sql",
    }:
        return sql
    start = sql.index("CREATE OR REPLACE FUNCTION mnemos_version_snapshot()")
    end = sql.index("\n$$;", start) + len("\n$$;")
    if path.name == "migrations_v2_versioning.sql":
        # The initial three triggers precede the guarded CHARON definitions.
        last = "EXECUTE FUNCTION mnemos_version_snapshot();"
        end = sql.rindex(last, end) + len(last)
    return (
        sql[:start]
        + "DO $snapshot_replay$ BEGIN\n"
        "IF to_regclass('memory_version_groups_cleared') IS NULL "
        "OR to_regprocedure('mnemos_version_snapshot()') IS NULL THEN\n"
        + sql[start:end]
        + "\nEND IF; END; $snapshot_replay$;"
        + sql[end:]
    )
