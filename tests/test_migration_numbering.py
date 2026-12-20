"""Migration numbering guard: one number, one file, per dialect directory.

Every dialect directory under ``mnemos/db_migrations`` is applied as an
ordered list of files keyed on their leading number, so two files sharing a
number in the same directory have no defined order between them — and a
column added by one of them may reach the other out of sequence. That is
easy to do when two branches each take "the next number" from different
snapshots of the tree, so this guard fails loudly instead of letting the
pair ship together.

It only reads directory listings; it never opens a database.
"""

from __future__ import annotations

import re
from collections import defaultdict
from pathlib import Path

import pytest

MIGRATIONS_ROOT = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations"

#: Numbers that already carry two files on the base branch, per directory.
#: They are pre-existing and out of scope here; the guard only fails when a
#: collision is *new*, so the list may shrink but must never grow.
#: Numbered migration files: ``NNNN_something.sql``.
_NUMBERED = re.compile(r"^(?P<number>\d{4})_.+\.sql$")

KNOWN_DUPLICATE_NUMBERS: dict[str, dict[str, tuple[str, ...]]] = {
    "migrations": {
        "0010": ("0010_hive_mind.sql", "0010_morpheus_extract_run_memories.sql"),
        "0011": ("0011_hive_mind_extended_columns.sql", "0011_mcp_audit_log.sql"),
        "0039": ("0039_knemon_dispatch_rule_refresh.sql", "0039_subscription_plan_current_limits.sql"),
        "0067": ("0067_federation_sync_counters.sql", "0067_memory_index_hygiene.sql"),
    },
    "migrations_db2": {
        "0010": ("0010_hive_mind.sql", "0010_morpheus_extract_run_memories.sql"),
        "0011": ("0011_hive_mind_extended_columns.sql", "0011_mcp_audit_log.sql"),
        "0039": ("0039_knemon_dispatch_rule_refresh.sql", "0039_subscription_plan_current_limits.sql"),
        "0067": ("0067_federation_sync_counters.sql", "0067_memory_index_hygiene.sql"),
    },
    "migrations_oracle": {
        "0010": ("0010_hive_mind.sql", "0010_morpheus_extract_run_memories.sql"),
        "0011": ("0011_hive_mind_extended_columns.sql", "0011_mcp_audit_log.sql"),
        "0039": ("0039_knemon_dispatch_rule_refresh.sql", "0039_subscription_plan_current_limits.sql"),
        "0067": ("0067_federation_sync_counters.sql", "0067_memory_index_hygiene.sql"),
    },
    "migrations_mysql": {
        "0054": ("0054_memory_tags.sql", "0054_nats_dispatch_log.sql"),
    },
    "migrations_mariadb": {
        "0054": ("0054_memory_tags.sql", "0054_nats_dispatch_log.sql"),
    },
}

#: Below this number the tree's history is settled; above it, every number
#: must be unique per directory.
LEGACY_CEILING = 70



def _dialect_dirs() -> list[Path]:
    return sorted(p for p in MIGRATIONS_ROOT.iterdir() if p.is_dir())


def _numbers_by_directory() -> dict[str, dict[str, list[str]]]:
    """Map dialect directory name -> migration number -> file names."""
    by_dir: dict[str, dict[str, list[str]]] = {}
    for directory in _dialect_dirs():
        numbers: dict[str, list[str]] = defaultdict(list)
        for path in sorted(directory.glob("*.sql")):
            match = _NUMBERED.match(path.name)
            if match:
                numbers[match.group("number")].append(path.name)
        by_dir[directory.name] = dict(numbers)
    return by_dir


def test_power_managed_migration_file_exists_on_disk_in_every_dialect() -> None:
    """The numbered file is not just collected — it is really there.

    ``test_power_managed_migration_is_free_in_every_dialect`` asserts the file
    name appears in the collected set for all six dialects. The MySQL and
    MariaDB files live on the base branch (not in this change), so this
    companion test pins existence on disk for each dialect. It fails with an
    explicit path when one is missing instead of leaving a reader to infer it
    from the numbering guard's "carries no numbered migration" message.
    """
    for directory in (
        "migrations",
        "migrations_db2",
        "migrations_mariadb",
        "migrations_mysql",
        "migrations_oracle",
        "migrations_sqlite",
    ):
        path = MIGRATIONS_ROOT / directory / "0081_federation_peer_power_managed.sql"
        assert path.is_file(), f"missing power-managed migration file: {path}"


def test_dialect_directories_are_discovered() -> None:
    names = {d.name for d in _dialect_dirs()}
    # The six backends plus the shared legacy directory.
    for expected in ("migrations", "migrations_sqlite", "migrations_mysql", "migrations_mariadb"):
        assert expected in names, f"missing dialect directory {expected}: {sorted(names)}"


@pytest.mark.parametrize("directory", sorted(d.name for d in _dialect_dirs()))
def test_no_new_duplicate_migration_numbers_in_directory(directory: str) -> None:
    numbers = _numbers_by_directory()[directory]
    known = KNOWN_DUPLICATE_NUMBERS.get(directory, {})
    new_collisions = {
        number: sorted(names)
        for number, names in numbers.items()
        if len(names) > 1 and tuple(sorted(names)) != tuple(sorted(known.get(number, ())))
    }
    assert not new_collisions, (
        f"{directory} gained a second file for a migration number: "
        + "; ".join(f"{number} -> {names}" for number, names in sorted(new_collisions.items()))
    )


@pytest.mark.parametrize("directory", sorted(d.name for d in _dialect_dirs()))
def test_recent_migration_numbers_are_unique_in_directory(directory: str) -> None:
    """Past the legacy block, one number means exactly one file."""
    numbers = _numbers_by_directory()[directory]
    recent_collisions = {
        number: names
        for number, names in numbers.items()
        if len(names) > 1 and int(number) > LEGACY_CEILING
    }
    assert not recent_collisions, (
        f"{directory} reuses a recent migration number: "
        + "; ".join(f"{number} -> {sorted(names)}" for number, names in sorted(recent_collisions.items()))
    )


def test_power_managed_migration_is_free_in_every_dialect() -> None:
    """The sleeping-peer flag must own one number nothing else uses.

    Every dialect directory — SQLite included — is collected and asserted:
    the SQLite mirror carries the same ``NNNN_`` name as the other dialects,
    so if its file ever drops off the numbered convention (for example by
    reverting to a ``migrations_vX_Y`` name) it disappears from the
    collected set and this test fails on the missing-dialect check rather
    than silently passing.
    """
    by_dir = _numbers_by_directory()
    power_managed = {
        directory: [
            name
            for numbers in numbers_by_number.values()
            for name in numbers
            if name.endswith("_federation_peer_power_managed.sql")
        ]
        for directory, numbers_by_number in by_dir.items()
    }
    found = {direction: names for direction, names in power_managed.items() if names}
    for expected in (
        "migrations",
        "migrations_db2",
        "migrations_mariadb",
        "migrations_mysql",
        "migrations_oracle",
        "migrations_sqlite",
    ):
        assert expected in found, (
            f"{expected} carries no numbered power-managed migration; its file "
            "must follow the NNNN_ naming convention used by the other dialects"
        )
    for directory, names in found.items():
        assert len(names) == 1, f"{directory} has more than one power-managed migration: {names}"

    numbers_used = {names[0].split("_", 1)[0] for names in found.values()}
    # One flag, one number, everywhere it is mirrored: if a dialect needs a
    # different number the docs would be describing two migrations.
    assert len(numbers_used) == 1, f"power-managed migration numbers diverge: {sorted(numbers_used)}"


def test_sqlite_migration_directory_is_collected_by_the_numbering_guard() -> None:
    """The SQLite dialect must be visible to ``_numbers_by_directory``.

    The guard inspects only files matching ``NNNN_*.sql``; if the SQLite
    migration directory ever stops carrying numbered migration files, the
    one-number-per-dialect invariant is not checked for SQLite. This
    regression test fails when that collection goes empty.
    """
    by_dir = _numbers_by_directory()
    assert "migrations_sqlite" in by_dir, "migrations_sqlite is not a dialect directory discovered by the guard"
    assert by_dir["migrations_sqlite"], (
        "migrations_sqlite was collected without any numbered migration file: "
        "the numbering guard does not check the SQLite dialect"
    )
