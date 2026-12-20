from mnemos.db_migrations.report import migration_report
from mnemos.cli.main import app
from typer.testing import CliRunner


def test_migration_report_marks_known_applied_steps_and_remaining_plan() -> None:
    report = migration_report(
        "sqlite",
        ["001_initial.sql", "002_add_index.sql"],
        applied=["001_initial.sql"],
        version="1",
    )

    assert report == {
        "engine": "sqlite",
        "status": "pending",
        "version": "1",
        "dry_run": True,
        "migrations": [
            {"migration": "001_initial.sql", "status": "applied"},
            {"migration": "002_add_index.sql", "status": "pending"},
        ],
    }


def test_migration_report_labels_untracked_inventory_without_claiming_applied() -> None:
    report = migration_report("sqlite", ["001_initial.sql"])

    assert report["version"] == "untracked"
    assert report["status"] == "pending"
    assert report["dry_run"] is True
    assert report["migrations"] == [{"migration": "001_initial.sql", "status": "pending"}]


def test_db_migration_report_cli_is_read_only_json() -> None:
    result = CliRunner().invoke(app, ["db", "migration-report"])

    assert result.exit_code == 0, result.output
    assert '"engine": "sqlite"' in result.output
    assert '"version": "untracked"' in result.output
    assert '"dry_run": true' in result.output
