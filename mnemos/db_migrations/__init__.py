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
