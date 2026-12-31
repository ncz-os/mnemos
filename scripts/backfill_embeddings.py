#!/usr/bin/env python3
"""Embed the memories without a vector, with the configured embedder.

The same as `mnemos db backfill-embeddings --apply`, kept for deployments
that call the script.

Usage:
    python scripts/backfill_embeddings.py

Knobs:
    BACKFILL_BATCH_SIZE     positive batch size in texts (default 32)
    BACKFILL_LIMIT          positive memory count, or 0 for no limit (default)
    BACKFILL_DRY_RUN        set to only count the memories without a vector
    MNEMOS_EMBED_*          embedder settings, see mnemos/runtime/embedder.py
    MNEMOS_EMBEDDING_DIM    width of the store, when it is not the model's own

The database is the configured one, on any backend. Its schema is not
changed: run `mnemos db ensure-schema` first after an upgrade. Exits 1 when a
memory could not be embedded. It can be repeated and can run beside the
server.
"""

from __future__ import annotations

import os
import sys


def main() -> None:
    from mnemos.cli.main import run_embedding_backfill

    run_embedding_backfill(
        apply=not os.environ.get("BACKFILL_DRY_RUN"),
        batch_size=int(os.environ.get("BACKFILL_BATCH_SIZE") or 32),
        limit=int(os.environ.get("BACKFILL_LIMIT") or 0) or None,
    )


if __name__ == "__main__":
    import typer

    try:
        main()
    except typer.Exit as exc:
        sys.exit(exc.exit_code)
