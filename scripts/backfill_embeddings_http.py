#!/usr/bin/env python3
"""Embed the memories without a vector, through an HTTP embedding endpoint.

The same as `mnemos db backfill-embeddings --apply` with the HTTP embedding
backend selected. MNEMOS_EMBED_HTTP_URL must name the endpoint; its model
(MNEMOS_EMBED_HTTP_MODEL, MNEMOS_EMBED_SPACE_MODEL), its width and the order
of its answers are checked as in the server.

Usage:
    MNEMOS_EMBED_HTTP_URL=http://HOST:PORT/v1/embeddings \\
        python scripts/backfill_embeddings_http.py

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


def _validate_embed_url(url: str) -> str:
    """The stripped URL, or exit 2 naming the setting before anything is opened."""
    cleaned = (url or "").strip()
    if not cleaned:
        problem = "no embedding endpoint configured. Set MNEMOS_EMBED_HTTP_URL to a trusted /v1/embeddings URL"
    elif not cleaned.lower().startswith(("http://", "https://")):
        problem = "MNEMOS_EMBED_HTTP_URL must be an http(s) URL"
    else:
        return cleaned
    print(f"[backfill] ERROR: {problem}.", file=sys.stderr, flush=True)
    raise SystemExit(2)


def main() -> None:
    os.environ["MNEMOS_EMBED_HTTP_URL"] = _validate_embed_url(os.environ.get("MNEMOS_EMBED_HTTP_URL", ""))
    os.environ["MNEMOS_EMBED_BACKEND"] = "http"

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
