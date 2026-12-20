#!/usr/bin/env python3
"""
tools/adapters/_http.py — shared POST transport for CHARON MPF adapters.

Letta and Mem0 both stream an MPF v0.1 envelope and, when the operator
passes ``--post URL --api-key TOKEN``, hand it to MNEMOS's /v1/import
route in fixed-size batches. The transport around that POST — the URL
shape, the credential header, the batching window, the per-batch
progress line, the warning on a rejected batch and the counter
mapping — was copy-pasted into both adapters. It lives here once.

Behavioural contract (kept byte-identical to the two local copies this
module replaced, so a reverse adapter still sees the same wire):

  * target URL           : ``<endpoint without trailing slash>/v1/import?preserve_owner=true``
  * request headers      : ``Content-Type: application/json`` and
                           ``Authorization: Bearer <api_key>``
  * per-request timeout  : 120 seconds
  * batch window         : ``batch_size`` records (default 200)
  * batch envelope       : mpf_version, source_system, source_version,
                           exported_at + the record window, with each
                           record passed through
                           :func:`normalize_record_for_mnemos`
  * success              : response counters accumulated into totals and
                           one ``batch N: imported=.. skipped=.. failed=..``
                           line on stderr
  * rejected batch       : one ``WARNING /v1/import HTTP <code>: <body>``
                           line on stderr (first 300 bytes of the body)
                           and ``failed`` advanced by the number of
                           records in that batch (at least 1)
  * return value         : the totals dict from
                           :func:`mnemos.tools.adapters._mnemos_import.new_import_totals`

Adapters call :func:`post_envelope_to_mnemos`; they keep their own thin
``_post_to_mnemos`` wrapper so the adapter-module call sites (and the
CLI exit-code path that reads the totals) stay put.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
from typing import Any, Dict

from mnemos.tools.adapters._mnemos_import import (
    accumulate_import_response,
    new_import_totals,
    normalize_record_for_mnemos,
)

#: Seconds allowed for one batch POST. Unchanged from the per-adapter
#: implementations this module replaced.
POST_TIMEOUT_SECONDS = 120

#: Default number of records per batch.
DEFAULT_BATCH_SIZE = 200

#: Maximum number of rejection-body bytes echoed in the warning line.
REJECTED_BODY_PREVIEW = 300

#: Import route (relative to the adapter's ``--post`` endpoint) and the
#: query string every adapter sends with it.
IMPORT_PATH = "/v1/import"
IMPORT_QUERY = "preserve_owner=true"


def import_url(endpoint: str) -> str:
    """Build the /v1/import URL for an adapter ``--post`` endpoint.

    A trailing slash on the operator-supplied endpoint is tolerated so
    ``http://host:5002`` and ``http://host:5002/`` address the same
    route.
    """
    return endpoint.rstrip("/") + IMPORT_PATH + "?" + IMPORT_QUERY


def build_batch(
    envelope: Dict[str, Any],
    records: list,
    *,
    start: int,
    batch_size: int,
) -> Dict[str, Any]:
    """Slice one batch envelope out of ``envelope``.

    The batch carries the trimmed envelope header and a window of
    records, each normalised for /v1/import which persists memories and
    skips other record kinds.
    """
    return {
        "mpf_version": envelope["mpf_version"],
        "source_system": envelope.get("source_system"),
        "source_version": envelope.get("source_version"),
        "exported_at": envelope["exported_at"],
        "records": [normalize_record_for_mnemos(record) for record in records[start : start + batch_size]],
    }


def post_envelope_to_mnemos(
    envelope: Dict[str, Any],
    endpoint: str,
    api_key: str,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> Dict[str, Any]:
    """POST an MPF envelope to MNEMOS /v1/import in batches.

    Returns the accumulated import totals. A batch the server rejects
    does not abort the run: its records are counted as failed and the
    next batch is attempted, so one bad batch cannot hide the rest.
    """
    records = envelope.get("records") or []
    totals = new_import_totals()
    url = import_url(endpoint)
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {api_key}",
    }
    for start in range(0, len(records), batch_size):
        chunk = build_batch(envelope, records, start=start, batch_size=batch_size)
        data = json.dumps(chunk).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=POST_TIMEOUT_SECONDS) as resp:
                body = json.loads(resp.read())
                accumulate_import_response(totals, body)
                print(
                    f"  batch {start // batch_size + 1}: "
                    f"imported={body.get('imported')} "
                    f"skipped={body.get('skipped')} "
                    f"failed={body.get('failed')}",
                    file=sys.stderr,
                )
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")[:REJECTED_BODY_PREVIEW]
            print(f"  WARNING /v1/import HTTP {e.code}: {body}", file=sys.stderr)
            totals["failed"] += max(1, len(chunk["records"]))
    return totals


__all__ = [
    "DEFAULT_BATCH_SIZE",
    "IMPORT_PATH",
    "IMPORT_QUERY",
    "POST_TIMEOUT_SECONDS",
    "REJECTED_BODY_PREVIEW",
    "build_batch",
    "import_url",
    "post_envelope_to_mnemos",
]
