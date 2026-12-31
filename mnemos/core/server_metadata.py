"""Metadata keys the server maintains, and what an update may do to them.

A memory's ``metadata`` column is one JSON object that callers and the server
both write. Three kinds of key live in it:

* **Derived markers** (``secret_*`` and ``_provenance``): rebuilt by
  :func:`mnemos.core.persisted_text_classification.classify_persisted_text_fields`
  on writes that update metadata and never taken from a caller. Classification
  can retain recorded redactions from the stored row for unchanged values.
* **Server-maintained keys** (:data:`SERVER_MAINTAINED_METADATA_KEYS`):
  written by one owning path each (bundle import, the origin and citations
  arguments, supersession, consolidation, MPF import) and read back by it later. An
  update keeps the stored value. A metadata update does not write them, with
  one exception: ``origin`` and ``citations`` may be set through the paths
  that validate them (:data:`CALLER_SETTABLE_METADATA_KEYS`).
* **Caller keys** (everything else): a metadata update replaces them as a
  set; an update that carries no metadata leaves them alone.

:func:`metadata_for_update` applies that rule. The update route is its caller;
any other writer that replaces a row's metadata on a caller's behalf goes
through it too.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from mnemos.core.persisted_text_classification import _SERVER_ONLY_METADATA_PREFIX
from mnemos.core.provenance import PROVENANCE_KEY
from mnemos.core.stored_metadata import normalize_stored_metadata

REPLICA_METADATA_KEYS = frozenset({"federation_consolidation", "federation_remote_id"})

#: Keys written by a server path that owns them. The literals match the
#: constants of the owning modules (checked by the test suite); they are
#: repeated here because this layer does not import those modules.
SERVER_MAINTAINED_METADATA_KEYS: frozenset[str] = frozenset(
    {
        # Preserved MIF fields of an imported concept (``mif.ENVELOPE_KEY``).
        "mif",
        # Where the content came from (``memory_origin.ORIGIN_METADATA_KEY``).
        "origin",
        # Sources the content rests on (``memory_citations.CITATIONS_METADATA_KEY``).
        "citations",
        # Replacement record written by supersede, removed by unsupersede.
        "supersession",
        # Permission mode a consolidation run restores when it is undone.
        "pre_consolidate_permission_mode",
        # Replica identity and consolidation state from a federation peer.
        *REPLICA_METADATA_KEYS,
        # Record-level fields of an MPF import, written back on MPF export.
        "_mnemos_charon_mpf_v0_2_record_fields",
        "_mnemos_charon_mpf_v0_2_record_fields_imported_envelope",
    }
)

#: Maintained keys a caller may set in an update. ``origin`` and ``citations``
#: are validated at request parsing and again where they are merged, so only
#: a well-formed value reaches this module.
CALLER_SETTABLE_METADATA_KEYS: frozenset[str] = frozenset({"origin", "citations"})


#: Maintained keys that record what this store did to a row. A file written
#: elsewhere cannot state them; an imported row starts without any. The other
#: maintained keys describe the content and are kept (``origin`` and
#: ``citations`` are validated where they are merged).
LOCAL_STATE_METADATA_KEYS: frozenset[str] = frozenset(
    {"supersession", "pre_consolidate_permission_mode", *REPLICA_METADATA_KEYS}
)


def metadata_for_import(metadata: Mapping[str, Any]) -> dict[str, Any]:
    """The metadata an ordinary import may write: no local row state, no derived markers."""
    return {
        key: value
        for key, value in metadata.items()
        if str(key) not in LOCAL_STATE_METADATA_KEYS and not is_derived_metadata_key(key)
    }


def is_derived_metadata_key(key: Any) -> bool:
    """Whether ``key`` is a marker only the classifier writes."""
    name = str(key)
    return name.startswith(_SERVER_ONLY_METADATA_PREFIX) or name == PROVENANCE_KEY


def metadata_for_update(stored: Any, patch: Mapping[str, Any] | None) -> dict[str, Any]:
    """Return the metadata object an update writes, before classification.

    ``stored`` is the row's metadata as the backend returned it (a mapping,
    ``None``, or the text of a JSON object); anything else raises
    :class:`~mnemos.core.stored_metadata.StoredMetadataError` and nothing is
    written. ``patch`` is the caller's metadata argument, or ``None`` when
    the update carries none.

    * ``patch is None``: the stored object, without the derived markers.
    * otherwise: the caller's keys, without the derived markers and without
      the maintained keys a caller may not set, plus the stored value of
      every maintained key the caller did not set.

    The result is a new dict; neither argument is changed. The derived
    markers are left out in both cases because the classifier adds them.
    """
    current = {
        key: value for key, value in normalize_stored_metadata(stored).items() if not is_derived_metadata_key(key)
    }
    if patch is None:
        return current
    updated = {
        key: value
        for key, value in patch.items()
        if not is_derived_metadata_key(key)
        and (
            str(key) not in SERVER_MAINTAINED_METADATA_KEYS
            # ``None`` is "not given", as for the origin argument itself.
            or (str(key) in CALLER_SETTABLE_METADATA_KEYS and value is not None)
        )
    }
    for key in SERVER_MAINTAINED_METADATA_KEYS:
        if key in current and key not in updated:
            updated[key] = current[key]
    if patch.get("citations") is not None and updated.get("citations") != current.get("citations"):
        # A concept imported from MIF keeps its original list as well, for an
        # unchanged re-export. A newly stated list replaces that too.
        envelope = updated.get("mif")
        fields = envelope.get("fields") if isinstance(envelope, Mapping) else None
        if isinstance(fields, Mapping) and "citations" in fields:
            kept = {key: value for key, value in fields.items() if key != "citations"}
            updated["mif"] = {**envelope, "fields": kept}
    return updated


def same_versioned_metadata(live: Any, head: Any) -> bool:
    """Whether a live row's metadata is what its head version records.

    A version may describe itself with ``commit_message``, which the live row
    does not carry.
    """

    def plain(value: Any) -> Any:
        stored = normalize_stored_metadata(value)
        if isinstance(stored, dict):
            return {key: item for key, item in stored.items() if key != "commit_message"}
        return stored

    return plain(live) == plain(head)


def same_versioned_fields(live: Any, head: Any) -> bool:
    """Compare the fields tracked by the version trigger, including literal NULLs."""
    fields = ("content", "category", "subcategory", "verbatim_content", "owner_id", "namespace", "permission_mode")
    return all(live[name] == head[name] for name in fields) and same_versioned_metadata(
        live["metadata"], head["metadata"]
    )
