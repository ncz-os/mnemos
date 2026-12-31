"""Flattening of MPF records for the offline tools.

An MPF record carries its identity on the record itself (``id`` next to
``kind`` and ``payload``). The payload is data and may hold an ``id`` key of
its own; that key never names the record.
"""

from __future__ import annotations

from typing import Any, Dict

from mnemos.portability.limits import concept_export_row, decode_row_metadata


MIF_LINEAGE_FIELDS = {
    "provenance": "prov_kind",
    "morpheus_run_id": "morpheus_run_id",
    "source_memory_ids": "source_memory_ids",
}


class MpfRecordIdConflict(ValueError):
    """The payload names a different id than the record that carries it."""


def flatten_memory_record(record: Dict[str, Any]) -> Dict[str, Any]:
    """Return the payload of a ``kind == "memory"`` record as a flat row.

    The row's ``id`` is always the record's own id. A payload ``id`` that
    agrees with it is accepted; one that differs, or one on a record that has
    no id of its own, raises :class:`MpfRecordIdConflict`.
    """
    data = record.get("payload")
    if data is not None and not isinstance(data, dict):
        raise ValueError("MPF memory payload must be an object")
    payload = dict(data or {})
    record_id = record.get("id")
    nested_id = payload.get("id")
    if nested_id is not None and (record_id is None or str(nested_id) != str(record_id)):
        raise MpfRecordIdConflict(
            f"record id {record_id!r} and payload id {nested_id!r} disagree; the record id is authoritative"
        )
    if record_id is not None:
        payload["id"] = record_id
    decode_row_metadata(payload)
    return payload


def project_mif_derivation(row: Dict[str, Any]) -> Dict[str, Any]:
    """Project native lineage and source metadata from an MPF payload."""
    memory = concept_export_row(row)
    if memory.get("origin") is not None:
        from mnemos.domain.memory_origin import origin_metadata_update

        memory["metadata"] = origin_metadata_update(memory.get("metadata"), memory["origin"])
    derivation = memory.pop("derivation", None)
    if isinstance(derivation, dict):
        for name, column in MIF_LINEAGE_FIELDS.items():
            if derivation.get(name) is not None:
                memory[column] = derivation[name]
    return memory
