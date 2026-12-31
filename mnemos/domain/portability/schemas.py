"""Pydantic schemas and MPF constants."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Union

from pydantic import BaseModel, Field

from mnemos._version import __version__ as SOURCE_VERSION

MPF_VERSION = "0.1.1"
MPF_VERSION_PREFIX = "0.1."
MPF_VERSION_V0_2 = "0.2.0"
MPF_VERSION_PREFIX_V0_2 = "0.2."
# CROSS-T29: resumable cross-request export snapshots. Gated: only an
# explicit mpf_version=0.3 request reaches the snapshot routes/domain; the
# 0.1/0.2 envelope paths never emit or accept it.
MPF_VERSION_V0_3 = "0.3.0"
MPF_VERSION_PREFIX_V0_3 = "0.3."
MEMORY_PAYLOAD_VERSION = "mnemos-3.1"
SOURCE_SYSTEM = "mnemos"
# Import-only framing for the MIF CLI. A destination must recognize the
# framing before it can accept any records with published concept identities.
MIF_BRIDGE_VERSION = "mnemos-mif-bridge-1"


class MPFRecord(BaseModel):
    """A single record in an MPF envelope. Discriminated by ``kind``.

    The optional v0.2 fields (provenance, valid_time_*, transaction_time)
    are sibling-of-payload — they live at the record level per the v0.2
    spec, not nested in the payload. v0.1 emission omits them entirely;
    v0.2 emission populates them from existing row fields.
    """

    id: str
    kind: str
    payload_version: str
    payload: Union[Dict[str, Any], List[Any], str]
    # v0.2-only record-level fields. Optional so v0.1 envelopes serialize
    # cleanly via exclude_none.
    provenance: Optional[Dict[str, Any]] = None
    valid_time_start: Optional[str] = None
    valid_time_end: Optional[str] = None
    transaction_time: Optional[str] = None

    def model_dump_for_envelope(self, version: str) -> Dict[str, Any]:
        """Serialize with v0.2 fields when version starts with 0.2, else strip."""
        if version.startswith((MPF_VERSION_PREFIX_V0_2, MPF_VERSION_PREFIX_V0_3)):
            return self.model_dump(exclude_none=True)
        return self.model_dump(
            exclude_none=True,
            exclude={"provenance", "valid_time_start", "valid_time_end", "transaction_time"},
        )


class MPFEnvelope(BaseModel):
    """An MPF v0.1.x or v0.2.x file envelope."""

    mpf_version: str = MPF_VERSION
    source_system: Optional[str] = SOURCE_SYSTEM
    source_version: Optional[str] = SOURCE_VERSION
    source_instance: Optional[str] = None
    source_commit: Optional[str] = None
    exported_at: Optional[str] = None
    record_count: Optional[int] = None
    records: List[MPFRecord] = Field(default_factory=list)
    public_aliases: Optional[Dict[str, str]] = None
    kg_triples: Optional[List[Dict[str, Any]]] = None
    relations: Optional[List[Dict[str, Any]]] = None
    memory_versions: Optional[List[Dict[str, Any]]] = None
    compression_manifest: Optional[List[Dict[str, Any]]] = None
    compression_candidates: Optional[List[Dict[str, Any]]] = None
    embeddings: Optional[Dict[str, Any]] = None
    attestations: Optional[List[Dict[str, Any]]] = None
    # v0.2 deletion_log sidecar — populated by the export pipeline when
    # mpf_version=0.2 + include_sidecars=true (scoped by owner/namespace,
    # capped at _EXPORT_SIDECAR_HARD_LIMIT). v0.1 envelopes do not carry
    # this field; FastAPI's response_model_exclude_none drops it on v0.1
    # responses. Each entry maps to a deletion_log table row with
    # MNEMOS-specific extras (request_kind, requested_at, source[]) in
    # the entry's metadata sub-dict for round-trip fidelity.
    deletion_log: Optional[List[Dict[str, Any]]] = None
    # Keyset pagination cursor for the next deletion_log page. Present
    # only when the current page hit the per-envelope cap; clients pass
    # this back as `deletion_log_cursor` to fetch the next chunk. Opaque
    # base64-JSON (executed_at, id). v0.1 envelopes never carry this.
    deletion_log_next_cursor: Optional[str] = None
    # Present only for explicit root-authorized secret-inclusive exports.
    # This makes the trust-boundary crossing machine-visible in the MPF
    # envelope without changing the default export shape.
    includes_secrets: Optional[bool] = None
    # Internal (never serialized to the wire): the RAW `created` value,
    # backend-typed, of the last record in `records`. The streaming layer
    # advances its (created, id) keyset from this value, NOT from the
    # re-serialized payload — the payload's `created` has been through the
    # MPF serializer and may be in a different value domain than the raw
    # row (see stream.py for the exact failure mode that this side channel
    # exists to close). The stream layer strips the key before the page is
    # json.dumps'd, so no client ever sees it.
    raw_last_created: Optional[Any] = None


class ImportStats(BaseModel):
    """Summary of an import run."""

    imported: int
    skipped: int
    failed: int
    unsupported_kinds: Dict[str, int] = Field(default_factory=dict)
    sidecars_imported: Dict[str, int] = Field(default_factory=dict)
    sidecars_skipped: Dict[str, int] = Field(default_factory=dict)
    sidecars_failed: Dict[str, int] = Field(default_factory=dict)
    # Records (also counted in ``skipped``) and dependent rows left out
    # because the deletion log records the memory they belong to.
    deleted_skipped: int = 0
    sidecars_deleted_skipped: Dict[str, int] = Field(default_factory=dict)
    # Records (also counted in ``skipped``) and dependent rows left out
    # because the file marks them as vault data and the import is not a
    # trusted restore.
    vault_skipped: int = 0
    sidecars_vault_skipped: Dict[str, int] = Field(default_factory=dict)
    # Graph rows that belong to no memory, left out because the import did
    # not ask for them.
    kg_triples_unattached_skipped: int = 0
    errors: List[str] = Field(default_factory=list)
