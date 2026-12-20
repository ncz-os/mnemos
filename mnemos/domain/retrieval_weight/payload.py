"""Canonical transition payload, hashes and verification primitives (V8-O07, job J2).

This module is PURE: it reads no database, opens no route, reads no clock
and holds no state. Time, key material and policy arrive as arguments, so
the same inputs give the same answer on every engine, and nothing here can
reach past the persistence ABC.

It implements the design's sections:

* §4.2 -- the audit memory key, the bare ``sha256(memory_id)[:16]`` the
  audit chain itself uses to look a memory up;
* §4.4 -- the canonical transition payload and the canonical evidence
  subset, and the evidence hash that covers the subset;
* §4.5 -- numeric canonicalization (the fixed-point four-decimal string
  form, reusing the job J1 helpers rather than duplicating them);
* §4.6 -- the direction / delta / target consistency rules, re-applied by
  the verifier through the job J1 predicates;
* §7.2 -- the pure verification checks;
* §7.3 -- the public verification shape;
* §11 -- the risk cases the verifier fails closed on.

The canonical form is the EXISTING JCS-lite canonicalization of the audit
chain (``mnemos/audit/crypto.py::_jcs``): ``json.dumps`` with sorted keys
and compact separators, encoded as UTF-8. The signed payload is therefore
real JSON -- keys and string values are quoted and escaped -- and two
records that differ only in where a separator character falls cannot
produce the same bytes. The weights stay canonical four-decimal STRINGS
(§4.5), so the JSON encoder never decides a number's spelling; the
``policy_version`` is an integer and the ``v`` marker is an integer, and
everything else is text.

Domain separation does NOT come from a private prefix on the hash input.
The payload hash is the bare SHA-256 of the full canonical payload bytes
and the evidence hash is the bare SHA-256 of the canonical evidence
subset, exactly as §4.4 states. The separation is already inside the
canonical bytes: the payload carries its ``kind`` and ``v`` markers, so
the same body relabelled as another kind or another version is a
different document with a different digest, and the audit chain's
``op='weight'`` entry separates the transition from a content mutation.

The verifier FAILS CLOSED. A record is valid only when every check that
this module can run ran and passed:

* the signature, the writer public key, the canonical bytes, the payload
  hash and the evidence hash are REQUIRED arguments -- omitting any of
  them is a refusal, never a partial pass, and the result names the
  checks that were skipped in a machine-readable ``skipped_checks`` field;
* the writer public key carried by the record must be the key the
  signature is verified with, and a key of the wrong width, an empty key,
  a non-canonical encoding or a small-order (torsion) point is refused
  before the signature is checked at all;
* the policy (the configured bounds and step) is required too: without it
  the bounds and step checks are reported as skipped and the record is
  not valid, unless the caller explicitly allows a missing policy.

Nothing here raises on untrusted input. Every refusal is a typed result
that names the FIELD that failed, never the rejected value.

The refusal vocabulary
----------------------

The typed refusals of design §7.2.1 rule 7 are a CLOSED set, and the set
is the table below -- one row per reason code, in the order the codes are
declared. A code names WHAT is wrong with the record or with an argument;
no code ever carries the rejected value. ``weight_not_canonical`` is the
answer to a spelling question and ``canonical_bytes_*`` are the answers
to a bytes question: they never stand in for one another, and the codes
of a check that did not run are reported in ``skipped_checks``, never as
reason codes.

| Reason code | The refusal it names |
|---|---|
| ``ok`` | Every check that ran passed; the record is valid. |
| ``canonical_bytes_mismatch`` | The canonical bytes could be rebuilt from the record, but they are not the bytes the caller supplied. |
| ``payload_hash_mismatch`` | The stored payload hash does not recompute from the canonical bytes. |
| ``evidence_hash_mismatch`` | The stored evidence hash does not recompute from the evidence subset, or the record's own evidence text is not that digest. |
| ``signature_invalid`` | The signature was checked and did not verify. |
| ``signature_unchecked`` | The signature could not be checked at all: a key or a signature of the wrong width, a non-bytes value, a key the Ed25519 primitive must refuse, or no canonical bytes to verify over. |
| ``weight_not_canonical`` | A weight, the delta or the target is not the canonical four-decimal TEXT (§4.5). This is a property of the spelling, and it is decided WITHOUT rebuilding the bytes: a non-canonical spelling has no canonical bytes to mismatch against, so no bytes code is reported with it. |
| ``weight_not_representable`` | A weight text is not plain fixed-point decimal, or is past the documented bounds. |
| ``weight_out_of_bounds`` | The destination sits outside the configured interval. |
| ``delta_mismatch`` | The delta is not exactly ``to_weight - from_weight`` in decimal. |
| ``direction_sign_mismatch`` | The direction does not match the sign of the delta. |
| ``unknown_direction`` | The direction is outside the closed vocabulary. |
| ``step_exceeds_cap`` | The absolute delta exceeds the configured per-step cap. |
| ``unknown_policy_version`` | The policy version is not one this verifier knows. |
| ``direction_constraints`` | The direction, delta and target do not satisfy the §4.6 rules. |
| ``reset_target_mismatch`` | A reset whose signed target is not the configured default. |
| ``correction_target_mismatch`` | A correction's signed target is not its destination, or is out of bounds. |
| ``target_not_allowed`` | An increase or a decrease carries a target (§4.6 rules 2 and 3). |
| ``memory_key_mismatch`` | The audit memory key is not ``sha256(memory_id)[:16]``. |
| ``transition_id_mismatch`` | The transition id is not the 16 bytes the record or the caller names. |
| ``reverses_link_invalid`` | The reverses link is structurally invalid: empty, of the wrong width, or naming the transition itself. |
| ``field_invalid`` | A textual field is missing, is not text, is over its bound, or carries a control character, a NUL or a lone surrogate. |
| ``argument_invalid`` | A caller argument is not the type its check reads -- the policy is not the exact configuration type, for example. The record is not at fault; the argument is. |
| ``timestamp_invalid`` | A timestamp is missing, is not the one canonical spelling of an instant, or is out of range. |
| ``hex_field_invalid`` | A hex field is of the wrong width or is not lowercase hex. |
| ``byte_field_invalid`` | A byte field is not exactly ``bytes`` of the expected width. |
| ``record_invalid`` | The record is not a transition record at all. |
| ``writer_invalid`` | The writer id is missing, is not text, or carries forbidden characters. |
| ``writer_pubkey_invalid`` | The writer public key is not a usable 32-byte Ed25519 key. |
| ``writer_pubkey_unsafe`` | The writer public key is a small-order (torsion) point, which is refused before it is used to verify anything. |
| ``writer_pubkey_mismatch`` | The writer public key the record carries is not the key the signature was verified with. |
| ``canonical_bytes_unbuildable`` | The canonical bytes could not be rebuilt from the record at all -- a value the canonical form cannot carry, or a field over its bound -- so no comparison against the supplied bytes ran. |
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal
from typing import Mapping, Optional, Union

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from mnemos.audit.crypto import (
    AuditEntry,
    derive_writer_keypair,
    verify_entry,
)

# The canonical bytes here come from this module's own never-raising encoder
# below. They must equal the audit chain's JCS-lite bytes (``mnemos.audit.crypto._jcs``)
# byte for byte; ``test_golden_canonical_bytes_use_the_audit_jcs_lite`` pins that.

from .config import RetrievalWeightConfig
from .limits import MAX_WEIGHT_TEXT_LENGTH
from .rules import (
    DIRECTION_CORRECTION,
    DIRECTION_DECREASE,
    DIRECTION_INCREASE,
    DIRECTION_RESET,
    DIRECTIONS,
    REASON_TARGET_OUT_OF_BOUNDS,
    REASON_TARGET_REQUIRED,
    canonical_weight_string,
    derive_direction,
    to_decimal,
    validate_correction_bounds,
    validate_direction_delta,
    validate_step_cap,
    validate_transition_bounds,
)

# ─── Payload markers ──────────────────────────────────────────────────────────

#: The payload version the canonical form carries (design §4.4 ``"v": 1``).
PAYLOAD_VERSION = 1

#: The payload kind label (design §4.4 ``"kind"``).
PAYLOAD_KIND = "memory_retrieval_weight_transition"

#: The audit op value this feature's audit rows carry (design §4.3).
AUDIT_OP_WEIGHT = "weight"

# ─── Reason codes ────────────────────────────────────────────────────────────
#
# A closed set, not free text: the reason code is part of the public
# verification shape, so it is a small stable vocabulary a caller can
# branch on. The codes below are the verification vocabulary; the
# writer/build refusals reuse the job J1 reason codes where one exists.

#: The verification passed every check this module can run.
REASON_OK = "ok"
#: The canonical bytes could be rebuilt from the record, but they are
#: not the bytes the caller supplied. A record whose canonical form
#: cannot be rebuilt at all carries
#: :data:`REASON_CANONICAL_BYTES_UNBUILDABLE`, never this code.
REASON_CANONICAL_BYTES_MISMATCH = "canonical_bytes_mismatch"
#: The record's payload hash does not recompute from its canonical bytes.
REASON_PAYLOAD_HASH_MISMATCH = "payload_hash_mismatch"
#: The record's evidence hash does not recompute from its evidence subset.
REASON_EVIDENCE_HASH_MISMATCH = "evidence_hash_mismatch"
#: The Ed25519 signature does not verify against the writer public key.
REASON_SIGNATURE_INVALID = "signature_invalid"
#: The signature could not be checked at all (missing or wrong-width key
#: or signature, a key the Ed25519 primitive must refuse). A record
#: whose canonical form cannot be rebuilt carries
#: :data:`REASON_CANONICAL_BYTES_UNBUILDABLE`, never this code.
REASON_SIGNATURE_UNCHECKABLE = "signature_unchecked"
#: A weight, delta or target is not at the canonical four-decimal scale.
#: This is a property of the TEXT and is decided without rebuilding the
#: canonical bytes: a non-canonical spelling has no canonical bytes to
#: mismatch against, so no bytes code is reported with it.
REASON_WEIGHT_NOT_CANONICAL = "weight_not_canonical"
#: A weight text is not plain fixed-point decimal, or is past the bounds.
REASON_WEIGHT_NOT_REPRESENTABLE = "weight_not_representable"
#: The transition does not sit inside the configured interval.
REASON_WEIGHT_OUT_OF_BOUNDS = "weight_out_of_bounds"
#: The delta is not exactly ``to_weight - from_weight`` in decimal.
REASON_DELTA_MISMATCH = "delta_mismatch"
#: The direction does not match the sign of the delta.
REASON_DIRECTION_SIGN_MISMATCH = "direction_sign_mismatch"
#: The direction is outside the closed vocabulary.
REASON_UNKNOWN_DIRECTION = "unknown_direction"
#: The absolute delta exceeds the configured per-step cap.
REASON_STEP_EXCEEDS_CAP = "step_exceeds_cap"
#: The payload version is not one this verifier knows.
REASON_UNKNOWN_POLICY_VERSION = "unknown_policy_version"
#: The direction, delta and target do not satisfy the §4.6 rules.
REASON_DIRECTION_CONSTRAINTS = "direction_constraints"
#: A reset whose signed target is not the configured default.
REASON_RESET_TARGET_MISMATCH = "reset_target_mismatch"
#: A correction's signed target is not its destination, or is out of bounds.
REASON_CORRECTION_TARGET_MISMATCH = "correction_target_mismatch"
#: An increase or decrease carries a target (§4.6 rules 2 and 3).
REASON_TARGET_NOT_ALLOWED = "target_not_allowed"
#: The audit memory key is not ``sha256(memory_id)[:16]``.
REASON_MEMORY_KEY_MISMATCH = "memory_key_mismatch"
#: The transition id is not 16 bytes.
REASON_TRANSITION_ID_MISMATCH = "transition_id_mismatch"
#: The reverses link is structurally invalid (empty, wrong width, or naming
#: the transition itself).
REASON_REVERSES_LINK_INVALID = "reverses_link_invalid"
#: A textual field is missing, not text, over the bound, or carries a
#: control character, a NUL or a lone surrogate.
REASON_FIELD_INVALID = "field_invalid"
#: A caller argument is not the type its check reads -- the policy is
#: not the exact configuration type, for example. Distinct from a field
#: of the record being wrong: this is the ARGUMENT that is.
REASON_ARGUMENT_INVALID = "argument_invalid"
#: A timestamp is missing, not a canonical ISO-8601 UTC instant, or out of
#: range.
REASON_TIMESTAMP_INVALID = "timestamp_invalid"
#: A hex field is the wrong width or not lowercase hex.
REASON_HEX_FIELD_INVALID = "hex_field_invalid"
#: A byte field is not exactly ``bytes`` of the expected width.
REASON_BYTE_FIELD_INVALID = "byte_field_invalid"
#: The record is not a transition record at all.
REASON_RECORD_INVALID = "record_invalid"
#: The writer public key is not a usable 32-byte Ed25519 key.
REASON_WRITER_PUBKEY_INVALID = "writer_pubkey_invalid"
#: The writer public key is a small-order (torsion) point, which the
#: Ed25519 primitive must refuse before it is used to verify anything.
REASON_WRITER_PUBKEY_UNSAFE = "writer_pubkey_unsafe"
#: The writer public key carried by the record is not the key the
#: signature was verified with.
REASON_WRITER_PUBKEY_MISMATCH = "writer_pubkey_mismatch"
#: The writer id is missing, not text, or carries forbidden characters.
REASON_WRITER_INVALID = "writer_invalid"
#: The record's bytes could not be rebuilt at all (a value the canonical
#: form cannot carry, or a field over its bound), so no comparison
#: against the supplied bytes ran; distinct from a mismatch against
#: stored bytes.
REASON_CANONICAL_BYTES_UNBUILDABLE = "canonical_bytes_unbuildable"

#: The policy versions this verifier knows (design §7.2 check 11).
KNOWN_POLICY_VERSIONS = frozenset({1})

# ─── Skipped checks ──────────────────────────────────────────────────────────
#
# A check that did not RUN is never reported as a pass. The names below
# are the machine-readable vocabulary of the ``skipped_checks`` field of
# the verification shape: a caller reads the field to learn exactly which
# checks the verdict does not cover.

#: The transition signature was not checked.
SKIPPED_SIGNATURE = "signature"
#: The canonical bytes were not compared against the supplied ones.
SKIPPED_CANONICAL_BYTES = "canonical_bytes"
#: The payload hash was not checked.
SKIPPED_PAYLOAD_HASH = "payload_hash"
#: The evidence hash was not checked.
SKIPPED_EVIDENCE_HASH = "evidence_hash"
#: The configured interval was not checked (design §7.2 check 9).
SKIPPED_BOUNDS = "bounds"
#: The configured step was not checked (design §7.2 check 10).
SKIPPED_STEP = "step"
#: The policy-dependent §4.6 rules were not checked.
SKIPPED_POLICY_DIRECTION = "policy_direction"
#: The audit chain entry's own signature was not checked.
SKIPPED_AUDIT_ENTRY_SIGNATURE = "audit_entry_signature"

#: The skipped checks a missing policy produces. A caller that explicitly
#: allows a missing policy accepts exactly these and nothing else.
POLICY_SKIPPED_CHECKS = frozenset({SKIPPED_BOUNDS, SKIPPED_STEP, SKIPPED_POLICY_DIRECTION})

# ─── Field bounds ────────────────────────────────────────────────────────────
#
# The design bounds the identifiers; the widths below are the documented
# maximum lengths of the text fields the canonical payload carries. The
# memory id is bounded by the same documented bound as every other text
# field, and the widest legitimate MNEMOS memory id
# (``mem_<13 digits>_<6 hex>``, ``mnemos.core.ids.new_memory_id``) is a
# fraction of it.

MAX_MEMORY_ID_LENGTH = 128
MAX_OWNER_ID_LENGTH = 128
MAX_NAMESPACE_LENGTH = 128
MAX_SIGNAL_SOURCE_LENGTH = 64
MAX_SUBJECT_ID_LENGTH = 256
MAX_REASON_CODE_LENGTH = 64
MAX_WRITER_ID_LENGTH = 128

#: The longest ``direction`` the canonical payload carries. The direction
#: is a label from the closed vocabulary of §4.6, so the bound is a
#: formality rather than a limit a caller can reach; it is declared here
#: so the field-length check uses the field's OWN bound.
MAX_DIRECTION_LENGTH = 16

#: The longest canonical timestamp spelling (``YYYY-MM-DDTHH:MM:SS+00:00``)
#: the payload carries.
MAX_TIMESTAMP_LENGTH = 32

#: Widths of the fixed-width byte fields the canonical payload carries.
TRANSITION_ID_WIDTH = 16
MEMORY_KEY_WIDTH = 16
HASH_WIDTH = 32
PUBKEY_WIDTH = 32
SIGNATURE_WIDTH = 64

#: The most characters of a value the verification shape may echo. A
#: result never carries a caller-supplied object: a rejected field is
#: echoed as at most this many characters, with every non-printable or
#: non-ASCII character escaped, so a megabyte of rejected input cannot
#: come back through a verification result. The bound is twice the
#: widest hex field (a 64-byte signature is 128 hex characters), so a
#: legitimate value is echoed whole and an oversized one is not.
MAX_ECHO_LENGTH = 128

#: The most bytes a caller-supplied canonical bytes blob may carry. The
#: canonical payload of a record whose every field sits inside its
#: documented bound is far below this, so a blob past it is refused at
#: the length gate -- before any comparison runs -- instead of being
#: compared against the recomputed bytes megabyte for megabyte.
MAX_CANONICAL_BYTES_LENGTH = 65536

#: The text fields of the record and their OWN documented maximum, in
#: the order the canonical payload carries them. ONE table, read by the
#: field check and by the canonical-byte builders alike, so a field's
#: bound is its own bound everywhere and the length gate cannot drift
#: between the two readers.
_TEXT_FIELD_BOUNDS: tuple[tuple[str, int], ...] = (
    ("memory_id", MAX_MEMORY_ID_LENGTH),
    ("owner_id", MAX_OWNER_ID_LENGTH),
    ("namespace", MAX_NAMESPACE_LENGTH),
    ("direction", MAX_DIRECTION_LENGTH),
    ("signal_source", MAX_SIGNAL_SOURCE_LENGTH),
    ("subject_id", MAX_SUBJECT_ID_LENGTH),
    ("observed_at", MAX_TIMESTAMP_LENGTH),
    ("effective_at", MAX_TIMESTAMP_LENGTH),
    ("signed_at", MAX_TIMESTAMP_LENGTH),
    ("reason_code", MAX_REASON_CODE_LENGTH),
    ("writer_id", MAX_WRITER_ID_LENGTH),
)

#: The canonical timestamp form: an ISO-8601 UTC instant spelled
#: EXACTLY as the builder writes it -- ``+00:00`` as the offset, and a
#: fractional part only with the six digits the builder's own
#: ``datetime.isoformat`` produces. One instant has one spelling, so a
#: record cannot carry two spellings of the same instant and be signed
#: over one of them.
_CANONICAL_TIMESTAMP_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{6})?\+00:00\Z")

#: The most integer digits a canonical weight TEXT may carry. The design
#: bounds the weights this feature names (§4.5, §6): the policy maximum
#: is ``1.25`` and the widest storage form is ``-99.9999``, so three
#: integer digits is the documented cap. A weight text with more
#: integer digits is not a weight the canonical form can carry, and it
#: is refused with the same reason as every other non-canonical text.
MAX_WEIGHT_INTEGER_DIGITS_CANONICAL = 3

#: The canonical weight form: exactly four decimal places, an optional
#: minus sign, no leading plus, no exponent form and no thousands
#: separator (§4.5). ASCII digits only; no leading zeros on the integer
#: part (``0`` alone, or a nonzero first digit); and at most
#: :data:`MAX_WEIGHT_INTEGER_DIGITS_CANONICAL` integer digits, matching
#: the configured weight bounds -- a weight is small (the policy maximum
#: is ``1.25`` and the widest storage form is ``-99.9999``), so three
#: integer digits bound every weight the canonical form can carry. The
#: negative zero spelling ``-0.0000`` is refused as well: a sign of zero
#: is not a distinct weight, so exactly one canonical string exists per
#: weight.
_CANONICAL_WEIGHT_PATTERN = re.compile(
    r"-?(0|[1-9][0-9]{0," + str(MAX_WEIGHT_INTEGER_DIGITS_CANONICAL - 1) + r"})\.[0-9]{4}\Z"
)

_HEX_PATTERN = re.compile(r"[0-9a-f]+\Z")
_LOWER_HEX_PATTERNS = {
    TRANSITION_ID_WIDTH: re.compile(r"[0-9a-f]{32}\Z"),
    MEMORY_KEY_WIDTH: re.compile(r"[0-9a-f]{32}\Z"),
    HASH_WIDTH: re.compile(r"[0-9a-f]{64}\Z"),
    PUBKEY_WIDTH: re.compile(r"[0-9a-f]{64}\Z"),
}

#: The characters a canonical text field may not carry: every C0 control
#: character, DEL, the C1 controls, and the surrogates. A NUL is the
#: degenerate case; the whole class is refused for the same reason -- a
#: signed identifier, reason code or source label is text, and text that
#: carries control characters is not.
_FORBIDDEN_CHARACTERS = re.compile(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff]")

# ─── Ed25519 public key screening ────────────────────────────────────────────
#
# A small-order (torsion) public key makes the Ed25519 verification
# meaningless: a trivial signature verifies against such a key for any
# message. The audit primitive (``mnemos/audit/crypto.py``) does not
# screen for it; THIS module does, before it hands a key to the
# primitive. The screen has two parts:
#
# * the encoding must be CANONICAL -- the 255-bit ``y`` must be below the
#   field prime, and the sign bit must be the one the recovered ``x``
#   actually has -- so the same point cannot be presented in two
#   encodings;
# * the point must not be one of the eight small-order points of the
#   curve's torsion subgroup.

#: The prime of the Ed25519 field.
_ED25519_FIELD_P = 2**255 - 19
#: The curve constant ``d``.
_ED25519_D = (-121665 * pow(121666, _ED25519_FIELD_P - 2, _ED25519_FIELD_P)) % _ED25519_FIELD_P
#: A square root of ``-1`` modulo the field prime.
_ED25519_SQRT_M1 = pow(2, (_ED25519_FIELD_P - 1) // 4, _ED25519_FIELD_P)

#: The eight canonical encodings of the small-order points of the torsion
#: subgroup: the identity (order 1), one point of order 2, two of order
#: 4 and four of order 8.
_SMALL_ORDER_PUBLIC_KEYS = frozenset(
    bytes.fromhex(text)
    for text in (
        "0100000000000000000000000000000000000000000000000000000000000000",
        "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
        "0000000000000000000000000000000000000000000000000000000000000000",
        "0000000000000000000000000000000000000000000000000000000000000080",
        "26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05",
        "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa",
        "26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc85",
        "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a",
    )
)

# ─── Typed results ───────────────────────────────────────────────────────────


@dataclass(frozen=True)
class BuildResult:
    """The outcome of building one canonical transition record.

    ``payload`` is the built record on success and ``None`` on refusal;
    ``canonical_bytes``, ``payload_hash`` and ``evidence_hash`` are the
    canonical forms of the built record and ``None`` on refusal. A
    refusal carries ``reason_code`` and never echoes the rejected value:
    the message says which FIELD failed and why, never what it held.
    """

    payload: Optional[RetrievalWeightTransitionPayload] = None
    canonical_bytes: Optional[bytes] = None
    payload_hash: Optional[bytes] = None
    evidence_hash: Optional[bytes] = None
    reason_code: str = REASON_OK

    @property
    def ok(self) -> bool:
        """True when the record was built."""
        return self.payload is not None

    @property
    def record(self) -> RetrievalWeightTransitionPayload:
        """The built record; raises when the build was refused."""
        if self.payload is None:
            raise ValueError(f"payload build refused: {self.reason_code}")
        return self.payload


@dataclass(frozen=True)
class VerificationResult:
    """The public verification shape of design §7.3.

    ``valid`` says whether every pure check passed. ``reason_codes`` names
    every failure, machine-readably and in check order; it is empty when
    the record verified. The field values are carried through so one
    verification answers the shape the design names without a second read.
    ``audit_entry_id`` names the linked audit entry when the caller
    supplied one (the pure verifier does not read the chain; the linkage
    job supplies it).

    ``skipped_checks`` names the checks that did NOT RUN. It is never
    empty in a valid result unless the only skipped checks are the
    policy ones and the caller explicitly allowed a missing policy: a
    partial check is never reported as a pass.
    """

    valid: bool
    reason_codes: tuple[str, ...] = ()
    skipped_checks: tuple[str, ...] = ()
    transition_id: str = ""
    audit_entry_id: str = ""
    memory_id: str = ""
    from_weight: str = ""
    to_weight: str = ""
    delta: str = ""
    policy_version: int = 0
    reason_code: str = ""
    signal_source: str = ""
    subject_id: str = ""
    observed_at: str = ""
    effective_at: str = ""
    signed_at: str = ""
    payload_hash: str = ""
    evidence_hash: str = ""
    signature: str = ""
    writer_id: str = ""
    current_weight: str = ""

    @property
    def primary_reason(self) -> str:
        """The first failure reason, or ``REASON_OK`` when valid."""
        if self.valid:
            return REASON_OK
        return self.reason_codes[0] if self.reason_codes else REASON_RECORD_INVALID


# ─── The canonical payload ───────────────────────────────────────────────────


@dataclass(frozen=True)
class RetrievalWeightTransitionPayload:
    """One canonical transition record (design §4.4), field for field.

    Every weight is carried as its canonical fixed-point string -- never a
    float, never an engine-native numeric -- and every identifier is
    bounded text. The record is frozen: the verifier treats it as the
    immutable signed object it represents.

    ``reverses_transition_id`` and ``target_weight`` are empty strings
    when the transition names no reversed transition and no explicit
    target, exactly as the design's canonical payload states them.

    ``evidence_hash`` IS part of the signed payload: the design's §4.4
    list carries it, and §7.2 check 6 makes it mandatory. It is the hash
    of the canonical evidence SUBSET, which does not contain the
    evidence hash itself, so the two are well defined.
    """

    version: int
    kind: str
    transition_id: str
    memory_id: str
    audit_memory_key: str
    owner_id: str
    namespace: str
    direction: str
    signal_source: str
    subject_id: str
    observed_at: str
    effective_at: str
    from_weight: str
    to_weight: str
    delta: str
    policy_version: int
    reason_code: str
    reverses_transition_id: str
    target_weight: str
    evidence_hash: str
    writer_id: str
    writer_pubkey: str
    signed_at: str

    def canonical_mapping(self) -> Mapping[str, object]:
        """The §4.4 fields in the canonical payload, as a mapping.

        The mapping is the payload itself; the canonical BYTES are built
        from it by :func:`canonical_payload_bytes`, which refuses any
        value that is not canonical text rather than letting a JSON
        encoder decide its spelling.
        """
        return {
            "v": self.version,
            "kind": self.kind,
            "transition_id": self.transition_id,
            "memory_id": self.memory_id,
            "audit_memory_key": self.audit_memory_key,
            "owner_id": self.owner_id,
            "namespace": self.namespace,
            "direction": self.direction,
            "signal_source": self.signal_source,
            "subject_id": self.subject_id,
            "observed_at": self.observed_at,
            "effective_at": self.effective_at,
            "from_weight": self.from_weight,
            "to_weight": self.to_weight,
            "delta": self.delta,
            "policy_version": self.policy_version,
            "reason_code": self.reason_code,
            "reverses_transition_id": self.reverses_transition_id,
            "target_weight": self.target_weight,
            "evidence_hash": self.evidence_hash,
            "writer_id": self.writer_id,
            "writer_pubkey": self.writer_pubkey,
            "signed_at": self.signed_at,
        }

    def evidence_mapping(self) -> Mapping[str, object]:
        """The §4.4 evidence subset, as a mapping.

        The evidence hash separates evidence identity from storage
        metadata: the transition id, the writer, the scope and the
        server-recorded times are NOT evidence, and the hash over the
        subset is stable across a re-sign of the same evidence.

        The subset is the §4.4 list, verbatim. §11.2 mentions a client
        supplied ``signal_id`` as part of the signed evidence payload;
        the §4.4 list does not carry it, and the §4.4 list wins here
        (the idempotency key is enforced by the per-(memory, subject,
        signal_id) unique constraint of the persistence job, not by the
        evidence hash).
        """
        return {
            "memory_id": self.memory_id,
            "direction": self.direction,
            "signal_source": self.signal_source,
            "subject_id": self.subject_id,
            "observed_at": self.observed_at,
            "from_weight": self.from_weight,
            "to_weight": self.to_weight,
            "reason_code": self.reason_code,
            "reverses_transition_id": self.reverses_transition_id,
            "target_weight": self.target_weight,
        }


# ─── Canonical bytes ─────────────────────────────────────────────────────────


#: The JSON escape table: all characters JSON requires escaped. Standard
#: JSON requires escaping the quote, backslash, and all control characters
#: U+0000 through U+001F. We use the standard short escapes where they
#: exist (``\n``, ``\r``, ``\t``, etc.) and ``\uXXXX`` for the rest.
_JSON_ESCAPE_TABLE = {
    ord('"'): '\\"',
    ord('\\'): '\\\\',
    ord('\n'): '\\n',
    ord('\r'): '\\r',
    ord('\t'): '\\t',
    ord('\b'): '\\b',
    ord('\f'): '\\f',
}
# Add \uXXXX escapes for all other control characters (U+0000-U+001F except the ones above)
for i in range(0x20):
    if i not in _JSON_ESCAPE_TABLE:
        _JSON_ESCAPE_TABLE[i] = f'\\u{i:04x}'


def json_escape(text: str) -> str:
    """The JSON string body of ``text``: all required characters escaped.

    Standard JSON requires escaping the quote, backslash, and all control
    characters U+0000 through U+001F. This function uses the standard
    short escapes where they exist (``\\n``, ``\\r``, ``\\t``, etc.) and
    ``\\uXXXX`` for the rest. While the payload fields are validated
    canonical text before reaching this function (so control characters
    should not be present), the escaper is robust and handles them
    correctly regardless. The escape runs through ``str.translate`` with
    the table above, so it is one pass and never a per-character loop.
    """
    return text.translate(_JSON_ESCAPE_TABLE)


def _canonical_json_string(text: str) -> str:
    """One JSON string token: the escaped body wrapped in double quotes.

    A JSON string is ``"`` + escaped body + ``"``. The surrounding quotes
    are part of the token and never part of the escaped body; the
    builder's text validation means the body carries no unescaped quote
    or backslash beyond what :func:`json_escape` handles.
    """
    return '"' + json_escape(text) + '"'


def _canonical_scalar(value: object) -> Optional[str]:
    """The canonical scalar spelling of one payload value, or ``None``.

    A string is canonical text as-is (the builder validated it); the
    payload version and the policy version are exact non-bool integers.
    Anything else -- a float, a bool, a bytes value -- is not a value the
    canonical form can spell, so it is refused as ``None`` rather than
    rendered by a JSON encoder.
    """
    if isinstance(value, str):
        return value
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return str(value)


def _canonical_json_object(mapping: Mapping[str, object]) -> Optional[bytes]:
    """Strict canonical JSON bytes for a mapping of validated scalars.

    Exactly the three properties §4.5 names -- keys sorted, no
    whitespace, UTF-8 -- rendered by hand so that no encoder decides a
    scalar's spelling. The output is STRICT JSON: every key and every
    string value is a quoted JSON string token (``"key":"value"``), and
    the only unquoted scalars are the exact non-bool integers the payload
    version and the policy version are. String bodies are escaped for
    exactly the characters JSON requires -- the quote and the backslash
    and the control characters -- and every other character is carried
    as itself because the builder already refused control characters,
    surrogates and non-text values.

    The keys of a canonical payload are fixed ASCII identifiers, so the
    escape runs over each pair once and the pairs join in one pass; the
    whole rendering is a few string operations over a mapping the caller
    already validated.
    """
    parts: list[str] = []
    for key in sorted(mapping):
        if not isinstance(key, str):
            return None
        raw = mapping[key]
        value = _canonical_scalar(raw)
        if value is None:
            return None
        # The exact non-bool int scalars (v, policy_version) are the only
        # unquoted tokens; strings are quoted tokens. The int check runs
        # on the RAW value so a bool (an int subclass) can never slip
        # through unquoted.
        if isinstance(raw, int) and not isinstance(raw, bool):
            parts.append(_canonical_json_string(key) + ":" + value)
        else:
            parts.append(_canonical_json_string(key) + ":" + _canonical_json_string(value))
    try:
        return ("{" + ",".join(parts) + "}").encode("utf-8")
    except UnicodeEncodeError:
        return None


def canonical_payload_bytes(payload: RetrievalWeightTransitionPayload) -> bytes:
    """The canonical signed bytes of a built record (design §4.4).

    The bytes are the JCS-lite canonical JSON of the §4.4 mapping,
    encoded to UTF-8. The signature the writer produces covers exactly
    these bytes, and the verifier recomputes exactly these bytes from the
    stored fields.

    A record whose fields are not canonical text -- a float spelling of a
    weight, a control character, a non-string identifier -- has no
    canonical bytes: this returns ``b""`` and the caller reports the
    typed reason, never raising on untrusted input.

    Every field's documented maximum length is checked FIRST -- before
    any encoding or JSON work -- so a field over its bound is refused
    with ``b""`` without the value ever being copied, escaped or
    encoded: a 50 MB identifier is refused at the length gate, not
    encoded into a 50 MB document first.
    """
    if type(payload) is not RetrievalWeightTransitionPayload:
        return b""
    if not _record_within_bounds(payload):
        return b""
    return _canonical_json_object(payload.canonical_mapping()) or b""


def canonical_evidence_bytes(payload: RetrievalWeightTransitionPayload) -> bytes:
    """The canonical bytes of the §4.4 evidence subset.

    The same length-first gate applies: a field over its documented
    bound yields ``b""`` without any encoding work.
    """
    if type(payload) is not RetrievalWeightTransitionPayload:
        return b""
    if not _record_within_bounds(payload):
        return b""
    return _canonical_json_object(payload.evidence_mapping()) or b""


def _record_within_bounds(payload: RetrievalWeightTransitionPayload) -> bool:
    """True when every text field of the record sits inside its bound.

    The length gate of the canonical-byte builders: each field is read
    through its exact-type gate and measured against its OWN documented
    maximum, and the first field over its bound refuses the record. No
    encoding, escaping or JSON work runs on a record that fails here.
    """
    for name, maximum in _TEXT_FIELD_BOUNDS:
        value = _exact_str(getattr(payload, name, None))
        if value is None or len(value) > maximum:
            return False
    for name, pattern, width in (
        ("transition_id", _LOWER_HEX_PATTERNS[TRANSITION_ID_WIDTH], TRANSITION_ID_WIDTH),
        ("audit_memory_key", _LOWER_HEX_PATTERNS[MEMORY_KEY_WIDTH], MEMORY_KEY_WIDTH),
        ("writer_pubkey", _LOWER_HEX_PATTERNS[PUBKEY_WIDTH], PUBKEY_WIDTH),
    ):
        value = _exact_str(getattr(payload, name, None))
        # The length gate runs before the pattern: a hex field is at most
        # twice the width of its bytes, so an over-long value is refused
        # without the regex ever seeing it. An EMPTY writer public key is
        # the builder's own intermediate state (the key is bound in
        # before the bytes are derived), so it passes the gate; a
        # non-empty key must be the exact hex of its width.
        if value is None or len(value) > 2 * width:
            return False
        if value == "" and name == "writer_pubkey":
            continue
        if pattern.fullmatch(value) is None:
            return False
    reverses = _exact_str(getattr(payload, "reverses_transition_id", None))
    if reverses is None or (reverses != "" and _LOWER_HEX_PATTERNS[TRANSITION_ID_WIDTH].fullmatch(reverses) is None):
        return False
    for name in ("from_weight", "to_weight", "delta"):
        if not _is_canonical_weight_text(_exact_str(getattr(payload, name, None))):
            return False
    target = _exact_str(getattr(payload, "target_weight", None))
    if target is None or (target != "" and not _is_canonical_weight_text(target)):
        return False
    # The evidence hash is the builder's last field: an intermediate
    # record carries the EMPTY spelling while the evidence hash is being
    # computed and bound, so the empty value passes the gate and every
    # other value must be the exact lowercase hex of a 32-byte digest.
    evidence = _exact_str(getattr(payload, "evidence_hash", None))
    if evidence is None:
        return False
    if evidence != "" and (len(evidence) != 2 * HASH_WIDTH or _HEX_PATTERN.fullmatch(evidence) is None):
        return False
    return True


def compute_payload_hash(canonical_bytes: bytes) -> bytes:
    """The SHA-256 of the full canonical transition payload bytes.

    The digest is the bare SHA-256 of the canonical bytes, exactly as
    §4.4 states: the domain separation is inside the bytes themselves
    (the ``kind`` and ``v`` markers), so the same body relabelled as
    another kind or another version hashes differently, and a digest of
    this scheme can never be read as a digest of another payload kind.

    The input is the canonical bytes, not the record: a caller that holds
    bytes from any source can hash them.
    """
    raw = _as_bytes(canonical_bytes)
    if not raw:
        return b""
    return hashlib.sha256(raw).digest()


def compute_evidence_hash(payload: RetrievalWeightTransitionPayload) -> bytes:
    """The SHA-256 of the canonical evidence subset."""
    evidence_bytes = canonical_evidence_bytes(payload)
    if not evidence_bytes:
        return b""
    return hashlib.sha256(evidence_bytes).digest()


def derive_audit_memory_key(memory_id: str) -> bytes:
    """The audit memory key of a memory id: ``sha256(memory_id)[:16]``.

    The BARE derivation, exactly as §4.2 and §7.2 check 2 state, and
    exactly as the audit chain itself computes it
    (``mnemos/audit/route_helper.py::memory_id_to_audit_bytes``). A
    weight transition therefore lands in the SAME audit chain as the
    memory it changes: a key derived under a private context would put
    the transition in a chain of its own, and the two would never meet.
    """
    if type(memory_id) is not str:
        return b""
    try:
        encoded = memory_id.encode("utf-8")
    except UnicodeEncodeError:
        return b""
    return hashlib.sha256(encoded).digest()[:MEMORY_KEY_WIDTH]


# ─── Bounded input validation ────────────────────────────────────────────────


def _as_bytes(value: object) -> Optional[bytes]:
    """The value as exact ``bytes``, or ``None``.

    Only an exact ``bytes`` is taken as-is. A ``bytearray`` and a
    ``memoryview`` are copied -- inside a ``try``, because a released
    memoryview raises -- and everything else (including a ``bytes``
    subclass, whose ``__bytes__`` may do anything at all) is refused.
    """
    if type(value) is bytes:
        return value
    if isinstance(value, (bytearray, memoryview)):
        try:
            return bytes(value)
        except (BufferError, ValueError, TypeError):
            return None
    return None


def _bytes_ok(value: object, width: int) -> bool:
    """True when ``value`` is ``bytes`` of exactly the named width."""
    raw = _as_bytes(value)
    return raw is not None and len(raw) == width


def _text_ok(value: object, maximum: int) -> bool:
    """True when ``value`` is exact bounded text with no forbidden character.

    The length gate is the FIRST thing that runs: a value over its
    documented maximum is refused without the forbidden-character regex
    ever seeing it, so a 20 MB string is refused at the length check
    instead of being scanned character by character.
    """
    if type(value) is not str:
        return False
    if len(value) == 0 or len(value) > maximum:
        return False
    return _FORBIDDEN_CHARACTERS.search(value) is None


def _hex_ok(value: object, pattern: Optional[re.Pattern] = None) -> bool:
    """True when ``value`` is lowercase hex of the shape the pattern names.

    The length gate runs first: a hex field is at most twice the width
    of its bytes, so a value longer than the pattern can ever match is
    refused without the regex running on it.
    """
    if type(value) is not str:
        return False
    if pattern is None:
        pattern = _HEX_PATTERN
    # The widest fixed-width pattern in the module is the 64-character
    # digest hex; a value past it can never match any pattern here.
    if len(value) > 2 * HASH_WIDTH:
        return False
    try:
        return pattern.fullmatch(value) is not None
    except (TypeError, ValueError):
        return False


def _exact_str(value: object) -> Optional[str]:
    """The value when it is exact ``str`` text, else ``None``.

    An exact-type gate: only a value whose type IS ``str`` is taken as
    text. A ``str`` subclass -- whose ``__eq__``, ``__ne__``,
    ``__hash__``, ``__str__`` or ``translate`` may do anything at all --
    is refused before any comparison, truthiness, hashing or formatting
    is applied to it.
    """
    if type(value) is str:
        return value
    return None


def _safe_eq(value: object, expected: object) -> bool:
    """``value == expected`` without ever raising, and only for exact types.

    A non-exact ``str`` (a subclass), a non-exact ``bytes``, or an
    object with a hostile ``__eq__``/``__ne__`` is never compared: the
    answer is ``False`` without the comparison running, so a hostile
    record field cannot raise out of a ``==`` or ``!=``.
    """
    if type(value) is not type(expected):
        return False
    try:
        return bool(value == expected)
    except Exception:
        return False


def _safe_membership(value: object, container: tuple[str, ...]) -> bool:
    """``value in container`` without ever raising, only for exact text.

    An exact ``str`` is checked against the closed vocabulary; anything
    else -- a subclass, an object with a hostile ``__eq__``/``__hash__``
    -- is refused without the membership test running.
    """
    if type(value) is not str:
        return False
    try:
        return value in container
    except Exception:
        return False


def _hex_text(value: object) -> str:
    """The lowercase hex of a byte value, or the empty string.

    The conversion goes through :func:`_as_bytes`, so a ``bytes``
    subclass whose ``hex`` does anything at all cannot make the
    verification shape raise. The hex of a value over the echo bound is
    never produced: a rejected megabyte of bytes echoes as the type
    name, never as its two-character-per-byte hex copy.
    """
    raw = _as_bytes(value)
    if raw is None:
        return ""
    if len(raw) > MAX_ECHO_LENGTH // 2:
        return type(value).__name__
    try:
        return raw.hex()
    except Exception:
        return ""


def _canonical_timestamp_ok(value: object) -> bool:
    """True when ``value`` is spelled exactly as the builder spells it.

    The canonical spelling is the one the builder's own normalization
    produces: ``datetime.isoformat()`` of a UTC instant, so the offset
    is ``+00:00`` and a fractional part is present only when it is
    non-zero, with six digits. One instant therefore has exactly one
    spelling, and a record cannot carry two spellings of the same
    instant. The length gate runs first: a text past the documented
    timestamp bound is refused without the parse ever running.
    """
    if type(value) is not str:
        return False
    if len(value) > MAX_TIMESTAMP_LENGTH:
        return False
    return _canonical_timestamp_text(value) == value


def _canonical_timestamp_text(value: object) -> Optional[str]:
    """The canonical ``+00:00`` spelling of a valid UTC instant, or ``None``."""
    if type(value) is not str:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        return None
    if parsed.utcoffset() != timezone.utc.utcoffset(None):
        return None
    return parsed.isoformat()


def _is_canonical_weight_text(value: object) -> bool:
    """True when ``value`` is the canonical four-decimal weight TEXT.

    The check is TEXTUAL, not numeric: ``"-0.080"`` and ``"0.92"`` are
    numbers the canonical scale could hold, but they are not the
    spelling the canonical form produces, and a signed record that
    carries one of them is not the same document as the record that
    carries ``"-0.0800"``. The form has exactly four decimal places, no
    leading plus, no exponent form, no thousands separator, no sign on
    zero, ASCII digits only, no leading zeros on the integer part and
    at most :data:`MAX_WEIGHT_INTEGER_DIGITS_CANONICAL` integer digits.

    Because the form admits exactly one spelling per weight, one weight
    has exactly one canonical string: ``"00.9200"``, ``"-00.0800"`` and
    ``"01.0000"`` are the same WEIGHTS as ``"0.9200"``, ``"-0.0800"``
    and ``"1.0000"``, but they are not the canonical TEXT, and a record
    that carries them is refused -- the builder normalizes to the one
    canonical spelling, so the writer and the verifier agree.

    The length gate runs FIRST: a weight text past the documented text
    bound is refused without the pattern ever seeing it, so a 20 MB
    weight string is refused at the length check instead of being
    scanned by the regex.
    """
    if type(value) is not str:
        return False
    if len(value) > MAX_WEIGHT_TEXT_LENGTH:
        return False
    if _CANONICAL_WEIGHT_PATTERN.fullmatch(value) is None:
        return False
    if value.startswith("-") and value.lstrip("-").strip("0.") == "":
        # A negative zero ("-0", "-0.0", "-0.0000" and every leading-zero
        # spelling of it) is not a distinct weight: exactly one canonical
        # string exists per weight, and the builder never writes one.
        return False
    return True


def _refusal(reason_code: str, field_name: str = "") -> BuildResult:
    """A build refusal: the reason code and the field NAME, never the value."""
    return BuildResult(reason_code=f"{reason_code}:{field_name}" if field_name else reason_code)


def _policy_gate(config: object) -> tuple[Optional[RetrievalWeightConfig], bool]:
    """``(policy, refused)`` for the policy argument.

    The policy is an ARGUMENT like every other, and it is gated by its
    EXACT type before it is read: ``None`` and the exact
    :class:`~mnemos.domain.retrieval_weight.config.RetrievalWeightConfig`
    are the only two values this module reads. A ``RetrievalWeightConfig``
    subclass -- whose ``min_weight``, ``max_weight``, ``step`` or
    ``default_weight`` property may do anything at all, and whose
    ``__eq__`` or ``__bool__`` may raise -- is not a policy the rules
    layer can be handed, so it is refused here rather than read field by
    field downstream, and ``refused`` is ``True`` so the caller can name
    it. A missing policy is not a refusal: it is the documented
    no-policy case, whose checks are reported as skipped.
    """
    if config is None:
        return None, False
    if type(config) is RetrievalWeightConfig:
        return config, False  # type: ignore[return-value]
    return None, True


def _bounded_weight_text(value: object) -> Optional[str]:
    """The canonical weight TEXT of a bounded string, or ``None``.

    The length gate runs FIRST, before any parsing or normalization: a
    text past the documented weight bound is refused without being
    parsed, hashed or copied. An accepted text is the builder's own
    canonical spelling -- the one
    :func:`~mnemos.domain.retrieval_weight.rules.canonical_weight_string`
    produces -- which normalizes negative zero and refuses a value that
    is not at the canonical four-decimal scale. The result is therefore
    the ONLY text the verifier accepts for that weight, so the builder
    and the verifier agree on every spelling the builder accepts.
    """
    if type(value) is not str:
        return None
    if len(value) > MAX_WEIGHT_TEXT_LENGTH:
        return None
    try:
        return canonical_weight_string(value)
    except Exception:
        return None


# ─── The builder ─────────────────────────────────────────────────────────────


def build_payload(
    *,
    transition_id: bytes,
    memory_id: str,
    owner_id: str,
    namespace: str,
    direction: str,
    signal_source: str,
    subject_id: str,
    observed_at: str,
    effective_at: str,
    from_weight: str,
    to_weight: str,
    delta: str,
    policy_version: int,
    reason_code: str,
    writer_id: str,
    signed_at: str,
    writer_pubkey: bytes | None = None,
    config: Optional[RetrievalWeightConfig] = None,
    reverses_transition_id: bytes | None = None,
    target_weight: str = "",
    evidence_hash: bytes | None = None,
) -> BuildResult:
    """Build one canonical transition record, or a typed refusal.

    Every input is BOUNDED and validated before any byte is produced:

    * the identifiers are bounded text with no control character, NUL or
      lone surrogate, and no empty value where the field is required;
    * the weights are canonical four-decimal strings -- ``"0.3"`` and
      ``"3E-1"`` are refused, ``"0.3000"`` is the only spelling of that
      weight the signed bytes can carry (design §4.5);
    * the direction is from the closed vocabulary;
    * the timestamps are real ISO-8601 UTC instants;
    * ``transition_id`` and ``reverses_transition_id`` are 16 bytes, and
      the reverses link may not name the transition itself;
    * the policy version is a known integer;
    * the delta equals ``to_weight - from_weight`` exactly in decimal,
      the direction matches its sign, the bounds and the step cap hold,
      and the §4.6 direction/target rules hold (§4.6 rule 6).

    ``config`` is the policy the transition is checked against. It is an
    ARGUMENT, never a live read: with a configuration the builder also
    enforces the configured interval, the step cap and the reset default,
    so a record is only ever built for a transition the policy accepts.
    Without one, the policy-free checks (the delta identity, the
    direction sign, the target shape) still run.

    A refusal carries ``reason_code`` and never echoes the rejected value.

    This function NEVER raises for any input: every refusal -- including
    a value whose ``__ne__``, ``__eq__``, ``__hash__`` or ``__str__``
    raises, a released memoryview, a lone surrogate or a 20 MB string --
    comes back as a typed ``BuildResult`` refusal. The documented
    programmer error is the ``ValueError`` on ``BuildResult.record``
    (accessing ``.record`` of a refused build), which is not part of
    this call.
    """
    # The policy argument is gated by its exact type before it is read,
    # exactly as the verifier's gate reads it: a value that is not the
    # exact configuration type is not a policy the builder can check
    # against, so it is a typed refusal and never an attribute error out
    # of the rules layer.
    _policy, policy_refused = _policy_gate(config)
    if policy_refused:
        return _refusal(REASON_ARGUMENT_INVALID, "config")
    if not _bytes_ok(transition_id, TRANSITION_ID_WIDTH):
        return _refusal(REASON_TRANSITION_ID_MISMATCH, "transition_id")
    if reverses_transition_id is not None and not _bytes_ok(reverses_transition_id, TRANSITION_ID_WIDTH):
        return _refusal(REASON_REVERSES_LINK_INVALID, "reverses_transition_id")
    if reverses_transition_id is not None and _as_bytes(reverses_transition_id) == _as_bytes(transition_id):
        # A transition cannot reverse itself: the compensation path of
        # §9.1 names an EARLIER transition, and a self-link would make
        # the record's own reversal of itself.
        return _refusal(REASON_REVERSES_LINK_INVALID, "reverses_transition_id")
    if not _text_ok(memory_id, MAX_MEMORY_ID_LENGTH):
        return _refusal(REASON_FIELD_INVALID, "memory_id")
    if not _text_ok(owner_id, MAX_OWNER_ID_LENGTH):
        return _refusal(REASON_FIELD_INVALID, "owner_id")
    if not _text_ok(namespace, MAX_NAMESPACE_LENGTH):
        return _refusal(REASON_FIELD_INVALID, "namespace")
    if not _text_ok(signal_source, MAX_SIGNAL_SOURCE_LENGTH):
        return _refusal(REASON_FIELD_INVALID, "signal_source")
    if not _text_ok(subject_id, MAX_SUBJECT_ID_LENGTH):
        return _refusal(REASON_FIELD_INVALID, "subject_id")
    if not _text_ok(reason_code, MAX_REASON_CODE_LENGTH):
        return _refusal(REASON_FIELD_INVALID, "reason_code")
    if not _text_ok(writer_id, MAX_WRITER_ID_LENGTH):
        return _refusal(REASON_FIELD_INVALID, "writer_id")
    name = direction if type(direction) is str else ""
    if not _safe_membership(name, DIRECTIONS):
        return _refusal(REASON_UNKNOWN_DIRECTION, "direction")
    if type(policy_version) is not int:
        return _refusal(REASON_UNKNOWN_POLICY_VERSION, "policy_version")
    if policy_version not in KNOWN_POLICY_VERSIONS:
        return _refusal(REASON_UNKNOWN_POLICY_VERSION, "policy_version")

    observed = _canonical_timestamp_text(observed_at)
    if observed is None:
        return _refusal(REASON_TIMESTAMP_INVALID, "observed_at")
    effective = _canonical_timestamp_text(effective_at)
    if effective is None:
        return _refusal(REASON_TIMESTAMP_INVALID, "effective_at")
    signed = _canonical_timestamp_text(signed_at)
    if signed is None:
        return _refusal(REASON_TIMESTAMP_INVALID, "signed_at")

    # The weights are canonical strings or nothing. Each weight text is
    # gated on its documented length FIRST (before any parse), then
    # normalized through ``canonical_weight_string`` -- the job J1
    # helper: it refuses a value that is not plain fixed-point decimal
    # text, is not finite, is past the documented bounds, or is not at
    # the canonical four-decimal scale -- and normalises negative zero so
    # exactly one canonical string exists per weight. The builder writes
    # that one canonical spelling, so the builder and the verifier never
    # disagree about a spelling.
    from_text = _bounded_weight_text(from_weight)
    to_text = _bounded_weight_text(to_weight)
    delta_text = _bounded_weight_text(delta)
    if from_text is None or to_text is None or delta_text is None:
        return _refusal(REASON_WEIGHT_NOT_REPRESENTABLE, "weight")

    target_text = ""
    if not _safe_eq(target_weight, ""):
        target_text = _bounded_weight_text(target_weight)
        if target_text is None:
            return _refusal(REASON_WEIGHT_NOT_REPRESENTABLE, "target_weight")

    # §4.6 and §6: the arithmetic the signed record asserts must hold in
    # decimal, exactly, before any byte is produced. The configured policy
    # is an ARGUMENT so the builder stays pure; the caller supplies the
    # configuration the transition was accepted under.
    arithmetic = _check_transition_arithmetic(
        from_text,
        to_text,
        delta_text,
        target_text,
        name,
        policy_config=config,
    )
    if arithmetic != REASON_OK:
        return _refusal(arithmetic, "transition")

    # §4.6: the direction is a strict label DERIVED from the transition,
    # not free metadata. With a policy the derived label is recomputed
    # and the signed label must agree with it, so the same movement can
    # never be recorded under two names -- and the verifier applies the
    # very same rule, so the writer and the verifier agree.
    if config is not None:
        derived = derive_direction(from_text, to_text, target_text or None, config)
        if derived != name:
            return _refusal(REASON_UNKNOWN_DIRECTION, "direction")

    # The audit memory key is the BARE ``sha256(memory_id)[:16]`` of §4.2
    # and §7.2 check 2 -- the same key the audit chain itself uses to
    # find the memory, so the transition lands in the memory's own chain.
    audit_memory_key = derive_audit_memory_key(memory_id)
    if not audit_memory_key:
        return _refusal(REASON_FIELD_INVALID, "memory_id")

    reverses_text = reverses_transition_id.hex() if reverses_transition_id is not None else ""
    if writer_pubkey is not None and not _bytes_ok(writer_pubkey, PUBKEY_WIDTH):
        return _refusal(REASON_WRITER_PUBKEY_INVALID, "writer_pubkey")
    pubkey_text = writer_pubkey.hex() if writer_pubkey is not None else ""

    payload = RetrievalWeightTransitionPayload(
        version=PAYLOAD_VERSION,
        kind=PAYLOAD_KIND,
        transition_id=transition_id.hex(),
        memory_id=memory_id,
        audit_memory_key=audit_memory_key.hex(),
        owner_id=owner_id,
        namespace=namespace,
        direction=name,
        signal_source=signal_source,
        subject_id=subject_id,
        observed_at=observed,
        effective_at=effective,
        from_weight=from_text,
        to_weight=to_text,
        delta=delta_text,
        policy_version=policy_version,
        reason_code=reason_code,
        reverses_transition_id=reverses_text,
        target_weight=target_text,
        evidence_hash="",
        writer_id=writer_id,
        writer_pubkey=pubkey_text,
        signed_at=signed,
    )
    # The evidence hash covers the evidence SUBSET, which does not carry
    # the evidence hash itself, so it is computed first and then bound
    # into the signed payload (§4.4 lists it among the signed fields).
    computed_evidence = compute_evidence_hash(payload)
    if not computed_evidence:
        return _refusal(REASON_CANONICAL_BYTES_UNBUILDABLE, "evidence_hash")
    payload = replace(payload, evidence_hash=computed_evidence.hex())
    if evidence_hash is not None:
        if not _bytes_ok(evidence_hash, HASH_WIDTH):
            return _refusal(REASON_BYTE_FIELD_INVALID, "evidence_hash")
        if evidence_hash != computed_evidence:
            return _refusal(REASON_EVIDENCE_HASH_MISMATCH, "evidence_hash")
    canonical_bytes = canonical_payload_bytes(payload)
    if not canonical_bytes:
        return _refusal(REASON_CANONICAL_BYTES_UNBUILDABLE, "canonical_bytes")
    return BuildResult(
        payload=payload,
        canonical_bytes=canonical_bytes,
        payload_hash=compute_payload_hash(canonical_bytes),
        evidence_hash=computed_evidence,
    )


def _check_transition_arithmetic(
    from_text: str,
    to_text: str,
    delta_text: str,
    target_text: str,
    direction: str,
    *,
    policy_config: Optional[RetrievalWeightConfig],
) -> str:
    """The pure arithmetic and §4.6 checks, as a reason code.

    ``policy_config`` is ``None`` when the caller has no configuration to
    check against (the builder then verifies the delta identity, the
    direction sign and the target shape, which hold without policy). With
    a configuration it also verifies the interval, the step cap and the
    configured-default reset target, through the job J1 predicates so the
    writer and the verifier apply exactly the same rules.
    """
    try:
        origin = to_decimal(from_text)
        destination = to_decimal(to_text)
        movement = to_decimal(delta_text)
    except ValueError:
        return REASON_WEIGHT_NOT_REPRESENTABLE
    if movement != destination - origin:
        return REASON_DELTA_MISMATCH
    if direction == DIRECTION_INCREASE and movement <= Decimal("0"):
        return REASON_DIRECTION_SIGN_MISMATCH
    if direction == DIRECTION_DECREASE and movement >= Decimal("0"):
        return REASON_DIRECTION_SIGN_MISMATCH
    if direction in (DIRECTION_INCREASE, DIRECTION_DECREASE):
        if target_text != "":
            return REASON_TARGET_NOT_ALLOWED
    if direction == DIRECTION_RESET:
        if target_text == "":
            return REASON_TARGET_REQUIRED
        if policy_config is not None:
            try:
                target = to_decimal(target_text)
            except ValueError:
                return REASON_WEIGHT_NOT_REPRESENTABLE
            if target != policy_config.default_weight:
                return REASON_RESET_TARGET_MISMATCH
    if direction == DIRECTION_CORRECTION:
        if target_text == "":
            return REASON_TARGET_REQUIRED
        try:
            target = to_decimal(target_text)
        except ValueError:
            return REASON_WEIGHT_NOT_REPRESENTABLE
        if target != destination:
            return REASON_CORRECTION_TARGET_MISMATCH
        if policy_config is not None and not validate_correction_bounds(destination, policy_config):
            return REASON_TARGET_OUT_OF_BOUNDS
    if policy_config is not None:
        if not validate_transition_bounds(origin, destination, policy_config):
            return REASON_WEIGHT_OUT_OF_BOUNDS
        if not validate_step_cap(movement, policy_config):
            return REASON_STEP_EXCEEDS_CAP
        if not validate_direction_delta(direction, movement, target_text or None, policy_config, to_weight=destination):
            if direction == DIRECTION_RESET:
                return REASON_RESET_TARGET_MISMATCH
            return REASON_DIRECTION_CONSTRAINTS
    return REASON_OK


# ─── The writer ──────────────────────────────────────────────────────────────


def sign_payload(
    payload: RetrievalWeightTransitionPayload,
    *,
    session_secret: bytes,
    writer_id: str,
) -> tuple[bytes, bytes]:
    """Derive the writer key and sign the canonical bytes of ``payload``.

    Returns ``(signature, writer_pubkey)``: the 64-byte Ed25519 signature
    over the canonical payload bytes, and the 32-byte derived public key.
    The derivation is the existing audit key derivation
    (``mnemos/audit/crypto.py::derive_writer_keypair``), so a weight
    transition is signed by the same writer identity the audit chain
    already uses and rotates with the same session secret.

    This is the one function in the module that touches key material, and
    the key material is an ARGUMENT: nothing here reads a settings
    singleton or an environment variable.

    The signature covers the canonical bytes of the payload AS GIVEN. For
    the record to verify, the payload must carry the derived writer key
    (build it with ``writer_pubkey=``); :func:`signed_payload` does that
    for the caller.

    This is a WRITER-side function, not a verification function: the key
    material is the caller's own argument, so the documented programmer
    errors are a typed ``ValueError`` -- an empty or non-``bytes``
    ``session_secret``, an empty or non-``str`` ``writer_id``, or a
    payload with no canonical bytes. Untrusted-input handling lives in
    the verifier, which never raises.
    """
    if type(session_secret) is not bytes or not session_secret:
        raise ValueError("session_secret is empty or not bytes; cannot derive writer key")
    if type(writer_id) is not str or not writer_id:
        raise ValueError("writer_id is empty; cannot derive writer key")
    private_key, public_bytes = derive_writer_keypair(session_secret, writer_id)
    canonical_bytes = canonical_payload_bytes(payload)
    if not canonical_bytes:
        raise ValueError("payload has no canonical bytes")
    signature = private_key.sign(canonical_bytes)
    return signature, public_bytes


def signed_payload(
    built: BuildResult,
    *,
    session_secret: bytes,
    writer_id: str,
) -> SignedTransitionRecord:
    """Derive the writer key and sign a built record.

    The derived public key is BOUND into the record before the bytes are
    produced, so the signed bytes and the verified bytes are one and the
    same: the verifier requires the key the record carries to be the key
    the signature is checked with, and a record that carries no key at
    all can never pass.

    A build refusal is returned as-is with the reason code; a signing
    failure is a typed ``ValueError`` because the writer configuration is
    the caller's own argument, not untrusted input. The documented
    programmer errors are an empty or non-``bytes`` ``session_secret``
    and an empty or non-``str`` ``writer_id``; every other input -- a
    hostile record, a released memoryview, a 20 MB string -- comes back
    as a typed refusal, never an exception.
    """
    if not isinstance(built, BuildResult):
        return SignedTransitionRecord(reason_code=REASON_RECORD_INVALID)
    if not built.ok:
        return SignedTransitionRecord(reason_code=built.reason_code)
    payload = built.payload
    if payload is None:  # pragma: no cover - unreachable while ``ok`` holds
        return SignedTransitionRecord(reason_code=REASON_RECORD_INVALID)
    if type(session_secret) is not bytes or not session_secret:
        raise ValueError("session_secret is empty or not bytes; cannot derive writer key")
    if type(writer_id) is not str or not writer_id:
        raise ValueError("writer_id is empty; cannot derive writer key")
    private_key, public_bytes = derive_writer_keypair(session_secret, writer_id)
    bound = replace(payload, writer_pubkey=public_bytes.hex())
    # The evidence hash is computed and BOUND into the record BEFORE the
    # canonical bytes are derived, so the signature covers the evidence
    # hash (§4.4 lists it among the signed fields). The evidence SUBSET
    # does not carry the evidence hash itself, so binding it here cannot
    # change the value: the digest is the same one the builder computed.
    evidence_hash = compute_evidence_hash(bound)
    if not evidence_hash:
        return SignedTransitionRecord(reason_code=REASON_CANONICAL_BYTES_UNBUILDABLE)
    bound = replace(bound, evidence_hash=evidence_hash.hex())
    canonical_bytes = canonical_payload_bytes(bound)
    if not canonical_bytes:
        return SignedTransitionRecord(reason_code=REASON_CANONICAL_BYTES_UNBUILDABLE)
    signature = private_key.sign(canonical_bytes)
    return SignedTransitionRecord(
        payload=bound,
        canonical_bytes=canonical_bytes,
        payload_hash=compute_payload_hash(canonical_bytes),
        evidence_hash=evidence_hash,
        signature=signature,
        writer_pubkey=public_bytes,
    )


def signed_record(
    payload: RetrievalWeightTransitionPayload,
    *,
    signature: bytes,
    signed_payload_hash: Optional[bytes] = None,
) -> tuple[RetrievalWeightTransitionPayload, bytes]:
    """Return the record and the exact bytes a signature covers.

    The signed bytes are the canonical payload bytes exactly as the
    record carries them. ``signed_payload_hash`` optionally checks the
    hash of the bytes before they are handed back.

    This is a WRITER-side helper: the documented programmer errors are a
    typed ``ValueError`` -- a payload with no canonical bytes, or a
    ``signed_payload_hash`` that does not match the canonical bytes. The
    ``signature`` argument is accepted for shape compatibility and is
    not interpreted here.
    """
    if type(payload) is not RetrievalWeightTransitionPayload:
        raise ValueError("payload is not a transition record")
    canonical_bytes = canonical_payload_bytes(payload)
    if not canonical_bytes:
        raise ValueError("payload has no canonical bytes")
    if signed_payload_hash is not None:
        if compute_payload_hash(canonical_bytes) != signed_payload_hash:
            raise ValueError("payload hash does not match the canonical bytes")
    return payload, canonical_bytes


@dataclass(frozen=True)
class SignedTransitionRecord:
    """A built, signed transition record: the full §7.1 writer output.

    ``payload`` is the built record with the derived writer public key
    bound in; ``canonical_bytes`` are the exact bytes the signature
    covers; ``payload_hash`` and ``evidence_hash`` are the hashes of
    those bytes and of the evidence subset; ``signature`` is the 64-byte
    Ed25519 signature. A build refusal carries ``reason_code`` and no
    record.
    """

    payload: Optional[RetrievalWeightTransitionPayload] = None
    canonical_bytes: Optional[bytes] = None
    payload_hash: Optional[bytes] = None
    evidence_hash: Optional[bytes] = None
    signature: Optional[bytes] = None
    writer_pubkey: Optional[bytes] = None
    reason_code: str = REASON_OK

    @property
    def ok(self) -> bool:
        """True when the record was built and signed."""
        return self.payload is not None and self.signature is not None

    @property
    def record(self) -> RetrievalWeightTransitionPayload:
        """The signed record; raises when the build was refused."""
        if self.payload is None:
            raise ValueError(f"payload build refused: {self.reason_code}")
        return self.payload


# ─── The verifier ────────────────────────────────────────────────────────────


def _failure(codes: list[str], code: str) -> None:
    if code not in codes:
        codes.append(code)


def _echo_text(value: object) -> str:
    """The safe echo of a record field into the verification shape.

    The result NEVER carries a caller-supplied object: only exact
    ``str`` text is echoed, and at most :data:`MAX_ECHO_LENGTH`
    characters of it, with every non-printable or non-ASCII character
    escaped. A hostile subclass, a released memoryview, a 20 MB string
    or an object with a raising ``__str__`` is echoed as the type name
    only -- never the value -- so a verification result cannot carry a
    megabyte of rejected input back to its caller.
    """
    text = _exact_str(value)
    if text is None:
        return type(value).__name__
    if len(text) > MAX_ECHO_LENGTH:
        return _escaped_echo(text[:MAX_ECHO_LENGTH])
    return _escaped_echo(text)


def _escaped_echo(text: str) -> str:
    """``text`` with every character outside the printable ASCII range escaped."""
    out = []
    for character in text:
        code = ord(character)
        if 0x20 <= code < 0x7F:
            out.append(character)
        else:
            out.append(f"\\x{code:02x}")
    return "".join(out)


def _echo_int(value: object) -> int:
    """The safe echo of an integer field: the exact ``int``, or ``0``."""
    if type(value) is int:
        return value
    return 0


def _decide_valid(
    codes: list[str],
    hard_skips: list[str],
    policy_skips: list[str],
    allow_missing_policy: object,
) -> bool:
    """The validity decision, which is ALWAYS a bool.

    ``allow_missing_policy`` must be EXACTLY ``True`` or ``False``: any
    other object -- a truthy string, an object with a hostile ``__bool__``
    -- is not an explicit allow, and the result is ``False``. The
    decision itself is built from bool operands only, so
    ``result.valid`` is a bool for every input.
    """
    if type(allow_missing_policy) is not bool:
        allow_missing_policy = False
    return (not codes) and (not hard_skips) and ((not policy_skips) or allow_missing_policy)


def _record_field_failures(payload: RetrievalWeightTransitionPayload) -> list[str]:
    """The reason codes for the fields of the record that are not canonical.

    Every field is gated by its EXACT type first -- ``type(x) is str``
    for text, never ``isinstance`` -- so a hostile ``str`` subclass with
    a raising ``__eq__``, ``__ne__``, ``__hash__``, ``__str__`` or
    ``translate`` is refused before any comparison, truthiness, hashing
    or formatting is applied to it. The codes are specific: a malformed
    hex field is a hex failure, a malformed byte field is a byte failure,
    and a weight that is not the canonical text is a weight failure. A
    caller can therefore tell WHAT is wrong with a record without parsing
    a message.
    """
    codes: list[str] = []

    def field(name: str) -> Optional[str]:
        """The exact-``str`` value of a field, or ``None``.

        The length gate runs HERE, before any pattern, parse, comparison
        or encoding sees the value: a text past its own documented bound
        is ``None`` at the read, so a 50 MB identifier is refused at the
        length check and never copied into a document.
        """
        value = _exact_str(getattr(payload, name, None))
        if value is None:
            return None
        for bounded_name, maximum in _TEXT_FIELD_BOUNDS:
            if bounded_name == name:
                return value if len(value) <= maximum else None
        return value

    def hex_field(name: str, pattern: re.Pattern) -> bool:
        """True when the field is exact lowercase hex of the pattern's shape."""
        value = field(name)
        return value is not None and _hex_ok(value, pattern)

    def weight_field(name: str) -> bool:
        """True when the field is exact canonical weight text."""
        return _is_canonical_weight_text(field(name))

    for name, maximum in _TEXT_FIELD_BOUNDS:
        if not _text_ok(field(name), maximum):
            _failure(codes, REASON_FIELD_INVALID)
            if name == "writer_id":
                # The writer identity has a reason code of its own, so a
                # caller can tell a missing writer from any other field.
                _failure(codes, REASON_WRITER_INVALID)
    if not hex_field("transition_id", _LOWER_HEX_PATTERNS[TRANSITION_ID_WIDTH]):
        _failure(codes, REASON_HEX_FIELD_INVALID)
    if not hex_field("audit_memory_key", _LOWER_HEX_PATTERNS[MEMORY_KEY_WIDTH]):
        _failure(codes, REASON_HEX_FIELD_INVALID)
    reverses = field("reverses_transition_id")
    if reverses is None:
        _failure(codes, REASON_FIELD_INVALID)
    elif reverses != "":
        if not _hex_ok(reverses, _LOWER_HEX_PATTERNS[TRANSITION_ID_WIDTH]):
            _failure(codes, REASON_HEX_FIELD_INVALID)
            _failure(codes, REASON_REVERSES_LINK_INVALID)
        elif _safe_eq(reverses, field("transition_id")):
            # A transition cannot reverse itself (§9.1 names an EARLIER
            # transition).
            _failure(codes, REASON_REVERSES_LINK_INVALID)
    pubkey_text = field("writer_pubkey")
    if not (pubkey_text is not None and _hex_ok(pubkey_text, _LOWER_HEX_PATTERNS[PUBKEY_WIDTH])):
        _failure(codes, REASON_HEX_FIELD_INVALID)
        _failure(codes, REASON_WRITER_PUBKEY_INVALID)
    for name in ("from_weight", "to_weight", "delta"):
        if not weight_field(name):
            _failure(codes, REASON_WEIGHT_NOT_CANONICAL)
    target = field("target_weight")
    if target is None:
        _failure(codes, REASON_WEIGHT_NOT_CANONICAL)
    elif target != "" and not _is_canonical_weight_text(target):
        _failure(codes, REASON_WEIGHT_NOT_CANONICAL)
    for name in ("observed_at", "effective_at", "signed_at"):
        if not _canonical_timestamp_ok(field(name)):
            _failure(codes, REASON_TIMESTAMP_INVALID)
    return codes


def _verify_core(
    payload: RetrievalWeightTransitionPayload,
    config: Optional[RetrievalWeightConfig],
) -> tuple[list[str], list[str]]:
    """The record-level checks, as reason codes and skipped checks.

    These are the checks that do not depend on the arguments the caller
    supplies: the shape of the record, its identity, its direction and
    its arithmetic. The signature and the hash checks are layered on top
    of them by the public verifier, which knows what the caller passed.

    Every field's documented maximum length is checked FIRST -- before
    any hashing, encoding, regex or JSON work -- so a field over its
    bound is refused with the field reason without the value ever being
    copied, parsed or compared. Every field read is then gated by its
    EXACT type, so a hostile subclass field is refused before any
    ``==``, ``!=``, truthiness, hashing or formatting is applied to it.
    """
    codes: list[str] = []
    skipped: list[str] = []

    codes.extend(_record_field_failures(payload))

    # The policy is gated by its exact type before it is read: a value
    # that is not the exact configuration type is not a policy this
    # module reads, so it is refused with the argument reason and the
    # policy-dependent checks are reported as skipped for it exactly as
    # they are for a missing policy. A skipped check is never a pass.
    policy, policy_refused = _policy_gate(config)
    if policy_refused:
        _failure(codes, REASON_ARGUMENT_INVALID)

    version = getattr(payload, "version", None)
    kind = _exact_str(getattr(payload, "kind", None))
    if type(version) is not int or version != PAYLOAD_VERSION:
        _failure(codes, REASON_RECORD_INVALID)
    if kind is None or kind != PAYLOAD_KIND:
        _failure(codes, REASON_RECORD_INVALID)
    policy_version = getattr(payload, "policy_version", None)
    if type(policy_version) is not int or policy_version not in KNOWN_POLICY_VERSIONS:
        _failure(codes, REASON_UNKNOWN_POLICY_VERSION)
    if not _safe_membership(_exact_str(getattr(payload, "direction", None)), DIRECTIONS):
        _failure(codes, REASON_UNKNOWN_DIRECTION)

    # §7.2 check 2: the audit memory key is the BARE key of the memory id.
    # The length gate ran first inside the field check, so the digest is
    # computed only for a memory id that fits its documented bound.
    memory_id = _exact_str(getattr(payload, "memory_id", None))
    expected_key = b""
    if memory_id is not None and len(memory_id) <= MAX_MEMORY_ID_LENGTH:
        expected_key = derive_audit_memory_key(memory_id)
    if not expected_key:
        _failure(codes, REASON_FIELD_INVALID)
    else:
        record_key = _exact_str(getattr(payload, "audit_memory_key", None))
        if record_key is None or not _safe_eq(record_key, expected_key.hex()):
            _failure(codes, REASON_MEMORY_KEY_MISMATCH)

    numeric, policy_skipped = _verify_numeric_and_direction(payload, policy)
    codes.extend(numeric)
    skipped.extend(policy_skipped)
    return codes, skipped


def _bounded_weight_field(value: object) -> Optional[str]:
    """The exact-``str`` weight text of a field, or ``None``.

    The length gate runs FIRST, before any pattern or parse: a weight
    text past the documented bound is refused without the canonical
    pattern ever seeing it, so a 20 MB weight string is refused at the
    length check. An exact ``str`` inside the bound is returned as-is;
    anything else -- a subclass, a number, a released memoryview -- is
    ``None``.
    """
    text = _exact_str(value)
    if text is None or len(text) > MAX_WEIGHT_TEXT_LENGTH:
        return None
    return text


def _bounded_direction_field(value: object) -> Optional[str]:
    """The exact-``str`` direction text of a field, or ``None``.

    The length gate runs FIRST, before the direction ever reaches the
    rules layer: a direction past its documented bound is refused
    without ``strip``/``lower`` or any membership test running on it,
    so a 20 MB direction string is refused at the length check. An
    exact ``str`` inside the bound is returned as-is; anything else --
    a subclass, a number, a released memoryview -- is ``None``.
    """
    text = _exact_str(value)
    if text is None or len(text) > MAX_DIRECTION_LENGTH:
        return None
    return text


def _verify_numeric_and_direction(
    payload: RetrievalWeightTransitionPayload,
    config: Optional[RetrievalWeightConfig],
) -> tuple[list[str], list[str]]:
    """The pure numeric and §4.6 checks, as reason codes and skipped checks.

    Every field read is gated by its EXACT type first: a hostile
    subclass weight is refused as a canonical-text failure before any
    ``==``, truthiness or formatting is applied to it, and the ``or
    None`` shape of the target read is replaced by an exact-type check
    so a released memoryview or a hostile subclass cannot raise.
    """
    codes: list[str] = []
    skipped: list[str] = []
    from_text = _bounded_weight_field(getattr(payload, "from_weight", None))
    to_text = _bounded_weight_field(getattr(payload, "to_weight", None))
    delta_text = _bounded_weight_field(getattr(payload, "delta", None))
    for value in (from_text, to_text, delta_text):
        if not _is_canonical_weight_text(value):
            _failure(codes, REASON_WEIGHT_NOT_CANONICAL)
    if from_text is None or to_text is None or delta_text is None:
        # A weight that is not exact text cannot be parsed at all; the
        # canonical-text failure above is the specific reason.
        return codes, skipped
    try:
        origin = to_decimal(from_text)
        destination = to_decimal(to_text)
        movement = to_decimal(delta_text)
    except Exception:
        _failure(codes, REASON_WEIGHT_NOT_REPRESENTABLE)
        return codes, skipped
    if movement != destination - origin:
        _failure(codes, REASON_DELTA_MISMATCH)
    direction = _bounded_direction_field(getattr(payload, "direction", None))
    if _safe_eq(direction, DIRECTION_INCREASE) and movement <= Decimal("0"):
        _failure(codes, REASON_DIRECTION_SIGN_MISMATCH)
    if _safe_eq(direction, DIRECTION_DECREASE) and movement >= Decimal("0"):
        _failure(codes, REASON_DIRECTION_SIGN_MISMATCH)
    target_value = _exact_str(getattr(payload, "target_weight", None))
    if target_value is None:
        _failure(codes, REASON_FIELD_INVALID)
        target = None
    elif target_value != "":
        target = target_value
    else:
        target = None
    if (_safe_eq(direction, DIRECTION_INCREASE) or _safe_eq(direction, DIRECTION_DECREASE)) and target is not None:
        _failure(codes, REASON_TARGET_NOT_ALLOWED)
    if config is None:
        # §7.2 checks 9 and 10 and the policy-dependent §4.6 rules cannot
        # run without the policy. They are reported as SKIPPED, never as
        # a pass.
        for name in (SKIPPED_BOUNDS, SKIPPED_STEP, SKIPPED_POLICY_DIRECTION):
            if name not in skipped:
                skipped.append(name)
        return codes, skipped
    if not validate_transition_bounds(origin, destination, config):
        _failure(codes, REASON_WEIGHT_OUT_OF_BOUNDS)
    if not validate_step_cap(movement, config):
        _failure(codes, REASON_STEP_EXCEEDS_CAP)
    if _safe_eq(direction, DIRECTION_RESET):
        if target is None:
            _failure(codes, REASON_TARGET_REQUIRED)
        else:
            try:
                if to_decimal(target) != config.default_weight:
                    _failure(codes, REASON_RESET_TARGET_MISMATCH)
            except ValueError:
                _failure(codes, REASON_WEIGHT_NOT_REPRESENTABLE)
    elif _safe_eq(direction, DIRECTION_CORRECTION):
        if target is None:
            _failure(codes, REASON_TARGET_REQUIRED)
        else:
            try:
                if to_decimal(target) != destination:
                    _failure(codes, REASON_CORRECTION_TARGET_MISMATCH)
                elif not validate_correction_bounds(destination, config):
                    _failure(codes, REASON_TARGET_OUT_OF_BOUNDS)
            except ValueError:
                _failure(codes, REASON_WEIGHT_NOT_REPRESENTABLE)
    else:
        try:
            if not validate_direction_delta(direction or "", movement, target, config, to_weight=destination):
                _failure(codes, REASON_DIRECTION_CONSTRAINTS)
        except (TypeError, ValueError):
            _failure(codes, REASON_DIRECTION_CONSTRAINTS)
    # §4.6: the direction is a strict label derived from the transition.
    # The builder applies the very same rule, so a record the builder
    # refuses is a record the verifier refuses.
    try:
        derived = derive_direction(origin, destination, target, config)
    except Exception:
        derived = ""
    if not _safe_eq(derived, direction):
        _failure(codes, REASON_UNKNOWN_DIRECTION)
    return codes, skipped


def _public_key_defect(raw: object) -> Optional[str]:
    """The reason a public key must not be used, or ``None``.

    Two defects are screened for, and both are refused BEFORE the
    signature is checked:

    * a NON-CANONICAL encoding -- a ``y`` coordinate that is not below
      the field prime, or a sign bit that does not match the recovered
      ``x`` -- so one point cannot be presented in two encodings;
    * a SMALL-ORDER (torsion) point -- one of the eight points of the
      curve's torsion subgroup -- for which a trivial signature verifies
      against any message.
    """
    material = _as_bytes(raw)
    if material is None or len(material) != PUBKEY_WIDTH:
        return REASON_WRITER_PUBKEY_INVALID
    encoded = int.from_bytes(material, "little")
    sign = (encoded >> 255) & 1
    y = encoded & ((1 << 255) - 1)
    if y >= _ED25519_FIELD_P:
        return REASON_WRITER_PUBKEY_INVALID
    denominator = (_ED25519_D * y * y + 1) % _ED25519_FIELD_P
    if denominator == 0:
        return REASON_WRITER_PUBKEY_INVALID
    numerator = (y * y - 1) % _ED25519_FIELD_P
    square = (numerator * pow(denominator, _ED25519_FIELD_P - 2, _ED25519_FIELD_P)) % _ED25519_FIELD_P
    x = pow(square, (_ED25519_FIELD_P + 3) // 8, _ED25519_FIELD_P)
    if (x * x - square) % _ED25519_FIELD_P != 0:
        x = (x * _ED25519_SQRT_M1) % _ED25519_FIELD_P
    if (x * x - square) % _ED25519_FIELD_P != 0:
        return REASON_WRITER_PUBKEY_INVALID
    if (x & 1) != sign:
        x = _ED25519_FIELD_P - x
        if x == _ED25519_FIELD_P:
            # ``x`` was zero and the sign bit asked for the other root:
            # the encoding is not canonical.
            return REASON_WRITER_PUBKEY_INVALID
    if material in _SMALL_ORDER_PUBLIC_KEYS:
        return REASON_WRITER_PUBKEY_UNSAFE
    return None


def _verify_signature(
    canonical_bytes: bytes,
    *,
    signature: Optional[bytes],
    writer_pubkey: Optional[bytes],
) -> tuple[bool, bool]:
    """``(ok, checkable)`` for the signature check.

    ``checkable`` is False when the inputs cannot be checked at all (a
    wrong-width key or signature, a non-bytes value, a key the Ed25519
    primitive must refuse); ``ok`` is False when the check ran and
    failed. The Ed25519 verification is the existing audit primitive's
    algorithm -- ``Ed25519PublicKey.from_public_bytes`` over the
    canonical bytes -- applied with the SUPPLIED key, so the verifier
    never reads a settings singleton.
    """
    if not _bytes_ok(writer_pubkey, PUBKEY_WIDTH):
        return False, False
    if not _bytes_ok(signature, SIGNATURE_WIDTH):
        return False, False
    if not canonical_bytes:
        return False, False
    try:
        Ed25519PublicKey.from_public_bytes(_as_bytes(writer_pubkey) or b"").verify(
            _as_bytes(signature) or b"", canonical_bytes
        )
        return True, True
    except InvalidSignature:
        return False, True
    except Exception:
        return False, False


def verify_transition(
    payload: Optional[RetrievalWeightTransitionPayload],
    *,
    canonical_bytes: Optional[bytes] = None,
    payload_hash: Optional[bytes] = None,
    evidence_hash: Optional[bytes] = None,
    signature: Optional[bytes] = None,
    writer_pubkey: Optional[bytes] = None,
    config: Optional[RetrievalWeightConfig] = None,
    expected_memory_key: Optional[bytes] = None,
    expected_transition_id: Optional[bytes] = None,
    allow_missing_policy: bool = False,
) -> VerificationResult:
    """Run every pure §7.2 check over one supplied record.

    PURE: no database, no clock, no settings read. The canonical bytes,
    the stored hashes, the signature and the public key are arguments,
    and the policy (when supplied) is the configuration the caller holds.
    The function NEVER raises on untrusted input: every failure is a
    reason code in the returned shape.

    The verifier FAILS CLOSED. The signature, the writer public key, the
    canonical bytes, the payload hash and the evidence hash are REQUIRED
    for a valid result: omitting any of them is a refusal, and the
    result names the checks that were skipped in ``skipped_checks`` so a
    caller can never mistake a partial check for a pass. The writer key
    carried by the record must be the key the signature is checked with,
    and a key that is empty, of the wrong width, of a non-canonical
    encoding or of small order is refused before the signature is
    checked.

    Without a policy the bounds and step checks (§7.2 checks 9 and 10)
    and the policy-dependent §4.6 rules cannot run: they are reported as
    skipped and the record is NOT valid unless the caller passes
    ``allow_missing_policy=True``.

    The checks, in design order:

    1. the record is a transition record and every field is bounded
       canonical text;
    2. ``audit_memory_key`` equals ``sha256(memory_id)[:16]``;
    3. the canonical bytes recompute from the stored fields, and match
       the supplied canonical bytes;
    4. ``payload_hash`` recomputes from the canonical bytes;
    5. ``evidence_hash`` recomputes from the evidence subset;
    6. the signature verifies against the writer public key over the
       canonical bytes, and that key is the key the record carries;
    7. the weights are canonical, finite and at the four-decimal scale;
    8. the destination sits inside the configured interval (when a policy
       is supplied);
    9. ``delta`` equals ``to_weight - from_weight`` exactly in decimal;
    10. ``abs(delta)`` sits inside the configured step (when a policy is
        supplied);
    11. ``policy_version`` is known;
    12. the direction, delta and target satisfy §4.6.

    Checks that need a database (the audit linkage, the chain, the
    materialized head) are NOT here: they belong to the persistence job
    that owns the repositories. This function is the pure half.
    """
    if type(payload) is not RetrievalWeightTransitionPayload:
        return VerificationResult(
            valid=False,
            reason_codes=(REASON_RECORD_INVALID,),
            skipped_checks=(
                SKIPPED_SIGNATURE,
                SKIPPED_CANONICAL_BYTES,
                SKIPPED_PAYLOAD_HASH,
                SKIPPED_EVIDENCE_HASH,
                SKIPPED_BOUNDS,
                SKIPPED_STEP,
                SKIPPED_POLICY_DIRECTION,
            ),
        )

    codes: list[str] = []
    skipped: list[str] = []

    core_codes, core_skipped = _verify_core(payload, config)
    codes.extend(core_codes)
    skipped.extend(core_skipped)

    # 3. the canonical bytes recompute from the stored fields.
    #
    # A record whose canonical form cannot be rebuilt has NO canonical
    # bytes, so the byte comparison, the payload-hash recomputation and
    # the signature all have nothing to run over. The one code this
    # module reports for that record is the unbuildable one, plus the
    # field-level codes that name WHAT is wrong with it (§7.2.1 rule 7:
    # a typed refusal, never a message and never a stand-in for another
    # check's failure). Reporting a hash mismatch or an unchecked
    # signature beside it would name three more failures that did not
    # happen, and would make the verdict read as a bytes disagreement on
    # a record that has no bytes to disagree about.
    recomputed = canonical_payload_bytes(payload)
    if not recomputed:
        _failure(codes, REASON_CANONICAL_BYTES_UNBUILDABLE)
    elif canonical_bytes is None:
        _failure(codes, REASON_CANONICAL_BYTES_MISMATCH)
        if SKIPPED_CANONICAL_BYTES not in skipped:
            skipped.append(SKIPPED_CANONICAL_BYTES)
    else:
        supplied = _as_bytes(canonical_bytes)
        if supplied is None:
            _failure(codes, REASON_BYTE_FIELD_INVALID)
            _failure(codes, REASON_CANONICAL_BYTES_MISMATCH)
        elif len(supplied) > MAX_CANONICAL_BYTES_LENGTH:
            # The length gate runs BEFORE the comparison: an over-long
            # canonical blob is refused without comparing a megabyte of
            # it against the recomputed bytes.
            _failure(codes, REASON_CANONICAL_BYTES_MISMATCH)
        elif supplied != recomputed:
            _failure(codes, REASON_CANONICAL_BYTES_MISMATCH)

    # 4. the payload hash recomputes from the canonical bytes. A record
    #    with no canonical bytes carries the unbuildable code already;
    #    naming a hash mismatch beside it would describe a check that
    #    had nothing to run over.
    if not recomputed:
        pass
    elif payload_hash is None:
        _failure(codes, REASON_PAYLOAD_HASH_MISMATCH)
        if SKIPPED_PAYLOAD_HASH not in skipped:
            skipped.append(SKIPPED_PAYLOAD_HASH)
    else:
        supplied_hash = _as_bytes(payload_hash)
        if supplied_hash is None or len(supplied_hash) != HASH_WIDTH:
            _failure(codes, REASON_BYTE_FIELD_INVALID)
            _failure(codes, REASON_PAYLOAD_HASH_MISMATCH)
        elif compute_payload_hash(recomputed) != supplied_hash:
            _failure(codes, REASON_PAYLOAD_HASH_MISMATCH)

    # 5 and 6 of §7.2: the evidence hash recomputes from the evidence
    # subset, and the record carries that very hash. The evidence subset
    # is gated by the same bounds as the payload, so a record that cannot
    # be canonicalized has no evidence bytes either: the unbuildable code
    # already names it, and no hash mismatch is reported beside it.
    computed_evidence = compute_evidence_hash(payload)
    if not recomputed:
        pass
    elif evidence_hash is None:
        _failure(codes, REASON_EVIDENCE_HASH_MISMATCH)
        if SKIPPED_EVIDENCE_HASH not in skipped:
            skipped.append(SKIPPED_EVIDENCE_HASH)
    else:
        supplied_evidence = _as_bytes(evidence_hash)
        if supplied_evidence is None or len(supplied_evidence) != HASH_WIDTH:
            _failure(codes, REASON_BYTE_FIELD_INVALID)
            _failure(codes, REASON_EVIDENCE_HASH_MISMATCH)
        elif computed_evidence != supplied_evidence:
            _failure(codes, REASON_EVIDENCE_HASH_MISMATCH)
        else:
            record_evidence_text = _exact_str(getattr(payload, "evidence_hash", None))
            if record_evidence_text is None or not _safe_eq(record_evidence_text, computed_evidence.hex()):
                _failure(codes, REASON_EVIDENCE_HASH_MISMATCH)

    # 7 of §7.2: the signature verifies against the writer public key
    #    over the canonical bytes, and that key is the key the record
    #    carries.
    record_pubkey_text = payload.writer_pubkey
    record_pubkey = (
        bytes.fromhex(record_pubkey_text) if _hex_ok(record_pubkey_text, _LOWER_HEX_PATTERNS[PUBKEY_WIDTH]) else None
    )
    if signature is None or writer_pubkey is None:
        # The signature cannot be checked at all: the key or the
        # signature was not supplied.
        _failure(codes, REASON_SIGNATURE_UNCHECKABLE)
        if SKIPPED_SIGNATURE not in skipped:
            skipped.append(SKIPPED_SIGNATURE)
    else:
        supplied_pubkey = _as_bytes(writer_pubkey)
        if supplied_pubkey is None or len(supplied_pubkey) != PUBKEY_WIDTH:
            _failure(codes, REASON_BYTE_FIELD_INVALID)
            _failure(codes, REASON_WRITER_PUBKEY_INVALID)
            _failure(codes, REASON_SIGNATURE_UNCHECKABLE)
            if SKIPPED_SIGNATURE not in skipped:
                skipped.append(SKIPPED_SIGNATURE)
        else:
            # The key is SCREENED before it is used: a small-order
            # (torsion) point and a non-canonical encoding are refused
            # here, never handed to the Ed25519 primitive.
            defect = _public_key_defect(supplied_pubkey)
            if defect is not None:
                _failure(codes, defect)
                _failure(codes, REASON_SIGNATURE_UNCHECKABLE)
                if SKIPPED_SIGNATURE not in skipped:
                    skipped.append(SKIPPED_SIGNATURE)
            else:
                # The key is BOUND to the record: the key the signature
                # is checked with must be the key the record carries.
                if record_pubkey is None:
                    # An empty or wrong-width key in the record is
                    # refused: it cannot be the key the signature was
                    # made with.
                    _failure(codes, REASON_WRITER_PUBKEY_INVALID)
                elif record_pubkey != supplied_pubkey:
                    _failure(codes, REASON_WRITER_PUBKEY_MISMATCH)
                # A record whose canonical form cannot be rebuilt has
                # nothing for a signature to cover, and the unbuildable
                # code already names the record: the signature is not
                # reported as a failure of its own beside it.
                if not recomputed:
                    pass
                else:
                    ok, checkable = _verify_signature(
                        recomputed,
                        signature=signature,
                        writer_pubkey=supplied_pubkey,
                    )
                    if not checkable:
                        _failure(codes, REASON_SIGNATURE_UNCHECKABLE)
                        if SKIPPED_SIGNATURE not in skipped:
                            skipped.append(SKIPPED_SIGNATURE)
                    elif not ok:
                        _failure(codes, REASON_SIGNATURE_INVALID)

    if expected_memory_key is not None:
        expected = _as_bytes(expected_memory_key)
        if expected is None or len(expected) != MEMORY_KEY_WIDTH:
            _failure(codes, REASON_MEMORY_KEY_MISMATCH)
        elif derive_audit_memory_key(payload.memory_id) != expected:
            _failure(codes, REASON_MEMORY_KEY_MISMATCH)
    if expected_transition_id is not None:
        expected_id = _as_bytes(expected_transition_id)
        if expected_id is None or len(expected_id) != TRANSITION_ID_WIDTH:
            _failure(codes, REASON_TRANSITION_ID_MISMATCH)
        elif expected_id.hex() != payload.transition_id:
            _failure(codes, REASON_TRANSITION_ID_MISMATCH)

    hard_skips = [name for name in skipped if name not in POLICY_SKIPPED_CHECKS]
    policy_skips = [name for name in skipped if name in POLICY_SKIPPED_CHECKS]
    valid = _decide_valid(codes, hard_skips, policy_skips, allow_missing_policy)

    return VerificationResult(
        valid=valid,
        reason_codes=tuple(codes),
        skipped_checks=tuple(skipped),
        transition_id=_echo_text(payload.transition_id),
        memory_id=_echo_text(payload.memory_id),
        from_weight=_echo_text(payload.from_weight),
        to_weight=_echo_text(payload.to_weight),
        delta=_echo_text(payload.delta),
        policy_version=_echo_int(payload.policy_version),
        reason_code=_echo_text(payload.reason_code),
        signal_source=_echo_text(payload.signal_source),
        subject_id=_echo_text(payload.subject_id),
        observed_at=_echo_text(payload.observed_at),
        effective_at=_echo_text(payload.effective_at),
        signed_at=_echo_text(payload.signed_at),
        payload_hash=_hex_text(payload_hash),
        evidence_hash=_hex_text(evidence_hash),
        signature=_hex_text(signature),
        writer_id=_echo_text(payload.writer_id),
    )


# ─── Audit linkage ───────────────────────────────────────────────────────────


def build_weight_audit_entry(
    payload: Optional[RetrievalWeightTransitionPayload],
    *,
    payload_hash: Optional[bytes],
    prev_entry_id: Optional[bytes],
    prev_entry_hash: Optional[bytes],
) -> Union[AuditEntry, BuildResult]:
    """The audit-chain entry that carries this transition (design §4.3).

    The entry id IS the transition id: one application-generated id, used
    by both rows in one transaction. The entry's ``payload_hash`` is the
    transition payload hash, not a memory content hash -- the signed
    event is a retrieval-weight transition.

    This function NEVER raises for any input. A payload that is not a
    transition record, a field that is not exact text or exact bytes, or
    a hex field of the wrong width comes back as a typed ``BuildResult``
    refusal -- the same shape :func:`build_payload` returns -- instead of
    an exception. The ``payload_hash`` and the chain links are copied as
    exact ``bytes``; a ``bytearray`` or ``memoryview`` is copied inside a
    ``try`` (a released memoryview is a refusal), and any other type is
    refused with the byte-field reason.
    """
    if type(payload) is not RetrievalWeightTransitionPayload:
        return _refusal(REASON_RECORD_INVALID, "payload")
    transition_text = _exact_str(getattr(payload, "transition_id", None))
    if transition_text is None or not _hex_ok(transition_text, _LOWER_HEX_PATTERNS[TRANSITION_ID_WIDTH]):
        return _refusal(REASON_HEX_FIELD_INVALID, "transition_id")
    key_text = _exact_str(getattr(payload, "audit_memory_key", None))
    if key_text is None or not _hex_ok(key_text, _LOWER_HEX_PATTERNS[MEMORY_KEY_WIDTH]):
        return _refusal(REASON_HEX_FIELD_INVALID, "audit_memory_key")
    pubkey_text = _exact_str(getattr(payload, "writer_pubkey", None))
    if pubkey_text is None or not _hex_ok(pubkey_text, _LOWER_HEX_PATTERNS[PUBKEY_WIDTH]):
        return _refusal(REASON_HEX_FIELD_INVALID, "writer_pubkey")
    writer_id = _exact_str(getattr(payload, "writer_id", None))
    signed_at = _exact_str(getattr(payload, "signed_at", None))
    if writer_id is None or not _text_ok(writer_id, MAX_WRITER_ID_LENGTH):
        return _refusal(REASON_FIELD_INVALID, "writer_id")
    if signed_at is None or not _canonical_timestamp_ok(signed_at):
        return _refusal(REASON_TIMESTAMP_INVALID, "signed_at")
    hash_bytes = _as_bytes(payload_hash)
    if hash_bytes is None or len(hash_bytes) != HASH_WIDTH:
        return _refusal(REASON_BYTE_FIELD_INVALID, "payload_hash")
    prev_id = _as_bytes(prev_entry_id) if prev_entry_id is not None else None
    if prev_entry_id is not None and (prev_id is None or len(prev_id) != TRANSITION_ID_WIDTH):
        return _refusal(REASON_BYTE_FIELD_INVALID, "prev_entry_id")
    prev_hash = _as_bytes(prev_entry_hash) if prev_entry_hash is not None else None
    if prev_entry_hash is not None and (prev_hash is None or len(prev_hash) != HASH_WIDTH):
        return _refusal(REASON_BYTE_FIELD_INVALID, "prev_entry_hash")
    return AuditEntry(
        entry_id=bytes.fromhex(transition_text),
        memory_id=bytes.fromhex(key_text),
        prev_entry_id=prev_id,
        prev_entry_hash=prev_hash,
        op=AUDIT_OP_WEIGHT,
        payload_hash=hash_bytes,
        writer_id=writer_id,
        writer_pubkey=bytes.fromhex(pubkey_text),
        signed_at=signed_at,
    )


def verify_audit_linkage(
    payload: Optional[RetrievalWeightTransitionPayload],
    entry: Optional[AuditEntry],
    signature: Optional[bytes],
    *,
    entry_payload_hash: Optional[bytes] = None,
    transition_signature: Optional[bytes] = None,
    writer_pubkey: Optional[bytes] = None,
    config: Optional[RetrievalWeightConfig] = None,
    allow_missing_policy: bool = False,
) -> VerificationResult:
    """Check a record against its audit-chain entry (design §7.2 check 14).

    The linked audit row must carry the same ``entry_id`` (which IS the
    transition id), the same memory key, the same payload hash, the same
    writer and public key, the same signing time and the ``weight`` op;
    its own signature must verify over the audit chain's canonical entry
    bytes, and the transition signature must verify over the canonical
    transition payload bytes with the writer key the record carries.

    Every comparison is against the ENTRY's own field -- the entry's
    ``payload_hash``, the entry's ``memory_id``, the entry's
    ``writer_pubkey`` -- and never against a value the caller supplies
    in place of it. ``entry_payload_hash`` is an optional cross-check of
    the caller's expectation and is compared against the entry's own
    payload hash; the entry's payload hash is ALWAYS compared against
    the hash of the transition's canonical bytes.

    The function NEVER raises: a missing entry, a missing payload or a
    value of the wrong type is a typed refusal. Every field of the entry
    is read through an exact-type gate -- a ``None``, a wrong width, a
    released memoryview, a lone surrogate, a hostile ``str`` subclass --
    is refused before it is compared, hashed, encoded or formatted, and
    the audit primitive's own calls (:func:`~mnemos.audit.crypto
    .canonical_entry_bytes` and :func:`~mnemos.audit.crypto.verify_entry`)
    are wrapped so an arbitrary exception from them becomes the typed
    signature refusal instead of propagating.
    """
    codes: list[str] = []
    skipped: list[str] = []

    if type(payload) is not RetrievalWeightTransitionPayload:
        return VerificationResult(
            valid=False,
            reason_codes=(REASON_RECORD_INVALID,),
            skipped_checks=(SKIPPED_SIGNATURE, SKIPPED_AUDIT_ENTRY_SIGNATURE),
        )

    core_codes, core_skipped = _verify_core(payload, config)
    codes.extend(core_codes)
    skipped.extend(core_skipped)

    if type(entry) is not AuditEntry:
        _failure(codes, REASON_RECORD_INVALID)
        skipped.append(SKIPPED_AUDIT_ENTRY_SIGNATURE)
        return _linkage_result(payload, entry, codes, skipped, allow_missing_policy=allow_missing_policy)

    recomputed = canonical_payload_bytes(payload)
    computed_payload_hash = compute_payload_hash(recomputed) if recomputed else b""
    computed_evidence = compute_evidence_hash(payload)

    # The entry's own fields must agree with the transition. Every read
    # is exact-type gated: a hostile entry field is refused, never
    # compared, hashed or encoded.
    record_transition_id = _exact_str(getattr(payload, "transition_id", None))
    entry_id = _as_bytes(entry.entry_id)
    if (
        entry_id is None
        or len(entry_id) != TRANSITION_ID_WIDTH
        or record_transition_id is None
        or entry_id.hex() != record_transition_id
    ):
        _failure(codes, REASON_TRANSITION_ID_MISMATCH)
    entry_memory = _as_bytes(entry.memory_id)
    record_key_text = _exact_str(getattr(payload, "audit_memory_key", None))
    expected_memory = (
        bytes.fromhex(record_key_text)
        if record_key_text is not None and _hex_ok(record_key_text, _LOWER_HEX_PATTERNS[MEMORY_KEY_WIDTH])
        else None
    )
    if (
        entry_memory is None
        or len(entry_memory) != MEMORY_KEY_WIDTH
        or expected_memory is None
        or entry_memory != expected_memory
    ):
        _failure(codes, REASON_MEMORY_KEY_MISMATCH)
    if not _safe_eq(_exact_str(getattr(entry, "op", None)), AUDIT_OP_WEIGHT):
        _failure(codes, REASON_RECORD_INVALID)
    entry_hash_value = _as_bytes(entry.payload_hash)
    if entry_hash_value is None or len(entry_hash_value) != HASH_WIDTH:
        _failure(codes, REASON_BYTE_FIELD_INVALID)
        _failure(codes, REASON_PAYLOAD_HASH_MISMATCH)
    elif not computed_payload_hash or entry_hash_value != computed_payload_hash:
        _failure(codes, REASON_PAYLOAD_HASH_MISMATCH)
    if entry_payload_hash is not None:
        expected_entry_hash = _as_bytes(entry_payload_hash)
        if expected_entry_hash is None or len(expected_entry_hash) != HASH_WIDTH:
            _failure(codes, REASON_BYTE_FIELD_INVALID)
            _failure(codes, REASON_PAYLOAD_HASH_MISMATCH)
        elif expected_entry_hash != entry_hash_value:
            _failure(codes, REASON_PAYLOAD_HASH_MISMATCH)
    if not _safe_eq(_exact_str(getattr(entry, "writer_id", None)), _exact_str(getattr(payload, "writer_id", None))):
        _failure(codes, REASON_WRITER_INVALID)
    entry_pubkey = _as_bytes(entry.writer_pubkey)
    record_pubkey_text = _exact_str(getattr(payload, "writer_pubkey", None))
    record_pubkey = (
        bytes.fromhex(record_pubkey_text)
        if record_pubkey_text is not None and _hex_ok(record_pubkey_text, _LOWER_HEX_PATTERNS[PUBKEY_WIDTH])
        else None
    )
    if record_pubkey is None:
        _failure(codes, REASON_WRITER_PUBKEY_INVALID)
    elif entry_pubkey is None or entry_pubkey != record_pubkey:
        _failure(codes, REASON_WRITER_PUBKEY_MISMATCH)
    if not _safe_eq(_exact_str(getattr(entry, "signed_at", None)), _exact_str(getattr(payload, "signed_at", None))):
        _failure(codes, REASON_TIMESTAMP_INVALID)
    record_evidence_text = _exact_str(getattr(payload, "evidence_hash", None))
    if not computed_evidence or record_evidence_text is None or record_evidence_text != computed_evidence.hex():
        _failure(codes, REASON_EVIDENCE_HASH_MISMATCH)

    # The verifying key: the caller's when supplied, the entry's own
    # otherwise. It must be the key the record carries.
    verifying_key = _as_bytes(writer_pubkey)
    if verifying_key is None:
        verifying_key = entry_pubkey
    if verifying_key is None or len(verifying_key) != PUBKEY_WIDTH:
        _failure(codes, REASON_BYTE_FIELD_INVALID)
        _failure(codes, REASON_WRITER_PUBKEY_INVALID)
        _failure(codes, REASON_SIGNATURE_UNCHECKABLE)
        skipped.append(SKIPPED_SIGNATURE)
    else:
        defect = _public_key_defect(verifying_key)
        if defect is not None:
            _failure(codes, defect)
            _failure(codes, REASON_SIGNATURE_UNCHECKABLE)
            skipped.append(SKIPPED_SIGNATURE)
            verifying_key = None
        elif record_pubkey is not None and verifying_key != record_pubkey:
            _failure(codes, REASON_WRITER_PUBKEY_MISMATCH)
        if verifying_key is None:
            if transition_signature is None:
                _failure(codes, REASON_SIGNATURE_UNCHECKABLE)
                if SKIPPED_SIGNATURE not in skipped:
                    skipped.append(SKIPPED_SIGNATURE)
        else:
            if transition_signature is None:
                _failure(codes, REASON_SIGNATURE_UNCHECKABLE)
                if SKIPPED_SIGNATURE not in skipped:
                    skipped.append(SKIPPED_SIGNATURE)
            else:
                ok, checkable = _verify_signature(
                    recomputed,
                    signature=transition_signature,
                    writer_pubkey=verifying_key,
                )
                if not checkable:
                    _failure(codes, REASON_SIGNATURE_UNCHECKABLE)
                    if SKIPPED_SIGNATURE not in skipped:
                        skipped.append(SKIPPED_SIGNATURE)
                elif not ok:
                    _failure(codes, REASON_SIGNATURE_INVALID)

    # The ENTRY signature: the audit chain's own canonical entry bytes,
    # checked with the existing audit verifier. The entry is first
    # screened so its hostile fields cannot reach the primitive at all,
    # and the primitive's own calls are wrapped: an arbitrary exception
    # from them is the typed signature refusal, never a propagation.
    entry_signature = _as_bytes(signature)
    if entry_signature is None or len(entry_signature) != SIGNATURE_WIDTH:
        _failure(codes, REASON_SIGNATURE_UNCHECKABLE)
        if SKIPPED_AUDIT_ENTRY_SIGNATURE not in skipped:
            skipped.append(SKIPPED_AUDIT_ENTRY_SIGNATURE)
    elif not _entry_signature_ok(entry, entry_signature):
        _failure(codes, REASON_SIGNATURE_INVALID)

    return _linkage_result(
        payload,
        entry,
        codes,
        skipped,
        allow_missing_policy=allow_missing_policy,
        transition_signature=transition_signature,
        entry_payload_hash=entry_payload_hash,
        payload_hash=computed_payload_hash,
        evidence_hash=computed_evidence,
    )


def _entry_signature_ok(entry: AuditEntry, signature: bytes) -> bool:
    """The entry signature check, wrapped so the primitive cannot raise.

    The entry's own fields are screened FIRST -- exact ``bytes`` of the
    documented widths, exact text for the op, the writer and the signing
    time, bounded and forbidden-character-free -- so a hostile entry is
    refused before the audit primitive is called at all. The primitive's
    own call (:func:`~mnemos.audit.crypto.verify_entry`, which builds the
    canonical entry bytes through ``_jcs``) is then wrapped: an
    arbitrary exception from it becomes ``False`` -- the typed refusal --
    instead of propagating into the caller.
    """
    if not _exact_bytes_of(entry.entry_id, TRANSITION_ID_WIDTH):
        return False
    if not _exact_bytes_of(entry.memory_id, MEMORY_KEY_WIDTH):
        return False
    if not _exact_bytes_of(entry.prev_entry_id, TRANSITION_ID_WIDTH, allow_none=True):
        return False
    if not _exact_bytes_of(entry.prev_entry_hash, HASH_WIDTH, allow_none=True):
        return False
    if not _exact_bytes_of(entry.payload_hash, HASH_WIDTH):
        return False
    if not _exact_bytes_of(entry.writer_pubkey, PUBKEY_WIDTH):
        return False
    if not _safe_text(entry.op, MAX_DIRECTION_LENGTH):
        return False
    if not _safe_text(entry.writer_id, MAX_WRITER_ID_LENGTH):
        return False
    if not _safe_text(entry.signed_at, MAX_TIMESTAMP_LENGTH):
        return False
    try:
        return bool(verify_entry(entry, signature))
    except Exception:
        return False


def _exact_bytes_of(value: object, width: int, *, allow_none: bool = False) -> bool:
    """True when ``value`` is exact ``bytes`` of the width, or ``None``.

    A ``bytearray`` or ``memoryview`` is copied inside a ``try`` (a
    released memoryview is refused); a ``bytes`` subclass, a ``None``
    where ``None`` is not allowed, and any other type are refused.
    """
    if allow_none and value is None:
        return True
    raw = _as_bytes(value)
    return raw is not None and len(raw) == width


def _safe_text(value: object, maximum: int) -> bool:
    """True when ``value`` is exact bounded text with no forbidden character.

    The same gate :func:`_text_ok` applies, spelled here so the entry
    screen reads as one exact-type rule.
    """
    return _text_ok(value, maximum)


def _linkage_result(
    payload: RetrievalWeightTransitionPayload,
    entry: Optional[AuditEntry],
    codes: list[str],
    skipped: list[str],
    *,
    allow_missing_policy: bool,
    transition_signature: Optional[bytes] = None,
    entry_payload_hash: Optional[bytes] = None,
    payload_hash: bytes = b"",
    evidence_hash: bytes = b"",
) -> VerificationResult:
    """The §7.3 shape of an audit-linkage verdict.

    The verdict is valid when nothing failed AND nothing was skipped
    except the policy checks the caller explicitly allowed. The validity
    decision is the same :func:`_decide_valid` the pure verifier uses, so
    ``valid`` is ALWAYS a bool: ``allow_missing_policy`` must be exactly
    ``True`` or ``False``, and any other object is not an explicit allow.
    """
    hard_skips = [name for name in skipped if name not in POLICY_SKIPPED_CHECKS]
    policy_skips = [name for name in skipped if name in POLICY_SKIPPED_CHECKS]
    final_valid = _decide_valid(codes, hard_skips, policy_skips, allow_missing_policy)
    return VerificationResult(
        valid=final_valid,
        reason_codes=tuple(dict.fromkeys(codes)),
        skipped_checks=tuple(dict.fromkeys(skipped)),
        transition_id=_echo_text(getattr(payload, "transition_id", None)),
        audit_entry_id=_entry_id_echo(entry),
        memory_id=_echo_text(getattr(payload, "memory_id", None)),
        from_weight=_echo_text(getattr(payload, "from_weight", None)),
        to_weight=_echo_text(getattr(payload, "to_weight", None)),
        delta=_echo_text(getattr(payload, "delta", None)),
        policy_version=_echo_int(getattr(payload, "policy_version", None)),
        reason_code=_echo_text(getattr(payload, "reason_code", None)),
        signal_source=_echo_text(getattr(payload, "signal_source", None)),
        subject_id=_echo_text(getattr(payload, "subject_id", None)),
        observed_at=_echo_text(getattr(payload, "observed_at", None)),
        effective_at=_echo_text(getattr(payload, "effective_at", None)),
        signed_at=_echo_text(getattr(payload, "signed_at", None)),
        payload_hash=_hex_text(payload_hash),
        evidence_hash=_hex_text(evidence_hash),
        signature=_hex_text(transition_signature),
        writer_id=_echo_text(getattr(payload, "writer_id", None)),
    )


def _entry_id_echo(entry: Optional[AuditEntry]) -> str:
    """The safe echo of an entry id: the hex of exact bytes, or the type name."""
    if type(entry) is not AuditEntry:
        return "" if entry is None else type(entry).__name__
    raw = _as_bytes(getattr(entry, "entry_id", None))
    if raw is None:
        return type(getattr(entry, "entry_id", None)).__name__
    try:
        return raw.hex()
    except Exception:
        return ""


__all__ = [
    "AUDIT_OP_WEIGHT",
    "HASH_WIDTH",
    "KNOWN_POLICY_VERSIONS",
    "MAX_CANONICAL_BYTES_LENGTH",
    "MAX_DIRECTION_LENGTH",
    "MAX_ECHO_LENGTH",
    "MAX_MEMORY_ID_LENGTH",
    "MAX_NAMESPACE_LENGTH",
    "MAX_OWNER_ID_LENGTH",
    "MAX_REASON_CODE_LENGTH",
    "MAX_SIGNAL_SOURCE_LENGTH",
    "MAX_SUBJECT_ID_LENGTH",
    "MAX_TIMESTAMP_LENGTH",
    "MAX_WRITER_ID_LENGTH",
    "MEMORY_KEY_WIDTH",
    "MAX_WEIGHT_INTEGER_DIGITS_CANONICAL",
    "PAYLOAD_KIND",
    "PAYLOAD_VERSION",
    "POLICY_SKIPPED_CHECKS",
    "PUBKEY_WIDTH",
    "REASON_BYTE_FIELD_INVALID",
    "REASON_CANONICAL_BYTES_MISMATCH",
    "REASON_CANONICAL_BYTES_UNBUILDABLE",
    "REASON_CORRECTION_TARGET_MISMATCH",
    "REASON_DELTA_MISMATCH",
    "REASON_DIRECTION_CONSTRAINTS",
    "REASON_DIRECTION_SIGN_MISMATCH",
    "REASON_EVIDENCE_HASH_MISMATCH",
    "REASON_FIELD_INVALID",
    "REASON_HEX_FIELD_INVALID",
    "REASON_MEMORY_KEY_MISMATCH",
    "REASON_ARGUMENT_INVALID",
    "REASON_OK",
    "REASON_PAYLOAD_HASH_MISMATCH",
    "REASON_RECORD_INVALID",
    "REASON_RESET_TARGET_MISMATCH",
    "REASON_REVERSES_LINK_INVALID",
    "REASON_SIGNATURE_INVALID",
    "REASON_SIGNATURE_UNCHECKABLE",
    "REASON_STEP_EXCEEDS_CAP",
    "REASON_TARGET_NOT_ALLOWED",
    "REASON_TARGET_OUT_OF_BOUNDS",
    "REASON_TARGET_REQUIRED",
    "REASON_TIMESTAMP_INVALID",
    "REASON_TRANSITION_ID_MISMATCH",
    "REASON_UNKNOWN_DIRECTION",
    "REASON_UNKNOWN_POLICY_VERSION",
    "REASON_WEIGHT_NOT_CANONICAL",
    "REASON_WEIGHT_NOT_REPRESENTABLE",
    "REASON_WEIGHT_OUT_OF_BOUNDS",
    "REASON_WRITER_INVALID",
    "REASON_WRITER_PUBKEY_INVALID",
    "REASON_WRITER_PUBKEY_MISMATCH",
    "REASON_WRITER_PUBKEY_UNSAFE",
    "SIGNATURE_WIDTH",
    "SKIPPED_AUDIT_ENTRY_SIGNATURE",
    "SKIPPED_BOUNDS",
    "SKIPPED_CANONICAL_BYTES",
    "SKIPPED_EVIDENCE_HASH",
    "SKIPPED_PAYLOAD_HASH",
    "SKIPPED_POLICY_DIRECTION",
    "SKIPPED_SIGNATURE",
    "SKIPPED_STEP",
    "TRANSITION_ID_WIDTH",
    "BuildResult",
    "RetrievalWeightTransitionPayload",
    "SignedTransitionRecord",
    "VerificationResult",
    "build_payload",
    "build_weight_audit_entry",
    "canonical_evidence_bytes",
    "canonical_payload_bytes",
    "compute_evidence_hash",
    "compute_payload_hash",
    "derive_audit_memory_key",
    "sign_payload",
    "signed_payload",
    "signed_record",
    "verify_audit_linkage",
    "verify_transition",
]
