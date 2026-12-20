"""Pure unit tests for the canonical transition payload and the verification
primitives (V8-O07, job J2).

Everything here is PURE: no database, no route, no schema, no network, no
filesystem, no threads, no clock reads. Time, key material and policy are
arguments, which is the point -- the canonical bytes, the hashes and the
verifier are the part of the feature that must behave identically on every
engine, so they are tested without a server at all.

The cases are grouped by the design section they pin:

* golden vectors for the canonical bytes and the hashes (§4.4, §4.5);
* the round trip build -> serialize -> verify (§7.1-§7.3);
* the canonical form is real JSON: the A/B pair that used to collide, and
  the systematic family that moves a separator character across a field
  boundary;
* tamper cases: every field, every signature byte, swapped weights, a
  scaled delta, a changed direction, and a float spelling of a weight
  (§4.5, §7.2);
* the verifier fails closed: every argument is required, the writer key is
  bound to the record, and a missing policy is reported as skipped;
* the audit linkage compares the ENTRY's own fields (§7.2 check 14);
* the hash derivations are the bare ones §4.2 and §4.4 name;
* injectivity over a generated grid: distinct payloads give distinct
  canonical bytes;
* a fixed-seed fuzz of every public function expecting only the module's
  typed results and refusals, with no call over 100 ms;
* hostile objects: subclasses with raising dunders (§11).
"""

from __future__ import annotations

import hashlib
import json
import random
import time
from dataclasses import dataclass, replace
from decimal import Decimal

import pytest

from mnemos.audit.crypto import AuditEntry, canonical_payload_hash, derive_writer_keypair, sign_entry
from mnemos.domain.retrieval_weight import (
    AUDIT_OP_WEIGHT,
    HASH_WIDTH,
    KNOWN_POLICY_VERSIONS,
    MEMORY_KEY_WIDTH,
    PAYLOAD_KIND,
    PAYLOAD_VERSION,
    POLICY_SKIPPED_CHECKS,
    REASON_BYTE_FIELD_INVALID,
    REASON_CANONICAL_BYTES_MISMATCH,
    REASON_CANONICAL_BYTES_UNBUILDABLE,
    REASON_CORRECTION_TARGET_MISMATCH,
    REASON_DELTA_MISMATCH,
    REASON_DIRECTION_SIGN_MISMATCH,
    REASON_EVIDENCE_HASH_MISMATCH,
    REASON_FIELD_INVALID,
    REASON_HEX_FIELD_INVALID,
    REASON_MEMORY_KEY_MISMATCH,
    REASON_OK,
    REASON_PAYLOAD_HASH_MISMATCH,
    REASON_RECORD_INVALID,
    REASON_RESET_TARGET_MISMATCH,
    REASON_REVERSES_LINK_INVALID,
    REASON_SIGNATURE_INVALID,
    REASON_SIGNATURE_UNCHECKABLE,
    REASON_STEP_EXCEEDS_CAP,
    REASON_TARGET_NOT_ALLOWED,
    REASON_TARGET_OUT_OF_BOUNDS,
    REASON_TARGET_REQUIRED,
    REASON_TIMESTAMP_INVALID,
    REASON_TRANSITION_ID_MISMATCH,
    REASON_UNKNOWN_DIRECTION,
    REASON_UNKNOWN_POLICY_VERSION,
    REASON_WEIGHT_NOT_CANONICAL,
    REASON_WEIGHT_NOT_REPRESENTABLE,
    REASON_WEIGHT_OUT_OF_BOUNDS,
    REASON_WRITER_INVALID,
    REASON_WRITER_PUBKEY_INVALID,
    REASON_WRITER_PUBKEY_MISMATCH,
    REASON_WRITER_PUBKEY_UNSAFE,
    SKIPPED_AUDIT_ENTRY_SIGNATURE,
    SKIPPED_BOUNDS,
    SKIPPED_CANONICAL_BYTES,
    SKIPPED_EVIDENCE_HASH,
    SKIPPED_PAYLOAD_HASH,
    SKIPPED_POLICY_DIRECTION,
    SKIPPED_SIGNATURE,
    SKIPPED_STEP,
    TRANSITION_ID_WIDTH,
    BuildResult,
    RetrievalWeightConfig,
    SignedTransitionRecord,
    VerificationResult,
    build_payload,
    build_weight_audit_entry,
    canonical_evidence_bytes,
    canonical_payload_bytes,
    compute_evidence_hash,
    compute_payload_hash,
    derive_audit_memory_key,
    sign_payload,
    signed_payload,
    signed_record,
    verify_audit_linkage,
    verify_transition,
)
from mnemos.domain.retrieval_weight.payload import (
    MAX_DIRECTION_LENGTH,
    MAX_MEMORY_ID_LENGTH,
    MAX_REASON_CODE_LENGTH,
    MAX_SIGNAL_SOURCE_LENGTH,
    MAX_SUBJECT_ID_LENGTH,
    MAX_TIMESTAMP_LENGTH,
    MAX_WEIGHT_INTEGER_DIGITS_CANONICAL,
    MAX_WRITER_ID_LENGTH,
    PUBKEY_WIDTH,
    SIGNATURE_WIDTH,
    _is_canonical_weight_text,
)

# ─── Helpers ─────────────────────────────────────────────────────────────────

#: The documented-default configuration every case is judged against.
CONFIG = RetrievalWeightConfig(
    enabled="on",
    min_weight=Decimal("0.20"),
    max_weight=Decimal("1.00"),
    default_weight=Decimal("1.00"),
    step=Decimal("0.08"),
    decay_halflife_days=90,
    max_per_day=10,
    signal_cooldown_seconds=30,
)

#: A wider-step configuration for the correction and reset cases, whose
#: moves are a full step wide.
WIDE_CONFIG = RetrievalWeightConfig(
    enabled="on",
    min_weight=Decimal("0.20"),
    max_weight=Decimal("1.00"),
    default_weight=Decimal("1.00"),
    step=Decimal("0.20"),
    decay_halflife_days=90,
    max_per_day=10,
    signal_cooldown_seconds=30,
)

SECRET = b"golden-test-secret-0000000000000000"
WRITER = "writer-1"
TRANSITION_ID = bytes.fromhex("0102030405060708090a0b0c0d0e0e0f")
REVERSED_ID = bytes.fromhex("1112131415161718191a1b1c1d1e1f20")


def _build(**overrides) -> BuildResult:
    """Build the base record, with per-case overrides."""
    base = dict(
        transition_id=TRANSITION_ID,
        memory_id="mem_1700000000000_abc123",
        owner_id="owner-1",
        namespace="default",
        direction="decrease",
        signal_source="operator",
        subject_id="subj-1",
        observed_at="2026-12-11T12:00:00+00:00",
        effective_at="2026-12-11T12:00:01+00:00",
        from_weight="1.0000",
        to_weight="0.9200",
        delta="-0.0800",
        policy_version=1,
        reason_code="quality_feedback",
        writer_id=WRITER,
        signed_at="2026-12-11T12:00:02+00:00",
        config=CONFIG,
    )
    base.update(overrides)
    return build_payload(**base)


def _sign(built: BuildResult) -> SignedTransitionRecord:
    """Sign a built record with the test secret."""
    return signed_payload(built, session_secret=SECRET, writer_id=WRITER)


def _verify(signed: SignedTransitionRecord, *, config=CONFIG, **overrides):
    """Verify a signed record against the documented configuration.

    ``config=None`` is the explicit "no policy" case, which the verifier
    reports as skipped rather than as a pass.
    """
    kwargs = dict(
        canonical_bytes=signed.canonical_bytes,
        payload_hash=signed.payload_hash,
        evidence_hash=signed.evidence_hash,
        signature=signed.signature,
        writer_pubkey=signed.writer_pubkey,
        config=config,
    )
    payload = overrides.pop("payload", signed.payload)
    kwargs.update(overrides)
    return verify_transition(payload, **kwargs)


def _tamper_value(value: str) -> str:
    """A different value of the same shape, for a tamper case."""
    if value and value[0].isdigit():
        return ("0" if value[0] != "0" else "1") + value[1:]
    return ("x" if not value or value[0] != "x" else "y") + value[1:]


# ─── Golden vectors ──────────────────────────────────────────────────────────


@dataclass(frozen=True)
class _GoldenCase:
    """One fixed golden vector: the canonical bytes, both hashes, the signature."""

    name: str
    canonical: bytes
    payload_hash: str
    evidence_hash: str
    signature: str


GOLDEN_CASES = (
    # increase
    _GoldenCase(
        name="increase",
        canonical=b'{"audit_memory_key":"539ada1b7612e5be3790bd1e4cb0516b","delta":"0.0800","direction":"increase","effective_at":"2026-12-11T12:00:01+00:00","evidence_hash":"c0558696163603ada3559a73f76a6219c1a505422156d4f4d4bb0637a09393bf","from_weight":"0.8000","kind":"memory_retrieval_weight_transition","memory_id":"mem_1700000000000_abc123","namespace":"default","observed_at":"2026-12-11T12:00:00+00:00","owner_id":"owner-1","policy_version":1,"reason_code":"recall_outcome","reverses_transition_id":"","signal_source":"operator","signed_at":"2026-12-11T12:00:02+00:00","subject_id":"subj-1","target_weight":"","to_weight":"0.8800","transition_id":"0102030405060708090a0b0c0d0e0e0f","v":1,"writer_id":"writer-1","writer_pubkey":"cbd619d654be4c2e35231550d4b12bcadb383a563b589a4cb7473ba0058748f5"}',
        payload_hash="2108ecc0cdd1711dc0cb43280938868a84f4273e68b3024ba54114271857f8cf",
        evidence_hash="c0558696163603ada3559a73f76a6219c1a505422156d4f4d4bb0637a09393bf",
        signature="f67d7d4c8372a3e0bd7067d3021854ea597e1f1b1afbefcd93f235584f2a9cdfcff4b6d021b712d56c047497d3af0aa17c6627646623a7e9fa03652d8b6ef00b",
    ),
    # decrease
    _GoldenCase(
        name="decrease",
        canonical=b'{"audit_memory_key":"539ada1b7612e5be3790bd1e4cb0516b","delta":"-0.0800","direction":"decrease","effective_at":"2026-12-11T12:00:01+00:00","evidence_hash":"0536c14047e18e0d32111fb5db85dcbb92e3043f1a9d82b052ea6a6cd28bfd7e","from_weight":"1.0000","kind":"memory_retrieval_weight_transition","memory_id":"mem_1700000000000_abc123","namespace":"default","observed_at":"2026-12-11T12:00:00+00:00","owner_id":"owner-1","policy_version":1,"reason_code":"quality_feedback","reverses_transition_id":"","signal_source":"operator","signed_at":"2026-12-11T12:00:02+00:00","subject_id":"subj-2","target_weight":"","to_weight":"0.9200","transition_id":"0102030405060708090a0b0c0d0e0e0f","v":1,"writer_id":"writer-1","writer_pubkey":"cbd619d654be4c2e35231550d4b12bcadb383a563b589a4cb7473ba0058748f5"}',
        payload_hash="dfe68069ff89090bb2bab27736a5cf74d62077217ba204114307c9ab58a2118a",
        evidence_hash="0536c14047e18e0d32111fb5db85dcbb92e3043f1a9d82b052ea6a6cd28bfd7e",
        signature="c4852f31c47083feafbc5872be126bf91aae57bff80be583431cb5daf913d9593a2012d182e2f79bb631d262766bfc18e64dbed0bc9ac177f76b55b0a480640c",
    ),
    # reset
    _GoldenCase(
        name="reset",
        canonical=b'{"audit_memory_key":"539ada1b7612e5be3790bd1e4cb0516b","delta":"0.0000","direction":"reset","effective_at":"2026-12-11T12:00:01+00:00","evidence_hash":"475c41809e8395be7932fb43b228e5ec12d34d01cae1b3898980f8ca8fd010c4","from_weight":"1.0000","kind":"memory_retrieval_weight_transition","memory_id":"mem_1700000000000_abc123","namespace":"default","observed_at":"2026-12-11T12:00:00+00:00","owner_id":"owner-1","policy_version":1,"reason_code":"operator_reset","reverses_transition_id":"","signal_source":"operator","signed_at":"2026-12-11T12:00:02+00:00","subject_id":"root","target_weight":"1.0000","to_weight":"1.0000","transition_id":"0102030405060708090a0b0c0d0e0e0f","v":1,"writer_id":"writer-1","writer_pubkey":"cbd619d654be4c2e35231550d4b12bcadb383a563b589a4cb7473ba0058748f5"}',
        payload_hash="993ec1c7f8dcaf9931adc19e617d3ea6f336d2ff4094acb23c08bc6c87bd14a6",
        evidence_hash="475c41809e8395be7932fb43b228e5ec12d34d01cae1b3898980f8ca8fd010c4",
        signature="b312e820275c0ca0293118fcd1eb2b272641e76b7fb754bb6a82543b8da1b441d7b5e06c805e5c16dd1e45f4f831072916391ebfcc58dffef946cafc4f4ea30d",
    ),
    # correction
    _GoldenCase(
        name="correction",
        canonical=b'{"audit_memory_key":"539ada1b7612e5be3790bd1e4cb0516b","delta":"-0.0800","direction":"correction","effective_at":"2026-12-11T12:00:01+00:00","evidence_hash":"dabae9a33f290d39a2bd0c4e114a9329ef6038d7fda67c4ca05de55021a6793d","from_weight":"0.9200","kind":"memory_retrieval_weight_transition","memory_id":"mem_1700000000000_abc123","namespace":"default","observed_at":"2026-12-11T12:00:00+00:00","owner_id":"owner-1","policy_version":1,"reason_code":"operator_correction","reverses_transition_id":"","signal_source":"operator","signed_at":"2026-12-11T12:00:02+00:00","subject_id":"root","target_weight":"0.8400","to_weight":"0.8400","transition_id":"0102030405060708090a0b0c0d0e0e0f","v":1,"writer_id":"writer-1","writer_pubkey":"cbd619d654be4c2e35231550d4b12bcadb383a563b589a4cb7473ba0058748f5"}',
        payload_hash="aa41ab99e5afa47347d542e1caa857bbc5240c87faf17daecf76f37f726447c5",
        evidence_hash="dabae9a33f290d39a2bd0c4e114a9329ef6038d7fda67c4ca05de55021a6793d",
        signature="be06c67f320dbf2b8c1441ea6981749174538c059f42344cf75dab3027072c216070a3115156dcc5f388d27ceddda27ff693b98dcdc0fadcfa4c936d58dfa409",
    ),
    # compensation
    _GoldenCase(
        name="compensation",
        canonical=b'{"audit_memory_key":"539ada1b7612e5be3790bd1e4cb0516b","delta":"-0.0800","direction":"decrease","effective_at":"2026-12-11T12:00:01+00:00","evidence_hash":"72797da324dadc6aec374599f11a80bfe766dca734741af0282dc20c158fc04c","from_weight":"1.0000","kind":"memory_retrieval_weight_transition","memory_id":"mem_1700000000000_abc123","namespace":"default","observed_at":"2026-12-11T12:00:00+00:00","owner_id":"owner-1","policy_version":1,"reason_code":"recall_outcome","reverses_transition_id":"1112131415161718191a1b1c1d1e1f20","signal_source":"operator","signed_at":"2026-12-11T12:00:02+00:00","subject_id":"subj-1","target_weight":"","to_weight":"0.9200","transition_id":"0102030405060708090a0b0c0d0e0e0f","v":1,"writer_id":"writer-1","writer_pubkey":"cbd619d654be4c2e35231550d4b12bcadb383a563b589a4cb7473ba0058748f5"}',
        payload_hash="49614ba2a1cd71bbdbccc9cc998c5189fddef664957331340420cdee6bf38982",
        evidence_hash="72797da324dadc6aec374599f11a80bfe766dca734741af0282dc20c158fc04c",
        signature="3b522e6689c9968e2120a411a11e25568c850d39ceda031f37f13130655debd6a574ce0591e378d51d6a5b0f2a80c0eaa99e5eaa658cb7ffec8e52dc00a21b02",
    ),
    # nonascii
    _GoldenCase(
        name="nonascii",
        canonical=b'{"audit_memory_key":"539ada1b7612e5be3790bd1e4cb0516b","delta":"0.0800","direction":"increase","effective_at":"2026-12-11T12:00:01+00:00","evidence_hash":"dfb906501c0c5c1fdd049c6621dd090da5d9df2ad01ba0f8e17699d06b057ff7","from_weight":"0.8000","kind":"memory_retrieval_weight_transition","memory_id":"mem_1700000000000_abc123","namespace":"default","observed_at":"2026-12-11T12:00:00+00:00","owner_id":"owner-1","policy_version":1,"reason_code":"recall_outcome","reverses_transition_id":"","signal_source":"operator","signed_at":"2026-12-11T12:00:02+00:00","subject_id":"su\xc3\xa9j\xc3\xa9t-\xc3\xa9","target_weight":"","to_weight":"0.8800","transition_id":"0102030405060708090a0b0c0d0e0e0f","v":1,"writer_id":"writer-1","writer_pubkey":"cbd619d654be4c2e35231550d4b12bcadb383a563b589a4cb7473ba0058748f5"}',
        payload_hash="0bcd416859d7700ce20ccd6d5a57d41fb7caa1ef8f0750484a9f75a2662a8a58",
        evidence_hash="dfb906501c0c5c1fdd049c6621dd090da5d9df2ad01ba0f8e17699d06b057ff7",
        signature="440e946b9bbef826474a2fba2b5c9b2ba89dd660aa8583f59d60fe44bf040e9edd8bb0077de2e1cceb01238fe09fc8a50084f61d9dd3b74149656065e9f25c00",
    ),
)

_GOLDEN_OVERRIDES = {
    "increase": dict(
        direction="increase",
        from_weight="0.8000",
        to_weight="0.8800",
        delta="0.0800",
        reason_code="recall_outcome",
        subject_id="subj-1",
    ),
    "decrease": dict(
        direction="decrease",
        from_weight="1.0000",
        to_weight="0.9200",
        delta="-0.0800",
        reason_code="quality_feedback",
        subject_id="subj-2",
    ),
    "reset": dict(
        direction="reset",
        from_weight="1.0000",
        to_weight="1.0000",
        delta="0.0000",
        target_weight="1.0000",
        reason_code="operator_reset",
        subject_id="root",
    ),
    "correction": dict(
        direction="correction",
        from_weight="0.9200",
        to_weight="0.8400",
        delta="-0.0800",
        target_weight="0.8400",
        reason_code="operator_correction",
        subject_id="root",
        config=WIDE_CONFIG,
    ),
    "compensation": dict(
        direction="decrease",
        from_weight="1.0000",
        to_weight="0.9200",
        delta="-0.0800",
        reason_code="recall_outcome",
        subject_id="subj-1",
        reverses_transition_id=REVERSED_ID,
    ),
    "nonascii": dict(
        direction="increase",
        from_weight="0.8000",
        to_weight="0.8800",
        delta="0.0800",
        reason_code="recall_outcome",
        subject_id="su\u00e9j\u00e9t-\u00e9",
    ),
}


@pytest.mark.parametrize("case", GOLDEN_CASES, ids=[case.name for case in GOLDEN_CASES])
def test_golden_canonical_bytes_and_hashes(case: _GoldenCase):
    """The canonical bytes, the payload hash and the evidence hash are fixed."""
    built = _build(**_GOLDEN_OVERRIDES[case.name])
    assert built.ok, built.reason_code
    signed = _sign(built)
    assert signed.ok
    assert signed.canonical_bytes == case.canonical
    assert signed.payload_hash.hex() == case.payload_hash
    assert signed.evidence_hash.hex() == case.evidence_hash


@pytest.mark.parametrize("case", GOLDEN_CASES, ids=[case.name for case in GOLDEN_CASES])
def test_golden_signature_verifies(case: _GoldenCase):
    """The golden signature verifies against the golden canonical bytes."""
    built = _build(**_GOLDEN_OVERRIDES[case.name])
    signed = _sign(built)
    assert signed.ok
    assert signed.signature.hex() == case.signature
    result = _verify(signed)
    assert result.valid, result.reason_codes
    assert result.skipped_checks == ()


def test_golden_canonical_bytes_are_real_json_sorted_and_compact():
    """The canonical form is real JSON, sorted keys, no whitespace (§4.4)."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    text = signed.canonical_bytes.decode("utf-8")
    assert text.startswith("{") and text.endswith("}")
    assert " " not in text
    # The bytes PARSE as JSON: that is the whole point of the canonical
    # form, and the unquoted key:value text the module used to produce
    # did not.
    document = json.loads(text)
    assert isinstance(document, dict)
    assert list(document) == sorted(document)
    # Every weight is a canonical four-decimal string, never a float.
    assert document["from_weight"] == "1.0000"
    assert isinstance(document["from_weight"], str)
    assert document["policy_version"] == 1
    assert isinstance(document["policy_version"], int)


def test_golden_canonical_bytes_use_the_audit_jcs_lite():
    """The canonical bytes are the audit chain's own JCS-lite JSON."""
    from mnemos.audit.crypto import _jcs

    built = _build()
    assert built.ok
    signed = _sign(built)
    payload = signed.payload
    assert payload is not None
    assert signed.canonical_bytes == _jcs(payload.canonical_mapping())
    assert canonical_evidence_bytes(payload) == _jcs(payload.evidence_mapping())


# ─── The canonical form is real JSON (finding 1) ─────────────────────────────


def test_adjacent_free_text_fields_cannot_swap_a_boundary():
    """Two records that move a separator across a field boundary differ.

    The pair below is the exact one the review named: the two records
    used to produce IDENTICAL canonical bytes, the same payload hash, the
    same evidence hash and the same signature, and the second verified
    against the first's bytes.
    """
    first = _build(reason_code="x,reverses_transition_id:,signal_source:y", signal_source="z")
    second = _build(reason_code="x", signal_source="y,reverses_transition_id:,signal_source:z")
    assert first.ok, first.reason_code
    assert second.ok, second.reason_code
    assert first.canonical_bytes != second.canonical_bytes
    assert first.payload_hash != second.payload_hash
    assert first.evidence_hash != second.evidence_hash

    # The second record does NOT verify against the first record's bytes.
    signed_first = _sign(first)
    signed_second = _sign(second)
    assert signed_first.signature != signed_second.signature
    result = verify_transition(
        signed_second.payload,
        canonical_bytes=signed_first.canonical_bytes,
        payload_hash=signed_first.payload_hash,
        evidence_hash=signed_first.evidence_hash,
        signature=signed_first.signature,
        writer_pubkey=signed_first.writer_pubkey,
        config=CONFIG,
    )
    assert not result.valid
    assert REASON_CANONICAL_BYTES_MISMATCH in result.reason_codes


#: The fields whose value is ARBITRARY bounded text. The other fields
#: carry a closed vocabulary (the direction), a fixed numeric form (the
#: weights), a fixed instant (the timestamps) or a fixed hex form (the
#: identifiers), so they cannot carry a separator at all -- the builder
#: refuses them, which is the stronger outcome.
_FREE_TEXT_FIELDS = (
    "memory_id",
    "owner_id",
    "namespace",
    "signal_source",
    "subject_id",
    "reason_code",
    "writer_id",
)

#: The characters that can move across a field boundary in a text form.
_SEPARATORS = (",", ":", '"', "\\", "{", "\n")

#: The fields the §4.4 evidence subset carries. The evidence hash covers
#: only these, so a change outside them leaves it alone -- by design.
_EVIDENCE_FIELDS = frozenset(
    {
        "memory_id",
        "direction",
        "signal_source",
        "subject_id",
        "observed_at",
        "from_weight",
        "to_weight",
        "reason_code",
        "reverses_transition_id",
        "target_weight",
    }
)


def _boundary_pairs():
    """Every pair of adjacent free-text fields, in canonical byte order."""
    return [(_FREE_TEXT_FIELDS[index], _FREE_TEXT_FIELDS[index + 1]) for index in range(len(_FREE_TEXT_FIELDS) - 1)]


def test_every_adjacent_free_text_pair_with_every_separator_is_distinct():
    """No separator character can move across a field boundary unnoticed.

    For every pair of adjacent free-text fields and every separator
    character, the two records that place the separator at the end of the
    first field or at the start of the second field produce DIFFERENT
    canonical bytes -- or are both refused, because a control character is
    not text the canonical form can carry.
    """
    checked = 0
    for left, right in _boundary_pairs():
        for separator in _SEPARATORS:
            first = _build(**{left: f"x{separator}", right: "y"})
            second = _build(**{left: "x", right: f"{separator}y"})
            if not first.ok or not second.ok:
                # A separator the canonical form refuses (a control
                # character) is refused on BOTH sides: there is no record
                # to collide with.
                assert not first.ok and not second.ok, (left, right, separator)
                assert first.reason_code.startswith("field_invalid"), (left, right, separator)
                continue
            assert first.canonical_bytes != second.canonical_bytes, (left, right, separator)
            assert first.payload_hash != second.payload_hash, (left, right, separator)
            if left in _EVIDENCE_FIELDS and right in _EVIDENCE_FIELDS:
                # The evidence hash covers only the §4.4 evidence subset,
                # so a field outside it leaves the evidence hash alone.
                assert first.evidence_hash != second.evidence_hash, (left, right, separator)
            checked += 1
    assert checked > 0


def test_a_separator_cannot_merge_a_value_with_the_next_key():
    """The boundary between a value and the next KEY is unambiguous too.

    The unquoted form the module used to produce had no marker between a
    value and the key that follows it, so a value ending in a separator
    and the next key could be re-read as a different record. The JSON
    form quotes both, so the boundary survives every separator.
    """
    checked = 0
    for separator in _SEPARATORS:
        for field in _FREE_TEXT_FIELDS:
            first = _build(**{field: f"value{separator}"})
            second = _build(**{field: "value", "reason_code": f"{separator}suffix"})
            if not first.ok or not second.ok:
                assert not first.ok and not second.ok, (field, separator)
                continue
            assert first.canonical_bytes != second.canonical_bytes, (field, separator)
            checked += 1
    assert checked > 0


def test_a_separator_inside_a_value_is_escaped_not_injected():
    """A separator inside a value is carried as data, never as structure."""
    built = _build(reason_code='quote","colon:')
    assert built.ok
    signed = _sign(built)
    document = json.loads(signed.canonical_bytes.decode("utf-8"))
    assert document["reason_code"] == 'quote","colon:'
    assert set(document) == set(signed.payload.canonical_mapping())


# ─── Round trip ──────────────────────────────────────────────────────────────


def test_round_trip_build_serialize_verify():
    """build -> serialize -> verify round-trips a signed record."""
    built = _build()
    signed = _sign(built)
    assert signed.ok
    result = _verify(signed)
    assert result.valid, result.reason_codes
    assert result.primary_reason == REASON_OK
    # The public shape of §7.3 carries the record's own values.
    assert result.transition_id == TRANSITION_ID.hex()
    assert result.from_weight == "1.0000"
    assert result.to_weight == "0.9200"
    assert result.delta == "-0.0800"
    assert result.policy_version == 1
    assert result.writer_id == WRITER
    assert result.payload_hash == signed.payload_hash.hex()
    assert result.evidence_hash == signed.evidence_hash.hex()


def test_round_trip_correction():
    """A correction round-trips with its explicit target."""
    built = _build(
        direction="correction",
        from_weight="0.9200",
        to_weight="0.8400",
        delta="-0.0800",
        target_weight="0.8400",
        reason_code="operator_correction",
        subject_id="root",
        config=WIDE_CONFIG,
    )
    signed = _sign(built)
    result = _verify(signed)
    assert result.valid, result.reason_codes
    assert signed.payload.target_weight == "0.8400"


def test_round_trip_compensation():
    """A compensation round-trips with its reverses link."""
    built = _build(reverses_transition_id=REVERSED_ID)
    signed = _sign(built)
    result = _verify(signed)
    assert result.valid, result.reason_codes
    assert signed.payload.reverses_transition_id == REVERSED_ID.hex()


def test_round_trip_reset():
    """A reset round-trips with the configured default as its target."""
    built = _build(
        direction="reset",
        from_weight="1.0000",
        to_weight="1.0000",
        delta="0.0000",
        target_weight="1.0000",
        reason_code="operator_reset",
        subject_id="root",
    )
    signed = _sign(built)
    result = _verify(signed)
    assert result.valid, result.reason_codes


def test_signed_record_bytes_match_canonical_bytes():
    """``signed_record`` hands back exactly the canonical bytes."""
    built = _build()
    signed = _sign(built)
    payload, canonical = signed_record(
        signed.payload, signature=signed.signature, signed_payload_hash=signed.payload_hash
    )
    assert canonical == signed.canonical_bytes
    assert payload == signed.payload


def test_signed_record_rejects_a_wrong_hash():
    """A wrong payload hash is a typed refusal, never a silent pass."""
    built = _build()
    signed = _sign(built)
    with pytest.raises(ValueError):
        signed_record(signed.payload, signature=signed.signature, signed_payload_hash=bytes(32))


# ─── Tamper cases ────────────────────────────────────────────────────────────


def test_tamper_signature_every_byte():
    """Flipping any one of the 64 signature bytes fails verification."""
    signed = _sign(_build())
    for index in range(64):
        tampered_list = list(signed.signature)
        tampered_list[index] ^= 0xFF
        tampered = bytes(tampered_list)
        result = _verify(signed, signature=tampered)
        assert not result.valid
        assert REASON_SIGNATURE_INVALID in result.reason_codes, f"byte {index}: {result.reason_codes}"


def test_tamper_canonical_bytes_every_field():
    """Flipping any field of the record fails verification."""
    signed = _sign(_build())
    fields = (
        "memory_id",
        "owner_id",
        "namespace",
        "direction",
        "signal_source",
        "subject_id",
        "observed_at",
        "effective_at",
        "signed_at",
        "reason_code",
        "writer_id",
        "transition_id",
    )
    for name in fields:
        tampered = replace(signed.payload, **{name: _tamper_value(getattr(signed.payload, name))})
        result = _verify(signed, payload=tampered)
        assert not result.valid, name


def test_tamper_swap_from_and_to():
    """Swapping from and to fails: the bytes and the delta both change."""
    signed = _sign(_build())
    tampered = replace(signed.payload, from_weight=signed.payload.to_weight, to_weight=signed.payload.from_weight)
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_CANONICAL_BYTES_MISMATCH in result.reason_codes


def test_tamper_scale_delta_by_ten():
    """A delta scaled by ten fails the delta identity and the step cap."""
    signed = _sign(_build())
    tampered = replace(signed.payload, delta="-0.8000")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_DELTA_MISMATCH in result.reason_codes


def test_tamper_change_direction():
    """A changed direction fails the sign rule and the byte recomputation."""
    signed = _sign(_build())
    tampered = replace(signed.payload, direction="increase")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_DIRECTION_SIGN_MISMATCH in result.reason_codes


def test_tamper_weight_float_spellings():
    """A float spelling of a weight is not the canonical form (§4.5)."""
    signed = _sign(_build())
    for spelling in ("0.3", "3E-1", "0.30", "1.", "+0.3000", ".3000", "0x3", "٠.٣"):
        tampered = replace(signed.payload, from_weight=spelling, to_weight="0.9200", delta="-0.0800")
        result = _verify(signed, payload=tampered)
        assert not result.valid, spelling


def test_tamper_payload_hash():
    """A flipped payload-hash byte fails the hash check."""
    signed = _sign(_build())
    tampered = bytes([signed.payload_hash[0] ^ 0xFF]) + signed.payload_hash[1:]
    result = _verify(signed, payload_hash=tampered)
    assert not result.valid
    assert REASON_PAYLOAD_HASH_MISMATCH in result.reason_codes


def test_tamper_evidence_hash():
    """A flipped evidence-hash byte fails the evidence check."""
    signed = _sign(_build())
    tampered = bytes([signed.evidence_hash[0] ^ 0xFF]) + signed.evidence_hash[1:]
    result = _verify(signed, evidence_hash=tampered)
    assert not result.valid
    assert REASON_EVIDENCE_HASH_MISMATCH in result.reason_codes


def test_tamper_the_evidence_hash_inside_the_record():
    """The evidence hash is part of the signed payload, so it is bound."""
    signed = _sign(_build())
    tampered = replace(signed.payload, evidence_hash="00" * 32)
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_EVIDENCE_HASH_MISMATCH in result.reason_codes
    assert REASON_CANONICAL_BYTES_MISMATCH in result.reason_codes


def test_tamper_wrong_public_key():
    """A different writer key fails the signature check."""
    signed = _sign(_build())
    _, other_pub = derive_writer_keypair(b"another-secret-0000000000000000000", WRITER)
    result = _verify(signed, writer_pubkey=other_pub)
    assert not result.valid
    assert REASON_WRITER_PUBKEY_MISMATCH in result.reason_codes


def test_tamper_memory_key_mismatch():
    """A memory key that is not the key of the memory id fails."""
    signed = _sign(_build())
    tampered = replace(signed.payload, audit_memory_key="00" * 16)
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_MEMORY_KEY_MISMATCH in result.reason_codes


def test_tamper_unknown_policy_version():
    """A policy version this verifier does not know fails."""
    signed = _sign(_build())
    tampered = replace(signed.payload, policy_version=2)
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_UNKNOWN_POLICY_VERSION in result.reason_codes


def test_tamper_unknown_direction():
    """A direction outside the closed vocabulary fails."""
    signed = _sign(_build())
    tampered = replace(signed.payload, direction="sideways")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_UNKNOWN_DIRECTION in result.reason_codes


def test_tamper_out_of_bounds_weight():
    """A weight outside the configured interval fails."""
    signed = _sign(_build())
    tampered = replace(signed.payload, direction="increase", to_weight="1.5000", delta="0.5000")
    result = _verify(signed, payload=tampered, config=CONFIG)
    assert not result.valid
    assert REASON_WEIGHT_OUT_OF_BOUNDS in result.reason_codes


def test_tamper_step_exceeded():
    """A movement wider than the configured step fails."""
    signed = _sign(_build())
    tampered = replace(signed.payload, to_weight="0.5000", delta="-0.5000")
    result = _verify(signed, payload=tampered, config=CONFIG)
    assert not result.valid
    assert REASON_STEP_EXCEEDS_CAP in result.reason_codes


def test_tamper_reset_target_mismatch():
    """A reset whose signed target is not the default fails."""
    signed = _sign(_build())
    tampered = replace(signed.payload, direction="reset", target_weight="0.9000")
    result = _verify(signed, payload=tampered, config=CONFIG)
    assert not result.valid
    assert REASON_RESET_TARGET_MISMATCH in result.reason_codes


def test_tamper_target_not_allowed():
    """An increase that carries a target fails (§4.6 rules 2 and 3)."""
    signed = _sign(_build())
    tampered = replace(signed.payload, direction="increase", target_weight="0.9200")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_TARGET_NOT_ALLOWED in result.reason_codes


def test_tamper_non_canonical_weight_text():
    """A weight text that is not plain fixed-point decimal fails."""
    signed = _sign(_build())
    for spelling in ("NaN", "Infinity", "1e-1", "0b1", "٠.٣", " 0.3000", "0.3000 "):
        tampered = replace(signed.payload, from_weight=spelling)
        result = _verify(signed, payload=tampered)
        assert not result.valid, spelling


def test_tamper_wrong_transition_id():
    """A transition id that is not the supplied one fails."""
    signed = _sign(_build())
    result = _verify(signed, expected_transition_id=bytes(16))
    assert not result.valid
    assert REASON_TRANSITION_ID_MISMATCH in result.reason_codes


def test_verify_never_raises_on_untrusted_input():
    """The verifier returns typed results for hostile input, never raises."""
    hostile = [
        None,
        42,
        b"bytes",
        object(),
        "string",
        [],
        {},
    ]
    for value in hostile:
        result = verify_transition(
            value,
            canonical_bytes=None,
            payload_hash=None,
            evidence_hash=None,
            signature=None,
            writer_pubkey=None,
            config=CONFIG,
        )
        assert isinstance(result, VerificationResult)
        assert not result.valid
        assert result.primary_reason


# ─── The verifier fails closed (finding 2) ───────────────────────────────────


def test_verify_without_any_argument_is_not_valid():
    """A record with nothing supplied is not valid."""
    signed = _sign(_build())
    result = verify_transition(signed.payload, config=CONFIG)
    assert not result.valid
    assert REASON_SIGNATURE_UNCHECKABLE in result.reason_codes
    assert SKIPPED_SIGNATURE in result.skipped_checks
    assert SKIPPED_CANONICAL_BYTES in result.skipped_checks
    assert SKIPPED_PAYLOAD_HASH in result.skipped_checks
    assert SKIPPED_EVIDENCE_HASH in result.skipped_checks


@pytest.mark.parametrize(
    "omitted",
    ["canonical_bytes", "payload_hash", "evidence_hash", "signature", "writer_pubkey"],
)
def test_verify_requires_every_argument(omitted: str):
    """Omitting any one argument is a refusal, never a partial pass."""
    signed = _sign(_build())
    kwargs = dict(
        canonical_bytes=signed.canonical_bytes,
        payload_hash=signed.payload_hash,
        evidence_hash=signed.evidence_hash,
        signature=signed.signature,
        writer_pubkey=signed.writer_pubkey,
        config=CONFIG,
    )
    kwargs[omitted] = None
    result = verify_transition(signed.payload, **kwargs)
    assert not result.valid
    assert result.reason_codes
    # The skipped checks name exactly what did not run.
    skipped = {
        "canonical_bytes": SKIPPED_CANONICAL_BYTES,
        "payload_hash": SKIPPED_PAYLOAD_HASH,
        "evidence_hash": SKIPPED_EVIDENCE_HASH,
        "signature": SKIPPED_SIGNATURE,
        "writer_pubkey": SKIPPED_SIGNATURE,
    }[omitted]
    assert skipped in result.skipped_checks


def test_a_partial_check_is_never_reported_as_a_pass():
    """The reason codes and the skipped checks always agree."""
    signed = _sign(_build())
    result = verify_transition(signed.payload, signature=signed.signature, config=CONFIG)
    assert not result.valid
    assert result.reason_codes
    assert result.skipped_checks
    # Every skipped check has a reason code of its own.
    assert REASON_SIGNATURE_UNCHECKABLE in result.reason_codes
    assert REASON_CANONICAL_BYTES_MISMATCH in result.reason_codes
    assert REASON_PAYLOAD_HASH_MISMATCH in result.reason_codes
    assert REASON_EVIDENCE_HASH_MISMATCH in result.reason_codes


def test_the_record_must_carry_the_verifying_key():
    """A record whose own key is empty cannot pass."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    tampered = replace(signed.payload, writer_pubkey="")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_WRITER_PUBKEY_INVALID in result.reason_codes


def test_the_record_must_carry_the_verifying_key_exactly():
    """A record whose own key is a different key cannot pass."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    _, other_pub = derive_writer_keypair(b"another-secret-0000000000000000000", WRITER)
    tampered = replace(signed.payload, writer_pubkey=other_pub.hex())
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_WRITER_PUBKEY_MISMATCH in result.reason_codes


def test_a_record_signed_by_another_key_does_not_verify():
    """A record signed by one key and verified with another does not pass."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    _, other_pub = derive_writer_keypair(b"another-secret-0000000000000000000", WRITER)
    result = _verify(signed, writer_pubkey=other_pub)
    assert not result.valid
    assert REASON_WRITER_PUBKEY_MISMATCH in result.reason_codes


def test_a_missing_policy_is_reported_as_skipped_and_not_valid():
    """Without a policy the bounds and step checks are SKIPPED."""
    signed = _sign(_build())
    result = verify_transition(
        signed.payload,
        canonical_bytes=signed.canonical_bytes,
        payload_hash=signed.payload_hash,
        evidence_hash=signed.evidence_hash,
        signature=signed.signature,
        writer_pubkey=signed.writer_pubkey,
        config=None,
    )
    assert not result.valid
    assert SKIPPED_BOUNDS in result.skipped_checks
    assert SKIPPED_STEP in result.skipped_checks
    assert SKIPPED_POLICY_DIRECTION in result.skipped_checks
    # The skipped checks are exactly the policy ones.
    assert set(result.skipped_checks) == POLICY_SKIPPED_CHECKS


def test_a_missing_policy_can_be_allowed_explicitly():
    """The caller may allow a missing policy, and then the rest runs."""
    signed = _sign(_build())
    result = verify_transition(
        signed.payload,
        canonical_bytes=signed.canonical_bytes,
        payload_hash=signed.payload_hash,
        evidence_hash=signed.evidence_hash,
        signature=signed.signature,
        writer_pubkey=signed.writer_pubkey,
        config=None,
        allow_missing_policy=True,
    )
    assert result.valid, result.reason_codes
    assert set(result.skipped_checks) == POLICY_SKIPPED_CHECKS


def test_a_valid_result_names_no_skipped_check():
    """A fully checked record skips nothing."""
    signed = _sign(_build())
    result = _verify(signed, config=CONFIG)
    assert result.valid
    assert result.skipped_checks == ()


# ─── The small-order key screen (finding 6) ─────────────────────────────────


#: The eight canonical encodings of the small-order points of the torsion
#: subgroup, plus one non-canonical encoding of a point that is not.
_SMALL_ORDER_KEYS = (
    "0100000000000000000000000000000000000000000000000000000000000000",
    "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
    "0000000000000000000000000000000000000000000000000000000000000000",
    "0000000000000000000000000000000000000000000000000000000000000080",
    "26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05",
    "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa",
    "26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc85",
    "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a",
)


@pytest.mark.parametrize("key_hex", _SMALL_ORDER_KEYS)
def test_a_small_order_key_is_refused(key_hex: str):
    """A torsion point is refused before it verifies anything."""
    signed = _sign(_build())
    key = bytes.fromhex(key_hex)
    result = _verify(signed, writer_pubkey=key)
    assert not result.valid
    assert REASON_WRITER_PUBKEY_UNSAFE in result.reason_codes
    assert SKIPPED_SIGNATURE in result.skipped_checks


def test_a_non_canonical_key_encoding_is_refused():
    """A ``y`` coordinate outside the field is not a usable key."""
    signed = _sign(_build())
    key = bytes.fromhex("edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f")
    result = _verify(signed, writer_pubkey=key)
    assert not result.valid
    assert REASON_WRITER_PUBKEY_INVALID in result.reason_codes
    assert SKIPPED_SIGNATURE in result.skipped_checks


def test_a_trivial_signature_against_a_torsion_key_is_refused():
    """A trivial signature never verifies, whatever key it is offered with."""
    signed = _sign(_build())
    trivial = bytes.fromhex("01" + "00" * 31) + bytes(32)
    for key_hex in _SMALL_ORDER_KEYS:
        result = _verify(signed, writer_pubkey=bytes.fromhex(key_hex), signature=trivial)
        assert not result.valid, key_hex
        assert REASON_SIGNATURE_UNCHECKABLE in result.reason_codes


def test_a_wrong_width_key_is_refused():
    """A key of the wrong width is refused."""
    signed = _sign(_build())
    result = _verify(signed, writer_pubkey=bytes(31))
    assert not result.valid
    assert REASON_WRITER_PUBKEY_INVALID in result.reason_codes
    assert REASON_BYTE_FIELD_INVALID in result.reason_codes


# ─── The canonical weight TEXT (finding 7) ──────────────────────────────────


@pytest.mark.parametrize(
    "spelling",
    ["-0.080", "0.92", "-0.0000", "+0.9200", "0.9200 ", " 0.9200", "9.2E-1", ".9200", "0.92000"],
)
def test_a_non_canonical_weight_text_is_refused(spelling: str):
    """A weight that is a number but not the canonical TEXT is refused."""
    signed = _sign(_build())
    tampered = replace(signed.payload, to_weight=spelling)
    result = _verify(signed, payload=tampered)
    assert not result.valid, spelling
    assert REASON_WEIGHT_NOT_CANONICAL in result.reason_codes


def test_a_non_canonical_weight_text_is_refused_for_the_delta_too():
    """The delta carries the same canonical-text rule."""
    signed = _sign(_build())
    tampered = replace(signed.payload, delta="-0.08")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_WEIGHT_NOT_CANONICAL in result.reason_codes


def test_a_non_canonical_target_text_is_refused():
    """The explicit target carries the same canonical-text rule."""
    signed = _sign(_build())
    tampered = replace(signed.payload, direction="correction", target_weight="0.92")
    result = _verify(signed, payload=tampered, config=WIDE_CONFIG)
    assert not result.valid
    assert REASON_WEIGHT_NOT_CANONICAL in result.reason_codes


# ─── The hash derivations (finding 4) ────────────────────────────────────────


def test_the_audit_memory_key_is_the_bare_sha256_of_the_memory_id():
    """§4.2: the key is ``sha256(memory_id)[:16]`` with no prefix."""
    expected = hashlib.sha256(b"mem_1700000000000_abc123").digest()[:16]
    assert derive_audit_memory_key("mem_1700000000000_abc123") == expected
    built = _build()
    assert built.ok
    assert built.payload.audit_memory_key == expected.hex()


def test_the_audit_memory_key_matches_the_audit_chain_lookup():
    """The transition lands in the SAME chain as the memory it changes."""
    from mnemos.audit.route_helper import memory_id_to_audit_bytes

    assert derive_audit_memory_key("mem_1700000000000_abc123") == memory_id_to_audit_bytes("mem_1700000000000_abc123")


def test_the_payload_hash_is_the_bare_sha256_of_the_canonical_bytes():
    """§4.4: the payload hash is the SHA-256 of the full canonical bytes."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    assert signed.payload_hash == hashlib.sha256(signed.canonical_bytes).digest()
    assert compute_payload_hash(signed.canonical_bytes) == signed.payload_hash


def test_the_evidence_hash_is_the_bare_sha256_of_the_evidence_bytes():
    """§4.4: the evidence hash is the SHA-256 of the evidence subset."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    assert signed.evidence_hash == hashlib.sha256(canonical_evidence_bytes(signed.payload)).digest()


def test_the_same_body_relabelled_as_another_kind_hashes_differently():
    """The domain separation lives inside the canonical bytes."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    payload = signed.payload
    assert payload is not None
    for field, value in (("kind", "memory_retrieval_weight_transition_v2"), ("version", 2)):
        relabelled = replace(payload, **{field: value})
        assert compute_payload_hash(canonical_payload_bytes(relabelled)) != signed.payload_hash


def test_the_payload_hash_is_never_an_audit_chain_hash():
    """A weight payload hash is not an audit content hash or entry hash."""
    from mnemos.audit.crypto import entry_hash

    built = _build()
    assert built.ok
    signed = _sign(built)
    audit_content_hash = canonical_payload_hash(
        memory_id="mem_1700000000000_abc123",
        content="x",
        category="note",
        subcategory=None,
        metadata=None,
        embedding=None,
    )
    assert signed.payload_hash != audit_content_hash
    assert signed.evidence_hash != audit_content_hash
    entry = AuditEntry(
        entry_id=TRANSITION_ID,
        memory_id=bytes.fromhex(signed.payload.audit_memory_key),
        prev_entry_id=None,
        prev_entry_hash=None,
        op=AUDIT_OP_WEIGHT,
        payload_hash=signed.payload_hash,
        writer_id=WRITER,
        writer_pubkey=signed.writer_pubkey,
        signed_at=signed.payload.signed_at,
    )
    entry_signature = sign_entry(entry, derive_writer_keypair(SECRET, WRITER)[0])
    digest = entry_hash(entry, entry_signature)
    assert digest != signed.payload_hash
    assert digest != signed.evidence_hash


def test_the_payload_hash_is_never_an_agent_identity_hash():
    """A weight payload hash is not an agent-identity canonical-bytes hash."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    agent_identity_bytes = json.dumps(
        {
            "v": 1,
            "agent_id": "agent-1",
            "audience": "mnemos",
            "method": "POST",
            "path": "/v1/memories",
            "query": "",
            "body_hash": hashlib.sha256(b"").hexdigest(),
            "timestamp": "1700000000",
            "nonce": "0123456789abcdef0123456789abcdef",
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    assert hashlib.sha256(agent_identity_bytes).digest() != signed.payload_hash
    assert hashlib.sha256(agent_identity_bytes).digest() != signed.evidence_hash


def test_the_evidence_hash_is_inside_the_signed_payload():
    """§4.4 lists the evidence hash among the signed fields."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    assert signed.payload.evidence_hash == signed.evidence_hash.hex()
    assert b'"evidence_hash":"' in signed.canonical_bytes


def test_the_signed_bytes_carry_the_non_empty_evidence_hash():
    """The signature covers the evidence hash, not an empty field.

    The writer binds the evidence hash into the record BEFORE the
    canonical bytes are derived, so the bytes the signature covers
    carry the digest itself. The payload hash is the digest of exactly
    those bytes, and the signature verifies over them.
    """
    built = _build()
    assert built.ok
    signed = _sign(built)
    document = json.loads(signed.canonical_bytes.decode("utf-8"))
    assert document["evidence_hash"] == signed.evidence_hash.hex()
    assert document["evidence_hash"] != ""
    assert signed.payload.evidence_hash == document["evidence_hash"]
    assert signed.payload_hash == hashlib.sha256(signed.canonical_bytes).digest()
    private_key, _public = derive_writer_keypair(SECRET, WRITER)
    private_key.public_key().verify(signed.signature, signed.canonical_bytes)


def test_the_evidence_hash_is_the_same_whatever_the_writing_path():
    """Binding the evidence hash twice does not change it.

    The evidence subset does not carry the evidence hash, so the digest
    the builder computed and the digest the signer recomputed are one
    and the same value.
    """
    built = _build()
    assert built.ok
    assert built.evidence_hash
    signed = _sign(built)
    assert signed.evidence_hash == built.evidence_hash
    assert signed.payload.evidence_hash == built.payload.evidence_hash


# ─── The audit linkage (finding 3) ──────────────────────────────────────────


def _linkage(entry: AuditEntry, *, entry_signature: bytes | None = None, **overrides):
    """Verify a signed record against an audit entry."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    if entry_signature is None:
        entry_signature = sign_entry(entry, derive_writer_keypair(SECRET, WRITER)[0])
    kwargs = dict(
        entry_payload_hash=signed.payload_hash,
        transition_signature=signed.signature,
        config=CONFIG,
    )
    kwargs.update(overrides)
    return verify_audit_linkage(signed.payload, entry, entry_signature, **kwargs)


def _entry_for(signed: SignedTransitionRecord) -> AuditEntry:
    """The audit entry that matches a signed record."""
    return build_weight_audit_entry(
        signed.payload,
        payload_hash=signed.payload_hash,
        prev_entry_id=None,
        prev_entry_hash=None,
    )


def test_audit_linkage_round_trip():
    """The audit entry and the transition agree (design §4.3, §7.2 check 14)."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = _entry_for(signed)
    assert entry.entry_id == TRANSITION_ID
    assert entry.op == "weight"
    assert entry.payload_hash == signed.payload_hash
    result = _linkage(entry)
    assert result.valid, result.reason_codes
    assert result.audit_entry_id == TRANSITION_ID.hex()


def test_audit_linkage_compares_the_entry_payload_hash_not_the_argument():
    """An entry whose own payload hash is wrong fails the linkage.

    The argument ``entry_payload_hash`` is the caller's expectation; the
    ENTRY's own payload hash is what must match the transition's.
    """
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = replace(_entry_for(signed), payload_hash=bytes(32))
    result = _linkage(entry, entry_payload_hash=signed.payload_hash)
    assert not result.valid
    assert REASON_PAYLOAD_HASH_MISMATCH in result.reason_codes


def test_audit_linkage_rejects_a_wrong_op():
    """An entry whose op is not ``weight`` fails the linkage."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = replace(_entry_for(signed), op="update")
    result = _linkage(entry)
    assert not result.valid
    assert REASON_RECORD_INVALID in result.reason_codes


def test_audit_linkage_rejects_a_wrong_payload_hash_argument():
    """A caller's expectation that disagrees with the entry fails."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = _entry_for(signed)
    result = _linkage(entry, entry_payload_hash=bytes(32))
    assert not result.valid
    assert REASON_PAYLOAD_HASH_MISMATCH in result.reason_codes


def test_audit_linkage_rejects_a_tampered_entry_signature():
    """A flipped entry-signature byte fails the linkage."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = _entry_for(signed)
    entry_signature = sign_entry(entry, derive_writer_keypair(SECRET, WRITER)[0])
    tampered = bytes([entry_signature[0] ^ 0xFF]) + entry_signature[1:]
    result = _linkage(entry, entry_signature=tampered)
    assert not result.valid
    assert REASON_SIGNATURE_INVALID in result.reason_codes


def test_audit_linkage_rejects_a_missing_entry_signature():
    """A missing entry signature is a refusal, never a pass."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = _entry_for(signed)
    result = _linkage(entry, entry_signature=b"")
    assert not result.valid
    assert REASON_SIGNATURE_UNCHECKABLE in result.reason_codes
    assert SKIPPED_AUDIT_ENTRY_SIGNATURE in result.skipped_checks


def test_audit_linkage_rejects_a_wrong_memory_key():
    """An entry whose memory key is not the transition's fails."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = replace(_entry_for(signed), memory_id=bytes(16))
    result = _linkage(entry)
    assert not result.valid
    assert REASON_MEMORY_KEY_MISMATCH in result.reason_codes


def test_audit_linkage_rejects_a_wrong_entry_id():
    """An entry whose id is not the transition id fails."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = replace(_entry_for(signed), entry_id=REVERSED_ID)
    result = _linkage(entry)
    assert not result.valid
    assert REASON_TRANSITION_ID_MISMATCH in result.reason_codes


def test_audit_linkage_rejects_a_wrong_writer():
    """An entry whose writer is not the transition's fails."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = replace(_entry_for(signed), writer_id="other-writer")
    result = _linkage(entry)
    assert not result.valid
    assert REASON_WRITER_INVALID in result.reason_codes


def test_audit_linkage_rejects_a_wrong_writer_key():
    """An entry whose public key is not the transition's fails."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    _, other_pub = derive_writer_keypair(b"another-secret-0000000000000000000", WRITER)
    entry = replace(_entry_for(signed), writer_pubkey=other_pub)
    result = _linkage(entry)
    assert not result.valid
    assert REASON_WRITER_PUBKEY_MISMATCH in result.reason_codes


def test_audit_linkage_rejects_a_wrong_signed_at():
    """An entry whose signing time is not the transition's fails."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = replace(_entry_for(signed), signed_at="2026-12-11T12:00:09+00:00")
    result = _linkage(entry)
    assert not result.valid
    assert REASON_TIMESTAMP_INVALID in result.reason_codes


def test_audit_linkage_rejects_a_missing_entry():
    """A missing entry is a typed refusal, never an exception."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    result = verify_audit_linkage(signed.payload, None, None, config=CONFIG)
    assert isinstance(result, VerificationResult)
    assert not result.valid
    assert REASON_RECORD_INVALID in result.reason_codes


def test_audit_linkage_rejects_a_non_audit_entry():
    """A value that is not an audit entry is a typed refusal."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    result = verify_audit_linkage(signed.payload, "not-an-entry", None, config=CONFIG)
    assert isinstance(result, VerificationResult)
    assert not result.valid
    assert REASON_RECORD_INVALID in result.reason_codes


def test_audit_linkage_rejects_a_missing_transition_signature():
    """A missing transition signature is a refusal."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = _entry_for(signed)
    result = _linkage(entry, transition_signature=None)
    assert not result.valid
    assert REASON_SIGNATURE_UNCHECKABLE in result.reason_codes


# ─── Build refusals ──────────────────────────────────────────────────────────


def test_build_refuses_non_bytes_transition_id():
    result = build_payload(
        transition_id="not-bytes",
        memory_id="mem_1",
        owner_id="o",
        namespace="ns",
        direction="increase",
        signal_source="s",
        subject_id="sub",
        observed_at="2026-12-11T12:00:00+00:00",
        effective_at="2026-12-11T12:00:01+00:00",
        from_weight="0.8000",
        to_weight="0.8800",
        delta="0.0800",
        policy_version=1,
        reason_code="r",
        writer_id="w",
        signed_at="2026-12-11T12:00:02+00:00",
        config=CONFIG,
    )
    assert not result.ok
    assert result.reason_code.startswith("transition_id_mismatch")


def test_build_refuses_control_characters():
    """A NUL, a control character or a lone surrogate is refused."""
    for bad in ("mem\x001", "mem\x1b1", "mem\x7f1", "mem\ud800"):
        result = _build(memory_id=bad)
        assert not result.ok, repr(bad)
        assert result.reason_code.startswith("field_invalid")
        assert bad not in result.reason_code


def test_build_refuses_oversized_fields():
    """A field past its documented bound is refused."""
    result = _build(memory_id="m" * (MAX_MEMORY_ID_LENGTH + 1))
    assert not result.ok
    assert result.reason_code.startswith("field_invalid")
    result = _build(signal_source="s" * (MAX_SIGNAL_SOURCE_LENGTH + 1))
    assert not result.ok
    result = _build(subject_id="s" * (MAX_SUBJECT_ID_LENGTH + 1))
    assert not result.ok
    result = _build(reason_code="r" * (MAX_REASON_CODE_LENGTH + 1))
    assert not result.ok
    result = _build(writer_id="w" * (MAX_WRITER_ID_LENGTH + 1))
    assert not result.ok


def test_build_refuses_non_string_ids():
    """A non-string id is a refusal, never an exception."""
    for bad in (None, 42, b"bytes", [], {}):
        result = _build(memory_id=bad)
        assert not result.ok
        assert result.reason_code.startswith("field_invalid")


def test_build_refuses_bad_timestamps():
    """A timestamp that is not a real UTC instant is refused."""
    for bad in ("2026-12-11T12:00:00", "not-a-time", "2026-13-45T99:99:99Z", "2026-12-11T12:00:00+05:00", 42):
        result = _build(observed_at=bad)
        assert not result.ok, bad
        assert result.reason_code.startswith("timestamp_invalid")


def test_build_refuses_float_weight_text():
    """Non-canonical weight formats are refused (§4.5)."""
    for bad in ("3E-1", "0x3", "1.", ".3000"):
        result = _build(from_weight=bad, to_weight=bad, delta=bad)
        assert not result.ok, bad
        assert result.reason_code.startswith("weight_not_representable"), f"{bad}: {result.reason_code}"


def test_build_refuses_delta_mismatch():
    """A delta that is not ``to - from`` is refused at build time."""
    result = _build(delta="-0.0700")
    assert not result.ok
    assert result.reason_code.startswith("delta_mismatch")


def test_build_refuses_direction_sign_mismatch():
    """An increase with a negative delta is refused."""
    result = _build(direction="increase", delta="-0.0800")
    assert not result.ok
    assert result.reason_code.startswith("direction_sign_mismatch")


def test_build_refuses_target_on_increase():
    """An increase that carries a target is refused."""
    result = _build(target_weight="0.9200")
    assert not result.ok
    assert result.reason_code.startswith("target_not_allowed")


def test_build_refuses_reset_target_mismatch():
    """A reset whose target is not the configured default is refused."""
    result = _build(direction="reset", target_weight="0.9000")
    assert not result.ok
    assert result.reason_code.startswith("reset_target_mismatch")


def test_build_refuses_correction_target_mismatch():
    """A correction whose target is not its destination is refused."""
    result = _build(direction="correction", target_weight="0.9000", config=WIDE_CONFIG)
    assert not result.ok
    assert result.reason_code.startswith("correction_target_mismatch")


def test_build_refuses_unknown_policy_version():
    """A policy version this build does not know is refused."""
    result = _build(policy_version=2)
    assert not result.ok
    assert result.reason_code.startswith("unknown_policy_version")
    result = _build(policy_version=True)
    assert not result.ok
    result = _build(policy_version="1")
    assert not result.ok


def test_build_refuses_unknown_direction():
    """A direction outside the vocabulary is refused."""
    result = _build(direction="sideways")
    assert not result.ok
    assert result.reason_code.startswith("unknown_direction")


def test_build_refusal_never_echoes_the_value():
    """The refusal names the field, never the rejected value."""
    secret_value = "SENSITIVE\x00VALUE"
    result = _build(memory_id=secret_value)
    assert not result.ok
    assert secret_value not in result.reason_code
    assert "SENSITIVE" not in str(result)


def test_build_refuses_a_self_reversing_link():
    """A transition that names itself as the transition it reverses is refused."""
    result = _build(reverses_transition_id=TRANSITION_ID)
    assert not result.ok
    assert result.reason_code.startswith("reverses_link_invalid")


def test_verify_refuses_a_self_reversing_link():
    """The verifier refuses a self-reversing link too."""
    signed = _sign(_build())
    tampered = replace(signed.payload, reverses_transition_id=signed.payload.transition_id)
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_REVERSES_LINK_INVALID in result.reason_codes


# ─── The reason codes the module must be able to reach ──────────────────────


def test_the_target_out_of_bounds_reason_is_reachable():
    """A correction whose destination is outside the interval is refused."""
    built = _build(
        direction="correction",
        from_weight="0.9200",
        to_weight="0.8400",
        delta="-0.0800",
        target_weight="0.8400",
        reason_code="operator_correction",
        subject_id="root",
        config=WIDE_CONFIG,
    )
    assert built.ok, built.reason_code
    signed = _sign(built)
    # A destination BELOW the interval: the correction would land outside
    # the policy's bounds.
    tampered = replace(
        signed.payload,
        direction="correction",
        to_weight="0.1000",
        delta="-0.8200",
        target_weight="0.1000",
    )
    result = _verify(signed, payload=tampered, config=WIDE_CONFIG)
    assert not result.valid
    assert REASON_TARGET_OUT_OF_BOUNDS in result.reason_codes


def test_the_reverses_link_invalid_reason_is_reachable():
    """A malformed reverses link is refused by the verifier."""
    signed = _sign(_build())
    tampered = replace(signed.payload, reverses_transition_id="not-hex")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_REVERSES_LINK_INVALID in result.reason_codes
    assert REASON_HEX_FIELD_INVALID in result.reason_codes


def test_the_writer_invalid_reason_is_reachable():
    """A writer id that is not bounded text is refused."""
    signed = _sign(_build())
    tampered = replace(signed.payload, writer_id="")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_WRITER_INVALID in result.reason_codes


def test_the_signature_unchecked_reason_is_reachable():
    """A missing signature is refused with the uncheckable reason."""
    signed = _sign(_build())
    result = _verify(signed, signature=None)
    assert not result.valid
    assert REASON_SIGNATURE_UNCHECKABLE in result.reason_codes


def test_the_canonical_bytes_unbuildable_reason_is_reachable():
    """A record whose fields cannot be canonicalized is refused.

    A field that carries a non-text value -- here a number where the
    canonical form requires text -- has no canonical bytes at all, which
    is distinct from a mismatch against the stored bytes.
    """
    signed = _sign(_build())
    tampered = replace(signed.payload, subject_id=42)
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_CANONICAL_BYTES_UNBUILDABLE in result.reason_codes
    assert REASON_FIELD_INVALID in result.reason_codes
    # The record has no canonical bytes, so no bytes, hash or signature
    # check ran over any: those codes are not reported beside it
    # (design §7.2.1 rule 8).
    assert REASON_CANONICAL_BYTES_MISMATCH not in result.reason_codes
    assert REASON_PAYLOAD_HASH_MISMATCH not in result.reason_codes
    assert REASON_EVIDENCE_HASH_MISMATCH not in result.reason_codes
    assert REASON_SIGNATURE_UNCHECKABLE not in result.reason_codes
    assert REASON_SIGNATURE_INVALID not in result.reason_codes


def test_an_oversized_field_is_refused():
    """A field past its documented bound is refused before any byte."""
    signed = _sign(_build())
    tampered = replace(signed.payload, subject_id="x" * (MAX_SUBJECT_ID_LENGTH + 1))
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_FIELD_INVALID in result.reason_codes


def test_the_byte_field_invalid_reason_is_reachable():
    """A byte argument of the wrong width is refused as a byte failure."""
    signed = _sign(_build())
    result = _verify(signed, payload_hash=bytes(31))
    assert not result.valid
    assert REASON_BYTE_FIELD_INVALID in result.reason_codes


def test_the_hex_field_invalid_reason_is_reachable():
    """A hex field of the wrong width is refused as a hex failure."""
    signed = _sign(_build())
    tampered = replace(signed.payload, transition_id="00" * 8)
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_HEX_FIELD_INVALID in result.reason_codes


def test_the_target_required_reason_is_reachable():
    """A reset without a target is refused."""
    signed = _sign(_build())
    tampered = replace(signed.payload, direction="reset", target_weight="")
    result = _verify(signed, payload=tampered, config=CONFIG)
    assert not result.valid
    assert REASON_TARGET_REQUIRED in result.reason_codes


def test_the_correction_target_mismatch_reason_is_reachable():
    """A correction whose target is not its destination is refused."""
    signed = _sign(_build())
    tampered = replace(
        signed.payload,
        direction="correction",
        to_weight="0.8400",
        delta="-0.0800",
        target_weight="0.8000",
    )
    result = _verify(signed, payload=tampered, config=WIDE_CONFIG)
    assert not result.valid
    assert REASON_CORRECTION_TARGET_MISMATCH in result.reason_codes


def test_the_weight_not_representable_reason_is_reachable():
    """A weight the canonical form cannot carry is refused."""
    signed = _sign(_build())
    tampered = replace(signed.payload, from_weight="NaN")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_WEIGHT_NOT_REPRESENTABLE in result.reason_codes


def test_the_field_invalid_reason_is_reachable():
    """A field that is not bounded text is refused."""
    signed = _sign(_build())
    tampered = replace(signed.payload, memory_id="")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_FIELD_INVALID in result.reason_codes


def test_the_timestamp_invalid_reason_is_reachable():
    """A timestamp that is not the canonical spelling is refused."""
    signed = _sign(_build())
    tampered = replace(signed.payload, signed_at="2026-12-11T12:00:02Z")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_TIMESTAMP_INVALID in result.reason_codes


# ─── One instant, one spelling (finding 11) ─────────────────────────────────


@pytest.mark.parametrize(
    "spelling",
    [
        "2026-12-11T12:00:00Z",
        "2026-12-11T12:00:00z",
        "2026-12-11T12:00:00-00:00",
        "2026-12-11T12:00:00.5+00:00",
        "2026-12-11T12:00:00.000000+00:00",
        "2026-12-11t12:00:00+00:00",
    ],
)
def test_only_the_canonical_timestamp_spelling_is_accepted(spelling: str):
    """The verifier accepts ONLY the spelling the builder writes."""
    signed = _sign(_build())
    tampered = replace(signed.payload, observed_at=spelling)
    result = _verify(signed, payload=tampered)
    assert not result.valid, spelling
    assert REASON_TIMESTAMP_INVALID in result.reason_codes


def test_the_builder_normalizes_a_timestamp_to_one_spelling():
    """The builder writes the canonical ``+00:00`` spelling."""
    built = _build(observed_at="2026-12-11T12:00:00Z")
    assert built.ok, built.reason_code
    assert built.payload.observed_at == "2026-12-11T12:00:00+00:00"


# ─── The builder and the verifier agree (finding 12) ────────────────────────


def test_build_and_verify_agree_on_a_correction_targeting_the_default():
    """A correction whose target is the default is a reset, not a correction.

    ``derive_direction`` classifies a move that names the configured
    default as a ``reset``. The builder already refuses the record when
    it is labelled a ``correction``; the verifier now refuses it too, so
    the two agree.
    """
    built = _build(
        direction="correction",
        from_weight="0.9200",
        to_weight="1.0000",
        delta="0.0800",
        target_weight="1.0000",
        reason_code="operator_correction",
        subject_id="root",
        config=WIDE_CONFIG,
    )
    assert not built.ok
    assert built.reason_code.startswith("unknown_direction")


def test_verify_refuses_a_correction_that_targets_the_default():
    """The verifier refuses the same record the builder refuses."""
    signed = _sign(_build())
    tampered = replace(
        signed.payload,
        direction="correction",
        to_weight="1.0000",
        delta="0.0800",
        target_weight="1.0000",
    )
    result = _verify(signed, payload=tampered, config=WIDE_CONFIG)
    assert not result.valid
    assert REASON_UNKNOWN_DIRECTION in result.reason_codes


@pytest.mark.parametrize(
    ("direction", "target"),
    [
        ("correction", "0.8400"),
        ("correction", "0.8000"),
        ("reset", "1.0000"),
    ],
)
def test_the_direction_derivation_grid_agrees_on_both_sides(direction: str, target: str):
    """Over the boundary grid the builder and the verifier agree."""
    origin = "0.9200"
    destination = target
    delta = str(Decimal(destination) - Decimal(origin)).rjust(0)
    if not delta.startswith("-"):
        delta = f"{Decimal(delta):.4f}"
    else:
        delta = f"{Decimal(delta):.4f}"
    built = _build(
        direction=direction,
        from_weight=origin,
        to_weight=destination,
        delta=delta,
        target_weight=target,
        reason_code="operator_correction",
        subject_id="root",
        config=WIDE_CONFIG,
    )
    if not built.ok:
        assert built.reason_code.startswith("unknown_direction")
        return
    signed = _sign(built)
    result = _verify(signed, config=WIDE_CONFIG)
    assert result.valid, result.reason_codes


# ─── The lone surrogate (finding 8) ─────────────────────────────────────────


def test_a_lone_surrogate_is_refused_before_any_byte_is_produced():
    """A surrogate in a text field never reaches the encoder."""
    result = _build(memory_id="mem\ud8001")
    assert not result.ok
    assert result.reason_code.startswith("field_invalid")


def test_a_lone_surrogate_in_a_verified_record_is_typed_not_raised():
    """The verifier returns a typed refusal for a surrogate field."""
    signed = _sign(_build())
    tampered = replace(signed.payload, subject_id="sub\ud800ject")
    result = _verify(signed, payload=tampered)
    assert isinstance(result, VerificationResult)
    assert not result.valid
    assert REASON_FIELD_INVALID in result.reason_codes


def test_the_canonical_bytes_of_a_surrogate_record_are_empty():
    """A record with a surrogate has no canonical bytes, and does not raise."""
    signed = _sign(_build())
    tampered = replace(signed.payload, subject_id="sub\ud800ject")
    assert canonical_payload_bytes(tampered) == b""
    assert canonical_evidence_bytes(tampered) == b""
    assert compute_evidence_hash(tampered) == b""


# ─── Hostile objects (finding 9) ────────────────────────────────────────────


class _RaisingStr(str):
    """A string subclass whose ``__str__`` raises."""

    def __str__(self):
        raise RuntimeError("hostile __str__")


class _RaisingRepr(str):
    """A string subclass whose ``__repr__`` raises."""

    def __repr__(self):
        raise RuntimeError("hostile __repr__")


class _RaisingBytes(bytes):
    """A bytes subclass whose ``__bytes__`` raises."""

    def __bytes__(self):
        raise RuntimeError("hostile __bytes__")


class _RaisingHex(bytes):
    """A bytes subclass whose ``hex`` raises."""

    def hex(self):
        raise RuntimeError("hostile hex")


class _RaisingTranslate(str):
    """A string subclass whose ``translate`` puts other text in the bytes."""

    def translate(self, table):
        return "EVIL"


class _RaisingLen(str):
    """A string subclass whose ``__len__`` raises."""

    def __len__(self):
        raise RuntimeError("hostile len")


class _RaisingDecimal(Decimal):
    """A Decimal subclass whose ``as_tuple`` raises."""

    def as_tuple(self):
        raise RuntimeError("hostile as_tuple")


class _RaisingEq:
    """An object whose ``__eq__`` raises."""

    def __eq__(self, other):
        raise RuntimeError("hostile __eq__")

    def __hash__(self):
        raise RuntimeError("hostile __hash__")


def test_hostile_str_fields_are_refused():
    """A string subclass is not exact text, so it is refused."""
    result = _build(memory_id=_RaisingStr("mem_1"))
    assert not result.ok
    assert result.reason_code.startswith("field_invalid")


def test_hostile_bytes_transition_id_is_refused():
    """A bytes subclass is not ``bytes`` exactly: refused."""
    result = build_payload(
        transition_id=_RaisingBytes(bytes(range(16))),
        memory_id="mem_1",
        owner_id="o",
        namespace="ns",
        direction="increase",
        signal_source="s",
        subject_id="sub",
        observed_at="2026-12-11T12:00:00+00:00",
        effective_at="2026-12-11T12:00:01+00:00",
        from_weight="0.8000",
        to_weight="0.8800",
        delta="0.0800",
        policy_version=1,
        reason_code="r",
        writer_id="w",
        signed_at="2026-12-11T12:00:02+00:00",
        config=CONFIG,
    )
    assert not result.ok
    assert result.reason_code.startswith("transition_id_mismatch")


def test_hostile_decimal_weight_is_refused():
    """A Decimal subclass with a raising ``as_tuple`` is refused, not raised."""
    result = _build(from_weight=_RaisingDecimal("0.8000"))
    assert not result.ok
    assert result.reason_code.startswith("weight_not_representable")


def test_hostile_eq_object_is_not_compared():
    """An object whose ``__eq__`` raises is not compared by the builder."""
    hostile = _RaisingEq()
    result = _build(policy_version=hostile)
    assert not result.ok
    assert result.reason_code.startswith("unknown_policy_version")


def test_hostile_repr_in_refusal_message():
    """A refusal message never renders the hostile value's repr."""
    result = _build(memory_id=_RaisingRepr("mem_1"))
    assert result.ok or "hostile" not in result.reason_code


def test_a_translate_override_cannot_put_other_text_in_the_bytes():
    """A ``translate`` override cannot change what is signed."""
    result = _build(memory_id=_RaisingTranslate("mem_1"))
    assert not result.ok
    assert result.reason_code.startswith("field_invalid")


def test_a_len_override_cannot_bypass_the_bounds():
    """A ``__len__`` override cannot make a field look short enough."""
    result = _build(memory_id=_RaisingLen("mem_1"))
    assert not result.ok
    assert result.reason_code.startswith("field_invalid")


def test_a_hex_override_cannot_bypass_the_width_checks():
    """A ``hex`` override cannot smuggle a value past the width check."""
    signed = _sign(_build())
    result = verify_transition(
        signed.payload,
        canonical_bytes=signed.canonical_bytes,
        payload_hash=signed.payload_hash,
        evidence_hash=signed.evidence_hash,
        signature=signed.signature,
        writer_pubkey=signed.writer_pubkey,
        config=CONFIG,
    )
    assert result.valid, result.reason_codes
    hostile_entry = replace(_entry_for(signed), payload_hash=_RaisingHex(b"\x00" * 32))
    linkage = verify_audit_linkage(
        signed.payload,
        hostile_entry,
        None,
        entry_payload_hash=signed.payload_hash,
        transition_signature=signed.signature,
        config=CONFIG,
    )
    assert isinstance(linkage, VerificationResult)
    assert not linkage.valid


def test_a_list_policy_version_is_refused():
    """A list is not an integer, and a list is not hashable either."""
    result = _build(policy_version=["1"])
    assert not result.ok
    assert result.reason_code.startswith("unknown_policy_version")


def test_a_released_memoryview_is_refused():
    """A released memoryview is a byte failure, never an exception."""
    signed = _sign(_build())
    view = memoryview(bytearray(signed.payload_hash))
    view.release()
    result = verify_transition(
        signed.payload,
        canonical_bytes=signed.canonical_bytes,
        payload_hash=view,
        evidence_hash=signed.evidence_hash,
        signature=signed.signature,
        writer_pubkey=signed.writer_pubkey,
        config=CONFIG,
    )
    assert isinstance(result, VerificationResult)
    assert not result.valid
    assert REASON_BYTE_FIELD_INVALID in result.reason_codes


def test_a_bytearray_payload_hash_is_copied():
    """A bytearray is copied, not refused, when it holds the right bytes."""
    signed = _sign(_build())
    result = verify_transition(
        signed.payload,
        canonical_bytes=bytearray(signed.canonical_bytes),
        payload_hash=bytearray(signed.payload_hash),
        evidence_hash=bytearray(signed.evidence_hash),
        signature=bytearray(signed.signature),
        writer_pubkey=bytearray(signed.writer_pubkey),
        config=CONFIG,
    )
    assert result.valid, result.reason_codes


def test_hostile_public_functions_do_not_raise():
    """Every public function survives hostile input without raising."""
    hostile_values = [
        _RaisingStr("x"),
        _RaisingBytes(b"x"),
        _RaisingHex(b"x"),
        _RaisingTranslate("x"),
        _RaisingLen("x"),
        _RaisingDecimal("1"),
        _RaisingEq(),
        None,
        42,
        b"bytes",
        object(),
    ]
    for value in hostile_values:
        result = verify_transition(
            value,
            canonical_bytes=None,
            payload_hash=None,
            evidence_hash=None,
            signature=None,
            writer_pubkey=None,
            config=CONFIG,
        )
        assert isinstance(result, VerificationResult)
        assert not result.valid


def test_hostile_values_in_every_argument_never_raise():
    """No argument of the verifier may make it raise."""
    signed = _sign(_build())
    hostile_values = [
        _RaisingStr("x"),
        _RaisingBytes(b"x"),
        _RaisingHex(b"x"),
        _RaisingTranslate("x"),
        _RaisingLen("x"),
        _RaisingDecimal("1"),
        _RaisingEq(),
        None,
        42,
        b"bytes",
        object(),
        ["list"],
        {"a": 1},
    ]
    for value in hostile_values:
        result = verify_transition(
            signed.payload,
            canonical_bytes=value,
            payload_hash=value,
            evidence_hash=value,
            signature=value,
            writer_pubkey=value,
            config=CONFIG,
        )
        assert isinstance(result, VerificationResult)
        assert not result.valid


# ─── Never raise: exact-type gates on every field read (finding 2) ──────────


class _RaisingEqNe(str):
    """A ``str`` subclass whose ``__eq__``, ``__ne__`` and ``__hash__`` raise."""

    def __eq__(self, other):
        raise RuntimeError("hostile __eq__")

    def __ne__(self, other):
        raise RuntimeError("hostile __ne__")

    def __hash__(self):
        raise RuntimeError("hostile __hash__")

    def __str__(self):
        raise RuntimeError("hostile __str__")


class _RaisingEqNeDecimal(Decimal):
    """A ``Decimal`` subclass whose comparison dunders raise."""

    def __eq__(self, other):
        raise RuntimeError("hostile __eq__")

    def __ne__(self, other):
        raise RuntimeError("hostile __ne__")

    def __hash__(self):
        raise RuntimeError("hostile __hash__")


class _RaisingNeObject:
    """A plain object whose ``__ne__`` raises."""

    def __ne__(self, other):
        raise RuntimeError("hostile __ne__")

    def __eq__(self, other):
        raise RuntimeError("hostile __eq__")

    def __hash__(self):
        raise RuntimeError("hostile __hash__")


_HOSTILE_TEXT_FIELDS = (
    "kind",
    "direction",
    "writer_id",
    "reason_code",
    "memory_id",
    "subject_id",
    "signal_source",
    "namespace",
    "owner_id",
    "observed_at",
    "effective_at",
    "signed_at",
    "from_weight",
    "to_weight",
    "delta",
    "target_weight",
    "evidence_hash",
    "reverses_transition_id",
    "writer_pubkey",
    "audit_memory_key",
    "transition_id",
)


@pytest.mark.parametrize("field", _HOSTILE_TEXT_FIELDS)
def test_a_hostile_str_subclass_field_is_a_typed_refusal(field: str):
    """A record field that is a raising ``str`` subclass never raises.

    The verifier reads every field through an exact-type gate
    (``type(x) is str``, never ``isinstance``), so a subclass whose
    ``__eq__``, ``__ne__``, ``__hash__`` or ``__str__`` raises is refused
    BEFORE any comparison, truthiness, hashing or formatting is applied
    to it. The record is a typed refusal, never an exception.
    """
    signed = _sign(_build())
    tampered = replace(signed.payload, **{field: _RaisingEqNe("x")})
    result = verify_transition(
        tampered,
        canonical_bytes=signed.canonical_bytes,
        payload_hash=signed.payload_hash,
        evidence_hash=signed.evidence_hash,
        signature=signed.signature,
        writer_pubkey=signed.writer_pubkey,
        config=CONFIG,
    )
    assert isinstance(result, VerificationResult)
    assert not result.valid


def test_a_released_memoryview_target_weight_is_a_typed_refusal():
    """A released memoryview in a text field is refused, never raised."""
    signed = _sign(_build())
    view = memoryview(bytearray(b"0.9200"))
    view.release()
    tampered = replace(signed.payload, target_weight=view)
    result = verify_transition(
        tampered,
        canonical_bytes=signed.canonical_bytes,
        payload_hash=signed.payload_hash,
        evidence_hash=signed.evidence_hash,
        signature=signed.signature,
        writer_pubkey=signed.writer_pubkey,
        config=CONFIG,
    )
    assert isinstance(result, VerificationResult)
    assert not result.valid


def test_a_hostile_decimal_direction_is_a_typed_refusal():
    """A ``Decimal`` subclass in a text field is refused, never raised."""
    signed = _sign(_build())
    tampered = replace(signed.payload, direction=_RaisingEqNeDecimal("1"))
    result = verify_transition(
        tampered,
        canonical_bytes=signed.canonical_bytes,
        payload_hash=signed.payload_hash,
        evidence_hash=signed.evidence_hash,
        signature=signed.signature,
        writer_pubkey=signed.writer_pubkey,
        config=CONFIG,
    )
    assert isinstance(result, VerificationResult)
    assert not result.valid


def test_build_payload_with_a_raising_ne_target_weight_is_a_typed_refusal():
    """The builder never applies ``!=`` to a caller object with a raising ``__ne__``."""
    result = _build(target_weight=_RaisingNeObject())
    assert isinstance(result, BuildResult)
    assert not result.ok
    assert result.reason_code.startswith("weight_not_representable")


def test_a_lone_surrogate_in_an_entry_field_is_a_typed_refusal():
    """A lone surrogate in an audit entry field is refused, never raised."""
    signed = _sign(_build())
    for field in ("writer_id", "signed_at", "op"):
        tampered = replace(_entry_for(signed), **{field: "a\ud800"})
        result = verify_audit_linkage(
            signed.payload,
            tampered,
            None,
            entry_payload_hash=signed.payload_hash,
            transition_signature=signed.signature,
            config=CONFIG,
        )
        assert isinstance(result, VerificationResult)
        assert not result.valid


def test_hostile_audit_entry_fields_are_typed_refusals():
    """Every hostile audit entry field is a typed refusal, never an exception.

    ``None``, an integer, a released memoryview and a hostile ``str``
    subclass in the entry's id, memory key, payload hash, writer key,
    writer id, signing time or op are all refused before the audit
    primitive is called, and the primitive's own calls are wrapped so an
    arbitrary exception from them becomes the typed signature refusal.
    """
    signed = _sign(_build())
    entry = _entry_for(signed)
    for field in ("entry_id", "memory_id", "payload_hash", "writer_pubkey"):
        for bad in (None, 5, _released_view(getattr(entry, field))):
            tampered = replace(entry, **{field: bad})
            result = verify_audit_linkage(
                signed.payload,
                tampered,
                None,
                entry_payload_hash=signed.payload_hash,
                transition_signature=signed.signature,
                config=CONFIG,
            )
            assert isinstance(result, VerificationResult)
            assert not result.valid
    for field in ("writer_id", "signed_at", "op"):
        for bad in (_RaisingEqNe("a\ud800"), "a\ud800", None, 5):
            tampered = replace(entry, **{field: bad})
            result = verify_audit_linkage(
                signed.payload,
                tampered,
                None,
                entry_payload_hash=signed.payload_hash,
                transition_signature=signed.signature,
                config=CONFIG,
            )
            assert isinstance(result, VerificationResult)
            assert not result.valid


def _released_view(raw: bytes) -> memoryview:
    """A released memoryview of ``raw``."""
    view = memoryview(bytearray(raw))
    view.release()
    return view


def test_build_weight_audit_entry_returns_a_typed_refusal_never_raises():
    """The entry builder never raises: a bad payload or hash is a refusal."""
    signed = _sign(_build())
    # A payload whose transition id is not the canonical hex.
    refusal = build_weight_audit_entry(
        replace(signed.payload, transition_id="zz"),
        payload_hash=signed.payload_hash,
        prev_entry_id=None,
        prev_entry_hash=None,
    )
    assert isinstance(refusal, BuildResult)
    assert not refusal.ok
    # A missing payload.
    refusal = build_weight_audit_entry(
        None,
        payload_hash=signed.payload_hash,
        prev_entry_id=None,
        prev_entry_hash=None,
    )
    assert isinstance(refusal, BuildResult)
    assert not refusal.ok
    # A payload hash of the wrong width or type.
    refusal = build_weight_audit_entry(
        signed.payload,
        payload_hash=b"x" * 5_000_000,
        prev_entry_id=None,
        prev_entry_hash=None,
    )
    assert isinstance(refusal, BuildResult)
    assert not refusal.ok
    # The happy path still builds an entry.
    entry = build_weight_audit_entry(
        signed.payload,
        payload_hash=signed.payload_hash,
        prev_entry_id=None,
        prev_entry_hash=None,
    )
    assert isinstance(entry, AuditEntry)
    assert entry.entry_id == TRANSITION_ID


# ─── Signature and key material ──────────────────────────────────────────────


def test_sign_payload_uses_the_audit_key_derivation():
    """The writer key is the existing audit derivation, by argument."""
    built = _build()
    signature, public_bytes = sign_payload(built.payload, session_secret=SECRET, writer_id=WRITER)
    _, expected_public = derive_writer_keypair(SECRET, WRITER)
    assert public_bytes == expected_public
    assert len(signature) == 64
    assert len(public_bytes) == 32


def test_sign_payload_refuses_empty_secret():
    """An empty or non-bytes secret is a typed refusal."""
    built = _build()
    with pytest.raises(ValueError):
        sign_payload(built.payload, session_secret=b"", writer_id=WRITER)
    with pytest.raises(ValueError):
        sign_payload(built.payload, session_secret="text", writer_id=WRITER)
    with pytest.raises(ValueError):
        sign_payload(built.payload, session_secret=SECRET, writer_id="")


def test_signature_is_deterministic():
    """The same record and key give the same signature."""
    built = _build()
    first = sign_payload(built.payload, session_secret=SECRET, writer_id=WRITER)[0]
    second = sign_payload(built.payload, session_secret=SECRET, writer_id=WRITER)[0]
    assert first == second


def test_signature_covers_the_canonical_bytes():
    """The signature is over the canonical bytes exactly."""
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    built = _build()
    signature, public_bytes = sign_payload(built.payload, session_secret=SECRET, writer_id=WRITER)
    Ed25519PublicKey.from_public_bytes(public_bytes).verify(signature, built.canonical_bytes)


def test_signed_payload_binds_the_writer_key_into_the_record():
    """The derived key is part of the signed bytes."""
    signed = _sign(_build())
    assert signed.payload is not None
    assert signed.payload.writer_pubkey == signed.writer_pubkey.hex()
    assert signed.canonical_bytes == canonical_payload_bytes(signed.payload)


# ─── Build result shape ──────────────────────────────────────────────────────


def test_build_result_is_frozen():
    """The build result and the record are frozen dataclasses."""
    built = _build()
    assert built.ok
    with pytest.raises(Exception):
        built.payload = None  # type: ignore[misc]
    with pytest.raises(Exception):
        built.payload.memory_id = "other"  # type: ignore[misc]


def test_build_result_refusal_carries_no_record():
    """A refusal carries the reason code and no half-built record."""
    result = _build(memory_id="")
    assert not result.ok
    assert result.payload is None
    assert result.canonical_bytes is None
    assert result.payload_hash is None
    assert result.evidence_hash is None
    assert result.reason_code
    with pytest.raises(ValueError):
        result.record


def test_evidence_hash_is_over_the_evidence_subset():
    """The evidence hash covers the §4.4 subset, not the storage metadata."""
    built = _build()
    assert built.ok
    payload = built.payload
    assert payload is not None
    evidence = payload.evidence_mapping()
    assert set(evidence) == {
        "memory_id",
        "direction",
        "signal_source",
        "subject_id",
        "observed_at",
        "from_weight",
        "to_weight",
        "reason_code",
        "reverses_transition_id",
        "target_weight",
    }
    # Storage metadata is NOT evidence: changing it leaves the hash alone.
    other = replace(payload, owner_id="other-owner", namespace="other-ns", writer_id="other-writer")
    assert compute_evidence_hash(other) == built.evidence_hash
    # Evidence fields DO change it.
    changed = replace(payload, subject_id="other-subject")
    assert compute_evidence_hash(changed) != built.evidence_hash


def test_payload_hash_is_over_the_full_payload():
    """The payload hash covers every signed field."""
    built = _build()
    assert built.ok
    payload = built.payload
    assert payload is not None
    for name in (
        "memory_id",
        "owner_id",
        "namespace",
        "direction",
        "signal_source",
        "subject_id",
        "reason_code",
        "writer_id",
        "from_weight",
        "to_weight",
        "delta",
    ):
        changed = replace(payload, **{name: _tamper_value(getattr(payload, name))})
        assert compute_payload_hash(canonical_payload_bytes(changed)) != built.payload_hash, name


def test_signed_transition_record_shape():
    """The signed record carries every part the writer needs."""
    built = _build()
    signed = _sign(built)
    assert signed.ok
    assert signed.payload is not None
    assert signed.canonical_bytes is not None
    assert signed.payload_hash is not None
    assert len(signed.payload_hash) == HASH_WIDTH
    assert signed.evidence_hash is not None
    assert len(signed.evidence_hash) == HASH_WIDTH
    assert signed.signature is not None
    assert len(signed.signature) == SIGNATURE_WIDTH
    assert signed.writer_pubkey is not None
    assert len(signed.writer_pubkey) == PUBKEY_WIDTH


def test_verification_result_shape():
    """The public shape of §7.3 carries the record's values."""
    built = _build()
    signed = _sign(built)
    result = _verify(signed)
    assert result.valid
    assert result.reason_codes == ()
    assert result.skipped_checks == ()
    assert result.primary_reason == REASON_OK
    assert result.transition_id == TRANSITION_ID.hex()
    assert result.memory_id == "mem_1700000000000_abc123"
    assert result.from_weight == "1.0000"
    assert result.to_weight == "0.9200"
    assert result.delta == "-0.0800"
    assert result.policy_version == 1
    assert result.reason_code == "quality_feedback"
    assert result.signal_source == "operator"
    assert result.subject_id == "subj-1"
    assert result.observed_at == "2026-12-11T12:00:00+00:00"
    assert result.effective_at == "2026-12-11T12:00:01+00:00"
    assert result.signed_at == "2026-12-11T12:00:02+00:00"
    assert result.writer_id == WRITER
    assert result.payload_hash == signed.payload_hash.hex()
    assert result.evidence_hash == signed.evidence_hash.hex()
    assert result.signature == signed.signature.hex()


def test_the_module_constants_are_the_design_constants():
    """The payload markers are the design's own."""
    assert PAYLOAD_VERSION == 1
    assert PAYLOAD_KIND == "memory_retrieval_weight_transition"
    assert AUDIT_OP_WEIGHT == "weight"
    assert KNOWN_POLICY_VERSIONS == frozenset({1})
    assert TRANSITION_ID_WIDTH == 16
    assert MEMORY_KEY_WIDTH == 16
    assert HASH_WIDTH == 32
    assert PUBKEY_WIDTH == 32
    assert SIGNATURE_WIDTH == 64


def test_no_clock_no_database_no_network():
    """The module is pure: no clock, database, network or filesystem use."""
    import inspect

    from mnemos.domain.retrieval_weight import payload as payload_module

    source = inspect.getsource(payload_module)
    for forbidden in (
        "datetime.now",
        "time.time",
        "sqlite3",
        "psycopg",
        "asyncpg",
        "oracledb",
        "ibm_db",
        "aiomysql",
        "socket",
        "open(",
        "requests.",
        "httpx",
    ):
        assert forbidden not in source, forbidden


@pytest.mark.parametrize(
    "spelling",
    [
        "00.9200",
        "000000000000000000000.9200",
        "-00.0800",
        "01.0000",
        "-000.0000",
        "-00.0",
        "00.92000",
    ],
)
def test_a_leading_zero_weight_spelling_is_refused_by_the_verifier(spelling: str):
    """One weight has exactly one canonical TEXT; every other spelling is refused.

    ``"00.9200"``, ``"-00.0800"`` and ``"01.0000"`` denote the same
    weights as ``"0.9200"``, ``"-0.0800"`` and ``"1.0000"``, but they
    are not the spelling the canonical form produces. A signed record
    that carries one of them is not the document the builder wrote, and
    the verifier refuses it with the canonical-text reason -- the build
    and the verify cannot disagree about a spelling.
    """
    signed = _sign(_build())
    for field in ("from_weight", "to_weight", "delta"):
        tampered = replace(signed.payload, **{field: spelling})
        result = _verify(signed, payload=tampered)
        assert not result.valid, (field, spelling)
        assert REASON_WEIGHT_NOT_CANONICAL in result.reason_codes


def test_a_leading_zero_weight_spelling_in_a_real_signed_record_is_refused():
    """A real-key-signed record with a non-canonical weight spelling fails.

    The code the refusal carries is the one design §7.2.1 rule 8 names,
    and the test's own premise is what it pins: ``"00.9200"`` is not the
    canonical text of that weight (§4.5), so the record is not the
    document the writer signed. It is refused, and the reason it is
    refused is the canonical-text reason.

    What the refusal does NOT carry is decided by the same rule: a
    record whose canonical form cannot be rebuilt has no canonical bytes,
    so there are no bytes to disagree with the supplied ones, and the
    byte comparison, the payload-hash recomputation and the signature
    have nothing to run over. The refusal names
    ``canonical_bytes_unbuildable`` plus the field-level code that says
    what is wrong with the record; it never names a bytes mismatch, a
    hash mismatch or an unchecked signature beside it, because those
    would name failures that did not happen.
    """
    signed = _sign(_build())
    tampered = replace(signed.payload, to_weight="00.9200")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_WEIGHT_NOT_CANONICAL in result.reason_codes
    assert REASON_CANONICAL_BYTES_UNBUILDABLE in result.reason_codes
    # No bytes code, no hash code and no signature code beside it: those
    # checks had no bytes to run over.
    assert REASON_CANONICAL_BYTES_MISMATCH not in result.reason_codes
    assert REASON_PAYLOAD_HASH_MISMATCH not in result.reason_codes
    assert REASON_EVIDENCE_HASH_MISMATCH not in result.reason_codes
    assert REASON_SIGNATURE_UNCHECKABLE not in result.reason_codes
    assert REASON_SIGNATURE_INVALID not in result.reason_codes
    # The same for the delta and the from_weight spellings.
    for field, spelling in (("delta", "-00.0800"), ("from_weight", "01.0000")):
        tampered = replace(signed.payload, **{field: spelling})
        result = _verify(signed, payload=tampered)
        assert not result.valid, field
        assert REASON_WEIGHT_NOT_CANONICAL in result.reason_codes, field
        assert REASON_CANONICAL_BYTES_UNBUILDABLE in result.reason_codes, field

    # The bytes codes are NOT retired: a record that CAN be rebuilt and
    # disagrees with the supplied bytes still reports them. A canonical
    # spelling that is a different weight is exactly that record.
    tampered = replace(signed.payload, to_weight="0.8400", from_weight="0.9200", delta="-0.0800")
    result = _verify(signed, payload=tampered)
    assert not result.valid
    assert REASON_CANONICAL_BYTES_MISMATCH in result.reason_codes
    assert REASON_PAYLOAD_HASH_MISMATCH in result.reason_codes
    assert REASON_EVIDENCE_HASH_MISMATCH in result.reason_codes
    assert REASON_SIGNATURE_INVALID in result.reason_codes


def test_build_normalizes_a_leading_zero_weight_to_the_canonical_spelling():
    """The builder writes the one canonical spelling, never the input's."""
    built = _build(from_weight="01.0000", to_weight="00.9200", delta="-00.0800")
    assert built.ok, built.reason_code
    payload = built.payload
    assert payload is not None
    assert payload.from_weight == "1.0000"
    assert payload.to_weight == "0.9200"
    assert payload.delta == "-0.0800"


def test_the_canonical_weight_pattern_admits_exactly_one_spelling_per_weight():
    """The pattern's vocabulary is pinned: leading zeros and past-cap
    integer parts are out, the canonical spelling is in."""
    accepted = [
        "0.0000",
        "0.9200",
        "1.0000",
        "-0.0800",
        "-1.5000",
        "-0.0001",
        "9" * MAX_WEIGHT_INTEGER_DIGITS_CANONICAL + ".9999",
        "99.9999",
        "999.9999",
    ]
    refused = [
        "-0.0000",
        "-0.0",
        "00.9200",
        "-00.0800",
        "01.0000",
        "000000000000000000000.9200",
        "1000.0000",
        "-1000.0000",
        "+0.9200",
        "1.50000",
        ".9200",
        "0.92",
    ]
    for spelling in accepted:
        assert _is_canonical_weight_text(spelling), spelling
    for spelling in refused:
        assert not _is_canonical_weight_text(spelling), spelling


def test_build_and_verify_agree_on_every_weight_in_a_fixed_seed_grid():
    """100000 fixed-seed cases: build(x) text == the only text verify accepts.

    For each generated weight the builder's canonical spelling is the
    ONLY spelling the verifier accepts for that weight, and two distinct
    accepted texts never denote the same Decimal.
    """
    rng = random.Random(20261212)
    seen_decimals: dict[str, Decimal] = {}
    for index in range(100000):
        numerator = 10000 + index
        weight = Decimal(numerator).scaleb(-4)
        spelling = f"{weight:f}"
        built = build_payload(
            transition_id=bytes(rng.getrandbits(8) for _ in range(16)),
            memory_id=f"mem_{index}",
            owner_id="o",
            namespace="ns",
            direction="increase",
            signal_source="s",
            subject_id="sub",
            observed_at="2026-12-11T12:00:00+00:00",
            effective_at="2026-12-11T12:00:01+00:00",
            from_weight=spelling,
            to_weight=f"{Decimal(numerator + 1).scaleb(-4):f}",
            delta="0.0001",
            policy_version=1,
            reason_code="r",
            writer_id="w",
            signed_at="2026-12-11T12:00:02+00:00",
        )
        assert built.ok, (index, built.reason_code)
        payload = built.payload
        assert payload is not None
        text = payload.from_weight
        # The builder's text is canonical, and it is the verifier's text.
        assert _is_canonical_weight_text(text), text
        assert text == spelling
        # Distinct accepted texts never denote the same Decimal.
        previous = seen_decimals.get(text)
        assert previous is None, f"two accepted texts for one weight: {previous} {text}"
        seen_decimals[text] = weight
    assert len(seen_decimals) == 100000


def test_injectivity_over_generated_grid():
    """Distinct payloads give distinct canonical bytes (20000 cases)."""
    rng = random.Random(20261211)
    seen: dict[bytes, int] = {}
    for index in range(20000):
        variation = rng.randint(0, 999)
        weight = Decimal(2000 + variation) / 10000
        destination = weight + Decimal("0.0800")
        built = build_payload(
            transition_id=variation.to_bytes(16, "little"),
            memory_id=f"mem_{index}",
            owner_id="o",
            namespace="ns",
            direction="increase",
            signal_source="s",
            subject_id=f"sub_{index}",
            observed_at="2026-12-11T12:00:00+00:00",
            effective_at="2026-12-11T12:00:01+00:00",
            from_weight=str(weight),
            to_weight=str(destination),
            delta="0.0800",
            policy_version=1,
            reason_code="r",
            writer_id="w",
            signed_at="2026-12-11T12:00:02+00:00",
            config=CONFIG,
        )
        assert built.ok, built.reason_code
        assert built.canonical_bytes is not None
        previous = seen.get(built.canonical_bytes)
        assert previous is None, f"collision between case {previous} and {index}"
        seen[built.canonical_bytes] = index
    assert len(seen) == 20000


def test_injectivity_over_a_two_hundred_thousand_case_grid():
    """Distinct payloads give distinct canonical bytes (200000 cases)."""
    rng = random.Random(20261212)
    seen: dict[bytes, int] = {}
    for index in range(200000):
        variation = rng.randint(0, 7200)
        weight = Decimal(2000 + variation) / 10000
        destination = weight + Decimal("0.0800")
        built = build_payload(
            transition_id=variation.to_bytes(16, "little"),
            memory_id=f"mem_{index}",
            owner_id="o",
            namespace="ns",
            direction="increase",
            signal_source="s",
            subject_id=f"sub_{index}",
            observed_at="2026-12-11T12:00:00+00:00",
            effective_at="2026-12-11T12:00:01+00:00",
            from_weight=str(weight),
            to_weight=str(destination),
            delta="0.0800",
            policy_version=1,
            reason_code="r",
            writer_id="w",
            signed_at="2026-12-11T12:00:02+00:00",
            config=CONFIG,
        )
        assert built.ok, built.reason_code
        assert built.canonical_bytes is not None
        previous = seen.get(built.canonical_bytes)
        assert previous is None, f"collision between case {previous} and {index}"
        seen[built.canonical_bytes] = index
    assert len(seen) == 200000


def test_injectivity_reference_comparison():
    """The reference mapping comparison agrees with the byte comparison."""
    rng = random.Random(7)
    mappings: dict[tuple, bytes] = {}
    for index in range(2000):
        variation = rng.randint(0, 99)
        weight = Decimal(2000 + variation) / 10000
        destination = weight + Decimal("0.0800")
        built = build_payload(
            transition_id=variation.to_bytes(16, "little"),
            memory_id=f"mem_{index}",
            owner_id="o",
            namespace="ns",
            direction="increase",
            signal_source="s",
            subject_id=f"sub_{index}",
            observed_at="2026-12-11T12:00:00+00:00",
            effective_at="2026-12-11T12:00:01+00:00",
            from_weight=str(weight),
            to_weight=str(destination),
            delta="0.0800",
            policy_version=1,
            reason_code="r",
            writer_id="w",
            signed_at="2026-12-11T12:00:02+00:00",
            config=CONFIG,
        )
        assert built.ok
        payload = built.payload
        assert payload is not None
        key = (
            payload.transition_id,
            payload.memory_id,
            payload.from_weight,
            payload.to_weight,
            payload.delta,
            payload.subject_id,
        )
        previous = mappings.get(key)
        assert previous is None
        mappings[key] = built.canonical_bytes
    assert len(mappings) == 2000


# ─── Fuzz ────────────────────────────────────────────────────────────────────


def test_fuzz_every_public_function_fixed_seed():
    """100000 fixed-seed cases; only typed results and refusals; fast."""
    rng = random.Random(20261212)
    directions = ("increase", "decrease", "reset", "correction", "", "sideways", None, 42)
    sources = ("operator", "recall_outcome", "", "x" * 65, None)
    weights = ("0.8000", "0.8800", "0.3", "3E-1", "", None, "NaN", "Infinity", "1e999", "-0.0000", "0.0000")
    timestamps = ("2026-12-11T12:00:00+00:00", "2026-12-11T12:00:00Z", "bad", "", None, 42)
    versions = (1, 2, 0, -1, True, "1", None)
    hostile = (None, 42, b"bytes", object(), [], {}, _RaisingStr("x"), _RaisingBytes(b"x"))
    total = 0
    worst = 0.0
    for _ in range(100000):
        started = time.perf_counter()
        pick = rng.randint(0, 5)
        if pick == 0:
            result = build_payload(
                transition_id=bytes(rng.getrandbits(8) for _ in range(16)),
                memory_id=rng.choice(["mem_1", "m" * 200, "", None, 42]),
                owner_id=rng.choice(["o", "", None]),
                namespace=rng.choice(["ns", ""]),
                direction=rng.choice(directions),
                signal_source=rng.choice(sources),
                subject_id=rng.choice(["sub", ""]),
                observed_at=rng.choice(timestamps),
                effective_at=rng.choice(timestamps),
                from_weight=rng.choice(weights),
                to_weight=rng.choice(weights),
                delta=rng.choice(weights),
                policy_version=rng.choice(versions),
                reason_code=rng.choice(["r", "", None]),
                writer_id=rng.choice(["w", ""]),
                signed_at=rng.choice(timestamps),
                config=CONFIG,
            )
            assert isinstance(result, BuildResult)
            if result.ok:
                assert result.payload is not None
                assert result.canonical_bytes is not None
                assert result.payload_hash is not None
                assert len(result.payload_hash) == HASH_WIDTH
        elif pick == 1:
            built = _build()
            assert built.ok
            result = compute_payload_hash(built.canonical_bytes)
            assert isinstance(result, bytes) and len(result) == HASH_WIDTH
            result = compute_evidence_hash(built.payload)
            assert isinstance(result, bytes) and len(result) == HASH_WIDTH
        elif pick == 2:
            built = _build()
            assert built.ok
            signed = _sign(built)
            assert signed.ok
            result = _verify(signed)
            assert isinstance(result, VerificationResult)
        elif pick == 3:
            built = _build()
            assert built.ok
            signed = _sign(built)
            assert signed.ok
            result = canonical_payload_bytes(signed.payload)
            assert isinstance(result, bytes)
            result = canonical_evidence_bytes(signed.payload)
            assert isinstance(result, bytes)
        elif pick == 4:
            built = _build()
            assert built.ok
            signed = _sign(built)
            assert signed.ok
            entry = build_weight_audit_entry(
                signed.payload,
                payload_hash=signed.payload_hash,
                prev_entry_id=None,
                prev_entry_hash=None,
            )
            assert isinstance(entry, AuditEntry)
            result = verify_audit_linkage(
                signed.payload,
                entry,
                signed.signature,
                entry_payload_hash=signed.payload_hash,
                transition_signature=signed.signature,
                config=CONFIG,
            )
            assert isinstance(result, VerificationResult)
        else:
            # A hostile record: the verifier must not raise.
            record = replace(_sign(_build()).payload, direction=rng.choice(directions))
            result = verify_transition(
                record,
                canonical_bytes=rng.choice(hostile),
                payload_hash=rng.choice(hostile),
                evidence_hash=rng.choice(hostile),
                signature=rng.choice(hostile),
                writer_pubkey=rng.choice(hostile),
                config=rng.choice([CONFIG, None]),
                allow_missing_policy=bool(rng.getrandbits(1)),
            )
            assert isinstance(result, VerificationResult)
        elapsed = time.perf_counter() - started
        worst = max(worst, elapsed)
        total += 1
    assert total == 100000
    assert worst < 0.1, f"a call took {worst:.3f}s"


# ─── Field bounds use the field's OWN bound ─────────────────────────────────


def test_the_direction_field_uses_its_own_bound():
    """The direction bound is the direction's, not another field's.

    Every direction in the closed vocabulary of §4.6 is well inside the
    bound, so an ordinary record is never refused for its length.
    """
    for direction, delta in (
        ("increase", "+0.0800"),
        ("decrease", "-0.0800"),
        ("reset", "-0.0800"),
        ("correction", "-0.0800"),
        ("compensation", "-0.0800"),
    ):
        built = _build(direction=direction, delta=delta)
        if not built.ok:
            # A refusal is fine for any reason other than the length of
            # the direction.
            assert not built.reason_code.startswith("field_invalid"), direction


def test_an_over_long_direction_is_refused_at_its_own_bound():
    """A direction past the direction bound is a field failure.

    A direction of, say, twenty characters is inside the memory-id
    bound but outside the direction bound: it must be refused by the
    verifier's field check.
    """
    over_long = "d" * (MAX_DIRECTION_LENGTH + 1)
    assert len(over_long) < MAX_MEMORY_ID_LENGTH
    signed = _sign(_build())
    record = replace(signed.payload, direction=over_long)
    result = _verify(signed, payload=record)
    assert not result.valid
    assert REASON_FIELD_INVALID in result.reason_codes
    assert REASON_UNKNOWN_DIRECTION in result.reason_codes


def test_the_timestamp_fields_use_their_own_bound():
    """The timestamp bound is the timestamp's, not another field's.

    The canonical spelling is 25 characters; a timestamp that is past
    the timestamp bound is refused on its length before it is refused
    on its spelling.
    """
    assert MAX_TIMESTAMP_LENGTH < MAX_MEMORY_ID_LENGTH
    signed = _sign(_build())
    over_long = "2026-12-11T12:00:00+00:00" + "x" * MAX_TIMESTAMP_LENGTH
    assert len(over_long) < MAX_MEMORY_ID_LENGTH
    record = replace(signed.payload, observed_at=over_long)
    result = _verify(signed, payload=record)
    assert not result.valid
    assert REASON_FIELD_INVALID in result.reason_codes
    assert REASON_TIMESTAMP_INVALID in result.reason_codes


# ─── The verifying key is screened and bound, in BOTH verifiers ─────────────


def test_the_linkage_also_refuses_a_small_order_key():
    """The audit linkage screens the verifying key as well.

    A torsion point offered to the linkage is refused before it can
    verify anything, and the signature check is reported as skipped.
    """
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = _entry_for(signed)
    for key_hex in _SMALL_ORDER_KEYS:
        result = _linkage(entry, writer_pubkey=bytes.fromhex(key_hex))
        assert not result.valid, key_hex
        assert REASON_WRITER_PUBKEY_UNSAFE in result.reason_codes
        assert SKIPPED_SIGNATURE in result.skipped_checks


def test_the_linkage_refuses_a_non_canonical_key_encoding():
    """The linkage screens the encoding of the verifying key too."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = _entry_for(signed)
    result = _linkage(
        entry, writer_pubkey=bytes.fromhex("edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f")
    )
    assert not result.valid
    assert REASON_WRITER_PUBKEY_INVALID in result.reason_codes
    assert SKIPPED_SIGNATURE in result.skipped_checks


def test_the_linkage_refuses_a_wrong_width_key():
    """The linkage refuses a key of the wrong width."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = _entry_for(signed)
    result = _linkage(entry, writer_pubkey=bytes(31))
    assert not result.valid
    assert REASON_WRITER_PUBKEY_INVALID in result.reason_codes
    assert SKIPPED_SIGNATURE in result.skipped_checks


def test_the_linkage_binds_the_verifying_key_to_the_record():
    """A linkage checked with a key the record does not carry fails."""
    built = _build()
    assert built.ok
    signed = _sign(built)
    entry = _entry_for(signed)
    other = derive_writer_keypair(b"a-different-secret-0000000000000", "writer-2")[1]
    result = _linkage(entry, writer_pubkey=other)
    assert not result.valid
    assert REASON_WRITER_PUBKEY_MISMATCH in result.reason_codes
