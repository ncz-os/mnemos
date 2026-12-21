"""Branch-coverage tests for the recall-receipt validators.

``verify_recall_receipt`` refuses malformed input with a reason code and
never raises. The ordinary cases live in ``tests/test_recall_receipts.py``;
this file drives each refusal branch the main suite does not hit and
asserts the specific reason code and returned state.
"""

from __future__ import annotations

import base64
import copy
import hashlib
from datetime import datetime, timezone

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.audit import receipts
from mnemos.audit.receipts import (
    REASON_PAYLOAD_MALFORMED,
    REASON_RECEIPT_MALFORMED,
    REASON_REQUEST_MALFORMED,
    REASON_RESULTS_MALFORMED,
    issue_recall_receipt,
    verify_recall_receipt,
)

SEED = hashlib.sha256(b"recall-receipt-branch-root").digest()
ISSUED = datetime(2026, 12, 12, 10, 30, 0, 123456, tzinfo=timezone.utc)
RESULTS = [("mem_a", "first returned content"), ("mem_b", None)]


def _private(seed: bytes = SEED) -> Ed25519PrivateKey:
    return Ed25519PrivateKey.from_private_bytes(seed)


def _public(seed: bytes = SEED) -> bytes:
    return _private(seed).public_key().public_bytes_raw()


def _receipt(results=RESULTS, **overrides):
    params = dict(
        results=results,
        query="what did we decide",
        principal="alice",
        private_key=_private(),
        issued_at=ISSUED,
        receipt_id="0123456789abcdef0123456789abcdef",
        namespace="default",
        category=None,
        tags=None,
        limit=2,
        mode="lexical",
        request_salt="0" * 32,
    )
    params.update(overrides)
    return issue_recall_receipt(**params)


def _resigned(receipt, **payload_overrides):
    """Replace the payload and re-sign it, so only the shape under test differs."""
    payload = copy.deepcopy(receipt["payload"])
    payload.update(payload_overrides)
    signature = _private().sign(receipts.canonical_receipt_bytes(payload))
    out = dict(receipt)
    out["payload"] = payload
    out["signature"] = base64.b64encode(signature).decode("ascii")
    return out


# ---------- build_recall_receipt_payload arguments ----------


@pytest.mark.parametrize("key", [b"", b"\x01" * 31, b"\x01" * 33, b"\x01" * 64])
def test_a_signer_key_that_is_not_32_bytes_is_refused(key) -> None:
    with pytest.raises(ValueError) as caught:
        receipts.build_recall_receipt_payload(
            results=RESULTS,
            query="q",
            principal="alice",
            signer_public_key=key,
        )
    assert str(caught.value) == "signer_public_key must be 32 bytes"


def test_a_naive_issued_at_is_refused() -> None:
    with pytest.raises(ValueError) as caught:
        receipts.build_recall_receipt_payload(
            results=RESULTS,
            query="q",
            principal="alice",
            signer_public_key=_public(),
            issued_at=datetime(2026, 12, 12, 10, 30, 0),
        )
    assert str(caught.value) == "issued_at must be timezone-aware"


# ---------- payload shape refusals ----------


def test_a_receipt_id_that_is_not_a_string_is_payload_malformed() -> None:
    receipt = _resigned(_receipt(), receipt_id=17)
    outcome = verify_recall_receipt(receipt, public_key=_public())
    assert outcome.valid is False
    assert outcome.reasons == (REASON_PAYLOAD_MALFORMED,)
    assert outcome.receipt_id is None


def test_an_issued_at_that_is_not_a_string_is_payload_malformed() -> None:
    receipt = _resigned(_receipt(), issued_at=1234567890)
    outcome = verify_recall_receipt(receipt, public_key=_public())
    assert outcome.valid is False
    assert outcome.reasons == (REASON_PAYLOAD_MALFORMED,)


def test_a_principal_that_is_not_a_string_is_payload_malformed() -> None:
    receipt = _resigned(_receipt(), principal=None)
    outcome = verify_recall_receipt(receipt, public_key=_public())
    assert outcome.valid is False
    assert outcome.reasons == (REASON_PAYLOAD_MALFORMED,)


@pytest.mark.parametrize("item", ["not-a-mapping", 42, ["rank", "id", "content_sha256"]])
def test_a_result_entry_of_the_wrong_shape_is_payload_malformed(item) -> None:
    receipt = _resigned(_receipt(), results=[item])
    outcome = verify_recall_receipt(receipt, public_key=_public())
    assert outcome.valid is False
    assert outcome.reasons == (REASON_PAYLOAD_MALFORMED,)


def test_a_result_entry_with_an_extra_key_is_payload_malformed() -> None:
    receipt = _receipt()
    entry = dict(receipt["payload"]["results"][0], extra="x")
    receipt = _resigned(receipt, results=[entry, receipt["payload"]["results"][1]])
    outcome = verify_recall_receipt(receipt, public_key=_public())
    assert outcome.valid is False
    assert outcome.reasons == (REASON_PAYLOAD_MALFORMED,)


# ---------- the results a caller holds ----------


def test_a_returned_mapping_with_a_bad_content_hash_is_results_malformed() -> None:
    receipt = _receipt()
    returned = [{"id": "mem_a", "content_sha256": "not-hex"}, {"id": "mem_b", "content": None}]
    outcome = verify_recall_receipt(receipt, public_key=_public(), results=returned)
    assert outcome.valid is False
    assert outcome.signature_valid is True
    assert outcome.results_match is False
    assert outcome.reasons == (REASON_RESULTS_MALFORMED,)


def test_a_returned_pair_with_a_non_string_id_is_results_malformed() -> None:
    receipt = _receipt()
    returned = [(123, "first returned content"), ("mem_b", None)]
    outcome = verify_recall_receipt(receipt, public_key=_public(), results=returned)
    assert outcome.valid is False
    assert outcome.results_match is False
    assert outcome.reasons == (REASON_RESULTS_MALFORMED,)


# ---------- the request a receipt answers ----------


def test_a_request_mapping_that_is_too_wide_is_refused() -> None:
    receipt = _receipt()
    request = {f"field_{index}": index for index in range(21)}
    outcome = verify_recall_receipt(receipt, public_key=_public(), request=request)
    assert outcome.valid is False
    assert outcome.request_match is False
    assert outcome.reasons == (REASON_REQUEST_MALFORMED,)


def test_a_request_with_a_long_tag_list_is_refused() -> None:
    receipt = _receipt()
    request = {
        "namespace": "default",
        "category": None,
        "tags": [f"t{i}" for i in range(101)],
        "limit": 2,
        "mode": "lexical",
    }
    outcome = verify_recall_receipt(receipt, public_key=_public(), request=request)
    assert outcome.valid is False
    assert outcome.request_match is False
    assert outcome.reasons == (REASON_REQUEST_MALFORMED,)


@pytest.mark.parametrize(
    "bad_scalar",
    [["a", "list"], {"a": 1}, b"bytes"],
)
def test_a_request_scalar_of_the_wrong_type_is_refused(bad_scalar) -> None:
    receipt = _receipt()
    request = {"namespace": bad_scalar, "category": None, "tags": None, "limit": 2, "mode": "lexical"}
    outcome = verify_recall_receipt(receipt, public_key=_public(), request=request)
    assert outcome.valid is False
    assert outcome.request_match is False
    assert outcome.reasons == (REASON_REQUEST_MALFORMED,)


def test_a_request_scalar_that_is_too_long_is_refused() -> None:
    receipt = _receipt()
    request = {"namespace": "default", "category": "c" * 201, "tags": None, "limit": 2, "mode": "lexical"}
    outcome = verify_recall_receipt(receipt, public_key=_public(), request=request)
    assert outcome.valid is False
    assert outcome.request_match is False
    assert outcome.reasons == (REASON_REQUEST_MALFORMED,)


def test_a_request_that_raises_while_reading_is_refused() -> None:
    """A mapping whose own accessors raise is reported malformed, never raised."""

    class _Exploding(dict):
        def get(self, key, default=None):
            raise ValueError("unreadable request")

    receipt = _receipt()
    outcome = verify_recall_receipt(receipt, public_key=_public(), request=_Exploding())
    assert outcome.valid is False
    assert outcome.request_match is False
    assert outcome.reasons == (REASON_REQUEST_MALFORMED,)


def test_the_matching_request_still_verifies() -> None:
    """The control case: the request the receipt was issued for matches."""
    receipt = _receipt()
    request = {"namespace": "default", "category": None, "tags": None, "limit": 2, "mode": "lexical"}
    outcome = verify_recall_receipt(receipt, public_key=_public(), request=request)
    assert outcome.valid is True
    assert outcome.request_match is True
    assert outcome.reasons == ()


# ---------- the verifier refuses, never raises ----------


def test_a_receipt_that_raises_while_verifying_is_refused() -> None:
    """Any failure inside the verifier becomes receipt_malformed, not an exception."""
    outcome = verify_recall_receipt(None, public_key=_public())
    assert outcome.valid is False
    assert outcome.reasons == (REASON_RECEIPT_MALFORMED,)

    class _Exploding(dict):
        def get(self, key, default=None):
            raise RuntimeError("unreadable receipt")

    outcome = verify_recall_receipt(_Exploding(payload={}, signature="", algorithm="Ed25519"), public_key=_public())
    assert outcome.valid is False
    assert outcome.reasons == (REASON_RECEIPT_MALFORMED,)


@pytest.mark.parametrize("value", [None, 123, b"AAAA", ["AAAA"]])
def test_b64_exact_rejects_values_that_are_not_text(value):
    assert receipts._b64_exact(value, 3) is None


def test_b64_exact_accepts_text_of_the_exact_width_only():
    encoded = base64.b64encode(b"abc").decode()
    assert receipts._b64_exact(encoded, 3) == b"abc"
    assert receipts._b64_exact(encoded, 4) is None


def test_an_unexpected_verifier_error_is_refused_not_raised(monkeypatch):
    def boom(*args, **kwargs):
        raise RuntimeError("verifier internals failed")

    monkeypatch.setattr(receipts, "_verify", boom)
    result = verify_recall_receipt({}, public_key=_public(), results=RESULTS)
    assert result.valid is False
    assert result.signature_valid is False
    assert result.results_match is None
    assert result.request_match is None
    assert result.reasons == (REASON_RECEIPT_MALFORMED,)
