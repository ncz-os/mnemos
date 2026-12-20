"""Unit tests for the enrollment and rotation proof helpers (V8-O08 J7).

The proofs are Ed25519 signatures over canonical bytes. Ed25519 signing is
deterministic, so a fixed test seed gives fixed proof text: the golden values
below pin the signed bytes, which makes any change to the payload layout (a
field added, renamed or reordered) a visible failure instead of a silent
wire-format break.
"""

from __future__ import annotations

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.agent_identity.crypto import (
    AgentIdentityCryptoError,
    build_enrollment_proof,
    build_rotation_proof,
    decode_proof_signature,
    public_key_bytes,
    verify_enrollment_proof,
    verify_rotation_proof,
)

import pytest

AUDIENCE = "mnemos"
STAMP = 1700000000
SEED = bytes(range(32))

# Proof text produced by the pre-refactor builders for the fixed inputs in
# _enroll / _rotate below.
GOLDEN_ENROLL = "0MgIYDh0L-YDT8jj_rFum_JK_eetnGXzTHcR8mggCxOoeqSSoIhCr91tXebI9Wy2DadXf_z2eO3Fw4bukFp_DQ"
GOLDEN_ROTATE = "eo837y-rRQ9clq5SGsxDUssZ8KItvyKyr5pvohCbbV_2QJbj3rr8f6F_8llHVWbwbzwbn2KV3DWDbVRsBI2UBA"


def _pair() -> tuple[Ed25519PrivateKey, bytes]:
    generated = Ed25519PrivateKey.from_private_bytes(SEED)
    return generated, public_key_bytes(generated)


def _enroll(**over):
    generated, public = _pair()
    args = dict(
        agent_id="agent-one",
        user_id="alice",
        public_key=public,
        audience=AUDIENCE,
        timestamp=STAMP,
    )
    args.update(over)
    return build_enrollment_proof(private_key=generated, **args), args


def _rotate(**over):
    generated, public = _pair()
    args = dict(
        agent_id="agent-one",
        public_key=public,
        audience=AUDIENCE,
        timestamp=STAMP,
        expected_key_version=3,
    )
    args.update(over)
    return build_rotation_proof(private_key=generated, **args), args


def test_enrollment_proof_bytes_are_stable() -> None:
    proof, _ = _enroll()
    assert proof == GOLDEN_ENROLL


def test_rotation_proof_bytes_are_stable() -> None:
    proof, _ = _rotate()
    assert proof == GOLDEN_ROTATE


def test_round_trips_verify() -> None:
    proof, args = _enroll()
    assert verify_enrollment_proof(proof=proof, **args) is True
    proof, args = _rotate()
    assert verify_rotation_proof(proof=proof, **args) is True


def test_enrollment_proof_is_not_a_rotation_proof_and_back() -> None:
    enroll_proof, enroll_args = _enroll()
    rotate_proof, rotate_args = _rotate()
    # Same agent, key, audience and instant: only the kind/method/path differ.
    assert verify_rotation_proof(proof=enroll_proof, **rotate_args) is False
    assert verify_enrollment_proof(proof=rotate_proof, **enroll_args) is False


def test_enrollment_proof_binds_every_field() -> None:
    proof, args = _enroll()
    other_generated = Ed25519PrivateKey.from_private_bytes(bytes(reversed(range(32))))
    for field, value in (
        ("agent_id", "agent-two"),
        ("user_id", "bob"),
        ("audience", "elsewhere"),
        ("timestamp", STAMP + 1),
        ("public_key", public_key_bytes(other_generated)),
    ):
        changed = dict(args)
        changed[field] = value
        assert verify_enrollment_proof(proof=proof, **changed) is False, field


def test_rotation_proof_binds_agent_path_audience_and_instant() -> None:
    proof, args = _rotate()
    for field, value in (
        ("agent_id", "agent-two"),
        ("audience", "elsewhere"),
        ("timestamp", STAMP + 1),
    ):
        changed = dict(args)
        changed[field] = value
        assert verify_rotation_proof(proof=proof, **changed) is False, field


def test_rotation_proof_is_bound_to_the_expected_key_version() -> None:
    proof, args = _rotate(expected_key_version=3)
    assert verify_rotation_proof(proof=proof, **args) is True
    for other in (1, 2, 4):
        changed = dict(args)
        changed["expected_key_version"] = other
        assert verify_rotation_proof(proof=proof, **changed) is False, other


def test_rotation_version_must_be_a_positive_integer() -> None:
    generated, public = _pair()
    for bad in (0, -1, True, "3", None):
        with pytest.raises(AgentIdentityCryptoError):
            build_rotation_proof(
                agent_id="agent-one",
                public_key=public,
                audience=AUDIENCE,
                timestamp=STAMP,
                private_key=generated,
                expected_key_version=bad,  # type: ignore[arg-type]
            )
    proof, args = _rotate()
    args["expected_key_version"] = 0
    assert verify_rotation_proof(proof=proof, **args) is False


def test_builders_refuse_a_mismatched_private_key() -> None:
    _, public = _pair()
    stranger = Ed25519PrivateKey.from_private_bytes(bytes(reversed(range(32))))
    with pytest.raises(AgentIdentityCryptoError):
        build_enrollment_proof(
            agent_id="agent-one",
            user_id="alice",
            public_key=public,
            audience=AUDIENCE,
            timestamp=STAMP,
            private_key=stranger,
        )
    with pytest.raises(AgentIdentityCryptoError):
        build_rotation_proof(
            agent_id="agent-one",
            public_key=public,
            audience=AUDIENCE,
            timestamp=STAMP,
            private_key=stranger,
            expected_key_version=1,
        )


def test_enrollment_proof_bounds_user_id_with_its_own_limit() -> None:
    from mnemos.agent_identity import crypto as mod

    # The principal is capped by the user-id bound, not the audience bound.
    assert mod.MAX_USER_ID_LENGTH > 0
    long_user = "u" * (mod.MAX_USER_ID_LENGTH + 1)
    with pytest.raises(AgentIdentityCryptoError, match="user_id"):
        _enroll(user_id=long_user)
    proof, args = _enroll(user_id="u" * mod.MAX_USER_ID_LENGTH)
    assert verify_enrollment_proof(proof=proof, **args) is True
    assert verify_enrollment_proof(proof=proof, **{**args, "user_id": long_user}) is False


def test_decode_proof_signature_accepts_only_the_canonical_text() -> None:
    assert decode_proof_signature(GOLDEN_ENROLL) is not None
    assert len(decode_proof_signature(GOLDEN_ENROLL) or b"") == 64
    for bad in ("", "AAAA", GOLDEN_ENROLL + "=", GOLDEN_ENROLL[:-1], 5, None):
        assert decode_proof_signature(bad) is None  # type: ignore[arg-type]


def test_verify_never_raises_on_hostile_input() -> None:
    _, args = _enroll()
    assert verify_enrollment_proof(proof=object(), **args) is False  # type: ignore[arg-type]
    assert verify_enrollment_proof(proof=GOLDEN_ENROLL, **{**args, "user_id": ""}) is False
    assert verify_enrollment_proof(proof=GOLDEN_ENROLL, **{**args, "public_key": "not-bytes"}) is False
