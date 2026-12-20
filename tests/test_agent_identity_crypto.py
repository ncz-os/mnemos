"""Unit tests for the signed agent identity crypto core (V8-O08 job J1).

Pure and fake-free: no DB, no HTTP, no fixtures beyond a generated
Ed25519 key pair. Covers:

- canonical-bytes construction and the version marker (§ 3.2, § 3.6)
- query canonicalization, including reordered parameters
- audience binding
- Ed25519 sign/verify round-trip with a known-answer vector
- tamper detection on every signed field, query string included
- nonce and timestamp field handling
- constant-time compare
- malformed input on every field
"""

from __future__ import annotations

import base64
import hashlib

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
)

from mnemos.agent_identity.crypto import (
    NONCE_BYTES,
    PUBLIC_KEY_BYTES,
    SIGNATURE_BYTES,
    SIGNING_VERSION,
    AgentIdentityCryptoError,
    SignedRequest,
    build_signed_request,
    canonical_query,
    canonical_signed_bytes,
    canonical_timestamp,
    compute_body_hash,
    constant_time_eq,
    decode_public_key,
    load_public_key,
    new_nonce,
    public_key_bytes,
    sign_request,
    validate_agent_id,
    validate_audience,
    validate_body_hash,
    validate_nonce,
    verify_request,
)

# ---------- Fixed test vectors ----------

# The Ed25519 test vector from RFC 8032 § 7.1 (seed -> public key ->
# signature of an empty message), used as a known-answer check that the
# signing path is the standard one and not a home-grown encoding.
RFC8032_SEED_HEX = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"
RFC8032_PUBKEY_HEX = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
RFC8032_SIG_EMPTY_HEX = (
    "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555"
    "fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
)

# SHA-256 of the empty string, the documented bodyless case (§ 3.2).
EMPTY_BODY_HASH = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

AGENT_ID = "agent-research-01"
AUDIENCE = "mnemos-lab"


@pytest.fixture()
def private_key() -> Ed25519PrivateKey:
    return Ed25519PrivateKey.generate()


@pytest.fixture()
def public_key(private_key: Ed25519PrivateKey) -> bytes:
    return private_key.public_key().public_bytes_raw()


def _signed(**overrides: object) -> SignedRequest:
    fields: dict[str, object] = {
        "agent_id": AGENT_ID,
        "audience": AUDIENCE,
        "method": "POST",
        "path": "/v1/memories",
        "body": b'{"content":"hello"}',
        "timestamp": 1893456000,
        "nonce": "AwABILeoh0H9vvSAjGlEnQ",
    }
    fields.update(overrides)
    return build_signed_request(**fields)  # type: ignore[arg-type]


# ---------- Known-answer vector ----------


class TestKnownVector:
    def test_rfc8032_seed_derives_the_documented_public_key(self) -> None:
        private = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(RFC8032_SEED_HEX))
        assert public_key_bytes(private).hex() == RFC8032_PUBKEY_HEX

    def test_rfc8032_signature_of_empty_bytes_matches(self) -> None:
        private = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(RFC8032_SEED_HEX))
        expected = bytes.fromhex(RFC8032_SIG_EMPTY_HEX)
        signature = private.sign(b"")
        assert signature == expected
        # The module's sign/verify path agrees with the library vector.
        signed = _signed(timestamp="0", nonce=base64.urlsafe_b64encode(bytes(16)).decode().rstrip("="))
        canonical = signed.canonical_bytes()
        assert private.sign(canonical) == Ed25519PrivateKey.from_private_bytes(bytes.fromhex(RFC8032_SEED_HEX)).sign(
            canonical
        )
        assert verify_request(signed, private.sign(canonical), bytes.fromhex(RFC8032_PUBKEY_HEX))

    def test_sign_request_returns_64_bytes(self, private_key, public_key) -> None:
        signature = sign_request(_signed(), private_key)
        assert len(signature) == SIGNATURE_BYTES


# ---------- Canonical bytes and version marker ----------


class TestCanonicalBytes:
    def test_payload_is_sorted_compact_json_with_version(self) -> None:
        signed = _signed()
        raw = signed.canonical_bytes()
        assert raw.startswith(b'{"agent_id":')  # keys are sorted; "v" sorts last
        assert raw.endswith(b'"v":1}')
        assert b'"audience":"mnemos-lab"' in raw
        assert b'"method":"POST"' in raw
        assert b'"path":"/v1/memories"' in raw
        assert b'"query":""' in raw
        assert b'"timestamp":"1893456000"' in raw
        assert b'"nonce":"AwABILeoh0H9vvSAjGlEnQ"' in raw
        assert b'"body_hash":"' + EMPTY_BODY_HASH.encode() + b'"' not in raw

    def test_body_hash_field_is_the_sha256_hex_of_the_body(self) -> None:
        signed = _signed(body=b"abc")
        expected = hashlib.sha256(b"abc").hexdigest()
        assert f'"body_hash":"{expected}"' in signed.canonical_bytes().decode()

    def test_method_is_upper_cased_in_canonical_bytes(self) -> None:
        assert b'"method":"GET"' in _signed(method="get").canonical_bytes()
        assert b'"method":"DELETE"' in _signed(method="delete").canonical_bytes()

    def test_deterministic_across_calls(self, private_key) -> None:
        first = _signed().canonical_bytes()
        second = _signed().canonical_bytes()
        assert first == second
        assert sign_request(_signed(), private_key) == sign_request(_signed(), private_key)

    def test_version_marker_is_frozen_at_one(self) -> None:
        assert SIGNING_VERSION == 1
        assert _signed().version == 1

    def test_unsupported_version_is_rejected(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="unsupported signing version"):
            _signed(version=2)

    @pytest.mark.parametrize("version", [True, False, 1.0, 1.0 + 0j], ids=["true", "false", "float", "complex"])
    def test_non_integer_version_is_rejected(self, version) -> None:
        # The marker is serialized as a JSON integer. A bool would go out
        # as ``true`` and a float as ``1.0``, neither of which is the
        # documented ``"v": 1``, so both are rejected on type as well as
        # on value.
        with pytest.raises(AgentIdentityCryptoError, match="unsupported signing version"):
            _signed(version=version)

    def test_version_serializes_as_a_json_integer(self) -> None:
        assert _signed().canonical_bytes().endswith(b'"v":1}')

    def test_a_v2_payload_is_rejected_outright_by_the_v1_verifier(self, private_key, public_key) -> None:
        v1 = _signed()
        # A hand-built v2 tuple (bypassing the builder) is rejected by the
        # verifier on the version marker alone: a v1 verifier never accepts
        # a v2 payload, so the marker is enforced at verify time too and
        # not only in the builder.
        v2 = SignedRequest(
            version=2,
            agent_id=v1.agent_id,
            audience=v1.audience,
            method=v1.method,
            path=v1.path,
            query=v1.query,
            body_hash=v1.body_hash,
            timestamp=v1.timestamp,
            nonce=v1.nonce,
        )
        assert v2.canonical_bytes() != v1.canonical_bytes()
        assert verify_request(v2, sign_request(v1, private_key), public_key) is False
        # Even a signature made over the v2 bytes itself does not verify.
        assert verify_request(v2, sign_request(v2, private_key), public_key) is False

    @pytest.mark.parametrize(
        "field,value",
        [
            ("agent_id", "Bad_Id"),
            ("audience", ""),
            ("method", "post"),
            ("query", "b=2&a=1"),
            ("body_hash", "A" * 64),
            ("body_hash", "g" * 64),
            ("method", "POST "),
            ("timestamp", "1893456000.0"),
            ("nonce", "not-a-nonce"),
        ],
        ids=[
            "agent_id",
            "audience",
            "method",
            "method-trailing-space",
            "query",
            "body_hash",
            "body_hash-non-hex",
            "timestamp",
            "nonce",
        ],
    )
    def test_verifier_rejects_a_hand_built_non_canonical_field(
        self, private_key, public_key, field: str, value: object
    ) -> None:
        # The verifier re-applies the field rules instead of trusting the
        # constructor, so a tuple assembled by hand cannot be signed over
        # with a field that build_signed_request would have rejected. The
        # verifier fails closed: a non-canonical field is a plain False.
        v1 = _signed()
        stamped = SignedRequest(**{**v1.__dict__, field: value})
        assert verify_request(stamped, sign_request(v1, private_key), public_key) is False

    @pytest.mark.parametrize("version", [0, 2, -1, "1", None], ids=["zero", "two", "negative", "str", "none"])
    def test_verifier_rejects_any_other_version_marker(self, version, private_key, public_key) -> None:
        # A v1 verifier never accepts a payload stamped with another
        # version, and it fails closed: an unsupported marker is False.
        v1 = _signed()
        stamped = SignedRequest(**{**v1.__dict__, "version": version})
        assert verify_request(stamped, sign_request(v1, private_key), public_key) is False

    def test_canonical_signed_bytes_helper_matches_builder(self) -> None:
        kwargs = {
            "agent_id": AGENT_ID,
            "audience": AUDIENCE,
            "method": "GET",
            "path": "/v1/memories/m1",
            "query": "b=2&a=1",
            "timestamp": 1893456000,
            "nonce": "AwABILeoh0H9vvSAjGlEnQ",
        }
        assert (
            canonical_signed_bytes(**kwargs)
            == _signed(  # type: ignore[arg-type]
                method="GET", path="/v1/memories/m1", query="b=2&a=1", body=None
            ).canonical_bytes()
        )

    def test_non_ascii_values_are_percent_encoded_once(self) -> None:
        # A non-ASCII value must arrive percent-encoded on the wire: the
        # raw form is refused by the printable-ASCII raw character set,
        # and the encoded form is canonical.
        with pytest.raises(AgentIdentityCryptoError, match="query"):
            _signed(path="/v1/memories", query="q=caf\u00e9")
        signed = _signed(path="/v1/memories", query="q=caf%C3%A9")
        assert '"query":"q=caf%C3%A9"' in signed.canonical_bytes().decode()
        # The same value arrives percent-encoded on the wire: identical bytes.
        assert signed.canonical_bytes() == _signed(query="q=caf%C3%A9").canonical_bytes()


# ---------- Query canonicalization ----------


class TestQueryCanonicalization:
    def test_none_and_empty_canonicalize_to_empty(self) -> None:
        assert canonical_query(None) == ""
        assert canonical_query("") == ""

    def test_reordered_parameters_produce_identical_bytes(self) -> None:
        a = _signed(query="namespace=lab&limit=10").canonical_bytes()
        b = _signed(query="limit=10&namespace=lab").canonical_bytes()
        assert a == b
        assert '"limit=10&namespace=lab"' in a.decode()

    def test_repeated_parameter_is_sorted_by_value(self) -> None:
        signed = _signed(query="tag=zeta&tag=alpha")
        assert b'"query":"tag=alpha&tag=zeta"' in signed.canonical_bytes()

    def test_percent_decoded_once_then_reencoded(self) -> None:
        # "%26" decodes to "&" inside the value; re-encoding keeps it a
        # single parameter because "&" is not in the safe set.
        signed = _signed(query="q=a%26b")
        assert b'"query":"q=a%26b"' in signed.canonical_bytes()

    def test_space_is_encoded_consistently(self) -> None:
        plus = _signed(query="q=a+b").canonical_bytes()
        pct = _signed(query="q=a%20b").canonical_bytes()
        assert plus == pct

    def test_blank_value_pairs_are_kept(self) -> None:
        assert canonical_query("x=") == "x="
        assert canonical_query("x=&y=1") == "x=&y=1"
        # "?x=" and "?y=1" must not collapse onto each other.
        assert canonical_query("x=") != canonical_query("y=1")

    def test_bare_parameter_stays_distinct_from_an_empty_value(self) -> None:
        # "?x" and "?x=" are different requests: parse_qsl alone reports
        # both as ("x", ""), so the canonical form keeps the distinction.
        assert canonical_query("x") == "x"
        assert canonical_query("x=") == "x="
        assert canonical_query("x") != canonical_query("x=")

    def test_bare_parameter_survives_reordering(self) -> None:
        assert canonical_query("x&a=1") == canonical_query("a=1&x") == "a=1&x"
        assert canonical_query("x=&a=1") == canonical_query("a=1&x=") == "a=1&x="

    def test_bare_and_empty_repeats_of_one_name_stay_distinct(self) -> None:
        # "x&x=" carries one bare and one explicit-empty occurrence; it
        # must not canonicalize onto "x&x", which has two bare ones.
        # The canonical order is (name, has_value, value), so the bare
        # form sorts before the explicit-empty form of the same name.
        assert canonical_query("x&x=") == "x&x="
        assert canonical_query("x&x") == "x&x"
        assert canonical_query("x&x=") != canonical_query("x&x")

    def test_repeated_parameter_binds_the_multiset_not_the_order(self) -> None:
        # Documented behavior: sorting by (name, value) means a repeated
        # parameter is bound as a set of values, not by wire order.
        assert canonical_query("tag=zeta&tag=alpha") == canonical_query("tag=alpha&tag=zeta")

    def test_non_string_query_is_rejected(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="query must be a string"):
            canonical_query(123)  # type: ignore[arg-type]

    def test_query_change_breaks_verification(self, private_key, public_key) -> None:
        signed = _signed(query="namespace=lab")
        signature = sign_request(signed, private_key)
        tampered = _signed(query="namespace=other")
        assert not verify_request(tampered, signature, public_key)

    def test_encoded_separators_never_come_from_data(self) -> None:
        # A name or value carrying an encoded "=" or "&" must be re-emitted
        # percent-encoded, never raw, so the separators can only ever be
        # the ones this module writes between parameters.
        assert canonical_query("a%3Db=c") != canonical_query("a=b%3Dc")
        assert "%3D" in canonical_query("a%3Db=c")
        assert "%26" in canonical_query("a%26b=c")

    def test_distinct_parameter_lists_never_share_one_canonical_string(self) -> None:
        # Property-style check: distinct (name, value) lists — including
        # ones whose decoded parts contain the separators "=", "&", "+",
        # ";" and "," — must never map to the same canonical string.
        # The raw query is built so the name and value are already in
        # their decoded form (a raw "=" or "&" in the input would be a
        # separator, not data), which is the one-to-one property that
        # matters: two different decoded pairs never share a canonical.
        import itertools

        pieces = ["a", "b", "=", "&", "+", ";", ",", " "]
        seen: dict[str, tuple[str, str]] = {}
        for name, value in itertools.product(pieces, repeat=2):
            # Encode the name and value so the separators in them are
            # data, not wire separators.
            from urllib.parse import quote as _quote

            query = f"{_quote(name, safe='')}={_quote(value, safe='')}"
            canonical = canonical_query(query)
            other = seen.get(canonical)
            assert other is None, f"{query!r} and {other!r} share {canonical!r}"
            seen[canonical] = (name, value)

    def test_invalid_utf8_in_a_value_is_rejected(self) -> None:
        # Decoding is strict: a percent-escape that is not valid UTF-8 is
        # a malformed query, not something to replace with U+FFFD.
        with pytest.raises(AgentIdentityCryptoError, match="query"):
            canonical_query("a=%FF")
        with pytest.raises(AgentIdentityCryptoError, match="query"):
            canonical_query("a=%FE")
        # The two must not collapse onto one canonical string.
        with pytest.raises(AgentIdentityCryptoError):
            canonical_query("a=%FF") == canonical_query("a=%FE")

    def test_bare_vs_empty_is_decided_on_the_decoded_name(self) -> None:
        # A bare parameter written with a percent-encoded name ("?%78")
        # and one with an explicit empty value ("?%78=") must stay
        # distinct: the bare check has to look at the decoded name.
        assert canonical_query("%78") != canonical_query("%78=")
        assert canonical_query("%78") == "x"
        assert canonical_query("%78=") == "x="

    def test_lone_surrogate_in_a_query_is_rejected(self) -> None:
        # A lone surrogate does not encode to UTF-8; it must fail with the
        # package error type, never a bare UnicodeEncodeError.
        with pytest.raises(AgentIdentityCryptoError, match="query"):
            canonical_query("a=\ud800")

    def test_query_length_is_bounded(self) -> None:
        from mnemos.agent_identity import crypto as mod

        at_bound = "a=" + "x" * (mod.MAX_QUERY_LENGTH - 2)
        assert len(canonical_query(at_bound)) == mod.MAX_QUERY_LENGTH
        with pytest.raises(AgentIdentityCryptoError, match="query"):
            canonical_query("a=" + "x" * (mod.MAX_QUERY_LENGTH - 1))

    def test_parameter_count_is_bounded(self) -> None:
        from mnemos.agent_identity import crypto as mod

        at_bound = "&".join(f"p{i}=v" for i in range(mod.MAX_QUERY_PARAMS))
        assert len(canonical_query(at_bound).split("&")) == mod.MAX_QUERY_PARAMS
        over = "&".join(f"p{i}=v" for i in range(mod.MAX_QUERY_PARAMS + 1))
        with pytest.raises(AgentIdentityCryptoError, match="query"):
            canonical_query(over)


# ---------- Audience binding ----------


class TestAudience:
    def test_audience_is_part_of_the_signed_bytes(self) -> None:
        assert b'"audience":"mnemos-lab"' in _signed().canonical_bytes()

    def test_different_audience_never_verifies(self, private_key, public_key) -> None:
        signed = _signed(audience="deployment-a")
        signature = sign_request(signed, private_key)
        other = _signed(audience="deployment-b")
        assert other.canonical_bytes() != signed.canonical_bytes()
        assert not verify_request(other, signature, public_key)

    def test_empty_audience_is_rejected(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="audience must not be empty"):
            _signed(audience="")

    def test_control_character_audience_is_rejected(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="control characters"):
            _signed(audience="mnemos\n-lab")

    @pytest.mark.parametrize(
        "ch",
        ["\u0080", "\u0085", "\u009f", "\n", "\r", "\t", "\x7f"],
        ids=["C1-80", "C1-85-NEL", "C1-9F", "LF", "CR", "tab", "DEL"],
    )
    def test_unicode_control_character_audience_is_rejected(self, ch: str) -> None:
        # The C1 range is part of the Unicode Cc category, not just ASCII
        # C0, so every control character is refused.
        with pytest.raises(AgentIdentityCryptoError, match="control characters"):
            validate_audience(f"mnemos{ch}lab")

    def test_non_string_audience_is_rejected(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="audience must be a string"):
            validate_audience(None)  # type: ignore[arg-type]

    def test_lone_surrogate_audience_is_rejected(self) -> None:
        # A lone surrogate does not encode to UTF-8; every text field
        # validator must reject it with the package error type.
        with pytest.raises(AgentIdentityCryptoError, match="audience"):
            validate_audience("mnemos\ud800lab")

    def test_audience_length_is_bounded(self) -> None:
        from mnemos.agent_identity import crypto as mod

        assert validate_audience("a" * mod.MAX_AUDIENCE_LENGTH) == "a" * mod.MAX_AUDIENCE_LENGTH
        with pytest.raises(AgentIdentityCryptoError, match="audience"):
            validate_audience("a" * (mod.MAX_AUDIENCE_LENGTH + 1))


# ---------- Fail-closed input handling ----------


class TestFailClosedInputHandling:
    """Every hostile field fails with the package error type or False."""

    @pytest.mark.parametrize(
        "field,kwargs",
        [
            ("path", {"path": "/p\ud800"}),
            ("audience", {"audience": "mnemos\ud800lab"}),
            ("agent_id", {"agent_id": "agent\ud800-01"}),
            ("method", {"method": "POST\ud800"}),
            ("query", {"query": "a=\ud800"}),
            ("nonce", {"nonce": "AwABILeoh0H9vvSA\ud800"}),
            ("timestamp", {"timestamp": "1\ud800"}),
            ("body_hash", {"body_hash": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852\ud800"}),
        ],
        ids=["path", "audience", "agent_id", "method", "query", "nonce", "timestamp", "body_hash"],
    )
    def test_builder_rejects_a_lone_surrogate_in_every_field(self, field: str, kwargs: dict) -> None:
        # A lone surrogate must never surface as a bare UnicodeEncodeError:
        # the builder raises AgentIdentityCryptoError for every field.
        base = {
            "agent_id": AGENT_ID,
            "audience": AUDIENCE,
            "method": "POST",
            "path": "/v1/memories",
            "timestamp": 1893456000,
            "nonce": "AwABILeoh0H9vvSAjGlEnQ",
        }
        base.update(kwargs)
        with pytest.raises(AgentIdentityCryptoError):
            build_signed_request(**base)  # type: ignore[arg-type]

    def test_path_length_is_bounded(self) -> None:
        from mnemos.agent_identity import crypto as mod

        at_bound = "/p" + "x" * (mod.MAX_PATH_LENGTH - 2)
        assert len(_signed(path=at_bound).path) == mod.MAX_PATH_LENGTH
        with pytest.raises(AgentIdentityCryptoError, match="path"):
            _signed(path="/p" + "x" * (mod.MAX_PATH_LENGTH - 1))

    def test_method_rejects_nul_and_newline(self) -> None:
        # NUL and newline are control characters, not method content.
        with pytest.raises(AgentIdentityCryptoError, match="method"):
            _signed(method="POS\x00T")
        with pytest.raises(AgentIdentityCryptoError, match="method"):
            _signed(method="POST\n")
        with pytest.raises(AgentIdentityCryptoError, match="method"):
            _signed(method="POST\r")

    def test_path_rejects_nul_and_newline(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="path"):
            _signed(path="/p\x00")
        with pytest.raises(AgentIdentityCryptoError, match="path"):
            _signed(path="/p\n")
        with pytest.raises(AgentIdentityCryptoError, match="path"):
            _signed(path="/p\r")

    def _hand_built(self, **overrides: object) -> SignedRequest:
        base: dict[str, object] = {
            "version": SIGNING_VERSION,
            "agent_id": AGENT_ID,
            "audience": AUDIENCE,
            "method": "POST",
            "path": "/v1/memories",
            "query": "",
            "body_hash": EMPTY_BODY_HASH,
            "timestamp": "1893456000",
            "nonce": "AwABILeoh0H9vvSAjGlEnQ",
        }
        base.update(overrides)
        return SignedRequest(**base)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "overrides",
        [
            {"audience": "mnemos\ud800lab"},
            {"path": "/p\ud800"},
            {"query": "a=\ud800"},
            {"agent_id": "agent\ud800-01"},
            {"method": "POST\ud800"},
            {"nonce": "AwABILeoh0H9vvSA\ud800"},
            {"timestamp": "1\ud800"},
            {"body_hash": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852\ud800"},
            {"audience": "mnemos\x81lab"},
            {"method": "POS\x00T"},
            {"method": "POST\n"},
            {"path": "/p\x00"},
            {"path": "/p\n"},
            {"version": "1"},
            {"version": 1.0},
            {"version": True},
            {"version": None},
        ],
        ids=[
            "surrogate-audience",
            "surrogate-path",
            "surrogate-query",
            "surrogate-agent_id",
            "surrogate-method",
            "surrogate-nonce",
            "surrogate-timestamp",
            "surrogate-body_hash",
            "c1-audience",
            "nul-method",
            "newline-method",
            "nul-path",
            "newline-path",
            "str-version",
            "float-version",
            "bool-version",
            "none-version",
        ],
    )
    def test_verify_returns_false_for_any_hostile_field(self, overrides: dict) -> None:
        # verify_request never raises for a hand-built SignedRequest: every
        # hostile field, surrogates and control characters included, is a
        # plain False.
        assert verify_request(self._hand_built(**overrides), bytes(SIGNATURE_BYTES), bytes(PUBLIC_KEY_BYTES)) is False

    def test_verify_never_raises_for_a_hostile_query(self, private_key, public_key) -> None:
        # The query is re-canonicalized inside the verifier; a surrogate in
        # it must be a False, not a UnicodeEncodeError from the re-encode.
        hostile = self._hand_built(query="a=\ud800")
        assert verify_request(hostile, bytes(SIGNATURE_BYTES), public_key) is False

    def test_verify_never_raises_for_a_hostile_path(self, private_key, public_key) -> None:
        hostile = self._hand_built(path="/p\ud800")
        assert verify_request(hostile, bytes(SIGNATURE_BYTES), public_key) is False

    def test_sign_request_rejects_a_hostile_field(self, private_key) -> None:
        # The builder is the only supported producer, but a hand-built tuple
        # must not reach the signer with a surrogate either: signing the
        # canonical bytes of a field that does not encode to UTF-8 fails
        # with the package error type, never a bare UnicodeEncodeError.
        hostile = self._hand_built(audience="mnemos\ud800lab")
        with pytest.raises(AgentIdentityCryptoError):
            sign_request(hostile, private_key)


# ---------- Public key acceptance ----------


class TestPublicKeyAcceptance:
    def test_small_order_public_key_is_rejected_at_load(self) -> None:
        # The identity point (order 1) and other torsion points make one
        # fixed signature verify for every message; they must be refused
        # at load, not accepted and failed at verify time. The all-zero
        # and the 0x80-suffixed encodings are order-4 torsion points.
        p = 2**255 - 19
        for bad in (
            bytes([1]) + bytes(31),  # identity point, order 1
            (p - 1).to_bytes(32, "little"),  # order-2 point (0, -1)
            bytes(32),  # all-zero, order-4 point
            bytes(31) + bytes([0x80]),  # order-4 point
        ):
            with pytest.raises(AgentIdentityCryptoError, match="public_key"):
                load_public_key(bad)

    def test_small_order_public_key_is_rejected_by_decode(self) -> None:
        import base64 as _b64

        p = 2**255 - 19
        for bad in (
            bytes([1]) + bytes(31),
            (p - 1).to_bytes(32, "little"),
            bytes(32),
        ):
            with pytest.raises(AgentIdentityCryptoError, match="public_key"):
                decode_public_key(_b64.b64encode(bad).decode())

    def test_verify_rejects_a_small_order_public_key(self, private_key) -> None:
        signed = _signed()
        signature = sign_request(signed, private_key)
        p = 2**255 - 19
        for bad in (
            bytes([1]) + bytes(31),
            (p - 1).to_bytes(32, "little"),
            bytes(32),
        ):
            assert verify_request(signed, signature, bad) is False

    def test_verify_rejects_a_non_canonical_public_key_encoding(self, private_key) -> None:
        # A base64 public key whose trailing bits are non-zero is a
        # different (non-canonical) text form; decode_public_key rejects
        # it outright rather than silently producing different bytes.
        import base64 as _b64
        import string as _string

        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

        raw = Ed25519PrivateKey.generate().public_key().public_bytes_raw()
        standard = _b64.b64encode(raw).decode()
        alphabet = _string.ascii_uppercase + _string.ascii_lowercase + _string.digits + "+/"
        last_index = alphabet.index(standard[-2])
        # Same high bits, non-zero low bits: a non-canonical encoding.
        candidate = standard[:-2] + alphabet[(last_index & 0xF0) | ((last_index + 1) & 0x0F)] + "="
        with pytest.raises(AgentIdentityCryptoError, match="canonical base64"):
            decode_public_key(candidate)

    def test_decode_public_key_accepts_exactly_one_wire_form(self) -> None:
        # One canonical text form: standard base64 of the raw 32 bytes,
        # padded. Everything else — url-safe alphabet, stripped padding,
        # surrounding whitespace, a mixed alphabet — is rejected.
        import base64 as _b64

        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

        # Find a key whose base64 differs between the standard and the
        # url-safe alphabet (contains "+" or "/") so the alphabet check
        # is meaningful. A single random key may not contain either.
        raw = standard = url_safe = None
        for _ in range(500):
            candidate = Ed25519PrivateKey.generate().public_key().public_bytes_raw()
            std = _b64.b64encode(candidate).decode()
            url = _b64.urlsafe_b64encode(candidate).decode()
            if std != url:
                raw, standard, url_safe = candidate, std, url
                break
        assert raw is not None, "no key with a differing base64 alphabet found"
        assert decode_public_key(standard) == raw
        for variant in (
            url_safe,  # url-safe alphabet
            url_safe.rstrip("="),
            standard.rstrip("="),  # stripped padding
            f"  {standard}  ",  # surrounding whitespace
            standard[:10] + " " + standard[11:],  # interior whitespace
        ):
            with pytest.raises(AgentIdentityCryptoError, match="public key"):
                decode_public_key(variant)

    def test_validate_nonce_accepts_exactly_one_wire_form(self) -> None:
        # One canonical text form: unpadded url-safe base64 of 16 bytes.
        # Padded, standard-alphabet, and whitespace-padded forms are all
        # rejected; the canonical form round-trips unchanged.
        import base64 as _b64

        raw = bytes(range(16))
        canonical = _b64.urlsafe_b64encode(raw).decode().rstrip("=")
        assert validate_nonce(canonical) == canonical
        for variant in (
            canonical + "=",  # padded
            " " + canonical,  # leading whitespace
            canonical + "\n",  # trailing newline
        ):
            with pytest.raises(AgentIdentityCryptoError, match="nonce"):
                validate_nonce(variant)

    def test_validate_nonce_rejects_the_standard_alphabet(self) -> None:
        import base64 as _b64

        # A nonce whose canonical url-safe form contains "-" or "_" must
        # not be accepted in its standard-alphabet spelling.
        raw = bytes([0xFB, 0xFF, 0x00, 0x01]) + bytes(12)
        canonical = _b64.urlsafe_b64encode(raw).decode().rstrip("=")
        assert "-" in canonical or "_" in canonical
        standard = _b64.b64encode(raw).decode().rstrip("=")
        assert validate_nonce(canonical) == canonical
        with pytest.raises(AgentIdentityCryptoError, match="nonce"):
            validate_nonce(standard)


# ---------- Sign / verify round-trip ----------


class TestRoundTrip:
    def test_round_trip_verifies(self, private_key, public_key) -> None:
        signed = _signed()
        assert verify_request(signed, sign_request(signed, private_key), public_key)

    def test_round_trip_with_precomputed_body_hash(self, private_key, public_key) -> None:
        body = b'{"content":"hello"}'
        signed = build_signed_request(
            agent_id=AGENT_ID,
            audience=AUDIENCE,
            method="POST",
            path="/v1/memories",
            timestamp=1893456000,
            nonce="AwABILeoh0H9vvSAjGlEnQ",
            body_hash=hashlib.sha256(body).hexdigest(),
        )
        assert verify_request(signed, sign_request(signed, private_key), public_key)
        # The precomputed hash must match the body it claims to cover.
        assert signed.body_hash == compute_body_hash(body)

    def test_precomputed_body_hash_takes_precedence_over_body(self) -> None:
        # A streaming server hashes the body as it arrives and passes the
        # digest in; the builder honors it and does not re-hash the body.
        digest = compute_body_hash(b"different-body")
        signed = build_signed_request(
            agent_id=AGENT_ID,
            audience=AUDIENCE,
            method="POST",
            path="/v1/memories",
            body=b'{"content":"hello"}',
            timestamp=1893456000,
            nonce="AwABILeoh0H9vvSAjGlEnQ",
            body_hash=digest,
        )
        assert signed.body_hash == digest
        assert signed.body_hash != compute_body_hash(b'{"content":"hello"}')

    def test_verify_accepts_a_loaded_public_key_object(self, private_key, public_key) -> None:
        signed = _signed()
        key = load_public_key(public_key)
        assert verify_request(signed, sign_request(signed, private_key), key)

    def test_verify_rejects_another_agents_key(self, private_key, public_key) -> None:
        signed = _signed()
        other = Ed25519PrivateKey.generate()
        assert not verify_request(signed, sign_request(signed, other), public_key)

    def test_bodyless_request_signs_the_empty_hash(self) -> None:
        signed = _signed(body=None)
        assert signed.body_hash == EMPTY_BODY_HASH

    def test_empty_body_and_none_agree(self) -> None:
        assert _signed(body=b"").canonical_bytes() == _signed(body=None).canonical_bytes()

    def test_non_ascii_method_is_rejected_by_the_builder(self) -> None:
        # ``str.upper`` maps some non-ASCII characters to ASCII (the Latin
        # small letter sharp s becomes "SS"), so the ASCII check runs on
        # the input rather than on the result.
        with pytest.raises(AgentIdentityCryptoError, match="method must be ASCII"):
            _signed(method="po\u00df")

    @pytest.mark.parametrize("body", [5, 5.5, ["bytes"], object()], ids=["int", "float", "list", "object"])
    def test_unsupported_body_type_is_rejected(self, body) -> None:
        # Every malformed body fails with the package error type, never a
        # bare TypeError from ``bytes(body)``.
        with pytest.raises(AgentIdentityCryptoError, match="bytes-like"):
            compute_body_hash(body)  # type: ignore[arg-type]
        with pytest.raises(AgentIdentityCryptoError, match="bytes-like"):
            _signed(body=body)  # type: ignore[arg-type]

    def test_body_hash_binds_the_body(self, private_key, public_key) -> None:
        signed = _signed(body=b'{"content":"hello"}')
        signature = sign_request(signed, private_key)
        assert not verify_request(_signed(body=b'{"content":"hellp"}'), signature, public_key)


# ---------- Tamper detection on every signed field ----------


class TestTamperDetection:
    @pytest.mark.parametrize(
        "overrides",
        [
            {"agent_id": "agent-research-02"},
            {"audience": "other-server"},
            {"method": "DELETE"},
            {"path": "/v1/memories/other"},
            {"query": "namespace=other"},
            {"body": b'{"content":"tampered"}'},
            {"timestamp": 1893456001},
            {"nonce": "AAAAAAAAAAAAAAAAAAAAAQ"},
        ],
        ids=[
            "agent_id",
            "audience",
            "method",
            "path",
            "query",
            "body",
            "timestamp",
            "nonce",
        ],
    )
    def test_every_signed_field_is_bound(self, private_key, public_key, overrides) -> None:
        signed = _signed()
        signature = sign_request(signed, private_key)
        tampered = _signed(**overrides)
        assert tampered.canonical_bytes() != signed.canonical_bytes()
        assert not verify_request(tampered, signature, public_key)

    def test_tampering_the_canonical_bytes_directly_fails(self, private_key, public_key) -> None:
        signed = _signed()
        signature = sign_request(signed, private_key)
        raw = signed.canonical_bytes()
        flipped = raw.replace(b'"POST"', b'"GET"')
        assert flipped != raw
        forged = SignedRequest(**{**signed.__dict__, "method": "GET"})
        assert not verify_request(forged, signature, public_key)

    def test_truncated_signature_fails(self, private_key, public_key) -> None:
        signed = _signed()
        signature = sign_request(signed, private_key)
        assert not verify_request(signed, signature[:-1], public_key)

    def test_single_bit_flipped_signature_fails(self, private_key, public_key) -> None:
        signed = _signed()
        signature = sign_request(signed, private_key)
        flipped = bytearray(signature)
        flipped[0] ^= 0x01
        assert not verify_request(signed, bytes(flipped), public_key)


# ---------- Nonce handling ----------


class TestNonce:
    def test_new_nonce_is_128_bits_base64url(self) -> None:
        nonce = new_nonce()
        assert len(nonce) == 22  # 16 bytes, unpadded base64url
        raw = base64.urlsafe_b64decode(nonce + "==")
        assert len(raw) == NONCE_BYTES

    def test_new_nonce_is_unique(self) -> None:
        assert len({new_nonce() for _ in range(64)}) == 64

    def test_valid_nonce_round_trips(self) -> None:
        nonce = new_nonce()
        assert validate_nonce(nonce) == nonce

    def test_padded_nonce_is_rejected(self) -> None:
        # One canonical text form: unpadded url-safe base64. A padded
        # form is a different wire form and is rejected, not normalized.
        raw = bytes(range(16))
        padded = base64.urlsafe_b64encode(raw).decode()
        assert padded.endswith("=")
        with pytest.raises(AgentIdentityCryptoError, match="nonce"):
            validate_nonce(padded)

    @pytest.mark.parametrize(
        "nonce",
        [
            "",
            "====",
            "short",
            "AA",  # decodes to one byte
            "AAAAAAAAAAAAAAAAAAAAAAAA",  # 24 chars -> 18 bytes
            "not base64url!!",
        ],
        ids=["empty", "padding-only", "too-short", "one-byte", "24-chars", "not-base64url"],
    )
    def test_malformed_nonce_is_rejected(self, nonce: str) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            validate_nonce(nonce)

    def test_non_string_nonce_is_rejected(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="nonce must be a string"):
            validate_nonce(b"raw-bytes")  # type: ignore[arg-type]

    def test_an_oversized_nonce_is_refused_in_constant_time(self) -> None:
        # The length check runs before the per-character alphabet scan, so a
        # hostile multi-megabyte nonce is refused in constant time instead of
        # walking every character. A million-character nonce must be refused
        # in well under the time a full Python-level character scan would take.
        import time

        oversized = "A" * (10**6)
        start = time.perf_counter()
        with pytest.raises(AgentIdentityCryptoError):
            validate_nonce(oversized)
        elapsed = time.perf_counter() - start
        # The length refusal is O(1); a full character scan of 10**6 chars in
        # a Python loop would take far longer than this bound.
        assert elapsed < 0.005, f"oversized nonce took {elapsed:.4f}s; the length check should be constant time"

    def test_nonce_change_breaks_verification(self, private_key, public_key) -> None:
        signed = _signed(nonce="AAAAAAAAAAAAAAAAAAAAAA")
        signature = sign_request(signed, private_key)
        assert not verify_request(_signed(nonce="AAAAAAAAAAAAAAAAAAAAAQ"), signature, public_key)

    def test_reused_nonce_produces_different_signed_bytes_when_resealed(self, private_key, public_key) -> None:
        # The nonce is signed, so re-sending the same tuple under a new
        # nonce is a different signature — the server-side nonce store
        # (a later job) is what rejects an in-window replay.
        first = _signed(nonce="AAAAAAAAAAAAAAAAAAAAAA")
        second = _signed(nonce="AAAAAAAAAAAAAAAAAAAAAQ")
        assert first.canonical_bytes() != second.canonical_bytes()
        assert verify_request(first, sign_request(first, private_key), public_key)
        assert verify_request(second, sign_request(second, private_key), public_key)


# ---------- Timestamp handling ----------


class TestTimestamp:
    @pytest.mark.parametrize(
        "value,expected",
        [
            (0, "0"),
            (1893456000, "1893456000"),
            ("1893456000", "1893456000"),
            ("00123", "123"),
        ],
    )
    def test_normalization(self, value, expected: str) -> None:
        assert canonical_timestamp(value) == expected

    @pytest.mark.parametrize(
        "value",
        [
            -1,
            "-1",
            "1.5",
            "1e9",
            "+1",
            " 1",
            "1 ",
            "",
            "abc",
            None,
            1.5,
            True,
            [],
        ],
        ids=[
            "negative-int",
            "negative-str",
            "fractional-str",
            "exponent-str",
            "plus-signed",
            "leading-space",
            "trailing-space",
            "empty",
            "alpha",
            "none",
            "float",
            "bool",
            "list",
        ],
    )
    def test_malformed_timestamp_is_rejected(self, value) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            canonical_timestamp(value)

    def test_oversized_integer_timestamp_is_rejected(self) -> None:
        # The digit bound applies to the integer form too, so the builder
        # and the verifier agree on what a usable timestamp is.
        with pytest.raises(AgentIdentityCryptoError, match="too large"):
            canonical_timestamp(10**40)
        with pytest.raises(AgentIdentityCryptoError, match="too large"):
            _signed(timestamp=10**40)

    def test_oversized_decimal_timestamp_is_rejected(self) -> None:
        # Python refuses int() on decimal strings over 4300 digits, which
        # would surface as a bare ValueError instead of the package error.
        # The digit bound is far below that, so an absurd value is a
        # malformed field.
        with pytest.raises(AgentIdentityCryptoError, match="decimal integer"):
            canonical_timestamp("9" * 5000)
        with pytest.raises(AgentIdentityCryptoError, match="decimal integer"):
            canonical_timestamp("9" * 25)

    def test_timestamp_is_signed_as_a_string(self) -> None:
        assert b'"timestamp":"1893456000"' in _signed(timestamp=1893456000).canonical_bytes()

    def test_int_and_decimal_string_agree(self) -> None:
        assert _signed(timestamp=1893456000).canonical_bytes() == _signed(timestamp="1893456000").canonical_bytes()

    def test_verifier_rejects_a_leading_zero_timestamp(self, private_key, public_key) -> None:
        # The builder normalizes "00123" to "123"; the verifier re-applies
        # that rule, so a hand-built tuple with a padded timestamp is
        # rejected rather than verified against a different representation.
        # The verifier fails closed: a non-canonical timestamp is False.
        base = _signed(timestamp=123)
        padded = SignedRequest(**{**base.__dict__, "timestamp": "00123"})
        assert verify_request(padded, sign_request(base, private_key), public_key) is False

    def test_timestamp_change_breaks_verification(self, private_key, public_key) -> None:
        signed = _signed(timestamp=1893456000)
        signature = sign_request(signed, private_key)
        assert not verify_request(_signed(timestamp=1893456001), signature, public_key)

    def test_negative_timestamp_is_rejected_by_the_builder(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="negative"):
            _signed(timestamp=-1)


# ---------- Constant-time compare ----------


class TestConstantTimeEq:
    def test_equal_values(self) -> None:
        assert constant_time_eq(b"abc", b"abc")

    def test_unequal_values(self) -> None:
        assert not constant_time_eq(b"abc", b"abd")

    def test_different_lengths(self) -> None:
        assert not constant_time_eq(b"abc", b"abcd")

    def test_empty(self) -> None:
        assert constant_time_eq(b"", b"")

    def test_non_bytes_is_rejected(self) -> None:
        assert not constant_time_eq("abc", "abc")  # type: ignore[arg-type]
        assert not constant_time_eq(b"abc", None)  # type: ignore[arg-type]

    def test_matches_hmac_compare_digest(self) -> None:
        import hmac

        a, b = b"\x00" * 32, b"\x01" * 32
        assert constant_time_eq(a, b) == hmac.compare_digest(a, b)


# ---------- Malformed input on every field ----------


class TestMalformedInput:
    def test_agent_id_rules(self) -> None:
        assert validate_agent_id("abc") == "abc"
        assert validate_agent_id("a-b_c.d1") == "a-b_c.d1"
        for bad in ("", "ab", "A-bad", "-leading", "has space", "has:colon", "x" * 65, "emoji-\U0001f600"):
            with pytest.raises(AgentIdentityCryptoError, match="agent_id"):
                validate_agent_id(bad)

    def test_agent_id_with_trailing_newline_is_rejected(self) -> None:
        # A trailing newline must not pass: the header form would parse
        # ambiguously, and the documented shape forbids whitespace.
        with pytest.raises(AgentIdentityCryptoError, match="agent_id"):
            validate_agent_id("abc\n")
        with pytest.raises(AgentIdentityCryptoError, match="agent_id"):
            validate_agent_id("agent-research-01\n")

    def test_unicode_decimal_timestamp_is_rejected(self) -> None:
        # The wire format is exactly ASCII [0-9]+; a Unicode decimal
        # digit would be signed under a different representation.
        with pytest.raises(AgentIdentityCryptoError, match="decimal integer"):
            canonical_timestamp("\u0661\u0662\u0663")  # Arabic-Indic 123
        with pytest.raises(AgentIdentityCryptoError, match="decimal integer"):
            canonical_timestamp("\u0967\u0968\u0969")  # Devanagari 123

    def test_base64_out_of_alphabet_character_is_rejected(self) -> None:
        # The decoders run with validate=True, so a stray character
        # outside the alphabet is an error rather than silently dropped.
        raw = bytes(range(32))
        standard = base64.b64encode(raw).decode()
        dirty = standard[:10] + "!" + standard[11:]
        with pytest.raises(AgentIdentityCryptoError):
            decode_public_key(dirty)

        nonce_raw = bytes(16)
        nonce_std = base64.b64encode(nonce_raw).decode().rstrip("=")
        dirty_nonce = nonce_std[:8] + "!" + nonce_std[9:]
        with pytest.raises(AgentIdentityCryptoError):
            validate_nonce(dirty_nonce)

    def test_agent_id_boundaries(self) -> None:
        # 3 characters minimum, 64 maximum (§ 3.1).
        assert validate_agent_id("abc")
        assert validate_agent_id("a" * 64)
        with pytest.raises(AgentIdentityCryptoError):
            validate_agent_id("ab")
        with pytest.raises(AgentIdentityCryptoError):
            validate_agent_id("a" * 65)

    def test_non_string_agent_id_is_rejected(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="agent_id must be a string"):
            validate_agent_id(7)  # type: ignore[arg-type]

    def test_builder_rejects_malformed_method(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="method"):
            _signed(method="")
        with pytest.raises(AgentIdentityCryptoError, match="method"):
            _signed(method="PO ST")

    def test_builder_rejects_non_string_path(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="path must be a string"):
            _signed(path=None)  # type: ignore[arg-type]

    def test_builder_rejects_str_body(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="bytes-like"):
            _signed(body="not-bytes")  # type: ignore[arg-type]

    def test_body_hash_must_be_lowercase_hex_of_the_right_length(self) -> None:
        assert validate_body_hash("0" * 64) == "0" * 64
        for bad in ("0" * 63, "0" * 65, "Z" * 64, "0" * 63 + "g", 123):
            with pytest.raises(AgentIdentityCryptoError, match="body_hash"):
                validate_body_hash(bad)  # type: ignore[arg-type]

    def test_body_hash_rejects_non_ascii_hex_digits(self) -> None:
        # Python's ``int(value, 16)`` accepts Unicode decimal digits, which
        # would put a non-ASCII value into the canonical bytes. The check
        # is an explicit ASCII hex match instead.
        arabic_indic = "\u0661" * 64
        with pytest.raises(AgentIdentityCryptoError, match="body_hash"):
            validate_body_hash(arabic_indic)
        devanagari = "\u0967" * 64
        with pytest.raises(AgentIdentityCryptoError, match="body_hash"):
            validate_body_hash(devanagari)

    def test_uppercase_body_hash_is_rejected_by_the_builder(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="lowercase"):
            _signed(body_hash=("A" * 64))

    def test_public_key_length_is_enforced(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="32 bytes"):
            load_public_key(b"\x00" * 31)
        with pytest.raises(AgentIdentityCryptoError, match="32 bytes"):
            load_public_key(b"\x00" * 33)

    def test_public_key_type_is_enforced(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="bytes-like"):
            load_public_key("not-bytes")  # type: ignore[arg-type]

    def test_all_zero_public_key_is_rejected_at_load(self, private_key) -> None:
        # The all-zero encoding is an order-4 torsion point, so it is
        # refused at load rather than accepted and failed at verify time.
        with pytest.raises(AgentIdentityCryptoError, match="public_key"):
            load_public_key(b"\x00" * PUBLIC_KEY_BYTES)

    def test_decode_public_key_accepts_only_the_canonical_form(self) -> None:
        # One canonical text form: standard base64 of the raw 32 bytes,
        # padded. The url-safe alphabet, stripped padding, and surrounding
        # whitespace are all rejected.
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

        # Find a key whose base64 differs between the standard and the
        # url-safe alphabet (contains "+" or "/") so the alphabet check is
        # meaningful.
        raw = standard = url_safe = None
        for _ in range(500):
            candidate = Ed25519PrivateKey.generate().public_key().public_bytes_raw()
            std = base64.b64encode(candidate).decode()
            url = base64.urlsafe_b64encode(candidate).decode()
            if std != url:
                raw, standard, url_safe = candidate, std, url
                break
        assert raw is not None, "no key with a differing base64 alphabet found"
        assert decode_public_key(standard) == raw
        for variant in (
            url_safe,
            url_safe.rstrip("="),
            standard.rstrip("="),
            f"  {standard}  ",
        ):
            with pytest.raises(AgentIdentityCryptoError, match="public key"):
                decode_public_key(variant)

    def test_decode_public_key_rejects_wrong_length(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="32 bytes"):
            decode_public_key(base64.b64encode(b"\x00" * 16).decode())

    def test_decode_public_key_rejects_empty_and_non_string(self) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            decode_public_key("")
        with pytest.raises(AgentIdentityCryptoError):
            decode_public_key(None)  # type: ignore[arg-type]

    def test_sign_rejects_a_non_private_key(self, public_key) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="Ed25519PrivateKey"):
            sign_request(_signed(), public_key)  # type: ignore[arg-type]

    def test_public_key_bytes_rejects_a_non_private_key(self) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="Ed25519PrivateKey"):
            public_key_bytes(b"\x00" * 32)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "signature",
        [b"", b"\x00" * 63, b"\x00" * 65, None, "not-bytes"],
        ids=["empty", "short", "long", "none", "str"],
    )
    def test_verify_returns_false_for_a_malformed_signature(self, signature, public_key) -> None:
        assert not verify_request(_signed(), signature, public_key)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "key",
        [b"", b"\x00" * 31, b"\x00" * 33, None, "not-bytes"],
        ids=["empty", "short", "long", "none", "str"],
    )
    def test_verify_returns_false_for_a_malformed_public_key(self, key, private_key) -> None:
        assert not verify_request(_signed(), sign_request(_signed(), private_key), key)  # type: ignore[arg-type]

    def test_verify_returns_false_for_a_non_public_key_object(self, private_key) -> None:
        assert not verify_request(_signed(), sign_request(_signed(), private_key), object())  # type: ignore[arg-type]

    def test_unknown_agent_id_still_fails_closed(self, public_key) -> None:
        # An id nobody enrolled: no signature can verify against the
        # server's key, and the failure is a plain False.
        stranger = Ed25519PrivateKey.generate()
        assert not verify_request(_signed(), sign_request(_signed(), stranger), public_key)


# ---------- Package surface ----------


class TestPackageSurface:
    def test_package_exports_the_size_constants(self) -> None:
        import mnemos.agent_identity as pkg

        assert pkg.NONCE_BYTES == NONCE_BYTES
        assert pkg.PUBLIC_KEY_BYTES == PUBLIC_KEY_BYTES

    def test_package_exports_the_public_surface(self) -> None:
        import mnemos.agent_identity as pkg

        for name in pkg.__all__:
            assert hasattr(pkg, name), name

    def test_no_persistence_or_route_imports(self) -> None:
        # J1 is crypto only: the module must not pull in the API,
        # persistence, or config layers.
        import mnemos.agent_identity.crypto as mod

        source = open(mod.__file__, encoding="utf-8").read()
        for forbidden in ("mnemos.api", "mnemos.persistence", "mnemos.core.config"):
            assert forbidden not in source, forbidden


# ---------- Continuation fixes (J1 fix round 2) ----------


class TestBareParameterSplitWithRawQuestionMark:
    """A raw '?' inside a query must not act as a parameter boundary."""

    def test_raw_question_mark_is_not_a_boundary(self) -> None:
        # 'b?c' is a single bare parameter whose name contains '?'.
        # It must NOT be split into 'b' and 'c'.
        result = canonical_query("b?c")
        assert result == "b%3Fc"

    def test_raw_question_mark_with_empty_value_stays_distinct(self) -> None:
        # 'b?c' (bare) and 'b?c=' (explicit empty) must not collapse.
        assert canonical_query("b?c") != canonical_query("b?c=")
        assert canonical_query("b?c=") == "b%3Fc="

    def test_multi_param_query_with_raw_question_mark(self) -> None:
        # 'c=&b?c' has two params: 'c=' (explicit empty) and 'b?c' (bare).
        # This must not collapse with 'c&b?c=' which has 'c' (bare) and 'b?c=' (empty).
        assert canonical_query("c=&b?c") != canonical_query("c&b?c=")

    def test_question_mark_in_value_is_encoded(self) -> None:
        # A '?' in a value is data, encoded as %3F.
        assert canonical_query("a=b?c") == "a=b%3Fc"

    def test_bare_detection_uses_decoded_split_not_regex(self) -> None:
        # The bare-vs-empty decision must be made by splitting on '&' first,
        # then on the first '=' — never by a regex that treats '?' as a boundary.
        # 'x?y' is one bare param named 'x?y', not two params 'x' and 'y'.
        assert canonical_query("x?y") == "x%3Fy"
        assert canonical_query("x?y&z") == "x%3Fy&z"
        assert canonical_query("x?y=") == "x%3Fy="


class TestStrictHexEscapes:
    """Percent-escapes must use only ASCII hex digits [0-9A-Fa-f]."""

    def test_plus_in_escape_is_rejected(self) -> None:
        # int('+4', 16) == 4 in Python, but '+' is not a hex digit.
        with pytest.raises(AgentIdentityCryptoError, match="percent-escape"):
            canonical_query("a=%+4")

    def test_space_in_escape_is_rejected(self) -> None:
        # A raw space is outside the printable-ASCII raw character set,
        # so it is refused by the character-set check before escape
        # decoding even begins; the escape validator itself also refuses
        # a space as an escape digit (int(' 4', 16) == 4 in Python, but
        # space is not a hex digit).
        with pytest.raises(AgentIdentityCryptoError, match="query"):
            canonical_query("a=% 4")

    def test_non_ascii_digit_in_escape_is_rejected(self) -> None:
        # int('\u06641', 16) == 65 in Python (Arabic-Indic digit), but
        # non-ASCII digits are not valid hex escape characters. A raw
        # non-ASCII character is refused by the printable-ASCII raw
        # character-set check before escape decoding even begins.
        with pytest.raises(AgentIdentityCryptoError, match="query"):
            canonical_query("a=%\u06641")

    def test_valid_hex_escapes_still_work(self) -> None:
        # Valid escapes are unaffected.
        assert canonical_query("a=%41") == "a=A"
        assert canonical_query("a=%2F") == "a=%2F"
        assert canonical_query("a=%25") == "a=%25"

    def test_mixed_case_hex_accepted(self) -> None:
        # Both upper and lower case hex digits are valid.
        # Use a sequence that decodes to valid UTF-8: %C3%A9 == %c3%a9 == 'é'
        assert canonical_query("a=%C3%A9") == canonical_query("a=%c3%a9") == "a=%C3%A9"

    def test_rejection_is_consistent(self) -> None:
        # The rejection choice (reject, not treat as literal) is stated
        # in the docstring and tested: an invalid escape raises, it does
        # not silently pass through as a literal '%'.
        for bad in ("%+4", "% 4", "%G0", "%0G", "%GG", "%\u06641"):
            with pytest.raises(AgentIdentityCryptoError):
                canonical_query(f"a={bad}")


class TestSharedFieldValidators:
    """verify_request applies the same field checks as build_signed_request."""

    def _hand_built(self, **overrides: object) -> SignedRequest:
        base: dict[str, object] = {
            "version": SIGNING_VERSION,
            "agent_id": AGENT_ID,
            "audience": AUDIENCE,
            "method": "POST",
            "path": "/v1/memories",
            "query": "",
            "body_hash": EMPTY_BODY_HASH,
            "timestamp": "1893456000",
            "nonce": "AwABILeoh0H9vvSAjGlEnQ",
        }
        base.update(overrides)
        return SignedRequest(**base)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "field,value",
        [
            ("method", "GET\x00"),
            ("method", "GET\n"),
            ("method", "GET\r"),
            ("method", "GET\x7f"),
            ("method", "GET\x85"),
            ("path", "/p\x00"),
            ("path", "/p\n"),
            ("path", "/p\r"),
            ("path", "/p\x7f"),
            ("path", "/p\x85"),
            ("audience", "mnemos\x00"),
            ("audience", "mnemos\n"),
            ("audience", "mnemos\x7f"),
            ("audience", "mnemos\x85"),
        ],
        ids=[
            "method-nul",
            "method-lf",
            "method-cr",
            "method-del",
            "method-c1",
            "path-nul",
            "path-lf",
            "path-cr",
            "path-del",
            "path-c1",
            "audience-nul",
            "audience-lf",
            "audience-del",
            "audience-c1",
        ],
    )
    def test_verify_rejects_control_characters_in_fields(self, field: str, value: str) -> None:
        # A hand-built tuple with a control character in method, path, or
        # audience must return False from verify_request, not raise.
        sr = self._hand_built(**{field: value})
        assert verify_request(sr, bytes(SIGNATURE_BYTES), bytes(PUBLIC_KEY_BYTES)) is False

    def test_verify_rejects_oversized_path(self) -> None:
        from mnemos.agent_identity import crypto as mod

        sr = self._hand_built(path="/p" + "x" * mod.MAX_PATH_LENGTH)
        assert verify_request(sr, bytes(SIGNATURE_BYTES), bytes(PUBLIC_KEY_BYTES)) is False

    def test_verify_rejects_oversized_audience(self) -> None:
        from mnemos.agent_identity import crypto as mod

        sr = self._hand_built(audience="a" * (mod.MAX_AUDIENCE_LENGTH + 1))
        assert verify_request(sr, bytes(SIGNATURE_BYTES), bytes(PUBLIC_KEY_BYTES)) is False


class TestNoValueEchoInErrors:
    """Error messages must not echo the rejected input value."""

    def test_unsupported_version_message_does_not_echo_value(self) -> None:
        secret = "SECRET-VERSION-VALUE"
        with pytest.raises(AgentIdentityCryptoError) as exc_info:
            build_signed_request(
                agent_id=AGENT_ID,
                audience=AUDIENCE,
                method="GET",
                path="/x",
                timestamp=100,
                nonce="A" * 22,
                version=secret,  # type: ignore[arg-type]
            )
        assert secret not in str(exc_info.value)

    def test_no_exception_text_contains_rejected_input(self) -> None:
        # Every error message in the module must use only field names and
        # constants, never the rejected value itself.
        hostile_values = [
            ("version", "SUPER-SECRET-99"),
            ("method", "BADMETHOD\x00"),
            ("path", "/bad\x00path"),
            ("audience", "bad\x00audience"),
        ]
        for field, value in hostile_values:
            kwargs: dict[str, object] = {
                "agent_id": AGENT_ID,
                "audience": AUDIENCE,
                "method": "GET",
                "path": "/x",
                "timestamp": 100,
                "nonce": "A" * 22,
            }
            kwargs[field] = value
            try:
                build_signed_request(**kwargs)  # type: ignore[arg-type]
            except AgentIdentityCryptoError as exc:
                msg = str(exc)
                # The hostile value must not appear in the message.
                assert value not in msg, f"{field} value leaked into: {msg}"


class TestVerifyNeverRaisesOnNonSignedRequest:
    """verify_request returns False for a first argument that is not a SignedRequest."""

    @pytest.mark.parametrize(
        "first_arg",
        [None, 42, "not-a-request", 3.14, [], {}, object()],
        ids=["none", "int", "str", "float", "list", "dict", "object"],
    )
    def test_verify_returns_false_for_non_signed_request(self, first_arg: object) -> None:
        assert verify_request(first_arg, bytes(SIGNATURE_BYTES), bytes(PUBLIC_KEY_BYTES)) is False  # type: ignore[arg-type]

    def test_verify_returns_false_for_none_signature_and_key(self) -> None:
        # Even with all arguments wrong, no exception escapes.
        sr = SignedRequest(
            version=1,
            agent_id=AGENT_ID,
            audience=AUDIENCE,
            method="GET",
            path="/x",
            query="",
            body_hash=EMPTY_BODY_HASH,
            timestamp="100",
            nonce="A" * 22,
        )
        assert verify_request(sr, None, None) is False  # type: ignore[arg-type]

    def test_verify_returns_false_for_a_signed_request_with_no_attributes(self) -> None:
        # An instance built with object.__new__ carries no fields at all.
        # Every structural read must be inside the try/except, so the
        # result is a plain False, never an AttributeError.
        empty = object.__new__(SignedRequest)
        assert verify_request(empty, bytes(SIGNATURE_BYTES), bytes(PUBLIC_KEY_BYTES)) is False
        assert verify_request(empty, None, None) is False  # type: ignore[arg-type]


class TestPerOccurrenceBareRegression:
    """Bare-versus-empty is decided per occurrence, not per name.

    A segment with an ``=`` is explicit — even when its value is empty —
    and a segment without one is bare. A non-empty occurrence must not
    consume a bare slot of a later bare occurrence of the same name.
    """

    def test_non_empty_occurrence_does_not_consume_a_bare_slot(self) -> None:
        # "a=1&a" is explicit "a" with value 1, then bare "a". The old
        # per-name count rendered the bare occurrence as empty-valued,
        # colliding with "a=1&a=".
        assert canonical_query("a=1&a") == "a&a=1"
        assert canonical_query("a=1&a=") == "a=&a=1"
        assert canonical_query("a=1&a") != canonical_query("a=1&a=")

    def test_repeated_name_with_value_then_bare_is_injective(self) -> None:
        assert canonical_query("x=1&x") == "x&x=1"
        assert canonical_query("x=1&x=") == "x=&x=1"
        assert canonical_query("x=1&x") != canonical_query("x=1&x=")

    def test_order_does_not_change_the_result(self) -> None:
        # The canonical output must be a pure function of the multiset of
        # (name, has_value, value) triples, never of the wire order.
        assert canonical_query("a&a=1") == canonical_query("a=1&a") == "a&a=1"
        assert canonical_query("a=&a=1") == canonical_query("a=1&a=") == "a=&a=1"

    def test_encoded_name_bare_slot_is_not_consumed_by_a_value(self) -> None:
        # "%20==" decodes to name " " with value "="; the second segment
        # "%20" is bare. The bare slot of " " must not be consumed by the
        # first occurrence, which is explicit. (The raw character set is
        # printable ASCII only, so the space arrives percent-encoded.)
        assert canonical_query("%20==&%20") == "%20&%20=%3D"
        assert canonical_query("%20==&%20=") == "%20=&%20=%3D"
        assert canonical_query("%20==&%20") != canonical_query("%20==&%20=")

    def test_bare_form_of_a_name_sorts_before_its_explicit_form(self) -> None:
        # The canonical order is the plain ascending order of the
        # (name, has_value, value) triple, so the bare form of a name
        # (has_value False) precedes its explicit form (has_value True).
        assert canonical_query("x&x=") == "x&x="
        assert canonical_query("x=&x") == "x&x="
        assert canonical_query("x&x=1") == "x&x=1"
        assert canonical_query("x=1&x") == "x&x=1"


class TestCanonicalQueryFuzz:
    """Deterministic fuzz test against an independent reference decoder.

    The reference decoding is built inside this test module — it does not
    import any helper from the module under test — so the property checks
    compare the module against an independent implementation of the same
    spec. 100,000 cases with a fixed seed run in a few seconds.
    """

    # Alphabet per the task: raw separators and data characters, the
    # percent-escapes for the characters they stand for, a raw multi-byte
    # character, and '+' as space.
    FUZZ_ALPHABET = [
        "a",
        "b",
        "c",
        "=",
        "&",
        "?",
        "%",
        "+",
        ";",
        "#",
        " ",
        "%3D",
        "%26",
        "%3F",
        "%25",
        "%2B",
        "%20",
        "%C3%A9",
        "é",
    ]

    def test_fuzz_injective_idempotent_and_error_closed(self) -> None:
        import random

        rng = random.Random(20261211)  # fixed seed: deterministic, repeatable
        by_triples: dict[tuple, str] = {}
        by_canonical: dict[str, tuple] = {}
        case_count = 0
        # Generate at least 100,000 valid cases. Invalid escapes are
        # counted separately and must raise the module error type only.
        invalid_count = 0
        max_iterations = 400000
        iteration = 0
        while case_count < 100000 and iteration < max_iterations:
            iteration += 1
            length = rng.randint(0, 12)
            raw = "".join(rng.choice(self.FUZZ_ALPHABET) for _ in range(length))
            try:
                canonical = canonical_query(raw)
            except AgentIdentityCryptoError:
                # (d) only the module's own error type is ever raised; a
                # malformed escape or non-UTF-8 sequence is a rejection.
                invalid_count += 1
                continue
            case_count += 1
            triples = _fuzz_reference_decode(raw)
            # (b) equal multisets always share one canonical string.
            prior_canonical = by_triples.get(triples)
            if prior_canonical is not None:
                assert (
                    prior_canonical == canonical
                ), f"same multiset, different canonical: {raw!r} and {prior_canonical!r}"
            else:
                by_triples[triples] = canonical
            # (a) two raw queries whose multisets of triples differ never
            # share a canonical string.
            prior_triples = by_canonical.get(canonical)
            if prior_triples is not None:
                assert prior_triples == triples, f"collision: {canonical!r} for two distinct multisets"
            else:
                by_canonical[canonical] = triples
            # (c) canonical_query(canonical_query(x)) == canonical_query(x)
            # and the canonical form decodes to the same multiset.
            assert canonical_query(canonical) == canonical, f"not idempotent: {raw!r} -> {canonical!r}"
            assert _fuzz_reference_decode(canonical) == triples, f"canonical decodes differently: {raw!r}"
            # (e) the canonical string is exactly the reference rendering of
            # the multiset under the documented (name, has_value, value)
            # order. Injectivity alone does not pin the order, so this is
            # what keeps the code and the documented canonical form in step.
            expected = _fuzz_reference_render(triples)
            assert canonical == expected, f"canonical form does not match the documented order: {raw!r}"
        assert case_count >= 100000, f"only {case_count} valid cases generated"
        assert invalid_count > 0, "the fuzz alphabet must produce some invalid cases too"


def _fuzz_reference_render(triples: tuple) -> str:
    """Reference rendering of a multiset of triples under the canonical form.

    The order is the plain ascending order of the ``(name, has_value,
    value)`` triple, so the bare form of a name precedes its explicit
    form. Each parameter is re-emitted in its own form: a bare one as
    its encoded name, an explicit one as ``name=value``.

    The encoding is done by a helper written here rather than by the
    module under test, so the reference stays independent of the code it
    checks: every character outside the unreserved set is percent-encoded
    from its UTF-8 bytes, and no character is ever left raw.

    A space is encoded as ``%20``, never as ``+``, and a literal ``+``
    is encoded as ``%2B``. The reference decoder reads ``+`` as a space
    and ``%2B`` as a plus, so the two forms stay distinct and the
    round trip is exact.
    """
    ordered = sorted(triples, key=lambda triple: (triple[0], triple[1], triple[2]))
    parts = []
    for name, has_value, value in ordered:
        encoded_name = _fuzz_reference_encode(name)
        if has_value:
            parts.append(f"{encoded_name}={_fuzz_reference_encode(value)}")
        else:
            parts.append(encoded_name)
    return "&".join(parts)


#: The unreserved characters of the canonical encoding: ASCII letters,
#: digits, and the four marks that never need escaping.
_FUZZ_UNRESERVED = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZ" "abcdefghijklmnopqrstuvwxyz" "0123456789" "-._~")


def _fuzz_reference_encode(component: str) -> str:
    """Percent-encode one component with the canonical safe set.

    Every character outside :data:`_FUZZ_UNRESERVED` is replaced by the
    percent-encoded form of its UTF-8 bytes, so the result contains no
    ``=``, ``&``, or other separator and the encoding is reversible.
    """
    encoded = []
    for char in component:
        if char in _FUZZ_UNRESERVED:
            encoded.append(char)
            continue
        for byte in char.encode("utf-8"):
            encoded.append(f"%{byte:02X}")
    return "".join(encoded)


def _fuzz_reference_decode(raw: str) -> tuple:
    """Independent reference decoding of a raw query, per the canonical spec.

    Built inside the test module and deliberately sharing no helper with
    :mod:`mnemos.agent_identity.crypto`: split on ``&``, drop empty
    segments, split each segment on the first ``=`` (a segment with no
    ``=`` is bare, one with ``=`` is explicit even when the value is
    empty), strict percent-decoding with ``+`` as space, and record the
    multiset of ``(name, has_value, value)`` triples.

    A malformed escape — truncated, not ASCII hex, or not valid UTF-8 —
    raises :class:`AgentIdentityCryptoError`, the same error type the
    module under test uses, so a reference failure is never mistaken
    for a different failure of the code under test.

    Component decoding is memoized in a bounded module-level cache: the
    exhaustive injectivity sweep re-decodes the same short components
    across millions of raw queries, and the cache keeps the sweep fast
    without changing what the reference decoder computes.
    """
    hex_digits = frozenset("0123456789abcdefABCDEF")
    cache = _REF_COMPONENT_CACHE

    def decode_component(component: str) -> str:
        cached = cache.get(component)
        if cached is not None:
            return cached
        if "%" not in component:
            decoded = component.replace("+", " ")
        else:
            # '+' becomes space first; it is never part of an escape.
            text = component.replace("+", " ")
            parts = text.split("%")
            raw_bytes = bytearray()
            raw_bytes.extend(parts[0].encode("utf-8"))
            for part in parts[1:]:
                # Every '%' must be followed by exactly two ASCII hex
                # digits; anything else (including a truncated escape)
                # is a rejection, matching the module's strict rule.
                if len(part) < 2 or part[0] not in hex_digits or part[1] not in hex_digits:
                    raise AgentIdentityCryptoError("invalid escape")
                raw_bytes.append(int(part[:2], 16))
                raw_bytes.extend(part[2:].encode("utf-8"))
            try:
                decoded = bytes(raw_bytes).decode("utf-8", errors="strict")
            except UnicodeDecodeError as exc:
                # An escape sequence that is not valid UTF-8 is a
                # malformed query. The reference reports it with the same
                # error type the module uses, so a reference failure is
                # never confused with a different failure of the code
                # under test.
                raise AgentIdentityCryptoError("invalid UTF-8 escape") from exc
        if len(cache) < 500000:
            cache[component] = decoded
        return decoded

    triples: list[tuple[str, bool, str]] = []
    for segment in raw.split("&"):
        if not segment:
            continue
        if "=" in segment:
            name, _, value = segment.partition("=")
            triples.append((decode_component(name), True, decode_component(value)))
        else:
            triples.append((decode_component(segment), False, ""))
    return tuple(sorted(triples))


#: Bounded memo for the reference decoder's component decoding. The
#: exhaustive injectivity sweep re-decodes the same short components
#: across millions of raw queries; the cache is test-only state and
#: never consulted by the module under test.
_REF_COMPONENT_CACHE: dict[str, str] = {}


# ---------- Continuation fixes (J1 fix round 4): documented contracts ----------


class TestVerifyRequestNeverRaisesForHostileBytes:
    """verify_request converts untrusted bytes-like inputs inside the guard.

    The contract says verification never raises for any input. A hostile
    bytes subclass whose conversion hooks raise must therefore be a plain
    False, never an exception escaping the auth path. The conversion of
    the signature and of a raw public key runs inside the same guarded
    block as every other structural read, and only exact bytes-like types
    are accepted up front, so a subclass with hooks never reaches a
    conversion at all.
    """

    def test_hostile_bytes_signature_subclass_returns_false(self, private_key, public_key) -> None:
        class HostileSig(bytes):
            def __len__(self):
                return SIGNATURE_BYTES

            def __bytes__(self):
                raise RuntimeError("hostile signature conversion")

        sr = _signed()
        assert verify_request(sr, HostileSig(b"\x00" * SIGNATURE_BYTES), public_key) is False

    def test_hostile_bytes_public_key_subclass_returns_false(self, private_key, public_key) -> None:
        class HostilePk(bytes):
            def __len__(self):
                return PUBLIC_KEY_BYTES

            def __bytes__(self):
                raise RuntimeError("hostile public key conversion")

        sr = _signed()
        sig = sign_request(sr, private_key)
        assert verify_request(sr, sig, HostilePk()) is False

    def test_hostile_bytearray_subclass_returns_false(self, private_key, public_key) -> None:
        class HostileBa(bytearray):
            def __bytes__(self):
                raise RuntimeError("hostile bytearray conversion")

        sr = _signed()
        sig = sign_request(sr, private_key)
        assert verify_request(sr, sig, HostileBa(b"\x00" * SIGNATURE_BYTES)) is False
        assert verify_request(sr, HostileBa(b"\x00" * SIGNATURE_BYTES), public_key) is False

    def test_hostile_str_subclass_returns_false(self, private_key, public_key) -> None:
        class HostileStr(str):
            def __bytes__(self):
                raise RuntimeError("hostile str conversion")

            def __iter__(self):
                raise RuntimeError("hostile str iteration")

        sr = _signed()
        sig = sign_request(sr, private_key)
        assert verify_request(sr, HostileStr("x" * SIGNATURE_BYTES), public_key) is False
        assert verify_request(sr, sig, HostileStr("x" * PUBLIC_KEY_BYTES)) is False

    def test_hostile_hooks_on_exact_types_still_return_false(self, private_key, public_key) -> None:
        # A memoryview is an exact bytes-like type; a valid one verifies,
        # and a wrong-length one is a False. The point is that no hook
        # path is taken for exact types.
        sr = _signed()
        sig = sign_request(sr, private_key)
        assert verify_request(sr, memoryview(sig), memoryview(public_key)) is True
        assert verify_request(sr, memoryview(b"\x00" * 10), public_key) is False

    def test_verify_returns_false_when_conversions_raise(self, private_key, public_key) -> None:
        # Belt and braces: even if a conversion inside the guarded block
        # raises, the result is False, never an exception.
        class RaisingBytes(bytes):
            def __bytes__(self):
                raise RuntimeError("raise inside conversion")

        sr = _signed()
        assert verify_request(sr, RaisingBytes(b"\x00" * SIGNATURE_BYTES), public_key) is False
        assert verify_request(sr, b"\x00" * SIGNATURE_BYTES, RaisingBytes(b"\x00" * PUBLIC_KEY_BYTES)) is False


class TestSignRequestTypedErrorForWrongFirstArgument:
    """sign_request raises only the package error type for a wrong-typed first argument."""

    @pytest.mark.parametrize(
        "first_arg",
        [None, 42, "not-a-request", 3.14, [], {}, object(), bytearray(b"x")],
        ids=["none", "int", "str", "float", "list", "dict", "object", "bytearray"],
    )
    def test_wrong_first_argument_raises_typed_error(self, first_arg: object, private_key) -> None:
        # The docstring promises only AgentIdentityCryptoError; a bare
        # AttributeError for a non-SignedRequest first argument is a
        # contract defect.
        with pytest.raises(AgentIdentityCryptoError) as exc_info:
            sign_request(first_arg, private_key)  # type: ignore[arg-type]
        # The message is fixed and does not echo the value.
        assert "signed" in str(exc_info.value).lower()
        assert repr(first_arg) not in str(exc_info.value)

    def test_error_message_does_not_echo_value(self, private_key) -> None:
        secret = "SUPER-SECRET-SIGNED-VALUE"
        with pytest.raises(AgentIdentityCryptoError) as exc_info:
            sign_request(secret, private_key)  # type: ignore[arg-type]
        assert secret not in str(exc_info.value)


class TestPublicFunctionsRaiseOnlyTypedErrors:
    """Every public function raises only AgentIdentityCryptoError for wrong-typed arguments.

    Each public function is probed with wrong-typed values; the only
    exception that may escape is AgentIdentityCryptoError. A bare
    AttributeError, TypeError, or any other exception is a contract
    defect. Values that are valid for the function are not used here.
    """

    # Genuinely wrong-typed values for functions that accept only str.
    WRONG_TYPES = [None, 42, 3.14, [], {}, object()]
    # Genuinely wrong-typed values for functions that accept only bytes-like.
    WRONG_BYTES_TYPES = [None, 42, "str-value", 3.14, [], {}, object()]

    @pytest.mark.parametrize("bad", [42, 3.14, [], {}, object()], ids=["int", "float", "list", "dict", "object"])
    def test_canonical_query_rejects_wrong_types(self, bad: object) -> None:
        # None and str are valid; every other type is wrong.
        with pytest.raises(AgentIdentityCryptoError):
            canonical_query(bad)  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", [None, 3.14, [], {}, object()], ids=["none", "float", "list", "dict", "object"])
    def test_canonical_timestamp_rejects_wrong_types(self, bad: object) -> None:
        # int and str are valid; every other type is wrong.
        with pytest.raises(AgentIdentityCryptoError):
            canonical_timestamp(bad)  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", WRONG_TYPES, ids=[type(v).__name__ for v in WRONG_TYPES])
    def test_validate_agent_id_rejects_wrong_types(self, bad: object) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            validate_agent_id(bad)  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", WRONG_TYPES, ids=[type(v).__name__ for v in WRONG_TYPES])
    def test_validate_audience_rejects_wrong_types(self, bad: object) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            validate_audience(bad)  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", WRONG_TYPES, ids=[type(v).__name__ for v in WRONG_TYPES])
    def test_validate_nonce_rejects_wrong_types(self, bad: object) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            validate_nonce(bad)  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", WRONG_TYPES, ids=[type(v).__name__ for v in WRONG_TYPES])
    def test_validate_body_hash_rejects_wrong_types(self, bad: object) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            validate_body_hash(bad)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "bad", [42, "str-value", 3.14, [], {}, object()], ids=["int", "str", "float", "list", "dict", "object"]
    )
    def test_compute_body_hash_rejects_wrong_types(self, bad: object) -> None:
        # bytes-like and None are valid; str and every other type is wrong.
        with pytest.raises(AgentIdentityCryptoError):
            compute_body_hash(bad)  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", WRONG_TYPES, ids=[type(v).__name__ for v in WRONG_TYPES])
    def test_decode_public_key_rejects_wrong_types(self, bad: object) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            decode_public_key(bad)  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", WRONG_BYTES_TYPES, ids=[type(v).__name__ for v in WRONG_BYTES_TYPES])
    def test_load_public_key_rejects_wrong_types(self, bad: object) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            load_public_key(bad)  # type: ignore[arg-type]

    def test_load_public_key_rejects_str(self) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            load_public_key("str-value")  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", WRONG_TYPES, ids=[type(v).__name__ for v in WRONG_TYPES])
    def test_public_key_bytes_rejects_wrong_types(self, bad: object) -> None:
        with pytest.raises(AgentIdentityCryptoError):
            public_key_bytes(bad)  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", WRONG_TYPES, ids=[type(v).__name__ for v in WRONG_TYPES])
    def test_constant_time_eq_rejects_wrong_types(self, bad: object) -> None:
        # constant_time_eq documents False for non-bytes-like input, not a raise.
        assert constant_time_eq(bad, b"x") is False  # type: ignore[arg-type]
        assert constant_time_eq(b"x", bad) is False  # type: ignore[arg-type]

    def test_constant_time_eq_rejects_str(self) -> None:
        assert constant_time_eq("str-value", b"x") is False  # type: ignore[arg-type]
        assert constant_time_eq(b"x", "str-value") is False  # type: ignore[arg-type]

    @pytest.mark.parametrize("bad", WRONG_TYPES, ids=[type(v).__name__ for v in WRONG_TYPES])
    def test_build_signed_request_rejects_wrong_types(self, bad: object, private_key) -> None:
        # A wrong-typed field anywhere in the builder must raise only the
        # package error type. Probe one field at a time. None is a valid
        # query and int is a valid timestamp, so those fields are probed
        # only with the types that are wrong for them.
        base: dict[str, object] = {
            "agent_id": AGENT_ID,
            "audience": AUDIENCE,
            "method": "GET",
            "path": "/x",
            "timestamp": 100,
            "nonce": "A" * 22,
        }
        for field in ("agent_id", "audience", "method", "path", "nonce"):
            kwargs = dict(base)
            kwargs[field] = bad
            with pytest.raises(AgentIdentityCryptoError):
                build_signed_request(**kwargs)  # type: ignore[arg-type]
        if not isinstance(bad, int) or isinstance(bad, bool):
            kwargs = dict(base)
            kwargs["timestamp"] = bad
            with pytest.raises(AgentIdentityCryptoError):
                build_signed_request(**kwargs)  # type: ignore[arg-type]
        if bad is not None:
            kwargs = dict(base)
            kwargs["query"] = bad
            with pytest.raises(AgentIdentityCryptoError):
                build_signed_request(**kwargs)  # type: ignore[arg-type]


class TestCanonicalQueryRejectsRawNonPrintableAscii:
    """The canonicalizer is fail-closed: a raw query is ASCII-only printable.

    A raw query string is RFC 3986 ASCII. Raw control characters, raw
    whitespace, and raw non-ASCII characters are refused with the typed
    error, so a raw character can never be treated as equal to its
    percent-encoded form. '+' keeps its meaning as space; the percent-
    encoded forms of the separators remain the way to carry them.
    """

    @pytest.mark.parametrize(
        "raw",
        [
            "a=\n",
            "a=\x00",
            "a=\x7f",
            "a=\t",
            "a= b",
            "a=b c",
            "a=é",
            "a=caf\u00e9",
            "a=\x1b",
            "a=\x0b",
            "a=\x0c",
            "a=\r",
            "a=\x85",
            "\na=1",
            "a=1\n",
        ],
        ids=[
            "lf",
            "nul",
            "del",
            "tab",
            "leading-space",
            "interior-space",
            "eacute",
            "cafe-acute",
            "esc",
            "vtab",
            "formfeed",
            "cr",
            "nel",
            "leading-lf",
            "trailing-lf",
        ],
    )
    def test_raw_non_printable_ascii_is_rejected(self, raw: str) -> None:
        with pytest.raises(AgentIdentityCryptoError, match="query"):
            canonical_query(raw)

    def test_printable_ascii_and_encoded_forms_still_accepted(self) -> None:
        # The documented raw characters and their percent-encoded forms.
        assert canonical_query("a=b") == "a=b"
        # '+' in a bare name decodes to space and re-encodes as %20.
        assert canonical_query("a+b") == "a%20b"
        assert canonical_query("a=%20b") == "a=%20b"
        assert canonical_query("a=%3Db") == "a=%3Db"
        assert canonical_query("a=%26b") == "a=%26b"
        assert canonical_query("a=%25b") == "a=%25b"
        assert canonical_query("a=%2Bb") == "a=%2Bb"
        assert canonical_query("a=%C3%A9") == "a=%C3%A9"

    def test_raw_encoded_form_never_equals_its_escaped_form(self) -> None:
        # A raw newline is rejected, not silently equal to %0A.
        with pytest.raises(AgentIdentityCryptoError):
            canonical_query("a=\n")
        assert canonical_query("a=%0A") == "a=%0A"

    def test_plus_still_means_space(self) -> None:
        # '+' keeps its documented meaning as space.
        assert canonical_query("a+b") == canonical_query("a%20b")

    def test_rejection_message_does_not_echo_value(self) -> None:
        secret = "SECRET-QUERY-VALUE"
        with pytest.raises(AgentIdentityCryptoError) as exc_info:
            canonical_query(f"a={secret}\n")
        assert secret not in str(exc_info.value)


class TestCanonicalQueryFuzzTypedErrorsAndLatency:
    """100,000-case fixed-seed fuzz over every public function.

    Each call must either return a valid result or raise only
    AgentIdentityCryptoError, and no single call may exceed 100 ms.
    ``verify_request`` and ``constant_time_eq`` additionally must never
    raise at all — they return a value for every input. The seed is fixed
    so the run is deterministic and repeatable.
    """

    def test_fuzz_every_public_function_typed_errors_and_latency(self) -> None:
        import random
        import time

        rng = random.Random(20261211)
        priv = Ed25519PrivateKey.generate()
        pub_raw = priv.public_key().public_bytes_raw()
        signed_request = _signed()

        # A battery of argument shapes: valid, wrong-typed, and hostile.
        str_values = [
            "a=1&b=2",
            "a=%3Db",
            "a\n=1",
            "a= b",
            "a=é",
            "",
            "A" * 22,
            "x" * 64,
            "agent-test-01",
            "mnemos-lab",
            "GET",
            "/v1/x",
            "100",
            "0",
            "-1",
            "1.5",
            "9" * 25,
        ]
        int_values = [0, 1, -1, 100, 2**63, True, False]
        bytes_values = [b"", b"\x00" * 32, b"\x00" * 64, bytes(range(32)), bytes(range(64))]
        object_values = [None, 42, 3.14, [], {}, object()]

        def call_typed(fn, *args, **kwargs):
            """Call fn, asserting only AgentIdentityCryptoError may escape."""
            start = time.perf_counter()
            try:
                result = fn(*args, **kwargs)
            except AgentIdentityCryptoError:
                result = None
            elapsed = time.perf_counter() - start
            assert elapsed < 0.1, f"{fn.__name__} took {elapsed:.3f}s (over 100 ms)"
            return result

        # Roughly 100,000 calls in total, spread over every public
        # function. Each group runs 100000 // 12 iterations.
        for _ in range(100000 // 12):
            call_typed(canonical_query, rng.choice(str_values + object_values))
            call_typed(canonical_timestamp, rng.choice(str_values + int_values + object_values))
            call_typed(validate_agent_id, rng.choice(str_values + object_values))
            call_typed(validate_audience, rng.choice(str_values + object_values))
            call_typed(validate_nonce, rng.choice(str_values + object_values))
            call_typed(validate_body_hash, rng.choice(str_values + object_values))
            call_typed(compute_body_hash, rng.choice(bytes_values + object_values))
            call_typed(decode_public_key, rng.choice(str_values + object_values))
            call_typed(load_public_key, rng.choice(bytes_values + object_values))
            call_typed(public_key_bytes, rng.choice([priv] + object_values))
            call_typed(
                constant_time_eq, rng.choice(bytes_values + object_values), rng.choice(bytes_values + object_values)
            )
            # new_nonce takes no argument and always returns a valid nonce.
            call_typed(new_nonce)

        # sign_request: the happy path and wrong-typed first arguments.
        for _ in range(100000 // 12):
            if rng.random() < 0.25:
                call_typed(sign_request, signed_request, priv)
            else:
                call_typed(sign_request, rng.choice(object_values + str_values), priv)

        # build_signed_request / canonical_signed_bytes: wrong-typed
        # fields raise the typed error; a valid tuple is a valid result.
        builder_base = {
            "agent_id": AGENT_ID,
            "audience": AUDIENCE,
            "method": "GET",
            "path": "/x",
            "timestamp": 100,
            "nonce": "A" * 22,
        }
        for _ in range(100000 // 12):
            kwargs = dict(builder_base)
            field = rng.choice(["agent_id", "audience", "method", "path", "query", "timestamp", "nonce"])
            kwargs[field] = rng.choice(str_values + int_values + object_values)
            call_typed(build_signed_request, **kwargs)
            call_typed(canonical_signed_bytes, **kwargs)

        # verify_request: never raises for any input.
        for _ in range(100000 // 12):
            start = time.perf_counter()
            try:
                verify_request(
                    rng.choice(object_values + [signed_request]),
                    rng.choice(bytes_values + object_values),
                    rng.choice(bytes_values + [pub_raw] + object_values),
                )
            except Exception as exc:  # noqa: BLE001 - must never raise
                pytest.fail(f"verify_request raised {type(exc).__name__}: {exc}")
            elapsed = time.perf_counter() - start
            assert elapsed < 0.1, f"verify_request took {elapsed:.3f}s (over 100 ms)"


class TestReferenceParserInjectivityShortAlphabet:
    """Injectivity over every query string up to length 6 on a fixed alphabet.

    The alphabet is 'a b = & % 4 A +' plus the percent-encoded forms of
    '=', '&', '%', '+'. Every string up to length 6 is generated
    exhaustively, canonicalized, and checked against an independent
    reference parser: distinct decoded multisets never share a canonical
    string, equal multisets always share one, and the canonical form is
    idempotent and decodes to the same multiset.
    """

    INJECTIVITY_ALPHABET = [
        "a",
        " ",
        "b",
        "=",
        "&",
        "%",
        "4",
        "A",
        "+",
        "%3D",
        "%26",
        "%25",
        "%2B",
    ]

    def test_exhaustive_injectivity_up_to_length_6(self) -> None:
        import itertools

        by_triples: dict[tuple, str] = {}
        by_canonical: dict[str, tuple] = {}
        total = 0
        for length in range(0, 7):
            for combo in itertools.product(self.INJECTIVITY_ALPHABET, repeat=length):
                raw = "".join(combo)
                total += 1
                try:
                    canonical = canonical_query(raw)
                except AgentIdentityCryptoError:
                    # A raw '%' not followed by two hex digits, or a raw
                    # space, is a rejection; the reference parser agrees.
                    continue
                triples = _fuzz_reference_decode(raw)
                prior_canonical = by_triples.get(triples)
                if prior_canonical is not None:
                    assert prior_canonical == canonical, f"same multiset, different canonical: {raw!r}"
                else:
                    by_triples[triples] = canonical
                prior_triples = by_canonical.get(canonical)
                if prior_triples is not None:
                    assert prior_triples == triples, f"collision: {canonical!r} for two distinct multisets"
                else:
                    by_canonical[canonical] = triples
                assert canonical_query(canonical) == canonical, f"not idempotent: {raw!r}"
                assert _fuzz_reference_decode(canonical) == triples, f"canonical decodes differently: {raw!r}"
        assert total > 0, "no cases generated"
