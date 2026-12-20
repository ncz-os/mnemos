"""Unit tests for the agent key-file helper (V8-O08 J8).

Covers ``mnemos.agent_identity.keyfile``: the env-var key file path, the
``0600`` write, the owner-only load, and the per-request signed headers.
Every key pair is generated at runtime; nothing here assigns a fixed value
to a name that holds key material.
"""

from __future__ import annotations

import base64
import os
import stat

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.agent_identity import keyfile
from mnemos.agent_identity.crypto import (
    AgentIdentityCryptoError,
    build_signed_request,
    decode_public_key,
    new_nonce,
    public_key_bytes,
    verify_request,
)


def _fresh_key() -> Ed25519PrivateKey:
    return Ed25519PrivateKey.generate()


def test_key_file_path_requires_the_variable(monkeypatch):
    monkeypatch.delenv(keyfile.KEY_FILE_ENV_VAR, raising=False)
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.key_file_path()


def test_key_file_path_rejects_blank(monkeypatch, tmp_path):
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, "   ")
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.key_file_path()
    _ = tmp_path


def test_save_creates_owner_only_file_and_load_round_trips(monkeypatch, tmp_path):
    target = tmp_path / "agent" / "signing.key"
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(target))
    key = _fresh_key()
    resolved = keyfile.save_private_key(key)
    assert resolved == target.resolve()
    mode = stat.S_IMODE(os.stat(resolved).st_mode)
    assert mode == 0o600
    loaded = keyfile.load_private_key()
    assert public_key_bytes(loaded) == public_key_bytes(key)


def test_load_uses_explicit_path_over_environment(monkeypatch, tmp_path):
    first = tmp_path / "first.key"
    second = tmp_path / "second.key"
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(first))
    keyfile.save_private_key(_fresh_key(), first)
    other = _fresh_key()
    keyfile.save_private_key(other, second)
    assert public_key_bytes(keyfile.load_private_key(second)) == public_key_bytes(other)
    assert public_key_bytes(keyfile.load_private_key()) != public_key_bytes(other)


def test_load_refuses_group_readable_file(monkeypatch, tmp_path):
    target = tmp_path / "shared.key"
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(target))
    keyfile.save_private_key(_fresh_key())
    os.chmod(target, 0o640)
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.load_private_key()


def test_load_refuses_missing_file(monkeypatch, tmp_path):
    missing = tmp_path / "absent.key"
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(missing))
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.load_private_key()


def test_load_refuses_wrong_length_file(monkeypatch, tmp_path):
    target = tmp_path / "short.key"
    target.write_bytes(b"\x01\x02\x03")
    os.chmod(target, 0o600)
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(target))
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.load_private_key()


def test_load_refuses_oversized_file(monkeypatch, tmp_path):
    target = tmp_path / "big.key"
    target.write_bytes(b"\x00" * (keyfile._MAX_KEY_FILE_BYTES + 8))
    os.chmod(target, 0o600)
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(target))
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.load_private_key()


def test_save_refuses_non_key():
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.save_private_key("not-a-key")  # type: ignore[arg-type]


def test_generate_writes_and_returns_usable_key(monkeypatch, tmp_path):
    target = tmp_path / "generated.key"
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(target))
    key = keyfile.generate_private_key()
    assert stat.S_IMODE(os.stat(target).st_mode) == 0o600
    assert public_key_bytes(keyfile.load_private_key()) == public_key_bytes(key)


def test_enrollment_text_is_the_enrollment_wire_form():
    key = _fresh_key()
    text = keyfile.enrollment_public_key_text(key)
    assert decode_public_key(text) == public_key_bytes(key)
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.enrollment_public_key_text("not-a-key")  # type: ignore[arg-type]


def test_signed_headers_verify_against_the_stored_public_key():
    key = _fresh_key()
    agent_id = "agent-stdio-01"
    headers = keyfile.signed_headers(
        private_key=key,
        agent_id=agent_id,
        audience="mnemos",
        method="POST",
        path="/v1/memories",
        body=b'{"a": 1}',
        timestamp=1_700_000_000,
        nonce=new_nonce(),
    )
    assert set(headers) == {"Authorization", "X-MNEMOS-Timestamp", "X-MNEMOS-Nonce"}
    scheme, _, credential = headers["Authorization"].partition(" ")
    assert scheme == "Agent"
    claimed, _, encoded = credential.partition(":")
    assert claimed == agent_id
    signature = base64.urlsafe_b64decode(encoded + "==")
    signed = build_signed_request(
        agent_id=agent_id,
        audience="mnemos",
        method="POST",
        path="/v1/memories",
        body=b'{"a": 1}',
        timestamp=headers["X-MNEMOS-Timestamp"],
        nonce=headers["X-MNEMOS-Nonce"],
    )
    assert verify_request(signed, signature, public_key_bytes(key))


def test_signed_headers_tamper_is_detected():
    key = _fresh_key()
    agent_id = "agent-stdio-02"
    body = b'{"a": 1}'
    headers = keyfile.signed_headers(
        private_key=key,
        agent_id=agent_id,
        audience="mnemos",
        method="POST",
        path="/v1/memories",
        body=body,
        timestamp=1_700_000_000,
        nonce=new_nonce(),
    )
    _, _, credential = headers["Authorization"].partition(" ")
    _, _, encoded = credential.partition(":")
    signature = base64.urlsafe_b64decode(encoded + "==")
    pub = public_key_bytes(key)
    stamp = headers["X-MNEMOS-Timestamp"]
    nonce_value = headers["X-MNEMOS-Nonce"]
    assert verify_request(
        build_signed_request(
            agent_id=agent_id,
            audience="mnemos",
            method="POST",
            path="/v1/memories",
            body=body,
            timestamp=stamp,
            nonce=nonce_value,
        ),
        signature,
        pub,
    )
    forged = build_signed_request(
        agent_id=agent_id,
        audience="mnemos",
        method="POST",
        path="/v1/memories",
        body=b'{"a": 2}',
        timestamp=stamp,
        nonce=nonce_value,
    )
    assert not verify_request(forged, signature, pub)
    for altered in (
        {"method": "PATCH"},
        {"path": "/v1/other"},
        {"query": "owner=alice"},
        {"timestamp": str(int(stamp) + 1)},
        {"nonce": new_nonce()},
        {"agent_id": "agent-stdio-99"},
        {"audience": "other"},
    ):
        kwargs: dict = {
            "agent_id": agent_id,
            "audience": "mnemos",
            "method": "POST",
            "path": "/v1/memories",
            "body": body,
            "timestamp": stamp,
            "nonce": nonce_value,
        }
        kwargs.update(altered)
        assert not verify_request(build_signed_request(**kwargs), signature, pub)


def test_signed_headers_require_a_key_object():
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.signed_headers(
            private_key="not-a-key",  # type: ignore[arg-type]
            agent_id="agent-stdio-03",
            audience="mnemos",
            method="GET",
            path="/v1/memories",
            timestamp=1_700_000_000,
            nonce=new_nonce(),
        )


def test_signed_headers_reject_bad_fields():
    key = _fresh_key()
    with pytest.raises((keyfile.AgentKeyFileError, AgentIdentityCryptoError)):
        keyfile.signed_headers(
            private_key=key,
            agent_id="",
            audience="mnemos",
            method="GET",
            path="/v1/memories",
            timestamp=1_700_000_000,
            nonce=new_nonce(),
        )


def test_signing_context_is_none_without_an_id(monkeypatch):
    monkeypatch.delenv(keyfile.AGENT_ID_ENV_VAR, raising=False)
    assert keyfile.signing_context() is None


def test_signing_context_reads_id_and_audience(monkeypatch):
    monkeypatch.setenv(keyfile.AGENT_ID_ENV_VAR, "agent-stdio-04")
    from types import SimpleNamespace

    settings = SimpleNamespace(auth=SimpleNamespace(agent_audience="edge-01"))
    assert keyfile.signing_context(settings) == ("agent-stdio-04", "edge-01")


# ── Mutation-style checks: a silently removed guard must fail ────────────────


def test_removed_owner_check_would_be_caught(monkeypatch, tmp_path):
    """The owner-only refusal is load-bearing: group readability fails."""
    target = tmp_path / "exposed.key"
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(target))
    keyfile.save_private_key(_fresh_key())
    os.chmod(target, 0o604)
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.load_private_key()


def test_removed_length_check_would_be_caught(monkeypatch, tmp_path):
    """A truncated file is refused rather than padded or accepted."""
    target = tmp_path / "truncated.key"
    target.write_bytes(b"\x00" * 31)
    os.chmod(target, 0o600)
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(target))
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.load_private_key()


def test_save_refuses_a_symlink_at_the_target_and_leaves_its_destination_alone(tmp_path):
    destination = tmp_path / "elsewhere.key"
    destination.write_bytes(b"unrelated")
    link = tmp_path / "agent.key"
    link.symlink_to(destination)
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.save_private_key(_fresh_key(), link)
    assert destination.read_bytes() == b"unrelated"
    assert link.is_symlink()
    assert [p.name for p in tmp_path.iterdir() if p.name.endswith(".tmp")] == []


def test_save_replaces_an_existing_loose_file_with_an_owner_only_one(tmp_path):
    target = tmp_path / "agent.key"
    target.write_bytes(b"x" * 40)
    os.chmod(target, 0o666)
    key = _fresh_key()
    keyfile.save_private_key(key, target)
    assert stat.S_IMODE(os.stat(target).st_mode) == 0o600
    assert public_key_bytes(keyfile.load_private_key(target)) == public_key_bytes(key)
    assert [p.name for p in tmp_path.iterdir()] == ["agent.key"]


def test_save_never_exposes_the_key_beyond_its_owner_even_under_a_permissive_umask(tmp_path):
    previous = os.umask(0)
    try:
        target = tmp_path / "agent.key"
        keyfile.save_private_key(_fresh_key(), target)
    finally:
        os.umask(previous)
    assert stat.S_IMODE(os.stat(target).st_mode) == 0o600


def test_save_failure_leaves_no_staging_file(monkeypatch, tmp_path):
    target = tmp_path / "agent.key"

    def refuse(*_args, **_kwargs):
        raise OSError("replace refused")

    monkeypatch.setattr(keyfile.os, "replace", refuse)
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.save_private_key(_fresh_key(), target)
    assert list(tmp_path.iterdir()) == []


def test_load_follows_a_symlink_but_checks_the_file_it_leads_to(tmp_path):
    real = tmp_path / "real.key"
    key = _fresh_key()
    keyfile.save_private_key(key, real)
    link = tmp_path / "link.key"
    link.symlink_to(real)
    assert public_key_bytes(keyfile.load_private_key(link)) == public_key_bytes(key)
    os.chmod(real, 0o640)
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.load_private_key(link)


def test_load_refuses_a_file_owned_by_another_user(monkeypatch, tmp_path):
    target = tmp_path / "agent.key"
    keyfile.save_private_key(_fresh_key(), target)
    monkeypatch.setattr(keyfile.os, "geteuid", lambda: os.stat(target).st_uid + 1)
    with pytest.raises(keyfile.AgentKeyFileError, match="not owned"):
        keyfile.load_private_key(target)


def test_load_refuses_a_directory_and_a_fifo(tmp_path):
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.load_private_key(tmp_path)
    fifo = tmp_path / "pipe.key"
    os.mkfifo(fifo, 0o600)
    with pytest.raises(keyfile.AgentKeyFileError, match="not a regular file"):
        keyfile.load_private_key(fifo)


def test_load_checks_the_opened_descriptor_not_the_path(monkeypatch, tmp_path):
    """A path swap after the open cannot change what was checked: no path-based stat runs."""
    target = tmp_path / "agent.key"
    keyfile.save_private_key(_fresh_key(), target)
    calls = []
    real_stat = os.stat

    def spy(path, *args, **kwargs):
        calls.append(path)
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(keyfile.os, "stat", spy)
    keyfile.load_private_key(target)
    assert calls == []


def test_save_creates_its_staging_file_exclusively(monkeypatch, tmp_path):
    """A file already sitting at the staging name is refused, never reused."""
    monkeypatch.setattr(keyfile.secrets, "token_hex", lambda _n: "fixed")
    target = tmp_path / "agent.key"
    occupied = tmp_path / ".agent.key.fixed.tmp"
    occupied.write_bytes(b"occupied")
    with pytest.raises(keyfile.AgentKeyFileError):
        keyfile.save_private_key(_fresh_key(), target)
    assert occupied.read_bytes() == b"occupied"
    assert not target.exists()
