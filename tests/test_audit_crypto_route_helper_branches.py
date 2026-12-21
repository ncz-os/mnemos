"""Branch-coverage tests for the audit crypto and route-helper edge cases.

Each test drives one condition the ordinary round-trip tests never reach and
asserts what that branch does: the error it raises and its type or message,
the value it returns, or the state it leaves behind. Nothing here needs a
database service; SQLite or plain objects are enough.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace

import pytest

from mnemos.audit.crypto import (
    PAYLOAD_VERSION_ACCESS,
    PAYLOAD_VERSION_ACTOR,
    PAYLOAD_VERSION_CONTENT,
    AuditEntry,
    canonical_payload_hash,
    derive_writer_keypair,
)


def _entry_kwargs(**overrides) -> dict:
    kwargs = {
        "entry_id": uuid.uuid4().bytes,
        "memory_id": uuid.uuid4().bytes,
        "prev_entry_id": None,
        "prev_entry_hash": None,
        "op": "create",
        "payload_hash": b"\x00" * 32,
        "writer_id": "alice",
        "writer_pubkey": b"\x11" * 32,
        "signed_at": "2026-12-20T00:00:00+00:00",
    }
    kwargs.update(overrides)
    return kwargs


# ---------- crypto: _check_actor refusal ----------


def test_a_lone_surrogate_actor_is_refused() -> None:
    """An actor string that cannot be encoded as UTF-8 is refused for signing."""
    with pytest.raises(ValueError) as caught:
        canonical_payload_hash(
            memory_id="mem_x",
            content="c",
            category="facts",
            subcategory=None,
            metadata=None,
            embedding=None,
            payload_version=PAYLOAD_VERSION_ACTOR,
            actor="\ud800",
        )
    assert str(caught.value) == "actor is not encodable"


def test_audit_entry_refuses_a_non_string_actor() -> None:
    """Constructing an entry with a non-string actor raises before signing."""
    with pytest.raises(ValueError) as caught:
        AuditEntry(**_entry_kwargs(actor=123))
    assert str(caught.value) == "actor must be a string"


def test_audit_entry_refuses_an_actor_before_payload_version_three() -> None:
    """A non-empty actor is only carried by payload version 3."""
    for version in (PAYLOAD_VERSION_CONTENT, PAYLOAD_VERSION_ACCESS):
        with pytest.raises(ValueError) as caught:
            AuditEntry(**_entry_kwargs(payload_version=version, actor="agent-01"))
        assert str(caught.value) == "actor is only carried by payload version 3"
    ok = AuditEntry(**_entry_kwargs(payload_version=PAYLOAD_VERSION_CONTENT, actor=""))
    assert ok.actor == ""


def test_empty_writer_id_cannot_derive_a_key() -> None:
    with pytest.raises(ValueError) as caught:
        derive_writer_keypair(b"secret", "")
    assert str(caught.value) == "writer_id is empty; cannot derive writer key"


# ---------- route_helper: the MariaDB snapshot read ----------


@pytest.mark.asyncio
async def test_mariadb_snapshot_reads_the_embedding_join_table(monkeypatch) -> None:
    """On MariaDB the vector lives in memory_embeddings, so the snapshot SQL
    joins that table and asks for the text form of the embedding."""
    from mnemos.audit import route_helper

    seen: list[tuple[str, tuple]] = []

    class _Ops:
        def __init__(self, tx, dialect) -> None:
            self.dialect = dialect

        async def fetchone(self, sql, *params):
            seen.append((sql, params))
            return {"content": "c"}

    monkeypatch.setattr("mnemos.persistence.worker_lifecycle._Ops", _Ops)
    monkeypatch.setattr("mnemos.persistence.worker_lifecycle.transaction_dialect", lambda tx: "mysql")
    tx = SimpleNamespace(conn=SimpleNamespace(server_version="5.5.5-10.11.6-MariaDB"))
    row = await route_helper.fetch_audit_snapshot(tx, "mem_maria", lock=False)
    assert row == {"content": "c"}
    sql, params = seen[0]
    assert "VEC_ToText(me.embedding) AS embedding" in sql
    assert "LEFT JOIN memory_embeddings me ON me.memory_id = m.id" in sql
    assert "FOR UPDATE" not in sql
    assert params == ("mem_maria",)


@pytest.mark.asyncio
async def test_mariadb_snapshot_locks_when_asked(monkeypatch) -> None:
    """The MariaDB SQL takes the row lock only when the caller asked for it."""
    from mnemos.audit import route_helper

    seen: list[str] = []

    class _Ops:
        def __init__(self, tx, dialect) -> None:
            self.dialect = dialect

        async def fetchone(self, sql, *params):
            seen.append(sql)
            return None

    monkeypatch.setattr("mnemos.persistence.worker_lifecycle._Ops", _Ops)
    monkeypatch.setattr("mnemos.persistence.worker_lifecycle.transaction_dialect", lambda tx: "mysql")
    tx = SimpleNamespace(conn=SimpleNamespace(server_version="10.11.6-MariaDB"))
    assert await route_helper.fetch_audit_snapshot(tx, "mem_maria") is None
    assert seen[0].endswith(" FOR UPDATE")


@pytest.mark.asyncio
async def test_mysql_snapshot_does_not_take_the_mariadb_path(monkeypatch) -> None:
    """A MySQL server with no MariaDB in its version string gets the plain SQL."""
    from mnemos.audit import route_helper

    seen: list[str] = []

    class _Ops:
        def __init__(self, tx, dialect) -> None:
            self.dialect = dialect

        async def fetchone(self, sql, *params):
            seen.append(sql)
            return None

    monkeypatch.setattr("mnemos.persistence.worker_lifecycle._Ops", _Ops)
    monkeypatch.setattr("mnemos.persistence.worker_lifecycle.transaction_dialect", lambda tx: "mysql")
    tx = SimpleNamespace(conn=SimpleNamespace(server_version="8.0.36"))
    await route_helper.fetch_audit_snapshot(tx, "mem_mysql", lock=False)
    assert "memory_embeddings" not in seen[0]


def test_is_mariadb_handles_a_transaction_without_a_connection() -> None:
    """A tx with no conn attribute, or a conn with no version, is not MariaDB."""
    from mnemos.audit.route_helper import _is_mariadb

    assert _is_mariadb(SimpleNamespace()) is False
    assert _is_mariadb(SimpleNamespace(conn=None)) is False
    assert _is_mariadb(SimpleNamespace(conn=SimpleNamespace(server_version=None))) is False
    assert _is_mariadb(SimpleNamespace(conn=SimpleNamespace(server_version="10.11.6-MariaDB"))) is True


# ---------- route_helper: actor candidates ----------


def test_actor_candidate_from_a_mapping_without_the_key() -> None:
    """A plain mapping with no actor key rebuilds with the empty actor."""
    from mnemos.audit.route_helper import _actor_candidates

    assert _actor_candidates({}, PAYLOAD_VERSION_ACTOR) == ("",)
    assert _actor_candidates({"actor": None}, PAYLOAD_VERSION_ACTOR) == ("",)
    assert _actor_candidates({"actor": "agent-01"}, PAYLOAD_VERSION_ACTOR) == ("agent-01",)
    assert _actor_candidates({"actor": "agent-01"}, PAYLOAD_VERSION_CONTENT) == ()


def test_actor_candidate_from_an_index_only_row() -> None:
    """A row that cannot be read with .get() is read by key instead."""
    from mnemos.audit.route_helper import _actor_candidates

    class _Row:
        def __init__(self, values) -> None:
            self._values = values

        def __getitem__(self, key):
            return self._values[key]

    assert _actor_candidates(_Row({"actor": "agent-01"}), PAYLOAD_VERSION_ACTOR) == ("agent-01",)
    assert _actor_candidates(_Row({}), PAYLOAD_VERSION_ACTOR) == ("",)
    assert _actor_candidates(_Row({"actor": ""}), PAYLOAD_VERSION_ACTOR) == ("",)


def test_actor_candidate_of_a_non_string_stored_actor_is_empty() -> None:
    """A stored actor that is not a string yields no candidate to verify."""
    from mnemos.audit.route_helper import _actor_candidates

    assert _actor_candidates({"actor": b"agent-01"}, PAYLOAD_VERSION_ACTOR) == ()
    assert _actor_candidates({"actor": 7}, PAYLOAD_VERSION_ACTOR) == ()


# ---------- route_helper: access fields from a stand-in transaction ----------


@pytest.mark.asyncio
async def test_access_fields_are_none_when_the_tx_shape_is_unknown() -> None:
    """A caller-built tx that is not one of the shipped dialects has no row to
    read, so the access fields cannot be established."""
    from mnemos.audit.route_helper import _UNSET, _resolve_access_fields

    result = await _resolve_access_fields(object(), "mem_x", owner_id=_UNSET, namespace=_UNSET, permission_mode=_UNSET)
    assert result is None


@pytest.mark.asyncio
async def test_access_fields_use_the_supplied_values_when_nothing_is_missing() -> None:
    from mnemos.audit.route_helper import _resolve_access_fields

    result = await _resolve_access_fields(
        object(), "mem_x", owner_id="alice", namespace="default", permission_mode=600
    )
    assert result == {"owner_id": "alice", "namespace": "default", "permission_mode": 600}
