"""Compression manifests follow the read rules of GET by id."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest
from fastapi import HTTPException

from mnemos.api.routes import memories
from mnemos.core.security import UserContext

_SECRET = "root login password is DenylistSelfTest2NotReal99"


class _Conn:
    def __init__(self, namespace):
        self.namespace = namespace
        self.sql = ""
        self.args = ()

    async def fetchrow(self, sql, *args):
        if "FROM memories " in sql:
            self.sql, self.args = sql, args
            return {"namespace": self.namespace, "stored_compressed_content": None} if self.namespace else None
        return {
            "engine_id": "e",
            "engine_version": "1",
            "compressed_content": _SECRET,
            "compressed_tokens": 1,
            "compression_ratio": 1.0,
            "quality_score": 1.0,
            "composite_score": 1.0,
            "scoring_profile": "p",
            "judge_model": None,
            "selected_at": None,
            "winner_candidate_id": None,
        }

    async def fetch(self, sql, *args):
        return []


def _wire(monkeypatch, conn):
    class _Pool:
        @asynccontextmanager
        async def acquire(self):
            yield conn

    @asynccontextmanager
    async def _rls(_conn, _user):
        yield

    monkeypatch.setattr(memories, "require_postgres_pool_or_503", lambda **_: _Pool())
    monkeypatch.setattr(memories, "_rls_context", _rls)


def _user(role):
    return UserContext(user_id="u1", group_ids=[], role=role, namespace="work", authenticated=True)


def _get(role):
    return asyncio.run(memories.get_compression_manifests("m1", include_content=True, user=_user(role)))


def test_non_root_query_excludes_the_vault(monkeypatch):
    conn = _Conn(None)
    _wire(monkeypatch, conn)
    with pytest.raises(HTTPException) as caught:
        _get("user")
    assert caught.value.status_code == 404
    assert "namespace <> $4" in conn.sql and "secret_vaulted" in conn.sql
    assert conn.args[-1] == "vault"


@pytest.mark.parametrize("role", ["user", "root"])
def test_content_outside_the_vault_is_redacted(monkeypatch, role):
    _wire(monkeypatch, _Conn("work"))
    result = _get(role)
    assert "DenylistSelfTest2NotReal99" not in result["variant"]["compressed_content"]


def test_root_reads_a_vault_row_in_full(monkeypatch):
    _wire(monkeypatch, _Conn("vault"))
    result = _get("root")
    assert result["variant"]["compressed_content"] == _SECRET


@pytest.mark.parametrize("identical", [True, False])
def test_manifest_copies_use_the_original_text_spans(monkeypatch, identical):
    class Conn(_Conn):
        async def fetchrow(self, sql, *args):
            row = await super().fetchrow(sql, *args)
            body = "winter-memo in the notes"
            if "FROM memories " in sql:
                return {
                    **row,
                    "content": "a separate summary",
                    "verbatim_content": body,
                    "metadata": {"secret_redact_fields": {"verbatim_content": [[0, len("winter-memo")]]}},
                }
            return {**row, "compressed_content": body if identical else "winter-memo"}

    _wire(monkeypatch, Conn("work"))
    result = _get("root")
    assert result["variant"]["compressed_content"] == ("[REDACTED] in the notes" if identical else "[REDACTED]")


def test_manifest_variant_with_missing_stored_copy_uses_its_source_policy(monkeypatch):
    class Conn(_Conn):
        async def fetchrow(self, sql, *args):
            row = await super().fetchrow(sql, *args)
            if "FROM memories " in sql:
                return {
                    **row,
                    "content": "a separate summary",
                    "verbatim_content": None,
                    "metadata": {"secret_redact_fields": {"content": [[0, 1]], "compressed_content": [[0, 5]]}},
                }
            return {**row, "compressed_content": "brief winter memo"}

    _wire(monkeypatch, Conn("work"))
    result = _get("user")
    assert result["variant"]["compressed_content"] == "[REDACTED]"
