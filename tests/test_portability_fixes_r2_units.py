"""Import tools, timestamp handling and backend-specific paths that need no server."""

from __future__ import annotations

import io
import json
import sqlite3
import urllib.error
import urllib.parse
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from mnemos.domain.memory_origin import OriginValidationError, extract_origin, validate_origin
from mnemos.domain.portability.export import _decode_deletion_log_cursor, _encode_deletion_log_cursor
from mnemos.domain.portability.serializers import _memory_to_record
from mnemos.domain.portability.timestamps import MalformedTimestampError, _parse_iso
from mnemos.persistence import sqlite as sqlite_module
from mnemos.persistence.sqlite import SqliteBackend
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.tools import memory_import, mpf_to_mif

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)


# ── record identity in the offline tools ─────────────────────────────────────


def test_flatten_uses_the_record_id():
    from mnemos.tools.mpf_records import flatten_memory_record

    assert flatten_memory_record({"id": "mem_a", "payload": {"content": "x"}})["id"] == "mem_a"
    assert flatten_memory_record({"id": "mem_a", "payload": {"content": "x", "id": None}})["id"] == "mem_a"
    assert flatten_memory_record({"id": "mem_a", "payload": {"content": "x", "id": "mem_a"}})["id"] == "mem_a"
    assert "id" not in flatten_memory_record({"payload": {"content": "x"}})


@pytest.mark.parametrize("record", [{"id": "mem_a", "payload": {"id": "mem_b"}}, {"payload": {"id": "mem_b"}}])
def test_flatten_refuses_a_payload_that_names_another_id(record):
    from mnemos.tools.mpf_records import MpfRecordIdConflict, flatten_memory_record

    with pytest.raises(MpfRecordIdConflict):
        flatten_memory_record(record)


@pytest.fixture
def calls(monkeypatch):
    seen: list[dict] = []

    def _urlopen(request, timeout=None):
        url = urllib.parse.urlsplit(request.full_url)
        body = json.loads(request.data)
        seen.append({"path": url.path, "query": url.query, "body": body})
        records = body.get("records", [])
        payload = {"imported": len(records), "skipped": 0, "failed": 0} if url.path == "/v1/import" else {}
        response = io.BytesIO(json.dumps(payload).encode("utf-8"))
        response.status = 200
        response.__enter__ = lambda *a: response
        response.__exit__ = lambda *a: False
        return response

    monkeypatch.setattr(memory_import.urllib.request, "urlopen", _urlopen)
    return seen


def _cli(*argv: str) -> int:
    return memory_import.main([*argv, "--endpoint", "http://cli.invalid"])


def _mpf_record(record_id: str, **payload) -> dict:
    return {
        "id": record_id,
        "kind": "memory",
        "payload_version": "mnemos-3.1",
        "payload": {"content": f"text of {record_id}", "category": "facts", **payload},
    }


def _sent_ids(calls) -> list[str]:
    return [record["id"] for call in calls if call["path"] == "/v1/import" for record in call["body"]["records"]]


@pytest.mark.parametrize("preserve", [False, True])
def test_cli_envelope_keeps_the_record_id_over_a_null_payload_id(tmp_path, calls, preserve):
    source = tmp_path / "in.mpf.json"
    source.write_text(
        json.dumps({"mpf_version": "0.1.1", "records": [_mpf_record("mem_keep", id=None)]}), encoding="utf-8"
    )
    argv = ["json", "--file", str(source)] + (["--preserve-metadata"] if preserve else [])
    assert _cli(*argv) == 0
    assert _sent_ids(calls) == ["mem_keep"]
    # Nothing was sent to plain creation, which would assign a new id.
    assert [call["path"] for call in calls] == ["/v1/import"]


@pytest.mark.parametrize("preserve", [False, True])
def test_cli_envelope_refuses_a_conflicting_payload_id(tmp_path, calls, preserve):
    source = tmp_path / "in.mpf.json"
    source.write_text(
        json.dumps(
            {"mpf_version": "0.1.1", "records": [_mpf_record("mem_good"), _mpf_record("mem_real", id="mem_other")]}
        ),
        encoding="utf-8",
    )
    argv = ["json", "--file", str(source)] + (["--preserve-metadata"] if preserve else [])
    assert _cli(*argv) != 0
    assert _sent_ids(calls) == ["mem_good"]
    assert "mem_other" not in json.dumps(calls)


def test_cli_jsonl_keeps_record_ids_and_refuses_conflicts(tmp_path, calls):
    source = tmp_path / "in.jsonl"
    lines = [_mpf_record("mem_one", id=None), _mpf_record("mem_two", id="mem_else"), _mpf_record("mem_three")]
    source.write_text("".join(json.dumps(line) + "\n" for line in lines), encoding="utf-8")
    assert _cli("json", "--file", str(source), "--jsonl") != 0
    assert sorted(_sent_ids(calls)) == ["mem_one", "mem_three"]
    assert "mem_else" not in json.dumps(calls)


def test_mpf_to_mif_keeps_the_record_id(tmp_path):
    from mnemos.portability import charon

    source = tmp_path / "in.json"
    envelope = {"mpf_version": "0.1.1", "records": [_mpf_record("mem_keep", id=None, namespace="default")]}
    source.write_text(json.dumps(envelope), encoding="utf-8")
    mpf_to_mif.convert(str(source), str(tmp_path / "bundle"))
    assert [row["id"] for row in charon.import_bundle(tmp_path / "bundle")] == ["mem_keep"]


def test_mpf_to_mif_refuses_a_conflicting_payload_id(tmp_path, capsys):
    source = tmp_path / "in.json"
    envelope = {"mpf_version": "0.1.1", "records": [_mpf_record("mem_real", id="mem_other", namespace="default")]}
    source.write_text(json.dumps(envelope), encoding="utf-8")
    with pytest.raises(ValueError, match="disagree"):
        mpf_to_mif.convert(str(source), str(tmp_path / "bundle"))
    with pytest.raises(SystemExit) as stopped:
        mpf_to_mif.main(["--file", str(source), "--out", str(tmp_path / "bundle2")])
    assert stopped.value.code == 2
    assert not (tmp_path / "bundle2" / "mif-manifest.json").exists()


# ── vault designation through the CLI ────────────────────────────────────────


@pytest.mark.parametrize("marking", [{"namespace": "vault"}, {"metadata": {"secret_vaulted": True}}])
def test_cli_ordinary_import_does_not_send_vault_records(tmp_path, calls, capsys, marking):
    source = tmp_path / "in.json"
    rows = [
        {"id": "mem_private", "content": "kept private", **marking},
        {"content": "also private, no id", **marking},
        {"id": "mem_open", "content": "open text"},
    ]
    source.write_text(json.dumps(rows), encoding="utf-8")
    assert _cli("json", "--file", str(source)) == 0
    sent = json.dumps(calls)
    assert "kept private" not in sent and "also private" not in sent
    assert _sent_ids(calls) == ["mem_open"]
    assert "2 vault record(s) excluded" in capsys.readouterr().out


def test_cli_trusted_restore_sends_vault_records(tmp_path, calls):
    source = tmp_path / "in.json"
    source.write_text(
        json.dumps([{"id": "mem_private", "content": "kept private", "namespace": "vault", "owner_id": "alice"}]),
        encoding="utf-8",
    )
    assert _cli("json", "--file", str(source), "--preserve-metadata") == 0
    (record,) = calls[0]["body"]["records"]
    assert record["payload"]["namespace"] == "vault"


# ── failed envelope requests ─────────────────────────────────────────────────


def _deletion_only_envelope(tmp_path):
    source = tmp_path / "deletions.mpf.json"
    source.write_text(
        json.dumps(
            {
                "mpf_version": "0.2.0",
                "records": [],
                "deletion_log": [
                    {"id": str(uuid.uuid4()), "record_id": "mem_gone", "deleted_at": "2026-03-04T05:06:07+00:00"}
                ],
            }
        ),
        encoding="utf-8",
    )
    return source


@pytest.mark.parametrize(
    "failure",
    [
        urllib.error.URLError("connection refused"),
        urllib.error.HTTPError("http://cli.invalid/v1/import", 503, "unavailable", {}, io.BytesIO(b"down")),
        TimeoutError("timed out"),
    ],
)
def test_cli_failed_deletion_only_restore_is_a_failure(tmp_path, monkeypatch, failure):
    def _urlopen(request, timeout=None):
        raise failure

    monkeypatch.setattr(memory_import.urllib.request, "urlopen", _urlopen)
    assert _cli("json", "--file", str(_deletion_only_envelope(tmp_path)), "--preserve-metadata") != 0


def test_cli_reports_deletion_log_outcomes(tmp_path, monkeypatch, capsys):
    def _urlopen(request, timeout=None):
        payload = {
            "imported": 0,
            "skipped": 0,
            "failed": 0,
            "sidecars_imported": {},
            "sidecars_skipped": {},
            "sidecars_failed": {"deletion_log": 1},
            "errors": ["[deletion_log] x: memory mem_gone is live; record refused"],
        }
        response = io.BytesIO(json.dumps(payload).encode("utf-8"))
        response.status = 200
        response.__enter__ = lambda *a: response
        response.__exit__ = lambda *a: False
        return response

    monkeypatch.setattr(memory_import.urllib.request, "urlopen", _urlopen)
    assert _cli("json", "--file", str(_deletion_only_envelope(tmp_path)), "--preserve-metadata") != 0
    out = capsys.readouterr().out
    assert "deletion_log: imported=0 skipped=0 failed=1" in out
    assert "memory mem_gone is live" in out


# ── timestamps ───────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "value",
    [
        "0001-01-01T00:00:00+14:00",
        "9999-12-31T23:59:59-14:00",
        "0001-01-01 00:30:00+01:00",
    ],
)
def test_origin_timestamp_outside_the_calendar_is_a_validation_error(value):
    with pytest.raises(OriginValidationError):
        validate_origin({"kind": "url", "ref": "https://example.org/a", "retrieved_at": value})


@pytest.mark.parametrize(
    "value,expected",
    [
        ("0001-01-01T00:00:00+00:00", "0001-01-01T00:00:00Z"),
        ("0001-01-01T00:00:00-14:00", "0001-01-01T14:00:00Z"),
        ("9999-12-31T23:59:59+14:00", "9999-12-31T09:59:59Z"),
    ],
)
def test_origin_timestamp_at_the_edge_of_the_calendar_is_kept(value, expected):
    assert validate_origin({"kind": "url", "ref": "https://example.org/a", "retrieved_at": value})["retrieved_at"] == (
        expected
    )


@pytest.mark.parametrize("redact", [False, True])
def test_export_of_a_stored_out_of_range_origin_does_not_raise(redact):
    row = {
        "id": "mem_a",
        "content": "text",
        "category": "facts",
        "metadata": {
            "origin": {"kind": "url", "ref": "https://example.org/a", "retrieved_at": "0001-01-01T00:00:00+14:00"}
        },
    }
    record = _memory_to_record(row, mpf_version="0.2", redact_secrets=redact)
    assert "origin" not in record.payload
    assert extract_origin(row["metadata"]) is None


def test_import_timestamp_outside_the_calendar_is_malformed():
    with pytest.raises(MalformedTimestampError):
        _parse_iso("0001-01-01T00:00:00+14:00")
    assert _parse_iso("0001-01-01T00:00:00+00:00") is not None


@pytest.mark.parametrize(
    "stored,expected",
    [
        ("2026-03-01 10:00:00", "2026-03-01T10:00:00+00:00"),
        ("2026-03-01T10:00:00", "2026-03-01T10:00:00+00:00"),
        ("2026-03-01T10:00:00.250000", "2026-03-01T10:00:00.250000+00:00"),
        ("2026-03-01T10:00:00Z", "2026-03-01T10:00:00+00:00"),
        ("2026-03-01T12:00:00+02:00", "2026-03-01T10:00:00+00:00"),
        (datetime(2026, 3, 1, 10, 0, 0), "2026-03-01T10:00:00+00:00"),
        (datetime(2026, 3, 1, 12, 0, 0, tzinfo=timezone(timedelta(hours=2))), "2026-03-01T10:00:00+00:00"),
    ],
)
def test_deletion_cursor_timestamp_is_utc_with_offset(stored, expected):
    from mnemos.domain.portability.export import _cursor_timestamp

    spelled = _cursor_timestamp(stored)
    assert spelled == expected
    token = _encode_deletion_log_cursor(spelled, "42", export_as_of="2026-03-02T00:00:00+00:00")
    assert _decode_deletion_log_cursor(token)["executed_at"] == expected


# ── SQLite paths ─────────────────────────────────────────────────────────────


async def _sqlite(path) -> SqliteBackend:
    store = SqliteBackend(path, SimpleNamespace())
    await store.open()
    return store


async def _add(store, memory_id: str) -> None:
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content="plain text",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace="work",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content="plain text",
            created=None,
            updated=None,
        )


async def _add_triple(store, triple_id: str, memory_id: str | None) -> None:
    async with store.transactional() as tx:
        await store.kg_triples.insert_kg_triple(
            tx,
            triple_id=triple_id,
            subject="a",
            predicate="uses",
            obj="b",
            subject_type=None,
            object_type=None,
            valid_from=None,
            valid_until=None,
            memory_id=memory_id,
            confidence=None,
            created=None,
            owner_id="alice",
            namespace="work",
        )


def _read(path, sql: str, *params) -> list[tuple]:
    conn = sqlite3.connect(str(path))
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("driver", ["aiosqlite", "sqlite3"])
async def test_sqlite_direct_delete_and_audit_on_both_connection_kinds(tmp_path, monkeypatch, driver):
    if driver == "sqlite3":
        monkeypatch.setattr(sqlite_module, "aiosqlite", None)
    elif sqlite_module.aiosqlite is None:
        pytest.skip("aiosqlite is not installed")
    path = tmp_path / "store.db"
    store = await _sqlite(path)
    try:
        assert isinstance(store._conn, sqlite3.Connection) is (driver == "sqlite3")
        await _add(store, "mem_a")
        await _add_triple(store, "kg_attached", "mem_a")
        await _add_triple(store, "kg_free", None)
        async with store.transactional() as tx:
            deleted = await store.memories.delete_memory(tx, "mem_a", visibility=ROOT, requested_by="alice")
        assert deleted is not None
    finally:
        await store.close()
    assert _read(path, "SELECT id FROM memories") == []
    assert _read(path, "SELECT id FROM kg_triples") == [("kg_free",)]
    assert _read(path, "SELECT memory_id, requested_by FROM deletion_log") == [("mem_a", "alice")]


@pytest.mark.asyncio
async def test_sqlite_morpheus_rollback_removes_graph_rows_of_removed_memories(tmp_path):
    path = tmp_path / "store.db"
    store = await _sqlite(path)
    try:
        await _add(store, "mem_made")
        await _add(store, "mem_kept")
        await _add_triple(store, "kg_made", "mem_made")
        await _add_triple(store, "kg_kept", "mem_kept")
        await _add_triple(store, "kg_free", None)
        async with store.transactional() as tx:
            await tx.conn.execute(
                "INSERT INTO morpheus_runs (id, owner_id, namespace, status) VALUES ('run_1', 'alice', 'work', 'done')"
            )
            await tx.conn.execute(
                "UPDATE memories SET morpheus_run_id = 'run_1', provenance = 'morpheus_local' WHERE id = 'mem_made'"
            )
        async with store.transactional() as tx:
            await store.morpheus.rollback_run(tx, "run_1", requested_by="root")
        async with store.transactional() as tx:
            exported = await store.kg_triples.fetch_kg_triples_for_export(
                tx,
                memory_ids=[],
                effective_owner=None,
                effective_ns=None,
                include_unattached=True,
                hard_limit=1000,
                include_secrets=True,
            )
    finally:
        await store.close()
    assert _read(path, "SELECT id FROM memories ORDER BY id") == [("mem_kept",)]
    assert _read(path, "SELECT id, memory_id FROM kg_triples ORDER BY id") == [
        ("kg_free", None),
        ("kg_kept", "mem_kept"),
    ]
    assert sorted(dict(row)["id"] for row in exported) == ["kg_free"]


@pytest.mark.asyncio
async def test_sqlite_federation_withdrawal_removes_graph_rows_of_the_replica(tmp_path):
    path = tmp_path / "store.db"
    store = await _sqlite(path)
    try:
        await _add(store, "fed:peer:r1")
        await _add_triple(store, "kg_replica", "fed:peer:r1")
        await _add_triple(store, "kg_free", None)
        async with store.transactional() as tx:
            await tx.conn.execute("UPDATE memories SET federation_source = 'peer' WHERE id = 'fed:peer:r1'")
        async with store.transactional() as tx:
            assert await store.federation.delete_federated_memory(tx, "peer", "r1") == 1
    finally:
        await store.close()
    assert _read(path, "SELECT id FROM memories") == []
    assert _read(path, "SELECT id, memory_id FROM kg_triples") == [("kg_free", None)]


@pytest.mark.asyncio
async def test_sqlite_any_memory_delete_removes_its_graph_rows(tmp_path):
    """The cleanup belongs to the schema, so a statement added later is covered too."""
    path = tmp_path / "store.db"
    store = await _sqlite(path)
    try:
        await _add(store, "mem_a")
        await _add_triple(store, "kg_attached", "mem_a")
        async with store.transactional() as tx:
            await tx.conn.execute("DELETE FROM memories WHERE id = 'mem_a'")
    finally:
        await store.close()
    assert _read(path, "SELECT id FROM kg_triples") == []


# ── Db2 native connection ────────────────────────────────────────────────────


class _RecordingCursor:
    rowcount = -1

    def __init__(self, log: list, rows: list[tuple]):
        self._log = log
        self._rows = rows
        self.description = (("ID",),)

    def execute(self, sql, params=None):
        self._log.append((sql, params))

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchmany(self, size=None):
        rows, self._rows = self._rows, []
        return rows

    def close(self):
        pass


class _RecordingConnection:
    def __init__(self, rows: list[tuple]):
        self.log: list = []
        self._rows = rows

    def cursor(self):
        return _RecordingCursor(self.log, self._rows)


@pytest.mark.asyncio
async def test_db2_native_connection_runs_the_visibility_lookup_with_positional_binds():
    from mnemos.persistence.db2 import Db2MemoryRepository, _Db2NativeAsyncConnection, _Db2Transaction

    raw = _RecordingConnection([("mem_a",)])
    tx = _Db2Transaction(_Db2NativeAsyncConnection(raw))
    found = await Db2MemoryRepository().fetch_visible_export_memory_ids(
        tx, memory_ids=["mem_a", "mem_b"], effective_owner="alice", effective_ns="work", include_secrets=False
    )
    assert found == {"mem_a"}
    (sql, params) = raw.log[-1]
    assert ":" not in sql and sql.count("?") == 5
    assert list(params) == ["mem_a", "mem_b", "alice", "work", "vault"]
