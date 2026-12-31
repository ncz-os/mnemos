"""Signed recall receipts (MNEMOS 8, V8-O03) — unit, route and surface cases.

A receipt names the ids a search returned, in order, with a SHA-256 of
each returned ``content``, signed with the audit root key. Pinned here:

* the canonical signed bytes and the wire shape;
* verification against the audit public key, and every refusal reason;
* the search route: opt-in only, 503 when the receipt cannot be signed,
  hashes cover the content as returned;
* the REST verify endpoint, the MCP search tool flag and the CLI command.

The six-engine arms live in
``tests/persistence/test_recall_receipt_contract.py``.
"""

from __future__ import annotations

import base64
import copy
import hashlib
import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
import pytest_asyncio
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi import HTTPException

from mnemos.audit import receipts
from mnemos.audit.receipts import (
    RECEIPT_DOMAIN,
    content_sha256,
    issue_recall_receipt,
    verify_recall_receipt,
)

SEED = hashlib.sha256(b"recall-receipt-unit-root").digest()
OTHER_SEED = hashlib.sha256(b"recall-receipt-unit-other").digest()
ISSUED = datetime(2026, 12, 12, 10, 30, 0, 123456, tzinfo=timezone.utc)
RESULTS = [("mem_a", "first returned content"), ("mem_b", "second returned content"), ("mem_c", None)]


def _private(seed: bytes = SEED) -> Ed25519PrivateKey:
    return Ed25519PrivateKey.from_private_bytes(seed)


def _public(seed: bytes = SEED) -> bytes:
    return _private(seed).public_key().public_bytes_raw()


def _receipt(results=RESULTS, **extra):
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
        limit=3,
        mode="lexical",
        request_salt="0" * 32,
    )
    params.update(extra)
    return issue_recall_receipt(**params)


def _request(namespace="default", category=None, tags=None, limit=3, mode="lexical"):
    return {"namespace": namespace, "category": category, "tags": tags, "limit": limit, "mode": mode}


# ---------- shape and canonical bytes ----------


def test_receipt_wire_shape() -> None:
    receipt = _receipt()
    assert set(receipt) == {"payload", "signature", "algorithm", "public_key"}
    assert receipt["algorithm"] == "Ed25519"
    assert base64.b64decode(receipt["public_key"]) == _public()
    payload = receipt["payload"]
    assert payload == {
        "type": "mnemos.recall_receipt",
        "version": 2,
        "receipt_id": "0123456789abcdef0123456789abcdef",
        "issued_at": "2026-12-12T10:30:00.123456+00:00",
        "principal": "alice",
        "query_sha256": hashlib.sha256(b"what did we decide").hexdigest(),
        "request_sha256": hashlib.sha256(
            f"{receipts.request_fingerprint(namespace='default', category=None, tags=None, limit=3, mode='lexical')}:{'0' * 32}".encode()
        ).hexdigest(),
        "request_salt": "0" * 32,
        "count": 3,
        "results": [
            {"rank": 1, "id": "mem_a", "content_sha256": hashlib.sha256(b"first returned content").hexdigest()},
            {"rank": 2, "id": "mem_b", "content_sha256": hashlib.sha256(b"second returned content").hexdigest()},
            {"rank": 3, "id": "mem_c", "content_sha256": hashlib.sha256(b"").hexdigest()},
        ],
        "signer_public_key": _public().hex(),
    }
    # The query itself is never in the receipt.
    assert "what did we decide" not in json.dumps(receipt)


def test_signed_bytes_are_domain_tag_plus_canonical_json() -> None:
    receipt = _receipt()
    expected = RECEIPT_DOMAIN + json.dumps(
        receipt["payload"], sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    assert receipts.canonical_receipt_bytes(receipt["payload"]) == expected
    _private().public_key().verify(base64.b64decode(receipt["signature"]), expected)


def test_signature_does_not_cover_the_bare_json() -> None:
    """Domain separation: the same key's signature over the payload alone differs."""
    receipt = _receipt()
    bare = json.dumps(receipt["payload"], sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    forged = dict(receipt, signature=base64.b64encode(_private().sign(bare)).decode())
    outcome = verify_recall_receipt(forged, public_key=_public())
    assert not outcome.valid and outcome.reasons == ("signature_invalid",)


def test_receipt_ids_are_unique_by_default() -> None:
    kwargs = dict(
        results=RESULTS,
        query="q",
        principal="alice",
        private_key=_private(),
        mode="lexical",
    )
    first, second = issue_recall_receipt(**kwargs), issue_recall_receipt(**kwargs)
    assert first["payload"]["receipt_id"] != second["payload"]["receipt_id"]
    assert first["payload"]["request_salt"] != second["payload"]["request_salt"]
    assert first["payload"]["request_sha256"] != second["payload"]["request_sha256"]


def test_empty_result_set_gets_a_valid_receipt() -> None:
    receipt = _receipt(results=[])
    assert receipt["payload"]["count"] == 0 and receipt["payload"]["results"] == []
    outcome = verify_recall_receipt(receipt, public_key=_public(), results=[], request=_request(limit=3))
    assert outcome.valid and outcome.results_match is True and outcome.request_match is True


def test_too_many_results_are_refused_at_issue() -> None:
    with pytest.raises(ValueError):
        _receipt(results=[(f"m{i}", "c") for i in range(receipts.MAX_RECEIPT_RESULTS + 1)])


def test_filter_swap_is_rejected_but_reordering_tags_is_fine() -> None:
    """The receipt answers one request: a filter change fails, tag order does not."""
    receipt = _receipt()
    assert verify_recall_receipt(receipt, public_key=_public(), request=_request()).valid
    for swapped in (
        _request(namespace="other"),
        _request(category="plans"),
        _request(tags=["release"]),
        _request(limit=5),
        _request(mode="vector"),
    ):
        outcome = verify_recall_receipt(receipt, public_key=_public(), request=swapped)
        assert not outcome.valid and outcome.request_match is False
        assert outcome.reasons == ("request_mismatch",)
    # Tags are covered as a set.
    tagged = _receipt(tags=["b", "a"], request_salt="1" * 32)
    assert verify_recall_receipt(
        tagged,
        public_key=_public(),
        request={"namespace": "default", "tags": ["a", "b"], "limit": 3, "mode": "lexical"},
    ).valid


def test_request_salt_binds_the_hash() -> None:
    """The salt is fresh per receipt and part of the signed request hash."""
    receipt = _receipt()
    tampered = copy.deepcopy(receipt)
    tampered["payload"]["request_salt"] = "1" * 32
    outcome = verify_recall_receipt(tampered, public_key=_public(), request=_request())
    assert not outcome.valid and "signature_invalid" in outcome.reasons
    # A receipt for one salt does not verify under another request check
    # that reuses the same fingerprint: the salt travels with the hash.
    same_fingerprint = verify_recall_receipt(receipt, public_key=_public(), request=_request())
    assert same_fingerprint.valid and same_fingerprint.request_match is True


def test_malformed_request_is_refused() -> None:
    for bad in ("text", ["tags"], {"tags": "nope"}, {"limit": True}, {"limit": "5"}):
        outcome = verify_recall_receipt(_receipt(), public_key=_public(), request=bad)
        assert not outcome.valid and outcome.request_match is False
        assert outcome.reasons == ("request_malformed",)


# ---------- verification ----------


def test_receipt_verifies_against_the_audit_public_key() -> None:
    outcome = verify_recall_receipt(_receipt(), public_key=_public())
    assert outcome.valid and outcome.signature_valid
    assert outcome.results_match is None and outcome.request_match is None
    assert outcome.reasons == ()
    assert outcome.result_ids == ("mem_a", "mem_b", "mem_c")
    assert outcome.as_dict()["count"] == 3
    assert outcome.as_dict()["request_match"] is None


@pytest.mark.parametrize(
    "returned",
    [
        [
            {"id": "mem_a", "content": "first returned content"},
            {"id": "mem_b", "content": "second returned content"},
            {"id": "mem_c", "content": None},
        ],
        [("mem_a", "first returned content"), ("mem_b", "second returned content"), ("mem_c", None)],
        [{"id": memory_id, "content_sha256": content_sha256(content)} for memory_id, content in RESULTS],
    ],
    ids=["response-items", "pairs", "hashes"],
)
def test_receipt_matches_the_result_set_it_was_issued_for(returned) -> None:
    outcome = verify_recall_receipt(_receipt(), public_key=_public(), results=returned, request=_request())
    assert outcome.valid and outcome.results_match is True and outcome.request_match is True


@pytest.mark.parametrize(
    "returned",
    [
        [("mem_a", "first returned content CHANGED"), ("mem_b", "second returned content"), ("mem_c", None)],
        [("mem_b", "second returned content"), ("mem_a", "first returned content"), ("mem_c", None)],
        [("mem_a", "first returned content"), ("mem_b", "second returned content")],
        [("mem_a", "first returned content"), ("mem_b", "second returned content"), ("mem_c", None), ("mem_d", "x")],
        [("mem_x", "first returned content"), ("mem_b", "second returned content"), ("mem_c", None)],
    ],
    ids=["content-changed", "reordered", "one-dropped", "one-added", "id-swapped"],
)
def test_a_different_result_set_does_not_match(returned) -> None:
    outcome = verify_recall_receipt(_receipt(), public_key=_public(), results=returned, request=_request())
    assert not outcome.valid
    assert outcome.signature_valid, "the receipt itself is still authentic"
    assert outcome.results_match is False
    assert outcome.reasons == ("results_mismatch",)


def test_wrong_public_key_is_refused() -> None:
    outcome = verify_recall_receipt(_receipt(), public_key=_public(OTHER_SEED))
    assert not outcome.valid and not outcome.signature_valid
    assert set(outcome.reasons) == {"public_key_mismatch", "signature_invalid"}


def test_signer_named_in_the_payload_must_be_the_trusted_key() -> None:
    """The signed payload names its signer; that is checked without the key beside it."""
    receipt = _receipt()
    del receipt["public_key"]
    assert verify_recall_receipt(receipt, public_key=_public()).valid
    outcome = verify_recall_receipt(receipt, public_key=_public(OTHER_SEED))
    assert not outcome.valid
    assert set(outcome.reasons) == {"public_key_mismatch", "signature_invalid"}


def test_receipt_signed_by_another_key_is_refused_even_if_it_names_the_trusted_key() -> None:
    forged = issue_recall_receipt(results=RESULTS, query="q", principal="alice", private_key=_private(OTHER_SEED))
    forged["payload"]["signer_public_key"] = _public().hex()
    forged["public_key"] = base64.b64encode(_public()).decode()
    forged["signature"] = base64.b64encode(
        _private(OTHER_SEED).sign(receipts.canonical_receipt_bytes(forged["payload"]))
    ).decode()
    outcome = verify_recall_receipt(forged, public_key=_public())
    assert not outcome.valid and outcome.reasons == ("signature_invalid",)


def _mutated(path: tuple, value):
    receipt = copy.deepcopy(_receipt())
    target = receipt
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    return receipt


@pytest.mark.parametrize(
    ("path", "value"),
    [
        (("payload", "principal"), "mallory"),
        (("payload", "issued_at"), "2027-01-01T00:00:00.000000+00:00"),
        (("payload", "receipt_id"), "f" * 32),
        (("payload", "query_sha256"), "0" * 64),
        (("payload", "request_sha256"), "0" * 64),
        (("payload", "request_salt"), "f" * 32),
        (("payload", "results", 0, "id"), "mem_other"),
        (("payload", "results", 1, "content_sha256"), "1" * 64),
    ],
    ids=["principal", "issued_at", "receipt_id", "query", "request-hash", "request-salt", "result-id", "result-hash"],
)
def test_any_edit_to_the_signed_payload_breaks_the_signature(path, value) -> None:
    outcome = verify_recall_receipt(_mutated(path, value), public_key=_public())
    assert not outcome.valid and not outcome.signature_valid
    assert "signature_invalid" in outcome.reasons


@pytest.mark.parametrize(
    ("path", "value", "reason"),
    [
        (("payload", "type"), "something.else", "type_unsupported"),
        (("payload", "version"), 1, "version_unsupported"),
        (("payload", "version"), 3, "version_unsupported"),
        (("payload", "version"), True, "version_unsupported"),
        (("algorithm",), "RSA", "algorithm_unsupported"),
        (("signature",), "not base64 !!", "signature_malformed"),
        (("signature",), base64.b64encode(b"short").decode(), "signature_malformed"),
        (("payload", "count"), "3", "payload_malformed"),
        (("payload", "results"), "nope", "payload_malformed"),
        (("payload", "results", 0, "rank"), 7, "payload_malformed"),
        (("payload", "results", 0, "content_sha256"), "ABC", "payload_malformed"),
        (("payload", "signer_public_key"), "zz", "payload_malformed"),
        (("payload", "request_sha256"), "zz", "payload_malformed"),
        (("payload", "request_salt"), "", "payload_malformed"),
        (("payload", "extra"), 1, "payload_malformed"),
    ],
)
def test_malformed_receipts_are_refused_with_a_reason(path, value, reason) -> None:
    outcome = verify_recall_receipt(_mutated(path, value), public_key=_public())
    assert not outcome.valid
    assert outcome.reasons == (reason,)


def test_count_that_disagrees_with_the_list_is_refused() -> None:
    receipt = copy.deepcopy(_receipt())
    receipt["payload"]["count"] = 2
    receipt["signature"] = base64.b64encode(
        _private().sign(receipts.canonical_receipt_bytes(receipt["payload"]))
    ).decode()
    outcome = verify_recall_receipt(receipt, public_key=_public())
    assert not outcome.valid and outcome.reasons == ("count_mismatch",)


def test_mismatching_key_beside_the_payload_is_refused() -> None:
    receipt = dict(_receipt(), public_key=base64.b64encode(_public(OTHER_SEED)).decode())
    outcome = verify_recall_receipt(receipt, public_key=_public())
    assert not outcome.valid and outcome.reasons == ("public_key_mismatch",)


@pytest.mark.parametrize(
    "garbage",
    [
        None,
        1,
        "receipt",
        [],
        {},
        {"payload": None, "signature": None},
        {"payload": [], "signature": ""},
        {"payload": {"type": "mnemos.recall_receipt", "version": 1}, "signature": "AA=="},
    ],
)
def test_verification_never_raises_on_garbage(garbage) -> None:
    outcome = verify_recall_receipt(garbage, public_key=_public())
    assert not outcome.valid and outcome.reasons


@pytest.mark.parametrize("key", [None, b"", b"short", "text", 12])
def test_malformed_trusted_key_is_refused(key) -> None:
    outcome = verify_recall_receipt(_receipt(), public_key=key)
    assert not outcome.valid and outcome.reasons == ("public_key_malformed",)


@pytest.mark.parametrize("returned", ["text", [1], [{"id": 1}], [{"id": "a", "content": 5}], [("a",)]])
def test_malformed_result_set_is_refused(returned) -> None:
    outcome = verify_recall_receipt(_receipt(), public_key=_public(), results=returned)
    assert not outcome.valid and outcome.reasons == ("results_malformed",)


# ---------- the search route, on a real SQLite backend ----------


class _User:
    user_id = "alice"
    namespace = "default"
    role = "user"
    group_ids: list[str] = []
    authenticated = True
    api_key_id = None


@pytest.fixture
def root_seed_env(monkeypatch):
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(SEED).decode())


@pytest_asyncio.fixture
async def search_backend(tmp_path, monkeypatch):
    import mnemos.api.routes.memories as memories
    import mnemos.core.lifecycle as lc
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    backend = SqliteBackend(tmp_path / "recall-receipt.db", provisioned_settings())
    await backend.open()
    monkeypatch.setattr(lc, "_persistence_backend", backend, raising=False)
    monkeypatch.setattr(memories, "_backend_or_503", lambda: backend)
    monkeypatch.setattr(lc, "_schedule_background", lambda coro: coro.close(), raising=False)
    async with backend.transactional() as tx:
        for name, content in (("one", "receiptprobe alpha note"), ("two", "receiptprobe beta note")):
            await backend.memories.insert_memory(
                tx,
                memory_id=f"mem_receipt_{name}",
                content=content,
                category="facts",
                subcategory=None,
                metadata_json="{}",
                quality_rating=75,
                owner_id="alice",
                namespace="default",
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=None,
                created=None,
                updated=None,
            )
    try:
        yield backend
    finally:
        await backend.close()


async def _search(**fields):
    from mnemos.api.routes.memories import search_memories
    from mnemos.domain.models import MemorySearchRequest

    return await search_memories(MemorySearchRequest(query="receiptprobe", **fields), user=_User())


@pytest.mark.asyncio
async def test_search_returns_no_receipt_unless_asked(search_backend, root_seed_env) -> None:
    response = await _search()
    assert response.count == 2
    assert response.receipt is None
    assert "receipt" not in response.model_dump(exclude_none=True)


@pytest.mark.asyncio
async def test_search_receipt_names_what_was_returned(search_backend, root_seed_env) -> None:
    response = await _search(receipt=True)
    assert response.count == 2
    receipt = response.receipt
    assert receipt is not None
    body = response.model_dump(mode="json")
    # The route binds the effective request it ran: the caller's pinned
    # namespace, the clamped limit (2 rows for this 2-row corpus with a
    # default limit of 10), lexical mode for this FTS search.
    request = {"namespace": "default", "category": None, "tags": None, "limit": 10, "mode": "lexical"}
    outcome = verify_recall_receipt(receipt, public_key=_public(), results=body["memories"], request=request)
    assert outcome.valid and outcome.results_match is True
    assert outcome.request_match is True
    assert receipt["payload"]["principal"] == "alice"
    assert receipt["payload"]["query_sha256"] == hashlib.sha256(b"receiptprobe").hexdigest()
    # The hashes cover the content exactly as the response carries it.
    assert [item["content_sha256"] for item in receipt["payload"]["results"]] == [
        hashlib.sha256(memory.content.encode()).hexdigest() for memory in response.memories
    ]
    assert [item["id"] for item in receipt["payload"]["results"]] == [memory.id for memory in response.memories]
    # The receipt survives a JSON round trip (what a client actually holds).
    wire = json.loads(json.dumps(body))
    assert verify_recall_receipt(wire["receipt"], public_key=_public(), results=wire["memories"], request=request).valid


@pytest.mark.asyncio
async def test_search_receipt_for_no_hits(search_backend, root_seed_env) -> None:
    from mnemos.api.routes.memories import search_memories
    from mnemos.domain.models import MemorySearchRequest

    response = await search_memories(MemorySearchRequest(query="nothingmatchesthis", receipt=True), user=_User())
    assert response.count == 0
    assert verify_recall_receipt(
        response.receipt,
        public_key=_public(),
        results=[],
        request={"namespace": "default", "limit": 10, "mode": "lexical"},
    ).valid
    # The response echoes the request the receipt binds, so a client can
    # forward it to the verify endpoint without reconstructing it.
    assert response.request == {
        "namespace": "default",
        "category": None,
        "tags": None,
        "limit": 10,
        "mode": "lexical",
    }
    assert (
        verify_recall_receipt(
            response.receipt, public_key=_public(), results=[], request=response.request
        ).request_match
        is True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stage", "replica"),
    [("embedding", False), ("embedding", True), ("query", False), ("empty", False), ("floor", False)],
)
async def test_receipt_binds_the_effective_mode_on_semantic_fallback(
    search_backend, root_seed_env, monkeypatch, stage, replica
) -> None:
    """A semantic search served by the lexical fallback binds lexical mode."""
    from mnemos.api.routes import memories as route_mod
    from mnemos.api.routes.memories import search_memories
    from mnemos.domain.models import MemorySearchRequest

    async def embed(_query):
        return None if stage == "embedding" else [1.0]

    async def semantic(*args, **kwargs):
        if stage == "query":
            raise RuntimeError("search unavailable")
        if stage == "floor":
            return [{"rank_score": None}]
        return []

    monkeypatch.setattr(route_mod, "_get_embedding", embed)
    monkeypatch.setattr(route_mod, "is_replica", lambda: replica)
    monkeypatch.setattr(search_backend.memories, "semantic_search", semantic)
    response = await search_memories(
        MemorySearchRequest(query="receiptprobe", receipt=True, semantic=True, min_score=0.5), user=_User()
    )
    assert response.count == 2
    assert response.receipt is not None
    assert response.request is not None and response.request["mode"] == "lexical"
    outcome = verify_recall_receipt(
        response.receipt,
        public_key=_public(),
        results=[m.model_dump() for m in response.memories],
        request=response.request,
    )
    assert outcome.request_match is True
    # The asked mode no longer verifies: the rows were lexical.
    asked = dict(response.request, mode="vector")
    assert verify_recall_receipt(response.receipt, public_key=_public(), request=asked).request_match is False


@pytest.mark.asyncio
async def test_receipt_request_is_503_when_the_chain_is_off(search_backend, monkeypatch) -> None:
    monkeypatch.delenv("MNEMOS_AUDIT_CHAIN", raising=False)
    monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(SEED).decode())
    with pytest.raises(HTTPException) as caught:
        await _search(receipt=True)
    assert caught.value.status_code == 503
    # Without the flag the same search is served as before.
    assert (await _search()).count == 2


@pytest.mark.asyncio
async def test_receipt_request_is_503_without_a_root_key(search_backend, monkeypatch) -> None:
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.delenv("MNEMOS_AUDIT_ROOT_PRIVKEY", raising=False)
    with pytest.raises(HTTPException) as caught:
        await _search(receipt=True)
    assert caught.value.status_code == 503
    assert (await _search()).count == 2


@pytest.mark.asyncio
async def test_receipt_503_never_reaches_the_backend(search_backend, monkeypatch) -> None:
    """The receipt is signed (or refused) before any row is fetched."""
    import mnemos.api.routes.memories as memories

    calls: list[str] = []

    def _spy_backend():
        calls.append("backend")
        return search_backend

    monkeypatch.setattr(memories, "_backend_or_503", _spy_backend)
    monkeypatch.delenv("MNEMOS_AUDIT_ROOT_PRIVKEY", raising=False)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    with pytest.raises(HTTPException) as caught:
        await _search(receipt=True)
    assert caught.value.status_code == 503
    assert calls == [], "no backend handle must be taken when the receipt cannot be signed"


# ---------- REST verify endpoint ----------


@pytest.mark.asyncio
async def test_verify_endpoint_uses_the_instance_root_key(root_seed_env) -> None:
    from mnemos.api.routes.audit import ReceiptVerifyRequest, audit_verify_receipt

    receipt = _receipt()
    good = await audit_verify_receipt(ReceiptVerifyRequest(receipt=receipt), user=_User())
    assert good["valid"] is True and good["results_match"] is None and good["request_match"] is None
    matched = await audit_verify_receipt(
        ReceiptVerifyRequest(
            receipt=receipt,
            results=[{"id": i, "content": c} for i, c in RESULTS],
            request=_request(),
        ),
        user=_User(),
    )
    assert matched["valid"] is True and matched["results_match"] is True and matched["request_match"] is True
    swapped = await audit_verify_receipt(
        ReceiptVerifyRequest(receipt=receipt, request=_request(namespace="other")), user=_User()
    )
    assert swapped["valid"] is False and "request_mismatch" in swapped["reasons"]
    bad = await audit_verify_receipt(
        ReceiptVerifyRequest(receipt=_mutated(("payload", "principal"), "mallory")), user=_User()
    )
    assert bad["valid"] is False and "signature_invalid" in bad["reasons"]


@pytest.mark.asyncio
async def test_verify_endpoint_is_503_when_the_chain_is_off(monkeypatch) -> None:
    from mnemos.api.routes.audit import ReceiptVerifyRequest, audit_verify_receipt

    monkeypatch.delenv("MNEMOS_AUDIT_CHAIN", raising=False)
    with pytest.raises(HTTPException) as caught:
        await audit_verify_receipt(ReceiptVerifyRequest(receipt=_receipt()), user=_User())
    assert caught.value.status_code == 503


# ---------- MCP and CLI surfaces ----------


@pytest.mark.asyncio
async def test_mcp_search_tool_forwards_the_receipt_flag(monkeypatch) -> None:
    import mnemos.mcp.tools.memory as memory_tools

    sent: list[dict] = []

    async def _fake_post(path, body, method="POST"):
        sent.append({"path": path, "body": body})
        return {"count": 0, "memories": []}

    monkeypatch.setattr(memory_tools, "_rest_post", _fake_post)
    await memory_tools.tool_search_memories("q", receipt=True)
    await memory_tools.tool_search_memories("q")
    assert sent[0]["path"] == "/v1/memories/search"
    assert sent[0]["body"]["receipt"] is True
    assert "receipt" not in sent[1]["body"]
    schema = memory_tools.TOOLS["search_memories"]
    assert "receipt" in json.dumps(schema, default=str)


def test_cli_verify_receipt_posts_the_file_and_reports(tmp_path, monkeypatch) -> None:
    from typer.testing import CliRunner

    import mnemos.cli.main as cli

    receipt_file = tmp_path / "search-response.json"
    receipt_file.write_text(
        json.dumps({"count": 1, "memories": [{"id": "mem_a", "content": "c"}], "receipt": _receipt()})
    )
    calls: list[dict] = []

    def _fake_post(url, headers=None, json=None, timeout=None):
        calls.append({"url": url, "json": json})
        valid = json["receipt"]["payload"]["principal"] == "alice"
        return SimpleNamespace(
            status_code=200,
            text="",
            raise_for_status=lambda: None,
            json=lambda: {"valid": valid, "reasons": [] if valid else ["signature_invalid"]},
        )

    monkeypatch.setattr(cli, "_api_env", lambda require_key: ("http://mnemos.test", {}))
    monkeypatch.setattr(cli.httpx, "post", _fake_post)
    result = CliRunner().invoke(cli.app, ["audit", "verify-receipt", str(receipt_file)])
    assert result.exit_code == 0, result.output
    assert calls[0]["url"] == "http://mnemos.test/v1/audit/receipt/verify"
    # A full search response was given: its result set is checked too.
    assert calls[0]["json"]["results"] == [{"id": "mem_a", "content": "c"}]
    assert '"valid": true' in result.output

    tampered = tmp_path / "tampered.json"
    tampered.write_text(json.dumps(_mutated(("payload", "principal"), "mallory")))
    result = CliRunner().invoke(cli.app, ["audit", "verify-receipt", str(tampered)])
    assert result.exit_code == 1
    assert calls[1]["json"].get("results") is None
