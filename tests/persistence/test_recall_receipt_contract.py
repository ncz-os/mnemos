"""Signed recall receipts (MNEMOS 8, V8-O03) — six-engine contract.

A recall receipt is stateless: it is computed over the result set a
search returns. What differs per engine is the result set itself (the
engine's own full-text search, row decoding and content round trip), so
this contract runs the real search route against each engine and proves:

1. a search that asks for a receipt gets one that names exactly the
   returned ids, in the returned order, with the SHA-256 of each returned
   ``content``, and that it verifies against the audit public key;
2. the receipt is tied to the stored content: for a verbatim (root,
   operational) search the hashes equal the SHA-256 of the content as the
   engine returns it on a direct read, including non-ASCII text;
3. a search that does not ask gets no receipt;
4. changing a returned row, or the receipt, is detected;
5. a search with no hits gets a valid receipt for the empty set.

Runs on SQLite always, and on every engine whose DSN variable is set
(``MNEMOS_TEST_POSTGRES_DSN``, ``MNEMOS_TEST_MYSQL_DSN``,
``MNEMOS_TEST_MARIADB_DSN``, ``MNEMOS_TEST_ORACLE_DSN``,
``MNEMOS_TEST_DB2_DSN``); an arm without its variable skips and names it.
Ids, owner, namespace and the search token carry a per-run tag, and every
row is removed before and after each case.
"""

from __future__ import annotations

import base64
import copy
import hashlib
import json
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.audit.receipts import verify_recall_receipt
from tests.persistence._provenance_support import (
    ENGINE_PARAMS,
    RUN_TAG,
    memory_kwargs,
    open_engine,
    purge_memory,
    root_visibility,
    run_id,
    signing_material,
)

OWNER = f"rr-owner-{RUN_TAG}"
NAMESPACE = f"rr-ns-{RUN_TAG}"
#: One full-text token no other row on a shared database carries.
TOKEN = f"receiptcontract{RUN_TAG}"
ROOT_SEED = signing_material("recall-receipt-root")
PUBLIC_KEY = Ed25519PrivateKey.from_private_bytes(ROOT_SEED).public_key().public_bytes_raw()

ROWS = {
    "alpha": f"{TOKEN} alpha note about the release plan",
    "beta": f"{TOKEN} beta note with accents: café, naïve, Zürich",
    "gamma": f"{TOKEN} gamma note, the longest of the three, with a second sentence. And a third.",
}


class _Owner:
    user_id = OWNER
    namespace = NAMESPACE
    role = "user"
    group_ids: list[str] = []
    authenticated = True
    api_key_id = None


class _Root:
    user_id = "root"
    namespace = NAMESPACE
    role = "root"
    group_ids: list[str] = []
    authenticated = True
    api_key_id = None


def _ids() -> dict[str, str]:
    return {name: run_id("rr", name) for name in ROWS}


@pytest_asyncio.fixture(params=ENGINE_PARAMS)
async def backend(request: Any, tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    import mnemos.api.routes.memories as memories
    import mnemos.core.lifecycle as lc

    async for opened in open_engine(request.param, tmp_path):
        # Route the search handler at this engine; recall-counter bumps are
        # observability writes the contract does not want outliving a case.
        monkeypatch.setattr(lc, "_persistence_backend", opened, raising=False)
        monkeypatch.setattr(memories, "_backend_or_503", lambda: opened)
        monkeypatch.setattr(lc, "_schedule_background", lambda coro: coro.close(), raising=False)
        monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
        monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(ROOT_SEED).decode())
        for memory_id in _ids().values():
            await purge_memory(opened, memory_id)
        try:
            async with opened.transactional() as tx:
                for name, memory_id in _ids().items():
                    await opened.memories.insert_memory(
                        tx,
                        **memory_kwargs(memory_id, owner_id=OWNER, namespace=NAMESPACE, content=ROWS[name]),
                    )
            yield opened
        finally:
            for memory_id in _ids().values():
                await purge_memory(opened, memory_id)


async def _search(user: Any, *, query: str = TOKEN, **fields: Any) -> Any:
    from mnemos.api.routes.memories import search_memories
    from mnemos.domain.models import MemorySearchRequest

    return await search_memories(MemorySearchRequest(query=query, namespace=NAMESPACE, **fields), user=user)


def _wire(response: Any) -> dict[str, Any]:
    """The response as a client holds it: after a JSON round trip."""
    return json.loads(json.dumps(response.model_dump(mode="json")))


@pytest.mark.asyncio
async def test_receipt_names_the_returned_ids_and_content_hashes(backend: Any) -> None:
    response = await _search(_Owner(), receipt=True)
    returned_ids = [memory.id for memory in response.memories]
    assert sorted(returned_ids) == sorted(_ids().values()), "the search must return the three contract rows"
    wire = _wire(response)
    receipt = wire["receipt"]
    assert receipt is not None
    assert receipt["payload"]["version"] == 2
    listed = receipt["payload"]["results"]
    assert [item["id"] for item in listed] == returned_ids
    assert [item["rank"] for item in listed] == [1, 2, 3]
    assert [item["content_sha256"] for item in listed] == [
        hashlib.sha256(memory["content"].encode("utf-8")).hexdigest() for memory in wire["memories"]
    ]
    assert receipt["payload"]["count"] == 3
    assert receipt["payload"]["principal"] == OWNER
    assert receipt["payload"]["query_sha256"] == hashlib.sha256(TOKEN.encode()).hexdigest()
    assert base64.b64decode(receipt["public_key"]) == PUBLIC_KEY
    # The receipt binds the request it answered: the pinned namespace,
    # the default limit the search ran with, lexical mode for FTS.
    request = {"namespace": NAMESPACE, "category": None, "tags": None, "limit": 10, "mode": "lexical"}
    outcome = verify_recall_receipt(receipt, public_key=PUBLIC_KEY, results=wire["memories"], request=request)
    assert outcome.valid, outcome.reasons
    assert outcome.results_match is True and outcome.request_match is True
    # A receipt for one request does not verify as another's: swapping any
    # covered field is refused.
    for swapped in (
        {**request, "namespace": "other"},
        {**request, "category": "plans"},
        {**request, "tags": ["release"]},
        {**request, "limit": 5},
        {**request, "mode": "vector"},
    ):
        outcome = verify_recall_receipt(receipt, public_key=PUBLIC_KEY, request=swapped)
        assert not outcome.valid and outcome.reasons == ("request_mismatch",)


@pytest.mark.asyncio
async def test_verbatim_receipt_hashes_equal_the_stored_content(backend: Any) -> None:
    response = await _search(_Root(), receipt=True, operational=True)
    wire = _wire(response)
    by_id = {item["id"]: item["content_sha256"] for item in wire["receipt"]["payload"]["results"]}
    assert set(by_id) == set(_ids().values())
    for name, memory_id in _ids().items():
        async with backend.transactional() as tx:
            stored = await backend.memories.get_memory(tx, memory_id, visibility=root_visibility())
        assert stored is not None
        assert stored["content"] == ROWS[name]
        assert by_id[memory_id] == hashlib.sha256(stored["content"].encode("utf-8")).hexdigest(), name
    assert verify_recall_receipt(
        wire["receipt"],
        public_key=PUBLIC_KEY,
        results=wire["memories"],
        request={"namespace": NAMESPACE, "limit": 10, "mode": "lexical"},
    ).valid


@pytest.mark.asyncio
async def test_no_receipt_unless_requested(backend: Any) -> None:
    response = await _search(_Owner())
    assert response.count == 3
    assert response.receipt is None


@pytest.mark.asyncio
async def test_changed_rows_or_receipt_are_detected(backend: Any) -> None:
    wire = _wire(await _search(_Owner(), receipt=True))
    receipt, memories = wire["receipt"], wire["memories"]

    edited = copy.deepcopy(memories)
    edited[0]["content"] += " (edited after the fact)"
    outcome = verify_recall_receipt(receipt, public_key=PUBLIC_KEY, results=edited)
    assert not outcome.valid and outcome.reasons == ("results_mismatch",)

    dropped = verify_recall_receipt(receipt, public_key=PUBLIC_KEY, results=memories[1:])
    assert not dropped.valid and dropped.reasons == ("results_mismatch",)

    forged = copy.deepcopy(receipt)
    forged["payload"]["results"][0]["id"] = "some-other-memory"
    outcome = verify_recall_receipt(forged, public_key=PUBLIC_KEY)
    assert not outcome.valid and "signature_invalid" in outcome.reasons

    other_key = Ed25519PrivateKey.from_private_bytes(signing_material("not-the-root")).public_key().public_bytes_raw()
    assert not verify_recall_receipt(receipt, public_key=other_key, results=memories).valid


@pytest.mark.asyncio
async def test_empty_result_set_has_a_valid_receipt(backend: Any) -> None:
    response = await _search(_Owner(), query=f"nohits{RUN_TAG}zzz", receipt=True)
    assert response.count == 0
    wire = _wire(response)
    assert wire["receipt"]["payload"]["count"] == 0
    assert wire["receipt"]["payload"]["results"] == []
    assert verify_recall_receipt(
        wire["receipt"],
        public_key=PUBLIC_KEY,
        results=[],
        request={"namespace": NAMESPACE, "limit": 10, "mode": "lexical"},
    ).valid


@pytest.mark.asyncio
async def test_503_spy_never_reaches_the_backend_search(backend: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """A receipt that cannot be signed refuses before any row is read.

    The signing key is resolved before the search runs; when it raises
    503 the backend's search entry point must never be reached. The spy
    wraps ``fts_search`` — the lexical path every arm of this contract
    takes — and fails the test if it is called.
    """
    import mnemos.api.recall_receipts as receipts_key

    from fastapi import HTTPException

    def _no_key() -> Any:
        raise HTTPException(status_code=503, detail="audit root key not loaded")

    monkeypatch.setattr(receipts_key, "recall_receipt_signing_key", _no_key)
    reached: list[str] = []
    original = backend.memories.fts_search

    async def _spy(tx: Any, *args: Any, **kwargs: Any) -> Any:
        reached.append("fts_search")
        return await original(tx, *args, **kwargs)

    monkeypatch.setattr(backend.memories, "fts_search", _spy)
    with pytest.raises(HTTPException) as caught:
        await _search(_Owner(), receipt=True)
    assert caught.value.status_code == 503
    assert reached == [], "the backend search must not run when the receipt cannot be signed"
