"""Corpus -> MCP behaviour for the PINAKES reachability slice (roadmap P1).

An agent reaches a corpus through two MCP verbs:

* ``search_memories(namespace=...)`` / ``list_memories(namespace=...)`` — an
  explicit namespace argument, fenced to the caller's principal scope.
* ``read_article(slug, namespace)`` — a slug lookup that is only meaningful
  *inside* one corpus namespace.

The scenario is two corpora that hold the same slug. The behaviour asserted
is the whole point of the fence: an authorized namespace read returns that
corpus's article, and a foreign namespace is refused rather than silently
narrowed to an empty result the caller could mistake for "no such article".

These tests stub the REST seam (``_rest_get`` / ``_rest_post``) and run the
handlers through the real ``execute_tool`` dispatcher, so the principal
context and the error mapping are exercised too.
"""

from __future__ import annotations

import asyncio
import inspect
from unittest.mock import AsyncMock, patch

import pytest

from mnemos.core.auth_context import UserContext
from mnemos.domain.pinakes import (
    letter_metadata_filter,
    normalize_slug,
)
from mnemos.mcp.tools import memory as mcp_memory

SHARED_SLUG = "guides/onboarding"

# Two corpora, identical slug, different bodies. ``handbook`` belongs to
# alice's principal scope; ``runbooks`` does not.
CORPORA = {
    "handbook": {
        "slug": SHARED_SLUG,
        "id": "mem_handbook_1",
        "content": "Handbook onboarding: start with the access request.",
    },
    "runbooks": {
        "slug": SHARED_SLUG,
        "id": "mem_runbooks_1",
        "content": "Runbook onboarding: page the on-call engineer first.",
    },
}


def _alice() -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=[],
        role="user",
        namespace="handbook",
        authenticated=True,
    )


def _root() -> UserContext:
    return UserContext(
        user_id="admin",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=True,
    )


def _parse_meta(params: dict) -> dict[str, str]:
    pairs = params.get("meta") or []
    out: dict[str, str] = {}
    for item in pairs:
        key, _, value = item.partition(":")
        out[key] = value
    return out


def _fake_memories(params: dict) -> dict:
    """Answer a memory list read from the in-memory corpora fixture.

    Honors the two filters the tool relies on: ``namespace`` scoping and the
    ``page_type``/``slug`` exact metadata match. A namespace the caller is
    not allowed to read is not special-cased here — the tool refuses before
    the call, which is what the fence tests assert.
    """
    namespace = params.get("namespace")
    meta = _parse_meta(params)
    rows = []
    corpus = CORPORA.get(namespace)
    if corpus is None:
        return {"memories": [], "total": 0}
    if meta.get("page_type") != "letter" or meta.get("slug") != corpus["slug"]:
        return {"memories": [], "total": 0}
    rows.append(
        {
            "id": corpus["id"],
            "content": corpus["content"],
            "namespace": namespace,
            "category": "facts",
            "metadata": {"page_type": "letter", "slug": corpus["slug"]},
        }
    )
    return {"memories": rows, "total": len(rows)}


def _run(coro):
    return asyncio.run(coro)


# ── slug / filter contract ─────────────────────────────────────────────────


def test_letter_filter_pins_page_type_and_slug():
    assert letter_metadata_filter(SHARED_SLUG) == {
        "page_type": "letter",
        "slug": SHARED_SLUG,
    }


@pytest.mark.parametrize(
    "bad_slug",
    ["", "   ", "Upper/Case", "../escape", "/leading", "trailing/", "has space"],
)
def test_normalize_slug_rejects_non_slug_shapes(bad_slug):
    with pytest.raises(ValueError):
        normalize_slug(bad_slug)


def test_normalize_slug_trims_surrounding_whitespace():
    assert normalize_slug("  guides/onboarding  ") == SHARED_SLUG


# ── read_article: slug lookup inside one corpus ────────────────────────────


def test_read_article_returns_the_article_of_the_named_corpus():
    fake = AsyncMock(side_effect=lambda _path, params=None: _fake_memories(params))
    with patch.object(mcp_memory, "_rest_get", fake):
        result = _run(
            mcp_memory.tool_read_article(
                slug=SHARED_SLUG, namespace="handbook", user=_alice(),
            )
        )

    assert result["found"] is True
    assert result["namespace"] == "handbook"
    assert result["slug"] == SHARED_SLUG
    assert result["letter"]["id"] == CORPORA["handbook"]["id"]
    assert CORPORA["handbook"]["content"] in result["letter"]["content"]

    params = fake.call_args.kwargs["params"]
    assert params["namespace"] == "handbook"
    assert _parse_meta(params) == {"page_type": "letter", "slug": SHARED_SLUG}


def test_read_article_rejects_foreign_namespace_before_any_read():
    fake = AsyncMock(side_effect=lambda _path, params=None: _fake_memories(params))
    with patch.object(mcp_memory, "_rest_get", fake):
        with pytest.raises(PermissionError):
            _run(
                mcp_memory.tool_read_article(
                    slug=SHARED_SLUG, namespace="runbooks", user=_alice(),
                )
            )

    fake.assert_not_awaited()


def test_read_article_requires_namespace():
    fake = AsyncMock(side_effect=lambda _path, params=None: _fake_memories(params))
    with patch.object(mcp_memory, "_rest_get", fake):
        with pytest.raises(ValueError):
            _run(
                mcp_memory.tool_read_article(
                    slug=SHARED_SLUG, namespace=None, user=_alice(),
                )
            )
    fake.assert_not_awaited()


def test_read_article_missing_slug_reports_not_found():
    fake = AsyncMock(side_effect=lambda _path, params=None: _fake_memories(params))
    with patch.object(mcp_memory, "_rest_get", fake):
        result = _run(
            mcp_memory.tool_read_article(
                slug="guides/missing", namespace="handbook", user=_alice(),
            )
        )

    assert result["found"] is False
    assert result["slug"] == "guides/missing"


def test_read_article_root_can_target_another_corpus():
    fake = AsyncMock(side_effect=lambda _path, params=None: _fake_memories(params))
    with patch.object(mcp_memory, "_rest_get", fake):
        result = _run(
            mcp_memory.tool_read_article(
                slug=SHARED_SLUG, namespace="runbooks", user=_root(),
            )
        )

    assert result["found"] is True
    assert result["letter"]["id"] == CORPORA["runbooks"]["id"]


def test_read_article_from_a_principal_less_transport_is_refused(monkeypatch):
    """No principal, no scope: the corpus cannot be named, so no lookup."""
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "handbook")
    fake = AsyncMock(side_effect=lambda _path, params=None: _fake_memories(params))
    with patch.object(mcp_memory, "_rest_get", fake):
        with pytest.raises(PermissionError):
            _run(
                mcp_memory.tool_read_article(
                    slug=SHARED_SLUG, namespace="handbook", user=None,
                )
            )

    fake.assert_not_awaited()


def test_read_article_always_sends_a_non_empty_namespace_filter(monkeypatch):
    """The scope argument is never passed to the REST client empty or null."""
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "personal")
    fake = AsyncMock(side_effect=lambda _path, params=None: _fake_memories(params))
    with patch.object(mcp_memory, "_rest_get", fake):
        result = _run(
            mcp_memory.tool_read_article(
                slug=SHARED_SLUG, namespace="handbook", user=_alice(),
            )
        )

    params = fake.call_args.kwargs["params"]
    assert params["namespace"] == "handbook"
    assert _parse_meta(params) == {"page_type": "letter", "slug": SHARED_SLUG}
    assert result["found"] is True
    assert result["letter"]["id"] == CORPORA["handbook"]["id"]


# ── explicit namespace on the search / list verbs ──────────────────────────


def test_search_memories_sends_explicit_namespace():
    fake = AsyncMock(return_value={"results": []})
    with patch.object(mcp_memory, "_rest_post", fake):
        _run(
            mcp_memory.tool_search_memories(
                query="onboarding", namespace="handbook", user=_alice(),
            )
        )

    body = fake.call_args.args[1]
    assert body["namespace"] == "handbook"


def test_search_memories_refuses_foreign_namespace():
    fake = AsyncMock(return_value={"results": []})
    with patch.object(mcp_memory, "_rest_post", fake):
        with pytest.raises(PermissionError):
            _run(
                mcp_memory.tool_search_memories(
                    query="onboarding", namespace="runbooks", user=_alice(),
                )
            )

    fake.assert_not_awaited()


def test_list_memories_sends_explicit_namespace(monkeypatch):
    # The connector default must not shadow an explicit namespace.
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "personal")
    fake = AsyncMock(return_value={"memories": []})
    with patch.object(mcp_memory, "_rest_get", fake):
        _run(mcp_memory.tool_list_memories(namespace="handbook", user=_alice()))

    params = fake.call_args.kwargs["params"]
    assert params["namespace"] == "handbook"


def test_search_memories_without_namespace_keeps_prior_default(monkeypatch):
    """No explicit name keeps the connector default of the prior behaviour.

    The default is a per-connector stamp, not a tenant boundary: the REST
    layer still pins a non-root principal to its own namespace, so this stays
    a convenience and never widens what the caller can read.
    """
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "personal")
    fake = AsyncMock(return_value={"results": []})
    with patch.object(mcp_memory, "_rest_post", fake):
        _run(mcp_memory.tool_search_memories(query="q", user=_alice()))

    assert fake.call_args.args[1]["namespace"] == "personal"


def test_explicit_namespace_takes_precedence_over_the_connector_default(monkeypatch):
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "personal")
    fake = AsyncMock(return_value={"results": []})
    with patch.object(mcp_memory, "_rest_post", fake):
        _run(
            mcp_memory.tool_search_memories(
                query="q", namespace="handbook", user=_alice(),
            )
        )

    assert fake.call_args.args[1]["namespace"] == "handbook"


def test_read_article_requires_a_non_blank_namespace():
    """An empty name would otherwise become an unfiltered corpus-wide read."""
    for blank in ("", "   "):
        with pytest.raises(ValueError):
            _run(mcp_memory.tool_read_article(slug=SHARED_SLUG, namespace=blank))


def test_scopeless_read_omits_the_namespace_key(monkeypatch):
    """With nothing named and nothing configured, no key is sent at all."""
    monkeypatch.delenv("MNEMOS_DEFAULT_NAMESPACE", raising=False)
    post = AsyncMock(return_value={"results": []})
    get = AsyncMock(return_value={"memories": []})
    with patch.object(mcp_memory, "_rest_post", post), \
            patch.object(mcp_memory, "_rest_get", get):
        _run(mcp_memory.tool_search_memories(query="q", user=_alice()))
        _run(mcp_memory.tool_list_memories(user=_alice()))

    assert "namespace" not in post.call_args.args[1]
    assert "namespace" not in get.call_args.kwargs["params"]


def test_principal_less_transport_cannot_name_a_namespace(monkeypatch):
    """No principal means no scope to validate against: every name is refused.

    stdio and LAN loopback carry no user context, so there is no identity the
    name could be checked against — including the connector default, which is
    a write stamp for one entry point rather than a bound on what a read may
    reach. Omitting the argument keeps the unscoped read those transports
    always had.
    """
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "handbook")
    fake = AsyncMock(return_value={"results": []})
    with patch.object(mcp_memory, "_rest_post", fake):
        for name in ("handbook", "runbooks"):
            with pytest.raises(PermissionError):
                _run(
                    mcp_memory.tool_search_memories(
                        query="q", namespace=name, user=None,
                    )
                )

    fake.assert_not_awaited()


def test_explicit_namespace_fence_follows_the_caller_scope(monkeypatch):
    """The fence itself, exercised directly, for every transport shape."""
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "handbook")

    # Principal present: only the principal's own namespace is admitted.
    assert mcp_memory._explicit_namespace("handbook", _alice()) == "handbook"
    with pytest.raises(PermissionError):
        mcp_memory._explicit_namespace("runbooks", _alice())
    # Root keeps the cross-corpus reach it already has on the REST seam.
    assert mcp_memory._explicit_namespace("runbooks", _root()) == "runbooks"
    # No principal: nothing to validate against, so nothing is admitted,
    # not even the connector default (which this test sets explicitly).
    with pytest.raises(PermissionError):
        mcp_memory._explicit_namespace("handbook", None)
    with pytest.raises(PermissionError):
        mcp_memory._explicit_namespace("runbooks", None)
    # Nothing named: no namespace filter is produced.
    assert mcp_memory._explicit_namespace(None, _alice()) is None
    assert mcp_memory._explicit_namespace(None, None) is None


def test_refused_namespace_never_falls_back_to_the_connector_default(monkeypatch):
    """A refused name raises; it must not silently read some other corpus."""
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "handbook")
    fake = AsyncMock(return_value={"results": []})
    with patch.object(mcp_memory, "_rest_post", fake):
        with pytest.raises(PermissionError):
            _run(
                mcp_memory.tool_list_memories(namespace="runbooks", user=_alice())
            )

    fake.assert_not_awaited()


# ── dispatcher + registry reachability ─────────────────────────────────────


def test_execute_tool_dispatches_read_article_with_principal():
    from mnemos.mcp.tools import execute_tool
    fake = AsyncMock(side_effect=lambda _path, params=None: _fake_memories(params))
    with patch.object(mcp_memory, "_rest_get", fake):
        result = _run(
            execute_tool(
                "read_article",
                {"slug": SHARED_SLUG, "namespace": "handbook"},
                user=_alice(),
            )
        )

    assert result["found"] is True
    assert result["letter"]["id"] == CORPORA["handbook"]["id"]


def test_execute_tool_maps_foreign_namespace_to_an_error_result():
    """A refusal is returned as a tool failure, not raised at the transport."""
    from mnemos.mcp.tools import execute_tool
    fake = AsyncMock(side_effect=lambda _path, params=None: _fake_memories(params))
    with patch.object(mcp_memory, "_rest_get", fake):
        result = _run(
            execute_tool(
                "read_article",
                {"slug": SHARED_SLUG, "namespace": "runbooks"},
                user=_alice(),
            )
        )

    # The dispatcher keeps its existing no-existence-leak mapping for
    # permission denials (the same shape a 403 from REST produces); what
    # matters is that no content from the foreign corpus came back and the
    # read never reached the REST seam.
    assert result["success"] is False
    assert "letter" not in result
    assert CORPORA["runbooks"]["content"] not in str(result)
    fake.assert_not_awaited()


def test_read_article_is_registered_on_the_shared_registry():
    from mnemos.mcp.tools import TOOL_REGISTRY, tool_input_schema

    assert "read_article" in TOOL_REGISTRY
    schema = tool_input_schema(TOOL_REGISTRY["read_article"])
    assert schema["required"] == ["slug", "namespace"]
    assert {"slug", "namespace"} <= set(schema["properties"])


def test_search_and_list_advertise_the_namespace_argument():
    from mnemos.mcp.tools import TOOL_REGISTRY

    for tool_name in ("search_memories", "list_memories"):
        assert "namespace" in TOOL_REGISTRY[tool_name]["parameters"], tool_name
        signature = inspect.signature(TOOL_REGISTRY[tool_name]["handler"])
        assert "namespace" in signature.parameters, tool_name
