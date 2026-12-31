"""One embedder produces vectors of one model's space, and tries its fallbacks in order."""

from __future__ import annotations

import json
import logging

import httpx
import pytest

from mnemos.core.embedding_identity import VectorIdentity, names_other_space, same_space, vector_identity, vector_space
from mnemos.runtime import embedder as embedder_module
from mnemos.runtime.embedder import HttpFallbackEntry, InProcessEmbedder, parse_http_fallbacks

PRIMARY = "http://192.0.2.10:8090/v1/embeddings"
SECOND = "http://192.0.2.11:8090/v1/embeddings"
THIRD = "http://192.0.2.12:8090/v1/embeddings"
WIDTH = 1024


@pytest.fixture(autouse=True)
def _not_a_replica(monkeypatch):
    monkeypatch.setattr(embedder_module, "is_replica", lambda: False)
    for name in ("FALLBACK_BATCH", "CONNECT_TIMEOUT", "URL_FALLBACK"):
        monkeypatch.delenv(f"MNEMOS_EMBED_HTTP_{name}", raising=False)
    monkeypatch.delenv("MNEMOS_EMBED_SPACE_MODEL", raising=False)


# ── names ────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "name",
    ["BAAI/bge-m3", "bge-m3", "bge-m3:latest", "/models/bge-m3-Q8_0.gguf", "bge-m3.Q8_0.gguf", "bge-m3-f16.gguf"],
)
def test_one_model_in_several_spellings_is_one_space(name):
    assert vector_space(name) == "bge-m3"


@pytest.mark.parametrize("name", ["nomic-embed-text-v1.5.Q8_0.gguf", "bge-m3_512.cix", "bge-large-en-v1.5"])
def test_another_model_or_build_is_another_space(name):
    assert vector_space(name) and not same_space(name, "bge-m3")


def test_versions_are_not_merged_and_no_name_has_no_space():
    assert not same_space("nomic-embed-text-v1", "nomic-embed-text-v1.5")
    assert vector_space("") is None and vector_space(None) is None and not same_space("", "")


def test_only_two_known_models_contradict_each_other():
    assert names_other_space("nomic-embed-text-v1.5", "bge-m3")
    assert not names_other_space("BAAI/bge-m3", "bge-m3")
    assert not names_other_space("nomic-embed-text:latest", "nomic-embed-text-v1.5")
    assert not names_other_space("my-alias", "bge-m3") and not names_other_space(None, "bge-m3")


# ── the fallback list ────────────────────────────────────────────────────────


def test_parse_an_ordered_list_with_limits():
    parsed = parse_http_fallbacks(f"{SECOND};max_chars=2000, {THIRD}", primary=PRIMARY)
    assert parsed == [HttpFallbackEntry(SECOND, 2000), HttpFallbackEntry(THIRD)]


def test_one_url_parses_as_itself():
    assert parse_http_fallbacks(SECOND) == [HttpFallbackEntry(SECOND)]
    odd = "http://192.0.2.11:8090/v1/a,b;c?x=1,2"
    assert parse_http_fallbacks(odd) == [HttpFallbackEntry(odd)]
    assert parse_http_fallbacks("") == [] and parse_http_fallbacks(None) == []


def test_repeats_and_the_primary_are_dropped():
    assert parse_http_fallbacks(f"{PRIMARY},{SECOND},{SECOND}", primary=PRIMARY) == [HttpFallbackEntry(SECOND)]


@pytest.mark.parametrize("option", ["max_chars=0", "max_chars=x", "max_chars=", "limit=5"])
def test_an_entry_with_a_wrong_option_is_not_used(option, caplog):
    with caplog.at_level(logging.WARNING):
        assert parse_http_fallbacks(f"{SECOND};{option},{THIRD}") == [HttpFallbackEntry(THIRD)]
    assert "entry 1" in caplog.text


# ── HTTP behavior, over a fake network ───────────────────────────────────────


class Network:
    """Answers per host and records each request."""

    def __init__(self, monkeypatch):
        self.calls: list[tuple[str, list[str]]] = []
        self.timeouts: list = []
        self.down: set[str] = set()
        self.model: dict[str, str] = {}
        self.width: dict[str, int] = {}
        from mnemos.core import safe_http

        real = safe_http.make_provider_client

        def _client(**kwargs):
            self.timeouts.append(kwargs["timeout"])
            return real(transport=httpx.MockTransport(self._answer), **kwargs)

        monkeypatch.setattr(safe_http, "make_provider_client", _client)

    def _answer(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        body = json.loads(request.content)
        texts = body["input"] if isinstance(body["input"], list) else [body["input"]]
        self.calls.append((host, texts))
        if host in self.down:
            raise httpx.ConnectError("refused", request=request)
        vector = [1.0] + [0.0] * (self.width.get(host, WIDTH) - 1)
        payload = {"data": [{"index": i, "embedding": vector} for i in range(len(texts))]}
        if host in self.model:
            payload["model"] = self.model[host]
        return httpx.Response(200, json=payload)

    def hosts(self) -> list[str]:
        return [host for host, _ in self.calls]


@pytest.fixture
def network(monkeypatch):
    return Network(monkeypatch)


def _embedder(tmp_path, fallback="", *, gguf=None, model="bge-m3"):
    path = tmp_path / (gguf or "absent.gguf")
    if gguf:
        path.write_bytes(b"x")
    return InProcessEmbedder(
        backend="http",
        http_url=PRIMARY,
        http_url_fallback=fallback,
        http_model=model,
        http_timeout=60.0,
        model_path=str(path),
        hybrid=False,
    )


@pytest.mark.asyncio
async def test_a_lone_primary_is_called_as_before(tmp_path, network):
    embedder = _embedder(tmp_path)
    assert len(await embedder.embed("hello")) == WIDTH
    texts = [f"t{i}" for i in range(20)]
    assert all(await embedder.embed_batch(texts))
    # One request with all texts, one plain timeout.
    assert network.calls == [("192.0.2.10", ["hello"]), ("192.0.2.10", texts)]
    assert network.timeouts == [60.0]


@pytest.mark.asyncio
async def test_with_fallbacks_connecting_is_short_and_reading_is_not(tmp_path, network):
    network.down = {"192.0.2.10"}
    embedder = _embedder(tmp_path, SECOND)
    assert await embedder.embed("hello")
    assert [(t.connect, t.read) for t in network.timeouts] == [(2.0, 60.0), (2.0, 60.0)]


@pytest.mark.asyncio
async def test_fallbacks_are_tried_in_order_and_skipped_for_long_text(tmp_path, network):
    network.down = {"192.0.2.10"}
    embedder = _embedder(tmp_path, f"{SECOND};max_chars=10,{THIRD}")
    vector = await embedder.embed("short")
    assert vector_identity(vector).model == "bge-m3"
    assert await embedder.embed("x" * 11)
    assert network.hosts() == ["192.0.2.10", "192.0.2.11", "192.0.2.10", "192.0.2.12"]


@pytest.mark.asyncio
async def test_a_batch_goes_to_fallbacks_in_requests_of_at_most_eight(tmp_path, network):
    network.down = {"192.0.2.10"}
    embedder = _embedder(tmp_path, f"{SECOND};max_chars=10,{THIRD}")
    texts = [f"t{i}" for i in range(18)] + ["y" * 11, ""]
    vectors = await embedder.embed_batch(texts)
    assert [bool(v) for v in vectors] == [True] * 19 + [False]
    second = [t for host, t in network.calls if host == "192.0.2.11"]
    assert [len(t) for t in second] == [8, 8, 2]
    assert [t for host, t in network.calls if host == "192.0.2.12"] == [["y" * 11]]


@pytest.mark.asyncio
async def test_a_dead_fallback_is_left_after_one_request(tmp_path, network):
    network.down = {"192.0.2.10", "192.0.2.11"}
    embedder = _embedder(tmp_path, f"{SECOND},{THIRD}")
    assert all(await embedder.embed_batch([f"t{i}" for i in range(20)]))
    assert network.hosts().count("192.0.2.11") == 1 and network.hosts().count("192.0.2.12") == 3


@pytest.mark.parametrize(("raw", "used"), [("3", 3), ("50", 8), ("0", 1), ("x", 8)])
def test_the_fallback_batch_setting_stays_within_one_to_eight(tmp_path, monkeypatch, raw, used):
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_FALLBACK_BATCH", raw)
    assert _embedder(tmp_path).http_fallback_batch == used


# ── one space ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_an_endpoint_that_names_another_known_model_is_not_used(tmp_path, network, caplog):
    network.model = {"192.0.2.10": "nomic-embed-text-v1.5", "192.0.2.11": "some-alias"}
    embedder = _embedder(tmp_path, SECOND)
    assert await embedder.embed("hello")
    assert network.hosts() == ["192.0.2.10", "192.0.2.11"]
    assert "answers with model nomic-embed-text-v1.5" in caplog.text


@pytest.mark.asyncio
async def test_a_fallback_of_another_width_is_not_used(tmp_path, network):
    network.down = {"192.0.2.10"}
    network.width = {"192.0.2.11": 768}
    embedder = _embedder(tmp_path, SECOND)
    assert await embedder.embed("hello") == []
    assert await embedder.embed_batch(["a", "b"]) == [[], []]


@pytest.mark.asyncio
async def test_a_local_fallback_of_another_model_leaves_the_text_without_a_vector(tmp_path, network, caplog):
    network.down = {"192.0.2.10"}
    embedder = _embedder(tmp_path, gguf="nomic-embed-text-v1.5.Q8_0.gguf")
    with caplog.at_level(logging.WARNING):
        assert await embedder.embed("hello") == []
        assert await embedder.embed_batch(["a", "b"]) == [[], []]
    assert embedder._http_fallback is None
    assert caplog.text.count("in-process fallback not used") == 1


@pytest.mark.asyncio
async def test_a_local_fallback_of_the_same_model_is_loaded_and_used(tmp_path, network, monkeypatch):
    network.down = {"192.0.2.10"}
    embedder = _embedder(tmp_path, gguf="bge-m3-Q8_0.gguf")
    embedder._build_backend()
    local = embedder._http_fallback
    loads = []

    def _load():
        loads.append(1)
        local._llm = object()

    monkeypatch.setattr(local, "_load_sync", _load)
    monkeypatch.setattr(local, "_embed_sync", lambda text: [1.0] + [0.0] * (WIDTH - 1))
    vector = await embedder.embed("hello")
    assert len(vector) == WIDTH and vector_identity(vector).model == "bge-m3-Q8_0.gguf"
    assert all(await embedder.embed_batch(["a", "b"])) and loads == [1]


@pytest.mark.asyncio
async def test_a_declared_space_refuses_a_primary_of_another_model(tmp_path, network, monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "bge-m3")
    other = _embedder(tmp_path, model="nomic-embed-text-v1.5")
    assert await other.embed("hello") == [] and await other.embed_batch(["a"]) == [[]]
    assert network.calls == []
    assert await _embedder(tmp_path, model="BAAI/bge-m3").embed("hello")


def test_a_sidecar_of_another_model_is_not_attached(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(embedder_module, "_cix_npu_available", lambda: True)
    embedder = InProcessEmbedder(
        backend="llamacpp",
        model_path=str(tmp_path / "bge-m3-Q8_0.gguf"),
        cix_model_path="/models/bge-m3_512.cix",
        hybrid=True,
    )
    embedder._build_backend()
    assert embedder._npu_sidecar is None and "hybrid NPU sidecar not used" in caplog.text


@pytest.mark.asyncio
async def test_a_primary_of_another_width_than_configured_is_not_used(tmp_path, network, monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", str(WIDTH // 2))
    embedder = _embedder(tmp_path, model="some-alias")
    assert await embedder.embed("hello") == []
    assert await embedder.embed_batch(["a", "b"]) == [[], []]


@pytest.mark.asyncio
async def test_a_batch_with_mixed_widths_is_not_used(tmp_path, network, monkeypatch):
    embedder = _embedder(tmp_path, model="some-alias")
    assert await embedder.embed("hello")
    network.width = {"192.0.2.10": WIDTH + 1}
    assert await embedder.embed_batch(["a", "b"]) == [[], []]


@pytest.mark.asyncio
async def test_a_local_fallback_that_states_another_version_is_dropped_once_loaded(tmp_path, network, monkeypatch):
    network.down = {"192.0.2.10"}
    embedder = _embedder(tmp_path, gguf="bge-m3-Q8_0.gguf")
    embedder._build_backend()
    local = embedder._http_fallback

    def _load():
        local._llm = object()
        monkeypatch.setattr(
            embedder_module,
            "backend_vector_identity",
            lambda backend: VectorIdentity("acme-embed", "2") if backend is local else VectorIdentity("bge-m3"),
        )

    monkeypatch.setattr(local, "_load_sync", _load)
    monkeypatch.setattr(local, "_embed_sync", lambda text: [1.0] * WIDTH)
    assert await embedder.embed("hello") == []
    assert await embedder.embed("again") == []  # and on every later use
