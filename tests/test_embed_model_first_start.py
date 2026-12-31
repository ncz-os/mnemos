"""The model download on the first start. Offline: the source is an httpx mock transport."""

from __future__ import annotations

import asyncio
import dataclasses
import errno
import fcntl
import hashlib
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from mnemos.core import config
from mnemos.core.embedding_presets import BGE_M3, NOMIC, PRESETS
from mnemos.runtime import embed_model_fetch as fetch
from mnemos.runtime.embedder import InProcessEmbedder

BODY = bytes(range(256)) * 40


class Source:
    """A file server; ``answers`` overrides the next responses, ``cut`` ends the first one early."""

    def __init__(self, body=BODY, answers=(), cut=None):
        self.body, self.answers, self.cut, self.ranges = body, list(answers), cut, []

    def __call__(self, request):
        ranged = request.headers.get("range")
        self.ranges.append(ranged)
        if self.answers:
            return httpx.Response(self.answers.pop(0))
        start = int(ranged[len("bytes=") : -1]) if ranged else 0
        if start and start >= len(self.body):
            return httpx.Response(416)
        body = self.body[start:]
        if self.cut is not None:
            body, self.cut = body[: self.cut], None
        return httpx.Response(206 if ranged else 200, content=body)

    def client(self):
        return httpx.AsyncClient(transport=httpx.MockTransport(self))


@pytest.fixture(autouse=True)
def model_dir(monkeypatch, tmp_path):
    """A node whose in-process backend is in use and whose model file is missing."""
    for name in ("MNEMOS_EMBED_MODEL", "MNEMOS_EMBED_MODEL_PATH", "MNEMOS_EMBED_HTTP_URL", "MNEMOS_EMBED_HTTP_MODEL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("MNEMOS_EMBEDDING_DIM", raising=False)
    monkeypatch.delenv("PG_EMBEDDING_DIM", raising=False)
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "llamacpp")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_AUTOFETCH", "true")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_DIR", str(tmp_path / "models"))
    monkeypatch.setattr(fetch, "_current", None)
    return tmp_path / "models"


@pytest.fixture
def small_model(monkeypatch):
    """The built-in files stand for ``BODY``; the checksum setting cannot replace theirs."""
    real = fetch.preset_for_file

    def _small(path):
        preset = real(path)
        return preset and dataclasses.replace(preset, sha256=hashlib.sha256(BODY).hexdigest(), size=None)

    monkeypatch.setattr(fetch, "preset_for_file", _small)


@pytest.fixture
def backfills(monkeypatch):
    calls = []

    async def _backfill(backend, *, apply):
        assert Path(config.embed_model_path_env()).exists()
        calls.append(apply)
        return {"embedded": 1, "pending": 0, "stopped": backend == "stops"}

    monkeypatch.setattr("mnemos.domain.embedding_backfill.backfill_embeddings", _backfill)
    return calls


class Sleeps(list):
    async def __call__(self, seconds):
        self.append(seconds)


async def _provide(source, backend="backend", sleeps=None):
    async with source.client() as client:
        await fetch.provide_embedding_model(backend, client=client, sleep=sleeps if sleeps is not None else Sleeps())


def test_presets_are_pinned():
    for preset in PRESETS:
        assert len(preset.sha256) == 64 and int(preset.sha256, 16)
        revision = preset.url.split("/resolve/")[1].split("/")[0]
        assert len(revision) == 40 and int(revision, 16)
        assert preset.url.endswith("/" + preset.filename)


def test_the_default_target_is_the_pinned_file(model_dir):
    target = fetch.fetch_target()
    assert (target.url, target.sha256, target.size) == (BGE_M3.url, BGE_M3.sha256, BGE_M3.size)
    assert target.path == model_dir / BGE_M3.filename


@pytest.mark.asyncio
async def test_the_first_start_downloads_verifies_and_embeds_what_waited(model_dir, small_model, backfills):
    assert fetch.model_state() == "missing"
    source = Source()
    await _provide(source)
    path = model_dir / BGE_M3.filename
    assert path.read_bytes() == BODY
    # The second pass takes up what was being written during the first.
    assert (fetch.model_state(), backfills) == ("ready", [True, True])
    assert [p.name for p in model_dir.iterdir() if p.suffix in (".part", ".backfill")] == []
    await _provide(source)
    assert (source.ranges, backfills) == ([None], [True, True])


@pytest.mark.asyncio
async def test_an_interrupted_download_continues(model_dir, small_model, backfills, monkeypatch):
    source, sleeps = Source(answers=[503]), Sleeps()
    model_dir.mkdir()
    (model_dir / (BGE_M3.filename + ".part")).write_bytes(BODY[:1000])
    await _provide(source, sleeps=sleeps)
    assert source.ranges == ["bytes=1000-", "bytes=1000-"]
    assert sleeps == [fetch.RETRY_INITIAL_SECONDS] * 2  # the download, then the second pass
    assert (model_dir / BGE_M3.filename).read_bytes() == BODY


@pytest.mark.asyncio
async def test_a_short_download_is_not_used(tmp_path):
    target = fetch.FetchTarget("https://x.test/m", hashlib.sha256(BODY).hexdigest(), tmp_path / "m", len(BODY))
    source = Source(cut=100)
    async with source.client() as client:
        with pytest.raises(RuntimeError, match="100 of"):
            await fetch.download_model(target, client=client)
        assert not target.path.exists()
        await fetch.download_model(target, client=client)
    assert target.path.read_bytes() == BODY


@pytest.mark.asyncio
async def test_a_short_source_with_no_more_bytes_releases_the_partial_file(tmp_path):
    target = fetch.FetchTarget("https://x.test/m", hashlib.sha256(BODY).hexdigest(), tmp_path / "m", len(BODY))
    target.partial.write_bytes(BODY[:100])
    async with Source(body=BODY[:100]).client() as client:
        with pytest.raises(fetch.DownloadRefused, match="100 of"):
            await fetch.download_model(target, client=client)
    assert not target.partial.exists() and not target.path.exists()
    source = Source()
    async with source.client() as client:
        await fetch.download_model(target, client=client)
    assert source.ranges == [None] and target.path.read_bytes() == BODY


@pytest.mark.asyncio
async def test_a_conflicting_preset_checksum_reports_an_error_for_a_relative_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    path = f"./{BGE_M3.filename}"
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", path)
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_SHA256", "0" * 64)
    source = Source()
    await _provide(source)
    assert fetch.model_state() == "error"
    assert fetch.awaiting_model(path)
    assert not source.ranges


@pytest.mark.asyncio
async def test_a_complete_partial_file_is_only_checked(model_dir, small_model, backfills):
    model_dir.mkdir()
    (model_dir / (BGE_M3.filename + ".part")).write_bytes(BODY)
    await _provide(Source())
    assert (model_dir / BGE_M3.filename).read_bytes() == BODY


@pytest.mark.asyncio
async def test_a_file_with_another_checksum_is_refused_once(model_dir, small_model, backfills):
    source, sleeps = Source(body=b"other"), Sleeps()
    await _provide(source, sleeps=sleeps)
    assert [p.name for p in model_dir.iterdir() if p.suffix in (".gguf", ".part")] == []
    assert (fetch.model_state(), len(source.ranges), sleeps, backfills) == ("error", 1, [], [])


@pytest.mark.asyncio
async def test_a_file_larger_than_the_pinned_one_is_refused(tmp_path):
    target = fetch.FetchTarget("https://x.test/m", "0" * 64, tmp_path / "m", 10)
    async with Source().client() as client:
        with pytest.raises(fetch.DownloadRefused):
            await fetch.download_model(target, client=client)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.asyncio
async def test_the_retry_interval_grows_to_its_limit(model_dir, small_model, backfills):
    sleeps = Sleeps()
    await _provide(Source(answers=[500] * 9), sleeps=sleeps)
    assert sleeps[:-1] == [5, 10, 20, 40, 80, 160, 320, 600, 600]


@pytest.mark.asyncio
async def test_an_interrupted_backfill_is_finished_by_the_next_start(model_dir, small_model, backfills):
    await _provide(Source(), backend="stops")
    source = Source()
    await _provide(source)
    assert (backfills, source.ranges) == ([True, True, True], [])
    await _provide(source)
    assert len(backfills) == 3


@pytest.mark.asyncio
async def test_several_workers_download_once(model_dir, small_model, backfills):
    source = Source()

    async def _sleep(_seconds):
        await asyncio.sleep(0.01)

    async with source.client() as client:
        await asyncio.gather(
            *(fetch.provide_embedding_model("backend", client=client, sleep=_sleep) for _ in range(3))
        )
    assert (source.ranges, backfills) == ([None], [True, True])


@pytest.mark.asyncio
async def test_nothing_is_embedded_while_the_model_is_awaited(model_dir, monkeypatch):
    path = str(model_dir / BGE_M3.filename)
    embedder = InProcessEmbedder(model_path=path)
    monkeypatch.setattr(embedder, "_ensure_backend", None, raising=False)
    fetch._set_current(Path(path), "downloading")
    assert await embedder.embed("text") == []
    assert not embedder.loaded


@pytest.mark.parametrize(
    "env",
    [
        {"MNEMOS_EMBED_MODEL_AUTOFETCH": "false"},
        {"MNEMOS_EMBED_BACKEND": "http"},
        {"MNEMOS_EMBED_MODEL_PATH": ""},
        {"MNEMOS_EMBED_MODEL_PATH": "/models/own.gguf"},
        {"MNEMOS_EMBEDDING_DIM": "512"},
    ],
)
@pytest.mark.asyncio
async def test_nodes_that_need_no_download(env, monkeypatch, model_dir):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    assert fetch.fetch_target() is None
    await fetch.provide_embedding_model(SimpleNamespace())
    assert not model_dir.exists()


def test_an_endpoint_that_is_not_in_use_does_not_stop_the_download(monkeypatch, model_dir):
    monkeypatch.setattr(config, "_importable", lambda *names: names == ("llama_cpp",))
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "auto")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_URL", "http://127.0.0.1:1/v1/embeddings")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "nomic-embed-text-v1.5")
    assert fetch.fetch_target().path == model_dir / BGE_M3.filename


def _passes(monkeypatch, *results):
    results, calls = list(results), []

    async def _backfill(backend, *, apply):
        calls.append(backend)
        return {"embedded": 0, "failed": 0, "pending": 0, "blank": 0, "stopped": False} | results.pop(0)

    monkeypatch.setattr("mnemos.domain.embedding_backfill.backfill_embeddings", _backfill)
    return calls


def _markers(model_dir):
    return [p.name for p in model_dir.iterdir() if p.suffix == ".backfill"]


@pytest.mark.asyncio
async def test_memories_that_could_not_be_embedded_are_tried_again(model_dir, small_model, monkeypatch):
    calls = _passes(monkeypatch, {"failed": 1, "pending": 1}, {"embedded": 1}, {"pending": 1, "blank": 1})
    await _provide(Source())
    assert (len(calls), _markers(model_dir)) == (3, [])


@pytest.mark.asyncio
async def test_the_next_start_continues_when_memories_stay_without_a_vector(model_dir, small_model, monkeypatch):
    calls = _passes(monkeypatch, *[{"failed": 1, "pending": 1}] * fetch.MAX_BACKFILL_PASSES)
    await _provide(Source())
    assert len(calls) == fetch.MAX_BACKFILL_PASSES and len(_markers(model_dir)) == 1
    calls = _passes(monkeypatch, {}, {})
    await _provide(Source())
    assert (len(calls), _markers(model_dir)) == (2, [])


@pytest.mark.asyncio
async def test_server_reconciles_a_memory_committed_after_the_initial_passes(model_dir, small_model, monkeypatch):
    pending = 0
    limits = []

    async def verify(space, *, required_width):
        assert required_width == BGE_M3.width
        assert (model_dir / BGE_M3.filename).read_bytes() == BODY

    monkeypatch.setattr("mnemos.runtime.embedder.verify_gguf_space", verify)

    async def count_pending(_backend):
        return pending > 0

    async def backfill(_backend, *, apply, limit=None, cursor=None, validated_width=None):
        nonlocal pending
        assert apply
        limits.append(limit)
        if limit is not None:
            assert cursor is not None
            assert validated_width == BGE_M3.width
        embedded, pending = pending, 0
        return {"embedded": embedded, "pending": pending, "stopped": False}

    async def sleep(seconds):
        nonlocal pending
        if seconds == fetch.RECONCILE_INTERVAL_SECONDS:
            assert not _markers(model_dir)
            if len(limits) == 3:
                raise asyncio.CancelledError
            assert limits == [None, None]
            pending = 1

    monkeypatch.setattr(fetch, "_has_pending", count_pending)
    monkeypatch.setattr("mnemos.domain.embedding_backfill.backfill_embeddings", backfill)
    async with Source().client() as client:
        with pytest.raises(asyncio.CancelledError):
            await fetch.provide_embedding_model("backend", client=client, sleep=sleep, validated_width=BGE_M3.width)
    assert limits == [None, None, fetch.RECONCILE_MAX_ROWS]
    assert pending == 0


@pytest.mark.asyncio
async def test_downloaded_model_is_checked_before_recovery(model_dir, backfills, monkeypatch, caplog):
    from mnemos.runtime import embedder as embedder_module

    path = model_dir / "encoder.gguf"
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", str(path))
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_URL", "https://mirror.test/encoder.gguf")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_SHA256", hashlib.sha256(BODY).hexdigest())
    monkeypatch.setattr(embedder_module, "_embedder", None)
    monkeypatch.setattr(embedder_module, "is_replica", lambda: False)
    loads, closes = [], []

    def load(self):
        assert path.read_bytes() == BODY
        loads.append(self.model_path)
        self._llm = SimpleNamespace(close=lambda: closes.append(self.model_path))
        self._embed_dim = NOMIC.width

    def infer(self, text):
        pytest.fail("a refused model should leave embeddings pending")

    monkeypatch.setattr(embedder_module._LlamaCppBackend, "_load_sync", load)
    monkeypatch.setattr(embedder_module._LlamaCppBackend, "_embed_sync", infer)
    async with Source().client() as client:
        await fetch.provide_embedding_model("backend", client=client, validated_width=BGE_M3.width)
    assert fetch.model_state() == "error"
    assert "this store requires 1024" in caplog.text
    assert _markers(model_dir) and not backfills
    embedder = embedder_module.get_embedder()
    assert not embedder.loaded
    assert embedder.embed_dim == NOMIC.width
    assert embedder_module.producer_identity() is None
    assert embedder_module.producer_unresolved()
    assert await embedder.embed("query") == []
    assert await embedder.embed_batch(["first", "second"]) == [[], []]
    with pytest.raises(RuntimeError, match="this store requires 1024"):
        await embedder_module.verify_gguf_space(None, required_width=BGE_M3.width)
    assert loads == closes == [str(path)]


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [errno.ENOLCK, errno.EOPNOTSUPP])
@pytest.mark.parametrize("cached", [False, True])
async def test_model_directory_lock_errors_report_a_model_error(model_dir, monkeypatch, caplog, error, cached):
    target = fetch.fetch_target()
    if cached:
        model_dir.mkdir()
        target.path.write_bytes(BODY)
        target.backfill_marker.touch()

    def lock(*_args):
        raise OSError(error, "filesystem lock unavailable")

    async def sleep(_seconds):
        pytest.fail("permanent file lock errors stop background recovery")

    monkeypatch.setattr(fcntl, "flock", lock)
    await fetch.provide_embedding_model("backend", sleep=sleep, validated_width=BGE_M3.width)
    assert fetch.model_state() == "error"
    assert "use a model directory with working file locks" in caplog.text


def test_a_contended_model_lock_leaves_work_with_the_holder(model_dir, monkeypatch):
    model_dir.mkdir()

    def lock(*_args):
        raise BlockingIOError(errno.EWOULDBLOCK, "busy")

    monkeypatch.setattr(fcntl, "flock", lock)
    with fetch._exclusive(model_dir / BGE_M3.filename) as holder:
        assert not holder


@pytest.mark.asyncio
async def test_every_store_that_waited_for_the_file_is_completed(model_dir, small_model, backfills, monkeypatch):
    first = fetch.fetch_target()
    monkeypatch.setenv("MNEMOS_DATABASE_DSN", "sqlite:////data/other.db")
    config.reload_settings()
    other = fetch.fetch_target()
    assert first.path == other.path and first.backfill_marker != other.backfill_marker
    model_dir.mkdir()
    first.backfill_marker.touch()  # another server waits for the same file
    await _provide(Source())
    assert first.backfill_marker.exists() and not other.backfill_marker.exists()


def test_the_store_key_does_not_depend_on_credentials(monkeypatch):
    keys = set()
    for user in ("a:one", "b:two"):
        monkeypatch.setenv("MNEMOS_DATABASE_DSN", f"postgresql://{user}@db.test:5432/m")
        config.reload_settings()
        keys.add(config.store_key())
    assert len(keys) == 1


def test_a_file_of_the_operators_own_needs_a_source_and_a_checksum(monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", "/models/own.gguf")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_URL", "https://mirror.test/own.gguf")
    assert fetch.fetch_target() is None
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_SHA256", "A" * 64)
    assert fetch.fetch_target() == fetch.FetchTarget(
        "https://mirror.test/own.gguf", "a" * 64, Path("/models/own.gguf"), None, config.store_key()
    )


@pytest.mark.asyncio
async def test_a_directory_is_not_a_ready_model(model_dir):
    from mnemos.runtime.embedder import verify_gguf_space

    (model_dir / BGE_M3.filename).mkdir(parents=True)
    assert fetch.model_state() == "error"
    with pytest.raises(RuntimeError, match="not a file"):
        await verify_gguf_space(None, required_width=BGE_M3.width)


def test_health_states(monkeypatch, model_dir):
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_AUTOFETCH", "false")
    assert fetch.model_state() == "disabled"
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    assert fetch.model_state() is None


def test_a_stored_width_selects_the_file(monkeypatch, model_dir):
    config.set_store_embedding_dim(768)
    assert fetch.fetch_target().path == model_dir / NOMIC.filename
