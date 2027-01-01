"""Download of the in-process embedding model on the first start.

The model file is not part of the installation. When the in-process backend is
the one in use and its file is missing, the server downloads it in the
background, checks its SHA-256 and moves it into place in one step; later
starts reuse it. The API serves from the beginning: until the model is there,
memories are stored without a vector and searches are lexical. Afterwards the
memories without a vector are embedded.

A failed transfer is retried and continues where it stopped. A file with
another checksum is removed and not used. No other model is ever put in its
place.
"""

from __future__ import annotations

import asyncio
import errno
import hashlib
import logging
import os
import shutil
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterator

from mnemos.core.config import (
    embed_local_model_selected,
    embed_model_autofetch_env,
    embed_model_downloadable,
    embed_model_path_env,
    embed_model_sha256_env,
    embed_model_url_env,
    store_embedding_space,
    store_key,
)
from mnemos.core.embedding_presets import preset_for_file
from mnemos.core.safe_http import make_provider_client

logger = logging.getLogger(__name__)

RETRY_INITIAL_SECONDS = 5.0
RETRY_MAX_SECONDS = 600.0

#: Immediate passes when the local model becomes available.
MAX_BACKFILL_PASSES = 5
RECONCILE_INTERVAL_SECONDS = 60.0
RECONCILE_MAX_ROWS = 2000
_CHUNK = 1 << 20

#: Largest download when the file's size is not pinned.
_MAX_UNPINNED_BYTES = 16 << 30


class DownloadRefused(RuntimeError):
    """The offered file is not the expected one; trying again would not help."""


class ModelLockError(OSError):
    """A model directory could not provide a work lock."""


@dataclass(frozen=True)
class FetchTarget:
    """A model file: its source, its checksum and where it is kept."""

    url: str
    sha256: str
    path: Path
    size: int | None = None
    #: The store this process serves; stores that share a model file are completed one by one.
    store: str = "store"

    @property
    def partial(self) -> Path:
        return self.path.with_name(self.path.name + ".part")

    @property
    def backfill_marker(self) -> Path:
        """Present from the first download until the memories this store took meanwhile are embedded."""
        return self.path.with_name(f"{self.path.name}.{self.store}.backfill")


#: The file being downloaded, and what became of it: ``downloading`` or ``error``.
_current: tuple[str, str] | None = None


def _set_current(path: Path, state: str | None) -> None:
    global _current
    _current = None if state is None else (str(path), state)


def awaiting_model(path: str) -> bool:
    """Whether the file managed by the downloader is still missing."""
    return _current is not None and _current[0] == str(Path(path)) and not Path(path).exists()


def model_state() -> str | None:
    """State of the in-process model file, or ``None`` when another backend is in use.

    ``ready``, ``downloading``, ``error``, ``missing``, or ``disabled`` when it
    is missing and downloads are switched off.
    """
    path = embed_model_path_env()
    if not path or not embed_local_model_selected():
        return None
    if _current is not None and _current[0] == str(Path(path)):
        return _current[1]
    if Path(path).exists():
        return "ready" if Path(path).is_file() else "error"
    return "missing" if embed_model_autofetch_env() else "disabled"


def fetch_target() -> FetchTarget | None:
    """What to download on this node, or ``None`` when it needs no download."""
    path = embed_model_path_env()
    if not embed_model_downloadable(path):
        return None
    preset = preset_for_file(path)
    stated = embed_model_sha256_env()
    if preset and stated and stated.strip().lower() != preset.sha256:
        # A built-in file name is this model's identity; another file under it
        # would be recorded as that model.
        logger.error(
            "[embed-model] MNEMOS_EMBED_MODEL_SHA256 is not the checksum of %s; nothing is downloaded. Remove it, "
            "or give another file its own name with MNEMOS_EMBED_MODEL_PATH",
            preset.name,
        )
        if not Path(path).exists():
            _set_current(Path(path), "error")
        return None
    return FetchTarget(
        url=embed_model_url_env() or (preset.url if preset else ""),
        sha256=preset.sha256 if preset else stated,
        path=Path(path),
        size=preset.size if preset else None,
        store=store_key(),
    )


def _sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(_CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


@contextmanager
def _exclusive(path: Path) -> Iterator[bool]:
    """Yield whether this process holds the work on ``path``; several workers share one file."""
    import fcntl

    lock = path.with_name(path.name + ".lock")
    try:
        handle = lock.open("a")
    except OSError as exc:
        raise ModelLockError(exc.errno, exc.strerror, lock) from exc
    with handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in {errno.EAGAIN, errno.EWOULDBLOCK}:
                raise ModelLockError(
                    exc.errno, f"flock failed ({exc.strerror}); use a model directory with working file locks", lock
                ) from exc
            yield False
            return
        yield True


async def _transfer(client: Any, target: FetchTarget) -> None:
    """Append the rest of the file to the partial download."""
    partial = target.partial
    offset = partial.stat().st_size if partial.exists() else 0
    if target.size is not None and offset >= target.size:
        return
    limit = target.size or _MAX_UNPINNED_BYTES
    free = shutil.disk_usage(partial.parent).free
    if target.size is not None and free < target.size - offset:
        raise OSError(f"{partial.parent} has {free} bytes free; the model file needs {target.size - offset} more")
    headers = {"Range": f"bytes={offset}-"} if offset else {}
    async with client.stream("GET", target.url, headers=headers, follow_redirects=True) as response:
        if response.status_code == 416:
            if not offset:
                raise DownloadRefused("the source returned HTTP 416 for a full download")
            if target.size is not None:
                # Complete pinned files skip the request above. This source
                # has no further bytes for an incomplete file.
                partial.unlink(missing_ok=True)
                raise DownloadRefused(f"the source ended after {offset} of {target.size} bytes")
            # Without a pinned length, the checksum decides.
            return
        if response.status_code not in (200, 206):
            raise RuntimeError(f"the download answered HTTP {response.status_code}")
        resumed = response.status_code == 206
        written = offset if resumed else 0
        with partial.open("ab" if resumed else "wb") as handle:
            async for chunk in response.aiter_bytes(_CHUNK):
                written += len(chunk)
                if written > limit:
                    handle.close()
                    partial.unlink(missing_ok=True)
                    raise DownloadRefused("the offered file is larger than the expected model file")
                await asyncio.to_thread(handle.write, chunk)
            handle.flush()
            os.fsync(handle.fileno())


async def download_model(target: FetchTarget, *, client: Any = None) -> None:
    """Download ``target`` once, continuing a partial file, and move it into place."""
    owned = client is None
    client = client or make_provider_client(timeout=60.0)
    try:
        await _transfer(client, target)
    finally:
        if owned:
            await client.aclose()
    size = target.partial.stat().st_size
    if target.size is not None and size < target.size:
        raise RuntimeError(f"the download ended after {size} of {target.size} bytes")
    if await asyncio.to_thread(_sha256_of, target.partial) != target.sha256:
        target.partial.unlink(missing_ok=True)
        raise DownloadRefused("the downloaded file does not have the expected SHA-256 and was removed")
    os.replace(target.partial, target.path)


async def _download_until_ready(target: FetchTarget, *, client: Any, sleep: Callable[[float], Awaitable[Any]]) -> bool:
    delay = RETRY_INITIAL_SECONDS
    while not target.path.exists():
        _set_current(target.path, "downloading")
        logger.info("[embed-model] downloading %s; memories are stored without a vector until then", target.path.name)
        try:
            await download_model(target, client=client)
        except DownloadRefused as exc:
            _set_current(target.path, "error")
            logger.error("[embed-model] %s: %s; not trying again until the next start", target.path.name, exc)
            return False
        except Exception as exc:  # noqa: BLE001 - network and disk errors are retried
            _set_current(target.path, "error")
            logger.warning(
                "[embed-model] %s was not downloaded (%s: %s); next try in %.0f s",
                target.path.name,
                type(exc).__name__,
                exc,
                delay,
            )
            await sleep(delay)
            delay = min(delay * 2, RETRY_MAX_SECONDS)
    return True


@dataclass(frozen=True)
class StoreAccess:
    """What completing a store needs from the layers above this one."""

    backfill: Callable[..., Awaitable[Any]]
    new_cursor: Callable[[], Any]
    read_transaction: Callable[[Any], Any]


_store_access: StoreAccess | None = None


def register_store_access(access: StoreAccess) -> None:
    global _store_access
    _store_access = access


def _access() -> StoreAccess:
    if _store_access is None:
        raise RuntimeError("embedding store access is not registered")
    return _store_access


async def _has_pending(backend: Any) -> bool:
    """Whether a memory of this store still waits for its vector."""
    try:
        async with _access().read_transaction(backend) as tx:
            return await backend.memories.has_pending_embeddings(tx)
    except Exception as exc:  # noqa: BLE001 - a later pass looks again
        logger.warning("[embed-model] pending memories could not be checked (%s)", type(exc).__name__)
        return False


async def _embed_pending(
    backend: Any, target: FetchTarget, sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep
) -> None:
    """Embed this store's memories without a vector; the marker goes when none is left.

    A memory that was being written while the last page was read may arrive
    after it, so the store counts as complete only when a second pass finds
    nothing new.
    """
    delay = RETRY_INITIAL_SECONDS
    complete = 0
    for _ in range(MAX_BACKFILL_PASSES):
        result = await _access().backfill(backend, apply=True)
        logger.info("[embed-model] embedded %d stored memories; %d pending", result["embedded"], result["pending"])
        if result["stopped"]:
            break
        left = result.get("failed", 0) or result["pending"] > result.get("blank", 0)
        complete = 0 if left else complete + 1
        if complete == 2:
            target.backfill_marker.unlink(missing_ok=True)
            return
        await sleep(delay)
        if left:
            delay = min(delay * 2, RETRY_MAX_SECONDS)
    logger.warning("[embed-model] some memories still have no vector after initial recovery")


async def _reconcile_pending(
    backend: Any, target: FetchTarget, sleep: Callable[[float], Awaitable[Any]], *, validated_width: int
) -> None:
    """Continue bounded sweeps for memories that commit after initial recovery."""
    cursor = _access().new_cursor()
    while True:
        await sleep(RECONCILE_INTERVAL_SECONDS)
        try:
            with _exclusive(target.backfill_marker) as holder:
                if not holder:
                    continue
                if await _has_pending(backend):
                    await _access().backfill(
                        backend, apply=True, limit=RECONCILE_MAX_ROWS, cursor=cursor, validated_width=validated_width
                    )
                else:
                    cursor.after_id = None
                    target.backfill_marker.unlink(missing_ok=True)
        except ModelLockError as exc:
            _report_model_directory_error(target, exc)
            return
        except Exception:
            logger.exception("[embed-model] pending embedding reconciliation failed")


def _report_model_directory_error(target: FetchTarget, exc: OSError) -> None:
    _set_current(target.path, "error")
    logger.error("[embed-model] cannot use the model directory %s: %s", target.path.parent, exc)


async def provide_embedding_model(
    backend: Any,
    *,
    client: Any = None,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    validated_width: int | None = None,
) -> None:
    """Download the model file if this node needs one, then embed what was stored meanwhile.

    An interrupted run is completed by the next start. With several workers
    one of them downloads and the others wait for the file. Every store that
    was served without the file is then completed, by one of its workers.
    The server passes its validated store width to continue checking after initial recovery.
    """
    path = Path(embed_model_path_env() or ".")
    target = fetch_target()
    if target is None:
        return
    try:
        target.path.parent.mkdir(parents=True, exist_ok=True)
        if target.path.exists() and not target.backfill_marker.exists() and await _has_pending(backend):
            target.backfill_marker.touch()
        while not target.path.exists():
            target.backfill_marker.touch()
            with _exclusive(target.path) as holder:
                if holder:
                    if not await _download_until_ready(target, client=client, sleep=sleep):
                        return
                    break
            _set_current(target.path, "downloading")
            await sleep(RETRY_INITIAL_SECONDS)
        with _exclusive(target.backfill_marker) as holder:
            if validated_width is not None:
                from mnemos.runtime.embedder import verify_gguf_space

                try:
                    await verify_gguf_space(store_embedding_space(), required_width=validated_width)
                except Exception:
                    _set_current(path, "error")
                    logger.exception("[embed-model] cannot use the local model %s", target.path.name)
                    return
            _set_current(path, None)
            logger.info("[embed-model] %s is ready", target.path.name)
            if holder and target.backfill_marker.exists():
                await _embed_pending(backend, target, sleep)
    except OSError as exc:
        _report_model_directory_error(target, exc)
        return
    except Exception:
        logger.exception("[embed-model] the stored memories without a vector were not all embedded")
    if validated_width is not None and target.path.is_file():
        await _reconcile_pending(backend, target, sleep, validated_width=validated_width)
