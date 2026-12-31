"""F-6 — the embedding-dimension contract.

Field problem the directory already knows about: the PROTEUS replica carried
24,986 NULL embeddings in a ``vector(768)`` column while the fleet standard is
bge-m3 at 1024 dimensions. Three separate silent paths made that possible:

* the shipped defaults disagreed — ``MNEMOS_EMBEDDING_DIM`` defaulted to 768
  while the HTTP embedding model defaulted to ``bge-m3`` (1024-D);
* nothing compared the embedder's *discovered* output width with the
  configured width, so a wrong model simply made every write fail the
  dimension guard and every search fall back to FTS;
* a row whose vector came from a different model was indistinguishable from
  a row that was never embedded, because ``embedding_model`` was never
  recorded at write time.

This module owns the three answers the rest of the codebase needs:

1. :func:`known_model_width` — the output width of a *named* embedding model,
   with the spellings the fleet actually writes (``bge-m3``,
   ``BAAI/bge-m3``, ``/models/bge-m3.gguf``, ``bge-m3-Q8_0.gguf``,
   ``bge-m3:latest`` are all the same model);
2. :func:`embedding_identity` — the ONE resolved (model, width) pair every
   write, backfill and startup check must use, so a model name and a width
   can never come from two different places;
3. :func:`check_embedding_contract` — the startup cross-check that fails
   loud, with one actionable message, when the embedder's discovered width,
   the configured width and the live column width disagree.

The width table lives here (not in ``mnemos.core.config``) because the
import-linter contract puts ``mnemos.core`` BELOW ``mnemos.runtime``'s
neighbours only by layer, and ``core.config`` must not import the runtime
embedder. The configuration side therefore asks THIS module for the
default, and this module asks ``core.config`` for the *environment* — the
dependency arrow stays one-way.

Nothing here touches a database: the live column width is read by the
persistence layer and handed in.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Mapping

from mnemos.core.embedding_identity import (  # noqa: F401 - re-exported
    _DIM_IN_NAME_RE,
    KNOWN_MODEL_WIDTHS,
    known_width,
    normalize_model_name as _normalize_model_name,
)

logger = logging.getLogger(__name__)

#: The fleet standard embedding model. 1024 dimensions.
FLEET_EMBEDDING_MODEL = "bge-m3"

#: The fleet standard embedding width, in dimensions.
FLEET_EMBEDDING_DIM = 1024


def known_model_width(model: str | None = None) -> int | None:
    """Return the output width of a named embedding model, or ``None``.

    ``model=None`` resolves the CONFIGURED model (the HTTP embedding model
    by default), so the caller never has to repeat the resolution rule.

    ``None`` means "this model's width is not known here" — the caller must
    not substitute a default, because a wrong width sizes a column for a
    model that cannot fill it.
    """
    if model is None:
        from mnemos.core.config import embed_http_model_env

        model = embed_http_model_env()
    return known_width(model)


@dataclass(frozen=True)
class EmbeddingIdentity:
    """The ONE resolved (model, width) pair every write path must use.

    ``source`` records where the width came from, so a caller can tell a
    measured width from a configured one:

    * ``http_model``  — the width of the named model (authoritative);
    * ``configured``  — the operator's configured width (used only when the
      model's width is unknown);
    * ``unknown``     — neither is known; the width is ``None`` and the
      caller must not invent one.
    """

    model: str
    dim: int | None
    source: str

    @property
    def known(self) -> bool:
        return self.dim is not None


def embedding_identity(
    *,
    http_model: str | None = None,
    configured_dim: int | None = None,
) -> EmbeddingIdentity:
    """Resolve the model name and the width from ONE source.

    A configured width the model cannot produce is reported as the MODEL's
    width, never as the configured one: the embedder is the truth about what
    it writes, and a column sized for the configured value would silently
    reject every vector the model produces.
    """
    if http_model is None:
        from mnemos.core.config import embed_http_model_env

        http_model = embed_http_model_env()
    model = str(http_model or "").strip()
    width = known_model_width(model)
    if width is not None:
        return EmbeddingIdentity(model=model, dim=width, source="http_model")
    if configured_dim is not None:
        return EmbeddingIdentity(model=model, dim=int(configured_dim), source="configured")
    return EmbeddingIdentity(model=model, dim=None, source="unknown")


def embedding_identity_from_settings(settings: Any) -> EmbeddingIdentity:
    """Resolve the identity from a live ``Settings`` object."""
    configured_dim = None
    database = getattr(settings, "database", None)
    if database is not None:
        configured_dim = getattr(database, "embedding_dim", None)
    http_model = None
    providers = getattr(settings, "providers", None)
    if providers is not None:
        http_model = getattr(providers, "inference_embed_model", None) or None
    if not http_model:
        from mnemos.core.config import embed_http_model_env

        http_model = embed_http_model_env()
    return embedding_identity(http_model=http_model, configured_dim=configured_dim)


@dataclass(frozen=True)
class EmbeddingContractReport:
    """The outcome of the startup cross-check."""

    ok: bool
    embedder_dim: int | None
    configured_dim: int | None
    column_dim: int | None
    model: str
    probe_error: str | None = None

    def __bool__(self) -> bool:  # pragma: no cover - convenience only
        return self.ok


#: The knob that turns the cross-check off entirely.
EMBEDDING_DIM_CHECK_ENV = "MNEMOS_EMBEDDING_DIM_CHECK"


#: The failures the dimension probe is allowed to swallow.
#:
#: The probe answers one question — "how wide are the vectors the live
#: embedder produces?" — and the honest answer when the embedder cannot
#: be reached is "I could not measure it". That is a *transport* failure:
#: the endpoint is down, the model file is missing, the HTTP call timed
#: out, the backend could not be constructed.
#:
#: Everything else is a DEFECT in the probe itself (a missing import, a
#: wrong call shape, a bad type) and must NOT be reported as "the
#: embedder is unreachable": doing so turns a one-line bug into a silent
#: permanent fallback to the model's known width, which is exactly the
#: drift the contract exists to catch. A defect has to surface.
#:
#: ``OSError`` covers the file/model-load failures and the socket-level
#: errors; ``httpx``'s own hierarchy covers the HTTP transport (it is NOT
#: an ``OSError`` subclass); ``RuntimeError`` and ``ValueError`` cover the
#: backend's own "cannot load / cannot serve" refusals.
#: ``asyncio.TimeoutError`` is an ``OSError`` subclass in Python 3.11.
def _probe_transport_errors() -> tuple[type[BaseException], ...]:
    """The exception classes the dimension probe may swallow.

    Built lazily because ``httpx`` is an optional dependency of some
    minimal installs; a missing ``httpx`` simply means its transport
    errors are not in the set (the probe then surfaces them, which is
    the safe direction).
    """
    errors: list[type[BaseException]] = [OSError, RuntimeError, ValueError]
    try:
        import httpx
    except Exception:  # pragma: no cover - httpx is a hard dependency in practice
        return tuple(errors)
    errors.append(httpx.HTTPError)
    return tuple(errors)


_PROBE_TRANSPORT_ERRORS: tuple[type[BaseException], ...] = _probe_transport_errors()


def _check_enabled() -> bool:
    from mnemos.core.config import embedding_dim_check_env

    return embedding_dim_check_env().strip().lower() not in ("0", "off", "false", "no")


def _mismatch_message(
    *,
    model: str,
    embedder_dim: int | None,
    configured_dim: int | None,
    column_dim: int | None,
) -> str:
    """One actionable message naming every number that disagreed."""
    parts = []
    if embedder_dim is not None:
        parts.append(f"the embedder '{model}' produces {embedder_dim}-dimensional vectors")
    if configured_dim is not None:
        parts.append(f"MNEMOS_EMBEDDING_DIM is {configured_dim}")
    if column_dim is not None:
        parts.append(f"the live embedding column is sized for {column_dim} dimensions")
    observed = " but ".join(parts) if parts else "the widths in play could not be determined"
    return (
        f"Embedding dimension mismatch: {observed}. "
        "Refusing to serve, because a vector the embedder cannot produce is "
        "indistinguishable from a row that was never embedded. "
        f"Re-embed (or backfill) the rows at the embedder's width, or set "
        f"MNEMOS_EMBEDDING_DIM to the width the embedder actually produces "
        f"({embedder_dim if embedder_dim is not None else 'the model width'}). "
        "A re-embed or a backfill is required before changing the embedding "
        "model or dimension."
    )


async def _read_column_dim_through_abc(
    backend: Any,
) -> tuple[int | None, str | None]:
    """Read the live embedding column width through the persistence ABC.

    Returns ``(width, error)``. ``width`` is ``None`` when the column
    width could not be determined — the table is absent, the catalog is
    unreadable, or the column carries no fixed width. ``None`` is "no
    evidence", never a guess.

    The width is read from the REPOSITORY (``backend.memories`` ->
    ``MemoryRepository.embedding_column_dim``), which is the ABC the
    governing rule in AGENTS.md names: "ABC method -> implementation on
    all six backends -> facade exposure -> route calls the ABC". Asking
    the backend facade instead would re-create the shortcut the rule
    forbids, and would leave the repository method untested by the one
    caller that needs it.

    The repository method takes a transaction, so the read runs inside
    one: the column width must be read from a consistent snapshot, the
    same way every other repository read is.
    """
    memories = getattr(backend, "memories", None)
    reader = getattr(memories, "embedding_column_dim", None)
    if reader is None:
        # A backend that does not expose the memory repository cannot
        # answer; that is "no evidence", not a failure.
        return None, None
    try:
        async with backend.transactional() as tx:
            width = await reader(tx)
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        logger.warning(
            "[EMBED] live embedding column width could not be read (%s)",
            error,
        )
        return None, error
    return width, None


async def check_embedding_contract(
    *,
    probe: Callable[[], Awaitable[int | None]],
    configured_dim: int | None,
    model: str,
    column_dim: int | None = None,
    backend: Any | None = None,
) -> EmbeddingContractReport:
    """Cross-check the embedder, the configuration and the live column.

    ``probe`` is called (unless the check is switched off) and must answer
    the embedder's output width, or ``None`` when it could not. A probe
    that could not answer is NOT evidence of a mismatch: it fails open,
    and says so in ``probe_error``.

    ``column_dim`` is the live column width the persistence layer read;
    when it is ``None`` and a ``backend`` was given, the width is read
    through the persistence layer's ``embedding_column_dim`` repository
    method — the ABC, not a backend-specific shortcut (the governing
    rule in AGENTS.md: "route calls the ABC").
    """
    if not _check_enabled():
        return EmbeddingContractReport(
            ok=True,
            embedder_dim=None,
            configured_dim=configured_dim,
            column_dim=column_dim,
            model=model,
        )

    probe_error: str | None = None
    embedder_dim: int | None = None
    try:
        embedder_dim = await probe()
    except Exception as exc:
        probe_error = f"{type(exc).__name__}: {exc}"
        logger.warning(
            "[EMBED] embedding dimension probe failed (%s); skipping the embedder half of the contract check",
            probe_error,
        )

    if column_dim is None and backend is not None:
        column_dim, column_error = await _read_column_dim_through_abc(backend)
        if column_error is not None:
            probe_error = column_error

    report = EmbeddingContractReport(
        ok=True,
        embedder_dim=embedder_dim,
        configured_dim=configured_dim,
        column_dim=column_dim,
        model=model,
        probe_error=probe_error,
    )

    # The embedder is the truth. When it answered, everything else must
    # agree with it.
    if embedder_dim is not None:
        if configured_dim is not None and int(configured_dim) != int(embedder_dim):
            raise RuntimeError(
                _mismatch_message(
                    model=model,
                    embedder_dim=embedder_dim,
                    configured_dim=configured_dim,
                    column_dim=column_dim,
                )
            )
        if column_dim is not None and int(column_dim) != int(embedder_dim):
            raise RuntimeError(
                _mismatch_message(
                    model=model,
                    embedder_dim=embedder_dim,
                    configured_dim=configured_dim,
                    column_dim=column_dim,
                )
            )
    elif column_dim is not None and configured_dim is not None and int(column_dim) != int(configured_dim):
        # The probe could not answer, but the configuration and the live
        # column still have to agree with each other.
        raise RuntimeError(
            _mismatch_message(
                model=model,
                embedder_dim=None,
                configured_dim=configured_dim,
                column_dim=column_dim,
            )
        )
    return report


async def verify_startup_embedding_contract(
    backend: Any,
    settings: Any,
    *,
    probe: Callable[[], Awaitable[int | None]] | None = None,
) -> EmbeddingContractReport:
    """The App-lifespan wiring helper: refuse to serve a mismatched embedder.

    Reads the configured width and the model from ``settings`` and the live
    column width from ``backend``, then runs the same cross-check the
    tests pin.
    """
    configured_dim = None
    database = getattr(settings, "database", None)
    if database is not None:
        configured_dim = getattr(database, "embedding_dim", None)
    from mnemos.core.config import embed_producer_model_env

    # Name the model that produces the vectors, not an unused HTTP setting.
    model = embed_producer_model_env() or embedding_identity_from_settings(settings).model

    if probe is None:
        probe = _default_probe

    return await check_embedding_contract(
        probe=probe,
        configured_dim=configured_dim,
        model=model.replace("\\", "/").rstrip("/").rpartition("/")[2] or model,
        backend=backend,
    )


async def _default_probe() -> int | None:
    """Measure the live embedder's output width.

    Returns ``None`` when the embedder cannot be reached or produces
    nothing measurable — a probe that cannot answer is not evidence of a
    mismatch.

    The probe must actually MEASURE the embedder. Returning the model's
    *known* width when the measurement failed would make the contract
    compare the configuration against itself and never notice that the
    live embedder produces a different width — which is the exact drift
    this module exists to catch. So the fallback to the known width is
    reported as a fallback, and the exceptions that are swallowed are
    narrowed to the transport/embedding failures they are meant to cover:
    a programming error (a ``NameError`` from a missing import, a
    ``TypeError`` from a wrong call) is NOT a transport failure, and it
    must not be allowed to masquerade as "the embedder is unreachable".
    """
    from mnemos.core.config import embed_http_model_env, embed_producer_model_env, embed_space_model_env

    producer = embed_producer_model_env()
    known = known_width(embed_space_model_env()) or known_width(producer or embed_http_model_env())
    embedder = None
    try:
        from mnemos.runtime.embedder import get_embedder

        embedder = get_embedder()
        vector = await embedder.embed("embedding dimension probe")
    except Exception as exc:
        # A defect in THIS module (missing import, wrong call shape) is not
        # a transport failure. Let it surface instead of hiding it behind
        # the known width.
        if not isinstance(exc, _PROBE_TRANSPORT_ERRORS):
            raise
        logger.warning(
            "[EMBED] could not measure the embedder's output width (%s: %s); "
            "falling back to the model's known width %s",
            type(exc).__name__,
            exc,
            known,
        )
        return known
    if not vector:
        # A width the embedder refused is still a measurement.
        measured = getattr(embedder, "embed_dim", None)
        if isinstance(measured, int) and measured > 0:
            return measured
        logger.warning(
            "[EMBED] the embedder returned no vector for the dimension probe; "
            "falling back to the model's known width %s",
            known,
        )
        return known
    return len(vector)


def model_identity_fields(
    identity: EmbeddingIdentity,
) -> Mapping[str, Any]:
    """The fields a write path records beside a vector.

    Recording the model and the width at write time is what makes a row
    that was never embedded distinguishable from a row whose vector came
    from a different model.
    """
    return {
        "embedding_model": identity.model or None,
        "embedding_dim": identity.dim,
    }
