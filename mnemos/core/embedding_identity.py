"""Which model produced a stored embedding vector.

A memory's vector can come from several places: the configured HTTP
endpoint, its fallback endpoint, an in-process model, a backfill script,
a bundle import or a federation peer. The configured model name therefore
does not say which model produced a given stored vector. This module
defines the record written next to a vector when the producing model is
known, and the check that ties the record to that exact vector.

The record
----------

``model``
    The name of the model that produced the vector, as the embedder knows
    it (the model name sent to an HTTP endpoint, or the file name of a
    local model).
``model_version``
    The model's version when the embedder can read one; otherwise absent.
``dimension``
    The vector's length.
``vector_space``
    The model name reduced to the space its vectors belong to
    (:func:`vector_space`). Search compares a query only with rows of the
    query's own space.
``attribution``
    How the model name is known: ``recorded`` by the embedder, ``stated``
    by the peer or bundle that supplied the vector, or ``declared`` by the
    operator for a vector stored before records existed.
``normalized``
    Whether the vector had unit L2 length when it was written. Measured
    from the vector, not assumed from the model.
``check``
    A short fingerprint of the vector (its length and a few of its
    components). A reader accepts the record only while the fingerprint
    still matches the stored vector, so a vector replaced by a path that
    does not write a record (an older node, a direct SQL script, a peer
    copy) is never described by the record of the vector before it.

Rows written before this record existed have none. Nothing here derives a
model name for them.
"""

from __future__ import annotations

import hashlib
import logging
import math
import re
import struct
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from numbers import Real
from typing import Any

logger = logging.getLogger(__name__)

MODEL_MAX_LENGTH = 255
MODEL_VERSION_MAX_LENGTH = 128
CHECK_MAX_LENGTH = 255

#: How a record's model name is known.
#: ``recorded``: named by the embedder that produced the vector.
#: ``stated``: named by the peer or the bundle the vector came from.
#: ``declared``: named by the operator for a vector stored without a record.
ATTRIBUTION_RECORDED = "recorded"
ATTRIBUTION_STATED = "stated"
ATTRIBUTION_DECLARED = "declared"
ATTRIBUTIONS = (ATTRIBUTION_RECORDED, ATTRIBUTION_STATED, ATTRIBUTION_DECLARED)

#: How far from 1.0 the L2 length may be for a vector to count as normalized.
#: Wide enough for 32-bit storage and the seven decimals some engines keep.
_UNIT_NORM_TOLERANCE = 1e-3
#: Components sampled into the fingerprint.
_CHECK_SAMPLES = 8
#: Largest difference a stored and re-read component may show. Engines keep
#: at least seven decimals of a 32-bit float.
_CHECK_TOLERANCE = 2e-5
#: The same for large components, relative to their size (32-bit floats keep
#: about seven significant digits).
_CHECK_RELATIVE_TOLERANCE = 1e-6


class VectorRefused(RuntimeError):
    """A vector must not be stored; the transaction that wrote it is to be rolled back."""


#: Output width per KNOWN embedding model, keyed by the canonical model
#: family. The fleet writes ``bge-m3`` four different ways
#: (``bge-m3``, ``BAAI/bge-m3``, ``/models/bge-m3.gguf``,
#: ``bge-m3-Q8_0.gguf``) and pins a tag (``bge-m3:latest``); all of them
#: name the same 1024-dimensional model, so the lookup normalizes the
#: spelling rather than requiring one canonical string at every call site.
#:
#: An UNKNOWN model returns ``None`` — never a guess. A wrong guess would
#: size a vector column for a model that cannot produce it, which is the
#: exact failure this contract exists to prevent.
KNOWN_MODEL_WIDTHS: dict[str, int] = {
    "bge-m3": 1024,
    "bge-large-en-v1.5": 1024,
    "bge-large-zh-v1.5": 1024,
    "nomic-embed-text": 768,
    "nomic-embed-text-v1": 768,
    "nomic-embed-text-v1.5": 768,
    "bge-base-en-v1.5": 768,
    "bge-base-zh-v1.5": 768,
    "bge-small-en-v1.5": 384,
    "bge-small-zh-v1.5": 512,
    "e5-base-v2": 768,
    "e5-small-v2": 384,
    "all-minilm-l6-v2": 384,
    "all-mpnet-base-v2": 768,
    "text-embedding-3-small": 1536,
    "text-embedding-3-large": 3072,
    "gte-large": 1024,
    "gte-base": 768,
    "gte-small": 384,
    "mxbai-embed-large": 1024,
}

#: Model names that carry a dimension in their spelling (``...-768``).
#:
#: The width group must NOT start with a zero. A leading zero marks a
#: VERSION, not a width: OpenAI's ``text-embedding-ada-002`` ends in
#: ``-002``, and reading that as a dimension made the contract resolve a
#: 1536-dimensional model to 2 dimensions — a column sized for two
#: dimensions, which every write then fails against. No real embedding
#: width has a leading zero (the fleet's are 384/512/768/1024/1536/3072),
#: so requiring a non-zero first digit separates a width from a version
#: without a table of exceptions.
_DIM_IN_NAME_RE = re.compile(r"^(?P<stem>.+?)(?<!-version)(?<!_version)(?P<sep>[-_])(?P<dim>[1-9]\d{2,3})$")

#: Quantization/precision suffixes the fleet writes after a model name.
_QUANT_SUFFIXES = (
    "-q8_0",
    "-q5_0",
    "-q4_0",
    "-q4_k_m",
    "-f16",
    "-f32",
    "-iq2_xxs",
    "-iq3_xxs",
    "-iq4_xs",
    "-iq4_nl",
    "-q3_k_l",
    "-q2_k",
)


def normalize_model_name(model: str | None) -> str:
    """Reduce a model reference to the bare family name.

    Strips a registry/org prefix (``BAAI/bge-m3`` -> ``bge-m3``), a path
    (``/models/bge-m3.gguf`` -> ``bge-m3``), a file extension, a
    quantization suffix (``bge-m3-Q8_0`` -> ``bge-m3``), a container tag
    (``bge-m3:latest`` -> ``bge-m3``) and a trailing ``-768``-style width
    (``bge-base-en-v1.5-768`` -> ``bge-base-en-v1.5``).
    """
    if not model:
        return ""
    name = str(model).strip().lower()
    if not name:
        return ""
    # A path or a bare filename: keep the last component.
    name = name.replace("\\", "/").rsplit("/", 1)[-1]
    # A container tag is not part of the model identity.
    name = name.split(":", 1)[0]
    # A file extension is not part of it either.
    for suffix in (".gguf", ".onnx", ".safetensors", ".bin", ".pt"):
        if name.endswith(suffix):
            name = name[: -len(suffix)]
            break
    # An org/registry prefix.
    name = name.rsplit("/", 1)[-1]
    # A quantization/precision suffix (longest first, so ``-q4_k_m`` wins
    # over ``-q4_0``-style prefixes).
    for suffix in sorted(_QUANT_SUFFIXES, key=len, reverse=True):
        if name.endswith(suffix):
            name = name[: -len(suffix)]
            break
    # A width baked into the name (``bge-base-en-v1.5-768``) is redundant
    # once the family is known, but only strip it when what remains is
    # itself a known model — otherwise the width is the only information
    # the name carries and dropping it would lose the answer.
    match = _DIM_IN_NAME_RE.match(name)
    # Keep the spelling of existing spaces that use an underscore.
    if match and match["sep"] == "-" and match["stem"] in KNOWN_MODEL_WIDTHS:
        name = match["stem"]
    return name


#: A precision suffix joined with a dot (``nomic-embed-text-v1.5.Q8_0``).
_DOTTED_QUANT_RE = re.compile(r"\.(?:i?q\d+_[a-z0-9_]+|q\d+|f16|f32|fp16|bf16)$")

#: A tag that only names a build or a precision, never another model.
_NEUTRAL_TAG_RE = re.compile(r"^(?:latest|i?q\d+(?:_[a-z0-9_]+)?|f16|f32|fp16|fp32|bf16)$")

_FILE_SUFFIXES = (".gguf", ".onnx", ".safetensors", ".bin", ".pt")

#: Who publishes each known model. Another publisher's model of the same name
#: may be a different (for example a fine-tuned) model and keeps its prefix.
_PUBLISHERS = {
    "bge-": "baai",
    "nomic-": "nomic-ai",
    "e5-": "intfloat",
    "all-": "sentence-transformers",
    "text-embedding-3-": "openai",
    "gte-": "thenlper",
    "mxbai-": "mixedbread-ai",
}

#: Names that leave the version out, and the versions a server may mean by them.
_UNVERSIONED_ALIASES = {
    "nomic-embed-text": frozenset({"nomic-embed-text-v1", "nomic-embed-text-v1.5"}),
}


#: Hubs whose names are the publishers' own; naming the hub adds nothing.
_PUBLIC_HUBS = frozenset({"hf.co", "huggingface.co", "docker.io", "registry.ollama.ai"})


def is_local_path(reference: str) -> bool:
    """Whether a model reference is a file or directory of this host, not a published name.

    A relative path counts only when it says so (``./models/x``): written
    without the prefix it cannot be told from ``publisher/model``.
    """
    text = reference.strip().replace("\\", "/")
    if text.startswith(("/", "./", "../", "~")) or re.match(r"^[A-Za-z]:/", text):
        return True
    return "/" not in text and text.lower().endswith((*_FILE_SUFFIXES, ".cix"))


def _split_reference(model: str) -> tuple[str, str, str, str]:
    """``(namespace, name, tag, revision)`` of a model reference, lower case.

    A local path has no namespace: its directory says where the file is, not
    which model it is. A published name keeps all of its namespace.
    """
    local = is_local_path(model)
    text = re.sub(r"^https?://", "", model.strip().lower().replace("\\", "/")).rstrip("/")
    head, _, last = text.rpartition("/")
    name, _, revision = last.partition("@")
    name, _, tag = name.partition(":")
    if local:
        return "", name, tag, revision
    first, _, rest = head.partition("/")
    return (rest if first in _PUBLIC_HUBS else head), name, tag, revision


def _bare_name(name: str) -> str:
    """``name`` without its precision, file extension and redundant width."""
    name = normalize_model_name(name)
    return normalize_model_name(_DOTTED_QUANT_RE.sub("", name)) or name


def content_revision(content: Any) -> str:
    """The revision of a row that holds ``content``, as the ``content_hash`` column states it."""
    text = ("" if content is None else str(content)).replace("\r\n", "\n").replace("\r", "\n")
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class _Reference:
    """What a model name states: who publishes it, its family, its tag and its revision."""

    namespace: str
    base: str
    tag: str
    revision: str

    @property
    def publisher(self) -> str | None:
        return next((owner for prefix, owner in _PUBLISHERS.items() if self.base.startswith(prefix)), None)

    @property
    def canonical(self) -> bool:
        """Whether this is a known model as its own publisher names it."""
        return self.base in KNOWN_MODEL_WIDTHS and not self.tag and self.namespace in {"", "library", self.publisher}

    @property
    def explicit_namespace(self) -> str:
        """The publisher the name states, empty when it states none."""
        return "" if self.namespace == "library" else self.namespace


def _reference(model: Any, model_version: Any = None) -> _Reference | None:
    if not isinstance(model, str) or not model.strip():
        return None
    namespace, name, tag, revision = _split_reference(model)
    base = _bare_name(name)
    if not base:
        return None
    if not tag or _NEUTRAL_TAG_RE.match(tag):
        tag = ""
    elif f"{base}-{tag}" in KNOWN_MODEL_WIDTHS:
        base, tag = f"{base}-{tag}", ""
    stated = model_version.strip().lower() if isinstance(model_version, str) else ""
    stated = re.sub(r"^v(?=\d)", "", stated)
    if stated and base.endswith(f"-v{stated}"):  # the name states it already
        stated = ""
    # A combined revision (``a@v2``) reads the same however it was assembled.
    revision = "@".join(re.sub(r"^v(?=\d)", "", part) for part in revision.split("@"))
    if revision and stated and stated != revision and not revision.endswith(f"@{stated}"):
        # A revision in the name and a separately stated version both tell
        # models apart; neither replaces the other.
        revision = f"{revision}@{stated}"
    else:
        revision = revision or stated
    if revision and not tag and f"{base}-v{revision}" in _UNVERSIONED_ALIASES.get(base, ()):
        base, revision = f"{base}-v{revision}", ""
    if revision and base.endswith(f"-v{revision}"):  # the name states it already
        revision = ""
    return _Reference(namespace, base, tag, revision)


def vector_space(model: Any, model_version: Any = None) -> str | None:
    """The vector space a model's vectors belong to, or ``None`` for no name.

    Two vectors may be compared only when this value is the same for both.
    The established spellings of a known model are one space
    (``BAAI/bge-m3``, ``bge-m3-Q8_0.gguf``, ``bge-m3:latest`` and
    ``bge-m3``); a version is not a spelling (``nomic-embed-text-v1.5`` is
    not ``nomic-embed-text-v1``). A revision in the name and a separately
    stated version are both kept (``name@revision@version``). Everything else stays apart: another
    publisher's or registry's prefix, a version tag, a file format, and a
    stated revision (``name@revision``), of a known model too. A wrong
    "different" costs a re-embed, a wrong "same" mixes two models.
    """
    ref = _reference(model, model_version)
    if ref is None:
        return None
    space = ref.base if ref.canonical or not ref.namespace else f"{ref.namespace}/{ref.base}"
    if ref.tag:
        space = f"{space}:{ref.tag}"
    if ref.revision:
        space = f"{space}@{ref.revision}"
    if len(space) > MODEL_MAX_LENGTH:  # the stored column's length
        space = f"{space[:180]}#{hashlib.sha256(space.encode()).hexdigest()}"
    return space


#: Known models whose servers may return a shortened vector.
_SHORTENABLE_MODELS = frozenset(
    {
        "text-embedding-3-small",
        "text-embedding-3-large",
        "nomic-embed-text",
        "nomic-embed-text-v1.5",
        "mxbai-embed-large",
    }
)


#: Compiled model files whose width their file name does not state in a readable form.
_COMPILED_WIDTHS = {"bge-small-zh-v1.5_256.cix": 512}


def known_width(model: Any) -> int | None:
    """The output width of a model this module knows, whoever publishes it, or ``None``."""
    ref = _reference(model)
    if ref is None:
        return None
    return _reference_width(ref)


def _reference_width(ref: _Reference) -> int | None:
    if ref.base in _COMPILED_WIDTHS:
        return _COMPILED_WIDTHS[ref.base]
    if ref.base in KNOWN_MODEL_WIDTHS:
        return KNOWN_MODEL_WIDTHS[ref.base]
    match = _DIM_IN_NAME_RE.match(ref.base)
    return int(match.group("dim")) if match else None


def width_only_from_name(model: Any) -> bool:
    """Whether a width is all this module knows of a model: a number in its name, not the model."""
    ref = _reference(model)
    return (
        ref is not None
        and ref.base not in _COMPILED_WIDTHS
        and ref.base not in KNOWN_MODEL_WIDTHS
        and _DIM_IN_NAME_RE.match(ref.base) is not None
    )


def can_have_width(model: Any, width: int) -> bool:
    """Whether vectors of ``model`` can be ``width`` long; an unknown model can."""
    ref = _reference(model)
    if ref is None:
        return True
    known = _reference_width(ref)
    if known is None or known == width:
        return True
    return 0 < width < known and ref.base in _SHORTENABLE_MODELS


def same_space(left: Any, right: Any) -> bool:
    """Whether two model names are both known and share one vector space."""
    space = vector_space(left)
    return space is not None and space == vector_space(right)


def space_satisfies(space: str | None, wanted: str | None) -> bool:
    """Whether ``space`` is ``wanted``, or completes what ``wanted`` leaves out.

    ``wanted`` may leave out the version of any model, and the publisher of a
    model this module does not know.
    """
    if space is None or wanted is None:
        return False
    if space == wanted:
        return True
    if "@" in wanted:
        return False
    actual, pin = _reference(space), _reference(wanted)
    if actual is None or pin is None or actual.tag != pin.tag:
        return False
    if pin.explicit_namespace:
        if actual.explicit_namespace != pin.explicit_namespace:
            return False
    elif pin.base in KNOWN_MODEL_WIDTHS and actual.explicit_namespace not in ("", pin.publisher):
        return False
    return actual.base == pin.base or _versioned_form(actual.base, pin.base)


# Compare version spellings without rewriting previously stored space names.
# A bare three- or four-digit suffix can be a width on either separator.
_NAME_VERSION_RE = re.compile(r"^(?P<stem>.+?)(?:[-_.]v|[-_]version[-_.]?|[-_])(?P<version>\d+(?:[-_.]\d+)*)$")


def _without_width(base: str) -> str:
    """The part of a model name that can state a version, for comparisons only."""
    width = _DIM_IN_NAME_RE.match(base)
    return width["stem"] if width else base


def _versioned_form(base: str, unversioned: str) -> bool:
    """Whether ``base`` is ``unversioned`` with a version added to its name."""
    versioned = _NAME_VERSION_RE.match(_without_width(base))
    width = _DIM_IN_NAME_RE.match(unversioned)
    unversioned = _without_width(unversioned)
    if versioned is None or (width and versioned["version"] == width["dim"]):
        # ``name-v768`` beside ``name-768`` repeats the width; it is not a version.
        return False
    return versioned["stem"] == unversioned and not _NAME_VERSION_RE.match(unversioned)


def endpoint_needs_answer(model: Any) -> bool:
    """Only an exact revision fixes the full space before an endpoint answers.

    A known model or a version in the base name can still gain a tag,
    publisher or revision. An explicit @revision binds the whole name.
    """
    ref = _reference(model)
    return ref is None or not ref.revision


def _alias_covers(alias: str, base: str) -> bool:
    return base in _UNVERSIONED_ALIASES.get(alias, ())


def may_share_space(left: Any, right: Any) -> bool:
    """Whether two names can mean one space: the same, or one of them leaves out the version."""
    a, b = _reference(left), _reference(right)
    if a is None or b is None:
        return False
    if vector_space(left) == vector_space(right):
        return True
    if (a.revision and b.revision and a.revision != b.revision) or (a.tag and b.tag and a.tag != b.tag):
        return False
    # A missing tag can be supplied by the recorded answer. ProducerCheck
    # then requires the exact recorded space on every response.
    if a.base == b.base:
        if a.namespace == b.namespace or (
            a.base in KNOWN_MODEL_WIDTHS
            and a.explicit_namespace in ("", a.publisher)
            and b.explicit_namespace in ("", b.publisher)
        ):
            return True
        # A model this module does not know, named once without its publisher.
        return a.base not in KNOWN_MODEL_WIDTHS and not (a.explicit_namespace and b.explicit_namespace)
    if _versioned_form(a.base, b.base) or _versioned_form(b.base, a.base):
        return not (a.explicit_namespace and b.explicit_namespace and a.namespace != b.namespace)
    return a.canonical and b.canonical and (_alias_covers(a.base, b.base) or _alias_covers(b.base, a.base))


# Published conversions used by the built-in models.
_GGUF_CONVERSIONS = {
    ("gpustack", "bge-m3"): "baai",
    ("nomic-ai", "nomic-embed-text-v1.5"): "nomic-ai",
}


def _without_packaging(ref: _Reference, configured: _Reference) -> _Reference:
    """Use the original publisher for established conversions of the configured model."""
    if not ref.base.endswith("-gguf"):
        return ref
    base = _bare_name(ref.base.removesuffix("-gguf"))
    publisher = _GGUF_CONVERSIONS.get((ref.namespace, base))
    namespace = ref.namespace
    if (
        publisher
        and (configured.base == base or _alias_covers(configured.base, base))
        and configured.explicit_namespace in ("", publisher)
    ):
        namespace = publisher
    return _Reference(namespace, base, ref.tag, ref.revision)


def _contradict(a: _Reference, b: _Reference, configured: _Reference) -> bool:
    """Whether two names state different things about one of publisher, family, tag or revision."""
    a, b = _without_packaging(a, configured), _without_packaging(b, configured)
    if (a.tag and b.tag and a.tag != b.tag) or (a.revision and b.revision and a.revision != b.revision):
        return True
    if a.explicit_namespace and b.explicit_namespace and a.explicit_namespace != b.explicit_namespace:
        return True
    first, second = _without_width(a.base), _without_width(b.base)
    if first != second and not (_alias_covers(first, second) or _alias_covers(second, first)):
        if first in KNOWN_MODEL_WIDTHS and second in KNOWN_MODEL_WIDTHS:
            return True
        left, right = _NAME_VERSION_RE.match(first), _NAME_VERSION_RE.match(second)
        if left and right and left["stem"] == right["stem"]:
            return left["version"] != right["version"]
    return False


def _joined_base(stated: str, own: str) -> str | None:
    """The more specific base of two compatible names, in the configured spelling when equivalent."""
    first, second = _without_width(stated), _without_width(own)
    if first == second or _alias_covers(first, second) or _versioned_form(own, stated):
        return own
    if _alias_covers(second, first) or _versioned_form(stated, own):
        return stated
    left, right = _NAME_VERSION_RE.match(first), _NAME_VERSION_RE.match(second)
    if left and right and left["stem"] == right["stem"] and left["version"] == right["version"]:
        return own
    return None


def names_other_space(answered: Any, configured: Any) -> bool:
    """Whether a server's stated model is certainly not the configured one.

    An unknown plain alias can stand for the configured name. A known
    model must match that name or complete it. Publishers, version tags
    and revisions must agree wherever both names state them.
    """
    stated, own = _reference(answered), _reference(configured)
    if stated is None or own is None or vector_space(answered) == vector_space(configured):
        return False
    if _contradict(stated, own, own):
        return True
    stated = _without_packaging(stated, own)
    if _joined_base(stated.base, own.base) is None:
        # Only an unknown, unqualified serving alias adds no identity.
        base = _without_width(stated.base)
        return bool(
            base in KNOWN_MODEL_WIDTHS
            or stated.explicit_namespace
            or stated.tag
            or stated.revision
            or _NAME_VERSION_RE.match(base)
        )
    if own.base in KNOWN_MODEL_WIDTHS and not own.explicit_namespace:
        return stated.explicit_namespace not in ("", own.publisher)
    return False


def names_no_version(model: Any) -> bool:
    """Whether a name covers several versions of a known model, so it identifies none of them."""
    ref = _reference(model)
    return ref is not None and not ref.revision and len(_UNVERSIONED_ALIASES.get(ref.base, ())) > 0


def full_model_name(model: str, model_version: str | None = None) -> str:
    """One name for a model and its version, with the same vector space (``name@version``)."""
    if vector_space(model, model_version) == vector_space(model):
        return model
    version = re.sub(r"^[vV](?=\d)", "", str(model_version).strip())
    return f"{model}@{version}"


def more_specific_name(answered: Any, configured: str) -> str:
    """The configured model name, completed with the version a server states for it.

    ``answered`` must not contradict ``configured`` (:func:`names_other_space`).
    """
    stated, own = _reference(answered), _reference(configured)
    if stated is None or own is None:
        return configured
    stated = _without_packaging(stated, own)
    prefix = "" if own.canonical or not own.namespace else f"{own.namespace}/"
    name = _joined_base(stated.base, own.base)
    if name is None:
        return configured
    published = ""
    if not own.explicit_namespace and own.base not in KNOWN_MODEL_WIDTHS:
        published = stated.explicit_namespace
    if published:
        prefix = f"{published}/"
    tag, revision = own.tag or stated.tag, own.revision or stated.revision
    if not published and (name, tag, revision) == (own.base, own.tag, own.revision):
        return configured
    return f"{prefix}{name}" + (f":{tag}" if tag else "") + (f"@{revision}" if revision else "")


def producer_can_serve(configured: str | None, space: str | None, *, exact: bool = True) -> bool:
    """Whether completing the configured name can yield the required space.

    An answer may supply details, but it always retains the configured tag,
    publisher and version. Apply the same merge when reopening a store.
    Only a configuration pin can still leave details open.
    """
    if not configured or not space or not may_share_space(configured, space):
        return False
    completed = vector_space(more_specific_name(space, configured))
    wanted = vector_space(space)
    return completed == wanted if exact else space_satisfies(completed, wanted)


def local_producer_can_serve(
    configured: str | None, space: str | None, *, gguf: bool = False, exact: bool = True
) -> bool:
    """Check a local name, allowing GGUF metadata to supply only a file version."""
    actual, wanted = vector_space(configured), vector_space(space)
    if actual is None or wanted is None:
        return False
    if actual == wanted or (not exact and space_satisfies(actual, wanted)):
        return True
    if not gguf:
        return False
    base, target = _reference(configured), _reference(space)
    if base is None or target is None:
        return False
    version = target.revision
    if not version and _alias_covers(base.base, target.base):
        version = target.base.removeprefix(f"{base.base}-v")
    return bool(version) and vector_space(configured, version) == wanted


@dataclass(frozen=True)
class VectorIdentity:
    """The model that produced a vector, as known when it was produced."""

    model: str
    model_version: str | None = None


class ProducerCheck:
    """Holds every endpoint that serves one configured model to one identity and one width.

    A server states its model with each answer. An answer that contradicts
    the configured name, an earlier answer or the space of the store is
    refused, whichever endpoint gave it, and nothing is remembered from it.
    When the configured name leaves the version out, the first version stated
    is the one all later answers must state.
    """

    def __init__(
        self,
        configured: str,
        store_space: str | None = None,
        width: int | None = None,
        pinned_space: str | None = None,
    ) -> None:
        #: The width of every vector; without a stated one the first accepted vector sets it.
        self.width = width or (known_width(configured) if width_only_from_name(configured) else None)
        self._configured = configured
        #: The space the store's vectors are recorded in: answers must name exactly it.
        self._store_space = store_space
        #: The space the operator configured; it may leave out the version.
        self._pinned_space = pinned_space
        self._answers: dict[str, _Reference] = {}
        self._settled: VectorIdentity | None = None

    def claim(self, space: str) -> None:
        """Hold later answers to the space the store's vectors are claimed by."""
        if self._settled is not None and vector_space(self._settled.model) != space:
            # A query may have received an answer before another worker
            # committed the store's first vector. Require that committed
            # space on the next answer from every endpoint.
            self._settled = None
            self._answers.clear()
        self._store_space = space

    @property
    def configured(self) -> str:
        return self._configured

    @property
    def settled(self) -> bool:
        return self._settled is not None

    @property
    def identity(self) -> VectorIdentity:
        return self._settled or VectorIdentity(self._configured)

    def check(self, answered: Any) -> VectorIdentity:
        """The identity of an answer, or ``ValueError`` when it is another model's."""
        stated = _reference(answered)
        if answered is not None and stated is None:
            raise ValueError("the endpoint returned an invalid model name")
        if self.width and width_only_from_name(answered) and known_width(answered) != self.width:
            raise ValueError(f"the endpoint model states {known_width(answered)} dimensions, expected {self.width}")
        configured_ref = _reference(self._configured)
        if names_other_space(answered, self._configured) or (
            stated is not None
            and configured_ref is not None
            and any(_contradict(stated, earlier, configured_ref) for earlier in self._answers.values())
        ):
            raise ValueError(
                f"the endpoint answers with model {vector_space(answered)} but "
                f"{vector_space(self.identity.model)} is in use"
            )
        name = more_specific_name(answered, self._configured)
        if self.width is not None:
            self.check_width(answered, name, self.width)
        space = vector_space(name)
        configured = vector_space(self._configured)
        if not producer_can_serve(self._configured, space) or (
            self._pinned_space is None and "@" in str(configured) and space != configured
        ):
            raise ValueError(f"the endpoint's model {space} cannot be reopened under {configured}")
        if (self._store_space is not None and space != self._store_space) or (
            self._pinned_space is not None and not space_satisfies(space, self._pinned_space)
        ):
            raise ValueError(
                f"the endpoint's model is {space} but the vectors of this store are of "
                f"{self._store_space or self._pinned_space}; configure that model, or move the store with "
                "`mnemos db reembed`"
            )
        if self._settled is not None and vector_space(name) != vector_space(self._settled.model):
            raise ValueError(
                f"the endpoint does not state that it serves {vector_space(self._settled.model)}; "
                "set MNEMOS_EMBED_HTTP_MODEL to the full name of the model"
            )
        return VectorIdentity(name)

    @staticmethod
    def check_width(answered: Any, name: str, width: int) -> None:
        """Check both the endpoint spelling and the identity completed from it."""
        for model in (answered, name):
            if not can_have_width(model, width):
                raise ValueError(f"the endpoint model {vector_space(model)} does not support {width} dimensions")

    def settle(self, answered: Any, identity: VectorIdentity, width: int) -> None:
        """Hold later answers to this one; call it once the whole answer is accepted."""
        self.width = self.width or width
        self._settled = self._settled or identity
        stated = _reference(answered)
        if stated is not None and len(self._answers) < 32:
            self._answers.setdefault(str(vector_space(answered)), stated)


class EmbeddedVector(list):
    """A vector that remembers which model produced it.

    A plain ``list`` of floats to every existing caller. ``identity`` is
    ``None`` when the producer is not known.
    """

    identity: VectorIdentity | None = None

    def __init__(self, values: Any = (), identity: VectorIdentity | None = None) -> None:
        super().__init__(values)
        self.identity = identity


def tag_vector(vector: Any, identity: VectorIdentity | None) -> Any:
    """Return ``vector`` carrying ``identity``; empty or untagged input is returned as is."""
    if identity is None or not vector or not isinstance(vector, (list, tuple)):
        return vector
    return EmbeddedVector(vector, identity)


def vector_identity(vector: Any) -> VectorIdentity | None:
    """The identity a vector carries, or ``None``."""
    identity = getattr(vector, "identity", None)
    return identity if isinstance(identity, VectorIdentity) else None


def _clean(value: Any, max_length: int) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or len(text) > max_length or any(ord(ch) < 32 or ord(ch) == 127 for ch in text):
        return None
    return text


def float32_text(value: float) -> str:
    """``value`` as stored in a 32-bit vector, in digits that read back as the same number.

    A vector written with fewer digits is not the vector the audit entry of
    its memory was signed for.
    """
    try:
        return f"{struct.unpack('<f', struct.pack('<f', value))[0]:.9g}"
    except OverflowError as exc:
        raise ValueError(f"{value!r} does not fit a 32-bit vector") from exc


_FLOAT32_MAX = struct.unpack("<f", b"\xff\xff\x7f\x7f")[0]


def checked_vector(value: Any) -> list[float]:
    """``value`` as a list of floats, or ``ValueError`` when it is not a storable vector.

    A vector is a nonempty sequence of finite numbers that fit 32 bits. A
    vector that carries an identity keeps it.
    """
    if isinstance(value, (str, bytes, bytearray, Mapping)) or not isinstance(value, Iterable):
        raise ValueError("the embedding is not a list of numbers")
    numbers = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, Real):
            raise ValueError("the embedding holds a value that is not a number")
        number = float(item)
        if not abs(number) <= _FLOAT32_MAX:  # also refuses NaN
            raise ValueError("the embedding holds a value that is not finite in 32 bits")
        numbers.append(number)
    if not numbers:
        raise ValueError("the embedding is empty")
    return tag_vector(numbers, vector_identity(value))


def vector_is_normalized(vector: Sequence[float]) -> bool:
    """Whether ``vector`` has unit L2 length within storage precision."""
    norm = math.sqrt(math.fsum(float(value) * float(value) for value in vector))
    return abs(norm - 1.0) <= _UNIT_NORM_TOLERANCE


def _sample_indexes(length: int) -> list[int]:
    if length <= _CHECK_SAMPLES:
        return list(range(length))
    return [(length - 1) * step // (_CHECK_SAMPLES - 1) for step in range(_CHECK_SAMPLES)]


def vector_check(vector: Sequence[float]) -> str:
    """Fingerprint of ``vector``: its length and a few components."""
    values = [float(vector[index]) for index in _sample_indexes(len(vector))]
    return f"{len(vector)}:" + ",".join(f"{value:.6f}" for value in values)


def check_matches(check: Any, vector: Sequence[float]) -> bool:
    """Whether a stored fingerprint still describes ``vector``."""
    if not isinstance(check, str) or not vector:
        return False
    length, _, samples = check.partition(":")
    try:
        if int(length) != len(vector):
            return False
        stored = [float(item) for item in samples.split(",")]
        current = [float(vector[index]) for index in _sample_indexes(len(vector))]
    except (TypeError, ValueError):
        return False
    return len(stored) == len(current) and all(
        math.isfinite(a)
        and math.isfinite(b)
        and math.isclose(a, b, rel_tol=_CHECK_RELATIVE_TOLERANCE, abs_tol=_CHECK_TOLERANCE)
        for a, b in zip(stored, current)
    )


def identity_record(
    vector: Any,
    identity: VectorIdentity | None = None,
    *,
    attribution: str = ATTRIBUTION_RECORDED,
) -> dict[str, Any] | None:
    """The record to store next to ``vector``, or ``None`` when its producer is unknown.

    ``identity`` defaults to the one the vector carries. A model name that
    is blank, too long or holds control characters is not recorded, and
    neither is a record whose version or fingerprint does not fit its column.
    """
    identity = identity or vector_identity(vector)
    if identity is None or not vector:
        return None
    model = _clean(identity.model, MODEL_MAX_LENGTH)
    version = _clean(identity.model_version, MODEL_VERSION_MAX_LENGTH)
    if model is None or (version is None and str(identity.model_version or "").strip()):
        return None
    try:
        check = vector_check(vector)
        if len(check) > CHECK_MAX_LENGTH:
            return None
        return {
            "model": model,
            "model_version": version,
            "normalized": vector_is_normalized(vector),
            "check": check,
            "dimension": len(vector),
            "vector_space": vector_space(model, identity.model_version),
            "attribution": attribution,
        }
    except (TypeError, ValueError, OverflowError):
        return None


async def admit_vector(memories: Any, tx: Any, vector: Any, identity: VectorIdentity | None = None) -> bool:
    """Whether ``vector`` may be stored in this store; a refusal is logged.

    Ask before the vector is written, in the transaction that writes it: the
    answer holds until that transaction ends. See
    :meth:`~mnemos.persistence.embedding_models.EmbeddingModelMixin.vector_refusal`.
    A repository without that method (a test double) is left alone.
    """
    refusal = getattr(memories, "vector_refusal", None)
    if refusal is None or not vector:
        return True
    reason = await refusal(tx, vector, identity)
    if reason is not None:
        logger.warning("[EMBED] a vector was not stored: %s", reason)
    return reason is None


async def record_vector_model(
    memories: Any,
    tx: Any,
    memory_id: str,
    vector: Any,
    identity: VectorIdentity | None = None,
    *,
    attribution: str = ATTRIBUTION_RECORDED,
) -> bool:
    """Store the model record for the vector just written to ``memory_id``.

    Call it in the transaction that wrote ``vector``. A vector that names a
    model the store cannot take raises :class:`VectorRefused`, so the write is
    rolled back (writers ask :func:`admit_vector` first). When the producer is
    not known (a plain list with no ``identity``), the memory's earlier
    record is removed instead, because it described another vector. A
    repository without the method (a test double) is left alone. Returns
    whether a record was stored.
    """
    record = getattr(memories, "record_embedding_model", None)
    if record is None or not vector:
        return False
    if (identity or vector_identity(vector)) is not None and not await admit_vector(memories, tx, vector, identity):
        raise VectorRefused("the vector is not of this store's model")
    return bool(await record(tx, memory_id, identity_record(vector, identity, attribution=attribution)))


def verified_identity(record: Any, vector: Any) -> dict[str, Any] | None:
    """Return the stored ``record`` as export fields when it still describes ``vector``.

    The result holds ``model`` and, when recorded, ``model_version`` and
    ``normalized``. ``None`` when there is no record, no vector, or the
    vector is not the one the record was written for.
    """
    if not isinstance(record, Mapping) or not isinstance(vector, (list, tuple)) or not vector:
        return None
    model = _clean(record.get("model"), MODEL_MAX_LENGTH)
    if model is None or not check_matches(record.get("check"), vector):
        return None
    found: dict[str, Any] = {"model": model}
    version = _clean(record.get("model_version"), MODEL_VERSION_MAX_LENGTH)
    if version is not None:
        found["model_version"] = version
    normalized = record.get("normalized")
    if normalized is not None:
        found["normalized"] = bool(normalized)
    return found
