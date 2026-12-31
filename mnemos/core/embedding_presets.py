"""The embedding models MNEMOS can download and run in its own process.

Each entry pins one file: the repository revision, the SHA-256 of its content
and the width of the vectors it produces. A download that does not match is
refused. ``MNEMOS_EMBED_MODEL`` selects an entry by name, or ``endpoint`` for a
model served over HTTP; see ``docs/EMBEDDING_MODEL.md``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from mnemos.core.embedding_identity import vector_space

#: ``MNEMOS_EMBED_MODEL`` value for a model served by an HTTP endpoint.
ENDPOINT_CHOICE = "endpoint"


@dataclass(frozen=True)
class EmbeddingPreset:
    """One downloadable model file and the vector space it produces."""

    name: str
    width: int
    filename: str
    url: str
    sha256: str
    size: int


BGE_M3 = EmbeddingPreset(
    name="bge-m3",
    width=1024,
    filename="bge-m3-Q8_0.gguf",
    url=(
        "https://huggingface.co/gpustack/bge-m3-GGUF/resolve/"
        "2d48f1737679ad900d5c26c5aad5410e9c70fdca/bge-m3-Q8_0.gguf"
    ),
    sha256="950f4a8e5e19477a6d3c26d2f162233c20002c601f75e4b002e3239997821167",
    size=634553760,
)

NOMIC = EmbeddingPreset(
    name="nomic-embed-text-v1.5",
    width=768,
    filename="nomic-embed-text-v1.5.Q8_0.gguf",
    url=(
        "https://huggingface.co/nomic-ai/nomic-embed-text-v1.5-GGUF/resolve/"
        "0188c9bf409793f810680a5a431e7b899c46104c/nomic-embed-text-v1.5.Q8_0.gguf"
    ),
    sha256="3e24342164b3d94991ba9692fdc0dd08e3fd7362e0aacc396a9a5c54a544c3b7",
    size=146146432,
)

PRESETS: tuple[EmbeddingPreset, ...] = (BGE_M3, NOMIC)

#: What a store without any vectors gets when nothing is configured.
DEFAULT_PRESET = BGE_M3

CHOICES: tuple[str, ...] = (*(preset.name for preset in PRESETS), ENDPOINT_CHOICE)


def preset_named(name: Any) -> EmbeddingPreset | None:
    """The preset a model name or file name refers to, or ``None``."""
    space = vector_space(name)
    return next((preset for preset in PRESETS if space is not None and preset.name == space), None)


def preset_for_file(path: Any) -> EmbeddingPreset | None:
    """The preset whose pinned file a path names, or ``None``."""
    filename = str(path or "").replace("\\", "/").rsplit("/", 1)[-1]
    return next((preset for preset in PRESETS if preset.filename == filename), None)


def preset_of_width(width: int | None) -> EmbeddingPreset | None:
    """The preset for a store whose vectors have ``width`` dimensions, or ``None``."""
    return next((preset for preset in PRESETS if preset.width == width), None)
