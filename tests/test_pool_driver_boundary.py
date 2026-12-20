"""Driver-boundary placement of the asyncpg pool plumbing.

Structural, not behavioural: these tests pin *where* the PostgreSQL pool
wrapper lives and that the compatibility module still resolves to the same
objects. The acquire-timeout, retry and shutdown behaviour itself is covered
by ``test_pool_manager.py``, ``test_pool_timeout_wrap.py`` and
``test_pool_timeout_recovery.py`` — this file does not restate it.

Two properties are pinned:

1. The module that owns pool plumbing names neither the lifecycle nor the
   ``_lc._pool`` attribute. The composition root (``mnemos.core.lifecycle``)
   constructs the raw pool and hands it to the driver module, so the
   dependency runs lifecycle -> persistence and there is no import cycle
   back into the composition root.
2. ``mnemos.core.pool`` is a compatibility re-export: every public name and
   every shared private constant is the *same object* as the one in
   ``mnemos.persistence.pool``, so exception tuples and identity checks agree
   whichever import path a caller uses.
"""

from __future__ import annotations

import ast
import io
import pathlib
import tokenize
from pathlib import Path

import mnemos.core.pool as compat
import mnemos.persistence.pool as driver

_REPO = Path(__file__).resolve().parents[1]
_DRIVER_POOL = _REPO / "mnemos" / "persistence" / "pool.py"
_LIFECYCLE_SOURCE = _REPO / "mnemos" / "core" / "lifecycle.py"

_PUBLIC_NAMES = (
    "DEFAULT_ACQUIRE_TIMEOUT",
    "RETRY_DELAY_SECONDS",
    "INFRASTRUCTURE_ERRORS",
    "is_infrastructure_error",
    "TimeoutPool",
    "wrap_pool_with_timeout",
    "PoolManager",
    "get_pool_manager",
)

_SHARED_PRIVATE_NAMES = ("_TRANSIENT_ERRORS", "_ISOLATION_LEVELS", "_begin_sql")


def _code_without_strings(text: str, *, module_level_only: bool = False) -> str:
    """Source text with every string / docstring token blanked out, so prose
    that merely mentions a module path is not mistaken for code.

    With ``module_level_only`` only top-level statements are kept, which is
    the import graph that runs at module load."""
    try:
        tokens = list(tokenize.generate_tokens(io.StringIO(text).readline))
    except (tokenize.TokenError, IndentationError):  # pragma: no cover - unparseable
        return ""
    out: list[str] = []
    indent = 0
    for tok in tokens:
        if tok.type == tokenize.INDENT:
            indent += 1
            continue
        if tok.type == tokenize.DEDENT:
            indent -= 1
            continue
        if module_level_only and indent > 0:
            continue
        if tok.type == tokenize.STRING:
            continue
        out.append(tok.string)
    return "\n".join(out)


def _lifecycle_edges(text: str) -> list[int]:
    """Line numbers of real ``from mnemos.core.lifecycle import ...`` /
    ``import mnemos.core.lifecycle`` statements, plus any call that resolves
    the lifecycle module at runtime (``importlib.import_module`` /
    ``__import__`` naming it).

    Prose that merely mentions the path — docstrings, comments — is not a
    dependency edge and does not count."""
    try:
        tree = ast.parse(text)
    except SyntaxError:  # pragma: no cover - unparseable file
        return []
    hits: list[int] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            if any(_is_lifecycle(alias.name) for alias in node.names):
                hits.append(node.lineno)
        elif isinstance(node, ast.ImportFrom) and not node.level:
            module = node.module or ""
            if _is_lifecycle(module) or any(
                _is_lifecycle(f"{module}.{alias.name}") for alias in node.names
            ):
                hits.append(node.lineno)
        elif isinstance(node, ast.Call):
            for arg in (*node.args, *(kw.value for kw in node.keywords)):
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    if _is_lifecycle(arg.value):
                        hits.append(node.lineno)
    return hits


def _is_lifecycle(module: str) -> bool:
    return module == "mnemos.core.lifecycle" or module.startswith("mnemos.core.lifecycle.")


def _scan_driver_pool_module() -> pathlib.Path | None:
    """The driver module the composition root imports, taken from the
    lifecycle source itself rather than assumed."""
    text = _LIFECYCLE_SOURCE.read_text(encoding="utf-8")
    for node in ast.walk(ast.parse(text)):
        if isinstance(node, ast.ImportFrom) and node.module and not node.level:
            if node.module.endswith(".pool") and node.module.startswith("mnemos."):
                return _REPO / (node.module.replace(".", "/") + ".py")
    return None


def test_composition_root_imports_pool_plumbing_from_persistence():
    found = _scan_driver_pool_module()
    assert found is not None, "lifecycle must import its pool plumbing from a module"
    assert found.is_file(), f"{found} does not exist"
    assert found.parent.name == "persistence", (
        f"pool plumbing must live below mnemos/persistence/, not {found}"
    )
    assert found == _DRIVER_POOL


def test_driver_pool_does_not_import_the_composition_root():
    text = _DRIVER_POOL.read_text(encoding="utf-8")
    # Settings are a leaf; the composition root is not. Importing the leaf
    # keeps the dependency one-way: lifecycle -> driver, never the reverse,
    # so there is no import cycle. The runtime lookup inside
    # ``get_pool_manager`` is the single compatibility edge and must stay a
    # local import, which is what this pins: the module-level graph is clean.
    assert _lifecycle_edges(_code_without_strings(text, module_level_only=True)) == []
    assert "from mnemos.core.config import get_settings" in text


def test_driver_pool_carries_no_raw_lifecycle_pool_reference():
    text = _DRIVER_POOL.read_text(encoding="utf-8")
    assert "_lc._pool" not in _code_without_strings(text)
    assert "_lc._raw_pool" not in _code_without_strings(text)


def test_compatibility_module_is_a_reexport_not_a_redefinition():
    for name in _PUBLIC_NAMES + _SHARED_PRIVATE_NAMES:
        assert getattr(compat, name) is getattr(driver, name), (
            f"mnemos.core.pool.{name} must be the same object as "
            f"mnemos.persistence.pool.{name}"
        )


def test_compatibility_module_exports_the_public_surface():
    assert set(compat.__all__) == set(_PUBLIC_NAMES)
    assert set(driver.__all__) == set(_PUBLIC_NAMES)
