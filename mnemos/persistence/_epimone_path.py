"""Make the vendored epimone importable from a source checkout that is not pip-installed.

Installed wheels ship epimone as a top-level package, so the import below succeeds and nothing
changes. Import this module before any ``epimone`` import in ``mnemos.persistence``.
"""

from __future__ import annotations

import sys
from pathlib import Path

try:
    import epimone  # noqa: F401
except ImportError:
    _vendor = Path(__file__).resolve().parents[2] / "vendor"
    if (_vendor / "epimone").is_dir():
        sys.path.append(str(_vendor))
