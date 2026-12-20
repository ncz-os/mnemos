"""archive_format must import without the persephone extra (zstandard)."""

from __future__ import annotations

import subprocess
from pathlib import Path
import sys

_ROOT = str(Path(__file__).resolve().parents[1])
_BLOCK_IMPORT = """
import sys


class _BlockZstandard:
    @staticmethod
    def find_spec(fullname, path=None, target=None):
        if fullname == "zstandard":
            raise ImportError("blocked for test")
        return None


sys.meta_path.insert(0, _BlockZstandard())
"""


def _run(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-I", "-c", f"import sys; sys.path.insert(0, {_ROOT!r})\n" + _BLOCK_IMPORT + code],
        capture_output=True,
        text=True,
        check=False,
    )


def test_backend_modules_import_without_zstandard() -> None:
    result = _run("import mnemos.persistence.archive_format, mnemos.persistence.admin_lifecycle")
    assert result.returncode == 0, result.stderr


# A meta-path finder that raises ImportError makes the import machinery
# treat zstandard as genuinely unavailable, which is what require_extra()'s
# import probe tests for. The RuntimeError naming the extra is the path under
# test.
def test_compress_names_the_extra_when_zstandard_is_missing() -> None:
    result = _run(
        "from mnemos.persistence import archive_format as a\n"
        "try:\n"
        "    a._compress_payload({})\n"
        "except RuntimeError as exc:\n"
        "    print(exc)\n"
        "    raise SystemExit(0)\n"
        "raise SystemExit(1)\n"
    )
    assert result.returncode == 0, result.stderr
    assert "persephone" in result.stdout
