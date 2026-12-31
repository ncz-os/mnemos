"""Pin ``docs/CHARON.md``'s export/import guidance to the real CLI and server.

Three doc claims had drifted from the source, and each one sent an operator
down a path that cannot work:

* ``memory_export mif ... --limit 100000`` used to be shown as the way to
  export a large corpus. The server validates ``limit`` as
  ``Query(ge=1, le=_EXPORT_HARD_LIMIT)`` with ``_EXPORT_HARD_LIMIT = 10_000``,
  so that request is a 422, not a big export. ``--limit`` is a per-page size,
  and the tool pages until exhaustion, so a large corpus needs no raised limit
  at all.
* Omitting ``--namespace`` was described as "export all namespaces".
  ``_resolve_export_scope`` scopes a non-root caller to its own owner and
  namespace; a deployment-wide export needs a root bearer token.
* ``memory_import`` only reads ``--api-key`` — it never falls back to
  ``MNEMOS_API_KEY`` — and ``preserve_owner=true`` is a 403 without a root
  token.

The worked export/import example that carried those claims was dropped from
the doc: its sidecar, namespace-selection, alternative-vs-consecutive-command
and root-token-over-plain-HTTP details could not be made accurate, so the doc
now points at the CLI flag reference instead. This test asserts the doc claims
that are checkable against the source, and that the disproved shapes do not
come back.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DOC = REPO / "docs" / "CHARON.md"
EXPORT_TOOL = REPO / "mnemos" / "tools" / "memory_export.py"
EXPORT_DOMAIN = REPO / "mnemos" / "domain" / "portability" / "export.py"
CLI_MAIN = REPO / "mnemos" / "cli" / "main.py"


def _argument_defaults(func: ast.FunctionDef) -> list[ast.expr | None]:
    """Default expression per parameter, across the 3.12 and 3.14 AST shapes.

    3.14 replaced ``FunctionDef.args.args[].default`` with a separate
    ``arguments.params`` list where each ``Param`` carries the default; the
    two shapes are disjoint, so read whichever one this interpreter has.
    """
    args = func.args
    params = getattr(args, "params", None)
    if params is not None and hasattr(params[0] if params else None, "annotation"):
        return [getattr(p, "default", None) for p in params]
    positional = list(args.posonlyargs) + list(args.args)
    defaults: list[ast.expr | None] = [None] * (len(positional) - len(args.defaults))
    defaults.extend(args.defaults)
    defaults.extend(args.kw_defaults)
    return defaults


def test_styx_full_restore_example_explicitly_selects_vault_restore():
    styx = (REPO / "docs" / "STYX.md").read_text()
    example = re.search(r"await charon\.import_bundle_to_backend\(\s*backend,.*?\n\s*\)", styx, re.DOTALL)
    assert example
    assert "preserve_ids=True" in example.group()
    assert "preserve_owner=True" in example.group()
    assert "redact_vault=False" in example.group()


def _deprecated_limit_options(func: ast.FunctionDef) -> set[str]:
    """Return the long option strings this command function actually accepts."""
    names: set[str] = set()
    for default in _argument_defaults(func):
        # typer.Option("--flag", ...) / typer.Option(..., "--flag") — the
        # declaration strings are whatever literal args the Option saw.
        if not isinstance(default, ast.Call):
            continue
        for value in default.args:
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                if value.value.startswith("--"):
                    names.add(value.value)
        for keyword in default.keywords:
            if keyword.arg == "param_decls" and isinstance(keyword.value, (ast.List, ast.Tuple)):
                for elt in keyword.value.elts:
                    if isinstance(elt, ast.Constant) and isinstance(elt.value, str):
                        if elt.value.startswith("--"):
                            names.add(elt.value)
    return names


def _server_export_hard_limit() -> int:
    tree = ast.parse(EXPORT_DOMAIN.read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "_EXPORT_HARD_LIMIT":
                    return ast.literal_eval(node.value)
    raise AssertionError("_EXPORT_HARD_LIMIT not found in domain/portability/export.py")


def _cli_command_options(command: str) -> set[str]:
    tree = ast.parse(CLI_MAIN.read_text())
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        for decorator in node.decorator_list:
            if not isinstance(decorator, ast.Call):
                continue
            for arg in decorator.args:
                if isinstance(arg, ast.Constant) and arg.value == command:
                    return _deprecated_limit_options(node)
    raise AssertionError(f"CLI command {command!r} not found")


def test_export_hard_limit_is_10000():
    assert _server_export_hard_limit() == 10_000


def test_doc_large_corpus_example_stays_within_server_limit():
    text = DOC.read_text()
    assert "--limit" in text, "docs/CHARON.md should document --limit"
    limits = [int(m) for m in re.findall(r"--limit\s+(\d+)", text)]
    for value in limits:
        assert 1 <= value <= 10_000, (
            f"docs/CHARON.md shows --limit {value}, but the server rejects "
            "limit > _EXPORT_HARD_LIMIT (10000) with a 422"
        )
    assert "--limit 100000" not in text


def test_tool_default_limit_matches_server_cap():
    """The tool's default must be the largest single page the server serves."""
    source = EXPORT_TOOL.read_text()
    match = re.search(r'"--limit",\s*\n\s*type=int,\s*\n\s*default=([0-9_]+)', source)
    assert match, "--limit default not found in memory_export.py"
    assert int(match.group(1).replace("_", "")) == _server_export_hard_limit()


def test_tool_paginates_rather_than_capping_total():
    """`--limit` is a page size; the export keeps going past it."""
    source = EXPORT_TOOL.read_text()
    assert "it is NOT a cap on the total export size" in source
    stream = (REPO / "mnemos" / "tools" / "export_stream.py").read_text()
    assert "export_complete" in stream, "iter_pages must honour the completion marker"


def test_mnemos_export_cli_has_no_limit_or_category_flag():
    options = _cli_command_options("export")
    assert "--limit" not in options, (
        "`mnemos export` does not forward --limit; the doc table must not claim it"
    )
    assert "--category" not in options
    assert {"--format", "--out", "--owner-id", "--namespace"} <= options


def test_doc_does_not_claim_mnemos_export_accepts_limit():
    text = DOC.read_text()
    assert "`mnemos export --format mif` accepts `--owner-id`, `--namespace`,\n`--category`, and `--limit`" not in text
    assert "has no `--limit` flag at all" in text
    assert "has **no `--limit` and no" in text


def test_doc_does_not_equate_namespace_omission_with_all_namespaces():
    """The doc must never call omitting --namespace a deployment-wide export.

    The example that made the opposite claim is gone; root-token scope itself
    is still stated where the import path is described.
    """
    text = DOC.read_text()
    assert "root bearer token" in text
    # The old unconditional "export all namespaces by omitting --namespace".
    assert "To export all namespaces, omit `--namespace` (or repeat" not in text
    assert "To export all namespaces, omit\n`--namespace`" not in text


def test_export_scope_scopes_non_root_to_own_tenant():
    source = EXPORT_DOMAIN.read_text()
    assert 'raise HTTPException(status_code=403, detail="cross-namespace export requires root")' in source
    assert "return user.user_id, user.namespace, not include_secrets" in source


def test_doc_has_no_worked_export_import_example():
    """The inaccurate worked example is gone, not just reworded."""
    text = DOC.read_text()
    for heading in ("## Worked example", "### Large corpora", "### Preserving import"):
        assert heading not in text, f"docs/CHARON.md still carries {heading!r}"
    assert "mnemos import ./mnemos-bundle" not in text
    assert "All commands are consecutive" not in text


def test_doc_points_at_cli_flag_reference_instead():
    """The removed example is replaced by a pointer to the flag reference."""
    text = DOC.read_text()
    assert "## Entry points" in text
    assert "[Entry points](#entry-points)" in text


def test_doc_says_direct_import_reads_key_from_flag_not_env():
    """`memory_import` only honours --api-key; it never reads MNEMOS_API_KEY."""
    source_import = (REPO / "mnemos" / "tools" / "memory_import.py").read_text()
    assert "os.environ" not in source_import
    text = " ".join(DOC.read_text().split())
    assert "which the tool does not read from the environment" in text
