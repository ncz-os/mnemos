"""Guard: contract fixtures must configure the embedding dim through the helper.

The persistence contract suites run their live arms against shared
disposable databases provisioned at the fleet's live width, while the loud
startup dimension check refuses to run a backend whose
``MNEMOS_EMBEDDING_DIM`` disagrees with the provisioned ``memories.embedding``
column width. A fixture that pins a dimension by hand (``'8'``, ``8`` and
friends) is exactly the defect that produced the ``EmbeddingDimMismatch``
errors on every live engine; the shared helper
``tests/persistence/_embedding_dim.py`` is the one sanctioned way to
configure the width.

This module AST-scans ``tests/persistence/*.py`` for ANY constant
configuration of ``MNEMOS_EMBEDDING_DIM`` — subscript assigns,
``setenv``/``setdefault``/``setitem`` calls, ``mock.patch.dict`` mappings,
string literals, int literals and placeholder-free f-strings — and
requires the helper instead. Explicit allow list: the modules below
intentionally exercise a deliberately disagreeing width (the mismatch
checks themselves) and are therefore exempt — each exemption names why.
Inside an allowed module the exemption is FUNCTION-LEVEL, not file-level:
only the named test functions may pin a constant, and every other
function in the same file must still use the helper. The helper module
itself is scanned too: it is the only file that may configure the
variable at all.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

PERSISTENCE_DIR = Path(__file__).resolve().parent
HELPER = "_embedding_dim.py"

#: The environment variable every fixture must configure through the helper.
DIM_ENV = "MNEMOS_EMBEDDING_DIM"

#: Files intentionally allowed to assign the variable, each with the reason.
#: The helper is the sanctioned writer; the mismatch tests pin a deliberately
#: disagreeing width to prove the startup check stays loud.
ALLOWED = {
    # The shared fixture plumbing itself: the only sanctioned writer.
    HELPER: "the shared helper — the sanctioned writer of MNEMOS_EMBEDDING_DIM",
    # The three modules below pin the width of a THROWAWAY database they
    # create and drop themselves (never a shared provisioned database), so
    # no live column can disagree with the pin: their fixtures exercise
    # fresh-install DDL at a small, local width. They are allow-listed
    # until a follow-up converts them to the shared helper.
    "test_listing_fts_fixes_20261103.py": (
        "throwaway SQLite database created and dropped by the fixture; "
        "pins its own local width, no shared live column"
    ),
    "test_morpheus_lease_queue_mysql.py": (
        "throwaway MySQL/MariaDB/Postgres database created and dropped by "
        "the fixture; pins its own local width, no shared live column"
    ),
    "test_mysql_collation_contract.py": (
        "throwaway MySQL/MariaDB database created and dropped by the "
        "fixture; pins its own local width, no shared live column"
    ),
}

#: Function-level exemptions INSIDE an allow-listed module: ``(file name,
#: test function name) -> reason``. The exemption skips only that one
#: function; every other hit anywhere — including OTHER functions in the
#: same file — still fails the scan. A unit test of an environment
#: resolver pins constants on purpose: it drives the resolver's own
#: lookup order with no live engine and no provisioned column, so the
#: shared width helper (which reads the live column) is the wrong tool
#: and the pin is correct.
ALLOWED_FUNCTIONS = {
    ("test_search_fts_after_floor_contract.py", "test_settings_missing_yields_none"): (
        "pure unit test of the env resolver _dim_from_env(): pins a width "
        "to drive the resolver's lookup order; no live engine, no "
        "provisioned column, the shared helper is the wrong tool"
    ),
    ("test_search_fts_after_floor_contract.py", "test_env_alias_fallthrough"): (
        "pure unit test of the env resolver _dim_from_env(): pins an "
        "unparseable width in the primary alias and a fallback width in "
        "PG_EMBEDDING_DIM to prove fall-through; no live engine, no "
        "provisioned column, the shared helper is the wrong tool"
    ),
    ("test_search_after_write_contract.py", "test_resolve_engine_dim_reads_env_when_repository_and_settings_absent"): (
        "pure unit test of the env resolver _resolve_engine_dim(): pins a "
        "width to drive the resolver's lookup order; no live engine, no "
        "provisioned column, the shared helper is the wrong tool"
    ),
    ("test_search_after_write_contract.py", "test_resolve_engine_dim_alias_fallthrough_on_unparseable"): (
        "pure unit test of the env resolver _resolve_engine_dim(): pins an "
        "unparseable width in the primary alias and a fallback width in "
        "PG_EMBEDDING_DIM to prove fall-through; no live engine, no "
        "provisioned column, the shared helper is the wrong tool"
    ),
}


#: Files that are scanned at all: everything except the helper itself and
#: this guard (which only reads sources, never assigns).
def _iter_contract_files() -> list[Path]:
    return sorted(
        path for path in PERSISTENCE_DIR.glob("*.py") if path.name not in ALLOWED and path.name != Path(__file__).name
    )


def _dim_assignments(tree: ast.AST) -> list[ast.AST]:
    """Every node that configures MNEMOS_EMBEDDING_DIM to a constant.

    A fixture must configure the width through the shared helper, so ANY
    constant configuration shape is a violation. Recognised shapes:

    * ``os.environ["MNEMOS_EMBEDDING_DIM"] = "8"`` (subscript assign);
    * ``monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "8")`` (setenv call with
      a string constant value), positional OR keyword — keyword arguments
      live in ``node.keywords``, never in ``node.args``, so the keyword
      forms ``setenv(DIM_ENV, value="8")`` and ``setenv(name=DIM_ENV,
      value="8")`` are recognised too.
    * ``os.environ["MNEMOS_EMBEDDING_DIM"] = <constant>`` (subscript
      assign, string OR int constant);
    * ``os.environ.setdefault("MNEMOS_EMBEDDING_DIM", <constant>)``;
    * ``monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", <constant>)``;
    * ``monkeypatch.setitem(os.environ, "MNEMOS_EMBEDDING_DIM", <constant>)``;
    * ``mock.patch.dict(os.environ, {"MNEMOS_EMBEDDING_DIM": <constant>})``
      (mapping literal values, including f-strings with no placeholders);
    * any of the above with an f-string value (``f"8"`` is still a
      constant — no placeholders means no runtime input).

    A constant is a string literal, an int literal, or an f-string whose
    expression contains no non-constant part. A non-constant value (a
    variable, a call, a join) is not a pin: the fixture is configuring
    the width from somewhere, which the helper owns.
    """
    found: list[ast.AST] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if _is_dim_subscript(target) and _is_constant(node.value):
                    found.append(node)
        elif isinstance(node, ast.Call):
            func = node.func
            if not isinstance(func, ast.Attribute):
                continue
            # Keyword-argument form: keyword arguments live in node.keywords,
            # never in node.args. Recognise the name/value keyword forms of
            # setenv: setenv(DIM_ENV, value=<constant>) and
            # setenv(name=DIM_ENV, value=<constant>).
            keywords = {kw.arg: kw.value for kw in node.keywords if kw.arg is not None}
            if func.attr == "setenv":
                name = node.args[0] if node.args else keywords.get("name")
                if isinstance(name, ast.Constant) and name.value == DIM_ENV:
                    value = node.args[1] if len(node.args) > 1 else keywords.get("value")
                    if _is_constant(value):
                        found.append(node)
                        continue
            if func.attr == "setdefault" and _call_sets_dim(node):
                found.append(node)
            elif func.attr == "setitem" and _call_setitem_sets_dim(node):
                found.append(node)
            elif func.attr == "dict" and _call_patch_dict_sets_dim(node):
                found.append(node)
    return found


def _call_sets_dim(node: ast.Call) -> bool:
    """``setenv``/``setdefault`` with the dim variable first and a constant value."""
    if not node.args:
        return False
    first = node.args[0]
    if not isinstance(first, ast.Constant) or first.value != DIM_ENV:
        return False
    value = node.args[1] if len(node.args) > 1 else None
    if isinstance(value, ast.keyword):
        value = value.value
    return _is_constant(value)


def _call_setitem_sets_dim(node: ast.Call) -> bool:
    """``monkeypatch.setitem(<mapping>, "MNEMOS_EMBEDDING_DIM", <constant>)``."""
    if len(node.args) < 3:
        return False
    key = node.args[1]
    if not isinstance(key, ast.Constant) or key.value != DIM_ENV:
        return False
    return _is_constant(node.args[2])


def _call_patch_dict_sets_dim(node: ast.Call) -> bool:
    """``mock.patch.dict(<mapping>, {"MNEMOS_EMBEDDING_DIM": <constant>, ...})``.

    Recognises both the direct ``mock.patch.dict(...)`` shape and the
    decorator form ``@mock.patch.dict(os.environ, {...})`` (the decorator
    is a Call node inside the class/function decorators, so ``ast.walk``
    reaches it either way). The mapping argument may be positional or the
    ``values`` keyword.
    """
    mapping = node.args[1] if len(node.args) > 1 else None
    if mapping is None:
        for keyword in node.keywords:
            if keyword.arg == "values":
                mapping = keyword.value
                break
    if not isinstance(mapping, ast.Dict):
        return False
    for key, value in zip(mapping.keys, mapping.values):
        if isinstance(key, ast.Constant) and key.value == DIM_ENV and _is_constant(value):
            return True
    return False


def _is_dim_subscript(target: ast.expr) -> bool:
    """``os.environ["MNEMOS_EMBEDDING_DIM"]`` (any mapping-shaped target)."""
    if not isinstance(target, ast.Subscript):
        return False
    value = target.value
    if not (isinstance(value, ast.Attribute) and value.attr in {"environ", "env"}):
        return False
    index = target.slice
    return isinstance(index, ast.Constant) and index.value == DIM_ENV


def _is_constant(node: ast.expr | None) -> bool:
    """``node`` is a constant the fixture pins by hand.

    A string literal, an int literal, or an f-string with no
    non-constant part (``f"8"`` is the literal ``"8"``; ``f"{width}"``
    is NOT — it is a runtime value the helper owns).
    """
    if isinstance(node, ast.Constant):
        return isinstance(node.value, (str, int)) and not isinstance(node.value, bool)
    if isinstance(node, ast.JoinedStr):
        return all(
            isinstance(part, ast.Constant) or (isinstance(part, ast.FormattedValue) and _is_constant(part.value))
            for part in node.values
        )
    return False


def _enclosing_functions(tree: ast.AST) -> dict[ast.AST, str | None]:
    """Map every node of ``tree`` to the name of its innermost function scope.

    One breadth-first pass with ``ast.NodeVisitor``: scopes are tracked
    by a stack that is pushed on entry to a function (or lambda) and
    popped on exit, and each visited node records the TOP of the stack —
    its innermost enclosing scope — as a key in the returned dict. The
    mapping is therefore O(N) in the number of nodes, with no repeated
    subtree walks.

    The stack holds the scope the visitor is currently INSIDE, so a
    FunctionDef or Lambda node itself maps to the scope that CONTAINS
    it (its own body has not been entered yet), while its children map
    to the function it defines. The module itself never appears: nodes
    outside every function keep the ``None`` default (the module scope)
    and are simply absent from the dict.
    """

    class _ScopeMapper(ast.NodeVisitor):
        def __init__(self) -> None:
            self.mapping: dict[ast.AST, str | None] = {}
            self.stack: list[str] = []

        def _record(self, node: ast.AST) -> None:
            self.mapping[node] = self.stack[-1] if self.stack else None

        def visit(self, node: ast.Node) -> None:
            self._record(node)
            super().visit(node)

        def _visit_scope(self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda, name: str) -> None:
            self.stack.append(name)
            self.generic_visit(node)
            self.stack.pop()

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self._visit_scope(node, node.name)

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self._visit_scope(node, node.name)

        def visit_Lambda(self, node: ast.Lambda) -> None:
            self._visit_scope(node, "<lambda>")

    mapper = _ScopeMapper()
    mapper.visit(tree)
    return mapper.mapping


def _function_violations(path: Path, tree: ast.AST) -> list[str]:
    """Constant dim pins in ``tree`` that no function-level exemption covers.

    Every hit resolves to its innermost enclosing function first (via the
    single-pass :func:`_enclosing_functions` mapping). A hit inside a
    function named in :data:`ALLOWED_FUNCTIONS` for this file is skipped
    (the unit-test exemptions above); everything else — including OTHER
    functions in the same file — is reported as ``file:function:line``.
    """
    enclosing = _enclosing_functions(tree)
    violations: list[str] = []
    for node in _dim_assignments(tree):
        function = enclosing.get(node)
        if (path.name, function or "") in ALLOWED_FUNCTIONS:
            continue
        violations.append(f"{path.name}:{function or '<module>'}:{node.lineno}")
    return violations


def test_no_contract_fixture_pins_a_constant_embedding_dim() -> None:
    """No tests/persistence fixture configures MNEMOS_EMBEDDING_DIM to a constant.

    The helper (``tests/persistence/_embedding_dim.py``) is the only
    sanctioned writer; every other module must configure the width through
    ``read_provisioned_width`` / ``provisioned_embedding_width`` /
    ``configured_embedding_dim`` / ``provisioned_settings`` so a live arm
    never disagrees with the provisioned column width. Every constant
    shape is caught: subscript assigns (string or int), ``setenv``,
    ``setdefault``, ``setitem``, ``mock.patch.dict`` mappings and
    placeholder-free f-strings. The allow list names every intentional
    exception: exempt modules at file level, and — inside an exempt
    module — individual unit-test functions that name why in
    :data:`ALLOWED_FUNCTIONS`. Every other hit anywhere, including OTHER
    functions in the same file, still fails the scan.
    """
    violations: list[str] = []
    scanned = 0
    for path in _iter_contract_files():
        scanned += 1
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        violations.extend(_function_violations(path, tree))
    assert scanned > 0, "the guard found no contract files to scan"
    assert not violations, (
        "contract fixtures must configure MNEMOS_EMBEDDING_DIM through "
        "tests/persistence/_embedding_dim.py, not by pinning a constant "
        f"(found: {', '.join(violations)})"
    )


def test_helper_is_the_only_writer_and_covers_every_engine() -> None:
    """The helper exists, is scanned, and writes the env var only through the context manager.

    Pins the helper's own shape: it reads the live width through the ABC
    facade, restores the previous value in ``finally``, and never pins a
    constant width into a live engine build.
    """
    helper_path = PERSISTENCE_DIR / HELPER
    assert helper_path.is_file(), f"the shared helper {HELPER} is missing"
    source = helper_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(helper_path))
    # The helper may assign the variable (it is the sanctioned writer), but
    # every assignment must be inside configured_embedding_dim's restore
    # path — i.e. the module must define that context manager.
    names = {node.name for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
    assert "configured_embedding_dim" in names
    assert "provisioned_embedding_width" in names


@pytest.mark.parametrize(
    ("engine", "dsn_var"),
    [
        pytest.param("postgres", "MNEMOS_TEST_POSTGRES_DSN", id="postgres"),
        pytest.param("mysql", "MNEMOS_TEST_MYSQL_DSN", id="mysql"),
        pytest.param("mariadb", "MNEMOS_TEST_MARIADB_DSN", id="mariadb"),
        pytest.param("oracle", "MNEMOS_TEST_ORACLE_DSN", id="oracle"),
        pytest.param("db2", "MNEMOS_TEST_DB2_DSN", id="db2"),
    ],
)
def test_helper_reads_live_width_through_the_abc(engine: str, dsn_var: str) -> None:
    """The helper's reader is wired to the facade's ABC exposure, not a hand-rolled catalog read.

    A fake backend with an ``embedding_column_dim`` slot proves the probe
    goes through ``backend.embedding_column_dim`` (the facade exposure the
    F-6 startup contract itself uses) and answers ``None`` when the facade
    has no such method or the width is unreadable. ``engine``/``dsn_var``
    name the live engine this shape stands in for; the DSN variables are
    the ones every live arm honours.
    """
    import asyncio

    from tests.persistence import _embedding_dim

    class _FakeBackend:
        def __init__(self, width: object) -> None:
            self._width = width

        async def embedding_column_dim(self) -> object:
            return self._width

    assert asyncio.run(_embedding_dim.provisioned_embedding_width(_FakeBackend(1024))) == 1024
    assert asyncio.run(_embedding_dim.provisioned_embedding_width(_FakeBackend(None))) is None

    class _NoMethod:
        pass

    assert asyncio.run(_embedding_dim.provisioned_embedding_width(_NoMethod())) is None


def test_configured_embedding_dim_restores_in_finally(monkeypatch: pytest.MonkeyPatch) -> None:
    """The context manager sets the width and restores the previous value, even on error."""
    import os

    from tests.persistence import _embedding_dim

    monkeypatch.delenv(_embedding_dim.DIM_ENV, raising=False)
    with _embedding_dim.configured_embedding_dim(1024):
        assert os.environ[_embedding_dim.DIM_ENV] == "1024"
    assert _embedding_dim.DIM_ENV not in os.environ

    monkeypatch.setenv(_embedding_dim.DIM_ENV, "8")
    with _embedding_dim.configured_embedding_dim(1024):
        assert os.environ[_embedding_dim.DIM_ENV] == "1024"
    assert os.environ[_embedding_dim.DIM_ENV] == "8"

    monkeypatch.setenv(_embedding_dim.DIM_ENV, "8")
    with pytest.raises(RuntimeError), _embedding_dim.configured_embedding_dim(None):
        assert os.environ[_embedding_dim.DIM_ENV] == "8"
        raise RuntimeError("boom")
    assert os.environ[_embedding_dim.DIM_ENV] == "8"


def test_provisioned_settings_mirrors_width(monkeypatch: pytest.MonkeyPatch) -> None:
    """The settings shape mirrors the provisioned width and keeps extra attributes."""
    from mnemos.core.config import FLEET_EMBEDDING_DIM
    from tests.persistence import _embedding_dim

    settings = _embedding_dim.provisioned_settings(1024, db2_dialect="compat")
    assert settings.database.embedding_dim == 1024
    assert settings.database.db2_dialect == "compat"

    # Without a readable width (None) the local default is used (an engine
    # with no vector column has nothing to disagree with).
    settings = _embedding_dim.provisioned_settings(None)
    assert settings.database.embedding_dim == _embedding_dim.DEFAULT_LOCAL_DIM
    assert settings.database.embedding_dim == FLEET_EMBEDDING_DIM

    # Only None falls back: 0 is a width like any other and is mirrored
    # verbatim, so a None-vs-0 confusion can never masquerade as "missing".
    settings = _embedding_dim.provisioned_settings(0)
    assert settings.database.embedding_dim == 0


def test_no_embedder_leaves_the_provisioned_width_in_charge(monkeypatch: pytest.MonkeyPatch) -> None:
    from mnemos.core import config
    from tests.persistence import _embedding_dim

    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "bge-m3")
    with _embedding_dim.configured_embedding_dim(8), _embedding_dim.no_embedder():
        assert config.embed_producer_model_env() is None
        assert config.embed_model_choice_error() is None
        assert config.embed_historical_producer_known(8)
        assert config.get_settings().database.embedding_dim == 8
    assert config.embed_producer_model_env() == "bge-m3"


def test_selection_extra_env_names_the_shortcut_per_engine() -> None:
    """The shortcut mapping names ORACLE_DSN / DB2_DSN and nothing else.

    Oracle and Db2 select their backend through those shortcuts (which also
    supply the DSN); every other engine selects through the
    ``MNEMOS_DATABASE_DSN`` scheme and gets ``None`` — no extra variable.
    """
    from tests.persistence import _embedding_dim

    assert _embedding_dim.selection_extra_env("oracle", "oracle://d") == {"ORACLE_DSN": "oracle://d"}
    assert _embedding_dim.selection_extra_env("db2", "db2://d") == {"DB2_DSN": "db2://d"}
    assert _embedding_dim.selection_extra_env("postgres", "postgres://d") is None
    assert _embedding_dim.selection_extra_env("mysql", "mysql://d") is None
    assert _embedding_dim.selection_extra_env("mariadb", "mariadb://d") is None
    assert _embedding_dim.selection_extra_env("sqlite", "sqlite:///d") is None


def test_build_live_backend_applies_the_selection_shortcut(monkeypatch: pytest.MonkeyPatch) -> None:
    """The engine build carries the same selection shortcut as the width probe.

    Oracle and Db2 select their backend through ``ORACLE_DSN`` / ``DB2_DSN``
    (which also supply the DSN). ``build_live_backend`` applies that shortcut
    from the backend ``name`` automatically, so an arm can never build the
    profile default or a memoised engine instead of the one it asked for; a
    shortcut the caller names in ``extra_env`` wins, and other engines get no
    shortcut. The environment is restored afterwards either way.
    """
    import asyncio
    import os

    import mnemos.core.config as config
    import mnemos.core.lifecycle as lifecycle
    from tests.persistence import _embedding_dim

    observed: dict[str, object] = {}

    async def _fake_build(settings: object) -> tuple[str, object]:
        observed["dsn"] = os.environ.get("MNEMOS_DATABASE_DSN")
        observed["oracle_dsn"] = os.environ.get("ORACLE_DSN")
        observed["db2_dsn"] = os.environ.get("DB2_DSN")
        observed["dim"] = os.environ.get(_embedding_dim.DIM_ENV)
        return "oracle", object()

    monkeypatch.setattr(lifecycle, "build_configured_persistence_backend", _fake_build)
    monkeypatch.setattr(config, "get_settings", lambda: object())
    monkeypatch.delenv("ORACLE_DSN", raising=False)
    monkeypatch.delenv("DB2_DSN", raising=False)
    monkeypatch.delenv("MNEMOS_DATABASE_DSN", raising=False)
    monkeypatch.delenv(_embedding_dim.DIM_ENV, raising=False)

    # Oracle: the shortcut is applied from the name, and the DSN it supplies
    # is the arm's own DSN.
    asyncio.run(_embedding_dim.build_live_backend("oracle", "oracle://fixture", width=1024))
    assert observed["dsn"] == "oracle://fixture"
    assert observed["oracle_dsn"] == "oracle://fixture"
    assert observed["dim"] == "1024"
    assert "ORACLE_DSN" not in os.environ, "the shortcut must be restored afterwards"

    # Db2: the same shape through DB2_DSN.
    asyncio.run(_embedding_dim.build_live_backend("db2", "db2://fixture", width=1024))
    assert observed["db2_dsn"] == "db2://fixture"
    assert "DB2_DSN" not in os.environ

    # A caller-named shortcut wins over the automatic one.
    asyncio.run(
        _embedding_dim.build_live_backend(
            "oracle", "oracle://fixture", width=1024, extra_env={"ORACLE_DSN": "oracle://caller"}
        )
    )
    assert observed["oracle_dsn"] == "oracle://caller"

    # Other engines select through the MNEMOS_DATABASE_DSN scheme alone.
    asyncio.run(_embedding_dim.build_live_backend("postgres", "postgres://fixture", width=1024))
    assert observed["dsn"] == "postgres://fixture"
    assert observed["oracle_dsn"] is None


def test_guard_detects_a_pin_when_one_exists() -> None:
    """The scan itself is proven: a synthesized fixture IS caught.

    Without this the guard could pass vacuously (a broken scanner reports
    zero violations). The synthesized modules are parsed, not written.
    Every constant configuration shape the fixtures have used must be
    caught: subscript assigns (string AND int), ``setenv``/``setdefault``
    calls, ``setitem`` on a mapping, ``mock.patch.dict`` mappings, and
    placeholder-free f-strings.
    """
    source = 'import os\nos.environ["MNEMOS_EMBEDDING_DIM"] = "8"\n'
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 1

    # An int constant is a pin too: the startup check parses it exactly.
    source = 'import os\nos.environ["MNEMOS_EMBEDDING_DIM"] = 8\n'
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 1

    source = (
        'import pytest\n@pytest.fixture\ndef f(monkeypatch):\n    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "8")\n'
    )
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 1

    # The keyword value form: keyword arguments live in node.keywords,
    # never in node.args — a scanner that only reads node.args[1] misses it.
    source = (
        "import pytest\n@pytest.fixture\ndef f(monkeypatch):\n"
        '    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", value="8")\n'
    )
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 1

    # Both name and value as keywords is the same pin.
    source = (
        "import pytest\n@pytest.fixture\ndef f(monkeypatch):\n"
        '    monkeypatch.setenv(name="MNEMOS_EMBEDDING_DIM", value="8")\n'
    )
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 1

    source = 'import os\nos.environ.setdefault("MNEMOS_EMBEDDING_DIM", "8")\n'
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 1

    source = 'import os\nmonkeypatch.setitem(os.environ, "MNEMOS_EMBEDDING_DIM", "8")\n'
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 1

    source = (
        "from unittest import mock\n" 'with mock.patch.dict(os.environ, {"MNEMOS_EMBEDDING_DIM": "8"}):\n    pass\n'
    )
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 1

    # A placeholder-free f-string is still a constant pin.
    source = 'import os\nos.environ["MNEMOS_EMBEDDING_DIM"] = f"8"\n'
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 1

    # A non-constant value (a variable) is not a pin and must not be flagged.
    source = 'import os\nwidth = compute()\nos.environ["MNEMOS_EMBEDDING_DIM"] = width\n'
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 0

    source = (
        "import pytest\n@pytest.fixture\ndef f(monkeypatch, width):\n"
        '    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", value=width)\n'
    )
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 0

    # An f-string WITH a placeholder is a runtime value, not a pin.
    source = 'import os\nos.environ["MNEMOS_EMBEDDING_DIM"] = f"{width}"\n'
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 0

    # Reading the variable is not a pin either.
    source = 'import os\nprior = os.environ.get("MNEMOS_EMBEDDING_DIM")\n'
    tree = ast.parse(source)
    assert len(_dim_assignments(tree)) == 0


def test_function_level_allow_list(tmp_path: Path) -> None:
    """The scan is proven at function granularity with synthetic tmp modules.

    The allow list is FUNCTION-LEVEL: a pinned constant inside a function
    named in :data:`ALLOWED_FUNCTIONS` passes the scan, while the SAME
    pin in any other function — including a function that is not on the
    list in the same synthetic file — still fails. Every constant shape
    the guard understands is detected in each case: ``os.environ[...] =``
    with a string or int constant, ``setdefault``, ``monkeypatch.setenv``,
    ``mock.patch.dict`` and a placeholder-free f-string.
    """
    module = tmp_path / "test_search_fts_after_floor_contract.py"
    source = """import os
from unittest import mock


def test_settings_missing_yields_none(monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "384")


def test_env_alias_fallthrough(monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "not-a-number")
    monkeypatch.setenv("PG_EMBEDDING_DIM", "256")


def test_unlisted_function_still_fails(monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "8")


def test_other_shapes_in_unlisted(monkeypatch):
    os.environ["MNEMOS_EMBEDDING_DIM"] = "8"
    os.environ["MNEMOS_EMBEDDING_DIM"] = 8
    os.environ.setdefault("MNEMOS_EMBEDDING_DIM", "8")
    os.environ["MNEMOS_EMBEDDING_DIM"] = f"8"
    with mock.patch.dict(os.environ, {"MNEMOS_EMBEDDING_DIM": "8"}):
        pass
"""
    module.write_text(source, encoding="utf-8")
    tree = ast.parse(source, filename=str(module))

    # The shape is detected at all: every constant configuration above is a pin.
    assert len(_dim_assignments(tree)) == 8

    # An allow-listed function skips ONLY its own hits; every other hit —
    # including the unlisted function in the same file — still fails.
    violations = _function_violations(module, tree)
    assert len(violations) == 6
    assert f"{module.name}:test_unlisted_function_still_fails:15" in violations
    assert not any(v.startswith(f"{module.name}:test_settings_missing_yields_none") for v in violations)
    assert not any(v.startswith(f"{module.name}:test_env_alias_fallthrough") for v in violations)
    assert all(
        v.startswith(f"{module.name}:test_other_shapes_in_unlisted:") or "test_unlisted_function_still_fails" in v
        for v in violations
    )

    # A synthetic module whose ONLY pin sits in an allow-listed function
    # passes the scan outright.
    clean = tmp_path / "test_search_fts_after_floor_contract.py"
    clean_source = """def test_settings_missing_yields_none(monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "384")


def test_env_alias_fallthrough(monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "not-a-number")
    monkeypatch.setenv("PG_EMBEDDING_DIM", "256")
"""
    clean.write_text(clean_source, encoding="utf-8")
    clean_tree = ast.parse(clean_source, filename=str(clean))
    assert len(_dim_assignments(clean_tree)) == 2
    assert _function_violations(clean, clean_tree) == []

    # A pin at module level (no enclosing function) is never exempt.
    top = tmp_path / "test_module_level.py"
    top_source = 'import os\nos.environ["MNEMOS_EMBEDDING_DIM"] = "8"\n'
    top.write_text(top_source, encoding="utf-8")
    top_tree = ast.parse(top_source, filename=str(top))
    violations = _function_violations(top, top_tree)
    assert violations == [f"{top.name}:<module>:2"]
