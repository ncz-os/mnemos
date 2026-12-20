"""Adversarial regression coverage for the v7 extraction and static inventory."""

import subprocess
import sys

import pytest

from scripts import generate_backend_parity_matrix as parity


@pytest.mark.parametrize("first", ["oracle_audit", "oracle", "db2"])
def test_oracle_modules_import_in_either_order(first):
    subprocess.run(
        [
            sys.executable,
            "-c",
            f"import mnemos.persistence.{first}; "
            "from mnemos.persistence.oracle import OracleBackend, OracleAuditChainRepository; "
            "from mnemos.persistence.oracle_audit import OracleAuditJournalMixin; "
            "assert OracleBackend.create_journal_entry is OracleAuditJournalMixin.create_journal_entry; "
            "assert not OracleAuditChainRepository.__abstractmethods__",
        ],
        check=True,
    )


def test_parity_same_file_c3_override_and_none_stub(tmp_path):
    path = tmp_path / "backend.py"
    path.write_text("""class Root:
    @property
    def memories(self): return self.repo
class Left(Root): pass
class Right(Root):
    @property
    def memories(self): return None
class Backend(Left, Right): pass
""")
    view = parity._view_for_class(path, "Backend")
    assert not parity._property_implemented(view, ("memories",))


def test_parity_resolves_import_alias(tmp_path, monkeypatch):
    (tmp_path / "parent.py").write_text("class Parent:\n @property\n def memories(self): return self.repo\n")
    path = tmp_path / "backend.py"
    path.write_text("from parent import Parent as Renamed\nclass Backend(Renamed): pass\n")
    monkeypatch.setattr(parity, "REPO_ROOT", tmp_path)
    assert parity._property_implemented(parity._view_for_class(path, "Backend"), ("memories",))


def test_parity_does_not_claim_execution():
    rendered = parity._render_markdown([])
    assert "not behavioral parity or passing-test evidence" in rendered
    assert "fully covered" not in rendered


@pytest.mark.asyncio
async def test_benchmark_dispatches_overlapping_tasks_and_checks_count():
    from scripts.bench_sqlite_throughput_phase1 import _run_one

    result = await _run_one(12, 3, embedding_dim=8, warmup=20, readback_count=1)
    assert result["peak_in_flight_inserts"] == 3
    assert result["warmup_inserts"] == 12
    assert result["readback_total_memories"] == 24
    assert result["latency"]["n"] == 12


@pytest.mark.parametrize("change", ["constant", "import", "default", "decorator"])
def test_method_guard_rejects_changed_bindings_and_syntax(tmp_path, monkeypatch, change):
    from tools import verify_method_move as move

    before = "from math import floor\nSCALE = 2\ndef f(x=SCALE):\n return floor(x) * SCALE\n"
    after = before
    if change == "constant":
        after = after.replace("SCALE = 2", "SCALE = 3")
    if change == "import":
        after = after.replace("from math import floor", "from math import ceil as floor")
    if change == "default":
        after = after.replace("x=SCALE", "x=3")
    if change == "decorator":
        after = after.replace("def f", "@staticmethod\ndef f")
    (tmp_path / "new.py").write_text(after)
    (tmp_path / "old.py").write_text("")
    monkeypatch.setattr(move, "REPO_ROOT", tmp_path)

    def read(ref, path):
        if path == "old.py":
            return before
        raise subprocess.CalledProcessError(1, ["git"])

    monkeypatch.setattr(move, "_read_git_file", read)
    result = move.check_symbol(
        symbol="f", before_ref="base", before_file="old.py", after_file="new.py", before_class=None, after_class=None
    )
    assert not result.passed


@pytest.mark.parametrize(
    ("body", "supported"),
    [
        ("pass", False),
        ("return None", False),
        ('"Unlike a stub this never raises BackendCapabilityMissing"; return self.repo', True),
        ("raise NotImplementedError()", False),
    ],
)
def test_parity_accessor_body_not_docstrings(tmp_path, body, supported):
    path = tmp_path / "backend.py"
    path.write_text("class Backend:\n @property\n def memories(self):\n  " + body + "\n")
    assert parity._property_implemented(parity._view_for_class(path, "Backend"), ("memories",)) is supported


# ---------------------------------------------------------------------------
# Backlog section 6 (2026-10-17): the webhooks row was keyed on the runtime
# ``supports_webhooks`` flag, so every backend that implements
# WebhookRepository *without* a dedicated flag (sqlite, mysql, mariadb,
# oracle, db2) read "test candidate, no surface". The fix re-keys the row
# on the facade's ``.webhooks`` accessor. These negative tests pin the
# detector so the regression cannot silently return: a facade with the
# property must be detected; a facade whose property returns None / raises
# (the stub contract) must NOT be detected; a facade with no property at
# all must NOT be detected.
# ---------------------------------------------------------------------------


def test_webhook_detector_detects_facade_with_real_repo(tmp_path):
    """A facade exposing a working ``.webhooks`` repo counts as surface —
    even when the backend has NO ``supports_webhooks`` class attribute
    (the facade-less direct-ABC shape that the old flag-keyed row missed).
    """
    path = tmp_path / "backend.py"
    path.write_text(
        "class Backend:\n"
        "    supports_webhooks = False\n"
        "    @property\n"
        "    def webhooks(self):\n"
        "        return self._webhooks\n"
    )
    view = parity._view_for_class(path, "Backend")
    assert parity._property_implemented(view, ("webhooks",)) is True


def test_webhook_detector_rejects_none_stub(tmp_path):
    """A ``.webhooks`` property that returns None is the documented stub
    contract (no repository wired) — it must NOT count as surface.
    """
    path = tmp_path / "backend.py"
    path.write_text(
        "class Backend:\n"
        "    @property\n"
        "    def webhooks(self):\n"
        "        return None\n"
    )
    view = parity._view_for_class(path, "Backend")
    assert parity._property_implemented(view, ("webhooks",)) is False


def test_webhook_detector_rejects_raising_stub(tmp_path):
    """A ``.webhooks`` property that unconditionally raises
    NotImplementedError / BackendCapabilityMissing is a stub — must NOT
    count as surface.
    """
    path = tmp_path / "backend.py"
    path.write_text(
        "class Backend:\n"
        "    @property\n"
        "    def webhooks(self):\n"
        "        raise NotImplementedError('no webhooks here')\n"
    )
    view = parity._view_for_class(path, "Backend")
    assert parity._property_implemented(view, ("webhooks",)) is False


def test_webhook_detector_rejects_absent_property(tmp_path):
    """A facade that defines no ``.webhooks`` property at all must NOT
    count as surface — the detector must not invent coverage.
    """
    path = tmp_path / "backend.py"
    path.write_text(
        "class Backend:\n"
        "    supports_webhooks = False\n"
        "    @property\n"
        "    def memories(self):\n"
        "        return self._memories\n"
    )
    view = parity._view_for_class(path, "Backend")
    assert parity._property_implemented(view, ("webhooks",)) is False


def test_webhooks_row_is_facade_keyed_not_flag_keyed():
    """Regression pin for the backlog-section-6 false-negative: the
    webhooks capability must be keyed on the facade ``webhooks`` accessor,
    not on the ``supports_webhooks`` flag. If this drifts back to
    ``flag`` / ``supports_webhooks`` the four facade-backed repositories
    silently disappear from the matrix again.
    """
    webhooks = next(c for c in parity._capabilities() if c.id == "webhooks")
    assert webhooks.impl_kind == "webhook_repo"
    assert "webhooks" in webhooks.impl_property
    assert "supports_webhooks" not in webhooks.impl_property


@pytest.mark.asyncio
async def test_benchmark_cancels_workers_and_removes_db_on_insert_failure(monkeypatch, tmp_path):
    from scripts import bench_sqlite_throughput_phase1 as bench
    from mnemos.persistence.sqlite import SqliteMemoryRepository

    db_dir = tmp_path / "database"
    db_dir.mkdir()
    monkeypatch.setattr(bench.tempfile, "mkdtemp", lambda **kw: str(db_dir))

    async def fail(*args, **kwargs):
        raise RuntimeError("injected insert failure")

    monkeypatch.setattr(SqliteMemoryRepository, "insert_memory", fail)
    with pytest.raises(RuntimeError, match="injected insert failure"):
        await bench._run_one(12, 3, embedding_dim=8, warmup=0, readback_count=1)
    assert not db_dir.exists()


# ---------------------------------------------------------------------------
# NG-MN-14 (2026-11): rule D must couple both signals in the SAME test
# function.  A zero-arg global invariant (e.g.
# ``test_acl_default_cache_is_disabled()``) sharing a file with an
# unrelated ``test_postgres_*`` helper used to flip backend cells to
# "surface + test candidate" with no backend coverage — the postgres
# acl/ledger false greens.  These pin the coupling both ways: zero-arg
# fails, fixture-taking passes.
# ---------------------------------------------------------------------------


def test_parity_rule_d_requires_fixture_on_capability_fn(tmp_path):
    """Zero-arg capability fn + unrelated backend-prefixed fn => no match."""
    path = tmp_path / "test_mixed.py"
    path.write_text(
        "def test_acl_default_cache_is_disabled():\n"
        "    pass\n"
        "\n"
        "\n"
        "def test_postgres_upgrade_psql_command_is_well_formed():\n"
        "    pass\n"
    )
    assert parity._test_file_matches(path, "postgres", "acl") is False


def test_parity_rule_d_accepts_fixture_taking_capability_fn(tmp_path):
    """Capability fn with a fixture + backend-prefixed fn => match."""
    path = tmp_path / "test_mixed.py"
    path.write_text(
        "def test_acl_grant_roundtrip(backend_case):\n"
        "    pass\n"
        "\n"
        "\n"
        "def test_postgres_transactional_uses_pool():\n"
        "    pass\n"
    )
    assert parity._capability_referencing_fn_takes_fixture(
        __import__("ast").parse(path.read_text()), "acl", backend="postgres"
    ) is True


# ---------------------------------------------------------------------------
# V8 CROSS-T07: capability reporting must resolve inherited behaviour and
# per-operation support honestly, and the generator must fail on a false
# capability or a newly unsupported method. These fixtures pin the four-way
# split (repository presence vs per-operation support vs delivery readiness
# vs live evidence) and the inherited-binding resolution underneath it.
# ---------------------------------------------------------------------------


@pytest.fixture
def isolated_persistence_dir(tmp_path, monkeypatch):
    """Point the generator's persistence scan at an empty tmp dir.

    ``_declared_classes`` globs ``PERSISTENCE_DIR`` and caches the result, so
    each fixture seeds that dir with its own modules and clears the cache to
    keep fixtures isolated from the real package and from each other.
    """
    pdir = tmp_path / "persistence"
    pdir.mkdir()
    monkeypatch.setattr(parity, "PERSISTENCE_DIR", pdir)
    monkeypatch.setattr(parity, "_DECLARED_CLASSES_CACHE", None)
    yield pdir
    # Leave no cross-test cache behind.
    monkeypatch.setattr(parity, "_DECLARED_CLASSES_CACHE", None)


def _ast_body(source: str, class_name: str, method: str):
    import ast

    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            for stmt in node.body:
                if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)) and stmt.name == method:
                    return stmt
    raise AssertionError(f"{class_name}.{method} not found")


def test_stub_body_treats_named_unsupported_raise_as_stub():
    """``self._unsupported(...)`` is the named placeholder, not real work."""
    src = (
        "class R:\n"
        "    async def upsert(self, x):\n"
        "        raise self._unsupported('upsert')\n"
    )
    assert parity._is_stub_body(_ast_body(src, "R", "upsert")) is True


def test_stub_body_treats_not_implemented_error_as_stub():
    src = "class R:\n    async def upsert(self, x):\n        raise NotImplementedError('upsert')\n"
    assert parity._is_stub_body(_ast_body(src, "R", "upsert")) is True


def test_stub_body_treats_guard_raise_plus_work_as_real():
    """A guard raise followed by real work is an implementation, not a stub."""
    src = (
        "class R:\n"
        "    async def upsert(self, x):\n"
        "        if x is None:\n"
        "            raise ValueError('x required')\n"
        "        return self._pool.execute(x)\n"
    )
    assert parity._is_stub_body(_ast_body(src, "R", "upsert")) is False


def test_resolve_members_finds_inherited_real_methods(isolated_persistence_dir):
    """A subclass that declares nothing still *serves* its parent's methods."""
    (isolated_persistence_dir / "parent.py").write_text(
        "class ParentRepo:\n"
        "    async def op_one(self):\n"
        "        return self._pool.execute('one')\n"
        "    async def op_two(self):\n"
        "        return self._pool.execute('two')\n"
        "class StubOnly:\n"
        "    async def op_three(self):\n"
        "        return None\n"
        "class ChildRepo(ParentRepo, StubOnly):\n"
        "    pass\n"
    )
    methods, stubs, owners = parity._resolve_members("ChildRepo")
    assert {"op_one", "op_two", "op_three"} <= methods
    assert "op_one" not in stubs and "op_two" not in stubs
    assert "op_three" in stubs
    # Ownership names the declaring class, not the subclass.
    assert owners["op_one"] == "ParentRepo"
    assert owners["op_three"] == "StubOnly"


def test_resolve_members_subclass_override_wins_over_stub(isolated_persistence_dir):
    """A subclass overriding an inherited stub is real, not a stub."""
    (isolated_persistence_dir / "parent.py").write_text(
        "class Base:\n"
        "    async def op(self):\n"
        "        return None\n"
        "class Child(Base):\n"
        "    async def op(self):\n"
        "        return self._pool.execute('op')\n"
    )
    methods, stubs, owners = parity._resolve_members("Child")
    assert "op" in methods
    assert "op" not in stubs
    assert owners["op"] == "Child"


def test_mro_shallowest_first_and_terminates_on_unknown_base():
    declared = {"C": ("c.py", ("B",)), "B": ("b.py", ("A",)), "A": ("a.py", ())}

    assert parity._mro("C", declared) == ("C", "B", "A")
    # An undeclared base name ends the walk instead of raising.
    assert parity._mro("X", declared) == ("X",)


def test_mro_guards_cycles():
    declared = {"A": ("a.py", ("B",)), "B": ("b.py", ("A",))}
    order = parity._mro("A", declared)
    assert order[0] == "A"
    assert order.count("A") == 1


def test_is_facade_no_op_finds_nested_class_definition():
    """A facade whose class body is nested is still inspected for no-ops."""
    path_src = (
        "def factory():\n"
        "    class Backend:\n"
        "        def set_suppress_version_snapshot(self):\n"
        "            return None\n"
        "    return Backend\n"
    )

    view = parity._ClassView(raw_source=path_src)
    view.method_names.add("set_suppress_version_snapshot")
    view.member_owner["set_suppress_version_snapshot"] = "Backend"
    view.class_sources["Backend"] = path_src
    assert parity._is_facade_no_op(view, "set_suppress_version_snapshot") is True


def test_cell_treats_named_gaps_as_unsupported():
    """A cell with missing/stubbed/no-op operations is not 'supported'."""
    cell = parity.Cell(
        capability="versions",
        backend="postgres",
        implemented=True,
        tested=True,
        operation_support=False,
        partial_ops=("fetch_memory_head_checks",),
    )
    assert cell.implemented is False
    assert "missing: fetch_memory_head_checks" in cell.detail
    assert cell.label == "? test candidate, no surface"


def test_cell_post_init_falls_back_to_implemented():
    cell = parity.Cell(capability="x", backend="sqlite", implemented=True, tested=False)
    assert cell.repository_present is True
    assert cell.operation_support is True
    assert cell.delivery_ready is True
    assert cell.live_evidence is False


def test_build_matrix_skipped_tests_are_not_live_evidence(monkeypatch):
    """A skipped test candidate never becomes a *verified* cell."""
    cells = parity._build_matrix()
    assert cells, "matrix must be non-empty"
    # ``tested`` is a static candidate; ``live_evidence`` requires an actual
    # run and must never be set by the offline generator.
    assert all(cell.live_evidence is False for cell in cells)


def test_false_capability_offenders_flags_claimed_but_unsupported(monkeypatch, isolated_persistence_dir):
    """A backend that advertises a capability without serving it is an offender."""
    cap = parity.Capability(
        id="fakecap",
        label="fakecap",
        test_keyword="fakecap",
        impl_kind="capability_details",
        impl_property=("JOURNAL_CAPABILITY",),
        facade_methods=("create_journal_entry",),
    )
    monkeypatch.setattr(parity, "_capabilities", lambda: (cap,))
    monkeypatch.setattr(parity, "BACKENDS", ("sqlite",))
    # Backend advertises journal but lacks the method entirely -> false claim.
    view = parity._ClassView(raw_source="class B:\n    pass\n")
    monkeypatch.setattr(parity, "_get_backend_view", lambda backend: view)
    # Force the claim truthy for the detail name.
    monkeypatch.setattr(parity, "_capability_details_implemented", lambda v, d: True)
    offenders = parity._false_capability_offenders()
    assert any("sqlite" in o and "create_journal_entry" in o for o in offenders)


def test_false_capability_offenders_ignores_unclaimed_capability(monkeypatch):
    """No claim => no false claim: absence stays an honest report."""
    cap = parity.Capability(
        id="fakecap",
        label="fakecap",
        test_keyword="fakecap",
        impl_kind="capability_details",
        impl_property=("JOURNAL_CAPABILITY",),
        facade_methods=("create_journal_entry",),
    )
    monkeypatch.setattr(parity, "_capabilities", lambda: (cap,))
    monkeypatch.setattr(parity, "BACKENDS", ("sqlite",))
    view = parity._ClassView(raw_source="class B:\n    pass\n")
    monkeypatch.setattr(parity, "_get_backend_view", lambda backend: view)
    monkeypatch.setattr(parity, "_capability_details_implemented", lambda v, d: False)
    assert parity._false_capability_offenders() == []


def test_main_fails_on_false_capability(monkeypatch, tmp_path, isolated_persistence_dir):
    """``main`` exits non-zero when a false capability is detected."""
    monkeypatch.setattr(parity, "_build_matrix", lambda: [])
    monkeypatch.setattr(parity, "_false_capability_offenders", lambda: ["sqlite: claims journal but lacks create_journal_entry()"])
    monkeypatch.setattr(parity, "OUTPUT_PATH", tmp_path / "BACKEND_PARITY.md")
    assert parity.main([]) == 1


def test_generate_real_matrix_has_inherited_journal_on_mariadb():
    """Live-tree regression: MariaDB journal reports inherited MysqlBackend code."""
    cells = parity._build_matrix()
    mariadb_journal = next(c for c in cells if c.capability == "journal" and c.backend == "mariadb")
    mariadb_ledger = next(c for c in cells if c.capability == "ledger" and c.backend == "mariadb")
    assert mariadb_journal.repository_present is True
    assert "create_journal_entry from MysqlBackend" in mariadb_journal.inherited
    assert mariadb_ledger.repository_present is True
    assert "record_usage_ledger from MysqlBackend" in mariadb_ledger.inherited


def test_generate_real_matrix_version_history_serves_the_fence_operation_everywhere():
    """Live tree: every backend serves the version-snapshot fence operation."""
    for cell in parity._build_matrix():
        if cell.capability == "versions":
            assert cell.operation_support is True, cell.backend
            assert not any("set_suppress_version_snapshot" in entry for entry in cell.partial_ops), cell.backend


def test_generate_real_matrix_version_history_names_missing_ops(monkeypatch):
    """A version row names the operation the contract declares but a backend lacks.

    All six live backends serve ``set_suppress_version_snapshot`` now, so the
    gap is synthesized: the member resolver stops reporting that method and the generator
    must name it and withdraw operation support.
    """
    original = parity._resolve_members

    def without_fence(class_name):
        methods, stubs, owners = original(class_name)
        return methods - {"set_suppress_version_snapshot"}, stubs, owners

    assert "set_suppress_version_snapshot" in original(
        parity._wired_repository_class("postgres", "MemoryRepository")[1]
    )[0]
    monkeypatch.setattr(parity, "_resolve_members", without_fence)
    cells = parity._build_matrix()
    postgres_versions = next(c for c in cells if c.capability == "versions" and c.backend == "postgres")
    assert postgres_versions.operation_support is False
    assert any("set_suppress_version_snapshot" in entry for entry in postgres_versions.partial_ops)


def test_generate_real_matrix_is_deterministic():
    """The generator is a pure function of the tree: two runs agree."""
    first = parity._render_markdown(parity._build_matrix())
    second = parity._render_markdown(parity._build_matrix())
    assert first == second


# ---------------------------------------------------------------------------
# Review follow-up: the no-op / stub scanners must agree with each other and
# with the declared-class index, and capability_details must resolve each
# operation rather than hardcoding the verdict. Each test pins one defect the
# first pass shipped; all of them fail against the pre-fix generator.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "body",
    ["pass", "...", "return", "return None", "raise NotImplementedError('x')", "raise self._unsupported('x')"],
)
def test_is_facade_no_op_matches_stub_body_definition(tmp_path, body):
    """Every body ``_is_stub_body`` calls a stub is also a facade no-op.

    The first pass decided no-ops with a bespoke ``return None``-only test,
    so ``def m(self): pass`` read as a real implementation here while the
    stub scanner called it a stub. Both now use ``_is_stub_body``.
    """
    path = tmp_path / "m.py"
    path.write_text(f"class Backend:\n    def m(self):\n        {body}\n")
    view = parity._view_for_class(path, "Backend")
    assert parity._is_facade_no_op(view, "m") is True


def test_is_facade_no_op_rejects_real_body(tmp_path):
    path = tmp_path / "m.py"
    path.write_text("class Backend:\n    def m(self):\n        return self._run()\n")
    view = parity._view_for_class(path, "Backend")
    assert parity._is_facade_no_op(view, "m") is False


def test_methods_in_source_finds_nested_class():
    """``_methods_in_source`` uses ``ast.walk`` so a nested class is found.

    A ``tree.body``-only scan returned an empty set for a class nested in a
    function, which made every method of that class read as a missing
    operation.
    """
    src = "def factory():\n    class Backend:\n        def op(self):\n            return 1\n"
    assert parity._methods_in_source(src, "Backend") == {"op"}


def test_stub_methods_in_source_finds_nested_class():
    src = "def factory():\n    class Backend:\n        def op(self):\n            pass\n"
    assert parity._stub_methods_in_source(src, "Backend") == {"op"}


def test_parents_in_source_skips_non_name_bases():
    """Only bare names are base links; a generic subscript is not a class."""
    src = "class Backend(Generic[T], Mixin):\n    pass\n"
    assert parity._parents_in_source(src, "Backend") == ("Mixin",)


def test_mro_is_iterative_for_deep_chains():
    """A long inheritance chain resolves without hitting the recursion limit."""
    deep = 5000
    declared = {f"C{i}": ("f.py", (() if i == 0 else (f"C{i - 1}",))) for i in range(deep)}
    order = parity._mro(f"C{deep - 1}", declared)
    assert order[0] == f"C{deep - 1}"
    assert order[-1] == "C0"
    assert len(order) == deep


def test_resolve_members_override_stub_with_real_and_real_with_stub(isolated_persistence_dir):
    """Both override directions agree with the winning binding.

    A subclass overriding a stub with real work is real; a subclass
    overriding real work with ``pass`` is a stub. The two scanners reading
    the same class body must not disagree.
    """
    (isolated_persistence_dir / "repos.py").write_text(
        "class RealBase:\n"
        "    async def op(self):\n"
        "        return self._pool.execute('op')\n"
        "class StubBase:\n"
        "    async def op(self):\n"
        "        return None\n"
        "class RealChildOfStub(StubBase):\n"
        "    async def op(self):\n"
        "        return self._pool.execute('op')\n"
        "class PassChildOfReal(RealBase):\n"
        "    async def op(self):\n"
        "        pass\n"
    )
    methods, stubs, owners = parity._resolve_members("RealChildOfStub")
    assert "op" in methods and "op" not in stubs and owners["op"] == "RealChildOfStub"

    methods, stubs, owners = parity._resolve_members("PassChildOfReal")
    assert "op" in methods and "op" in stubs and owners["op"] == "PassChildOfReal"


def test_capability_details_resolves_op_support_from_methods(monkeypatch):
    """``op_support`` follows the operations, not a hardcoded ``False``.

    The first pass pinned ``op_support = False`` for every
    ``capability_details`` row, so an advertised capability backed by real
    methods still read as unsupported. The verdict must come from the
    resolved operations and the claim together.
    """
    cap = parity.Capability(
        id="journal",
        label="journal",
        test_keyword="journal",
        impl_kind="capability_details",
        impl_property=("JOURNAL_CAPABILITY",),
        facade_methods=("create_journal_entry",),
    )
    view = parity._ClassView(
        raw_source="class Backend:\n    def create_journal_entry(self):\n        return self._run()\n"
    )
    view.method_names.add("create_journal_entry")
    view.member_owner["create_journal_entry"] = "Backend"
    view.class_sources["Backend"] = view.raw_source
    monkeypatch.setattr(parity, "_get_backend_view", lambda backend: view)
    monkeypatch.setitem(parity.BACKEND_CLASSES, "backend", ("mnemos.persistence.backend", "Backend"))

    # Advertised + real method -> supported.
    monkeypatch.setattr(parity, "_capability_details_implemented", lambda v, d: True)
    cell = parity._build_cell(cap, "backend")
    assert cell.repository_present is True
    assert cell.operation_support is True
    assert cell.delivery_ready is True

    # Real method but unadvertised -> present code, not support.
    monkeypatch.setattr(parity, "_capability_details_implemented", lambda v, d: False)
    cell = parity._build_cell(cap, "backend")
    assert cell.repository_present is True
    assert cell.operation_support is False
    assert cell.delivery_ready is False


def test_capability_details_names_no_op_method(monkeypatch):
    """A declared facade method that collapses to a no-op is named as stubbed."""
    cap = parity.Capability(
        id="journal",
        label="journal",
        test_keyword="journal",
        impl_kind="capability_details",
        impl_property=("JOURNAL_CAPABILITY",),
        facade_methods=("create_journal_entry",),
    )
    view = parity._ClassView(
        raw_source="class Backend:\n    def create_journal_entry(self):\n        pass\n"
    )
    view.method_names.add("create_journal_entry")
    view.member_owner["create_journal_entry"] = "Backend"
    view.class_sources["Backend"] = view.raw_source
    monkeypatch.setattr(parity, "_get_backend_view", lambda backend: view)
    monkeypatch.setitem(parity.BACKEND_CLASSES, "backend", ("mnemos.persistence.backend", "Backend"))
    monkeypatch.setattr(parity, "_capability_details_implemented", lambda v, d: True)
    cell = parity._build_cell(cap, "backend")
    assert "create_journal_entry" in cell.stubbed_ops
    assert cell.operation_support is False


def test_real_matrix_capability_details_operation_support_is_resolved():
    """Live tree: op_support on advertised rows is True, unadvertised is False.

    Pins the resolved verdict on real code: the journal capability is
    advertised on sqlite/oracle/db2 (so support is True) but not on
    mysql/mariadb (so support stays False while the inherited code is still
    reported through ``inherited``).
    """
    cells = {c.backend: c for c in parity._build_matrix() if c.capability == "journal"}
    assert cells["sqlite"].operation_support is True
    assert cells["oracle"].operation_support is True
    assert cells["db2"].operation_support is True
    for backend in ("mysql", "mariadb"):
        assert cells[backend].repository_present is True
        assert cells[backend].operation_support is False


# ---------------------------------------------------------------------------
# Second review: sessions resolves per-operation, the accessor-owner note is
# kept, and a property that is not a plain FunctionDef does not crash the scan.
# ---------------------------------------------------------------------------


def test_sessions_row_resolves_repository_operations():
    """The sessions row enumerates ``SessionsRepository``, not just its accessor.

    A row keyed only on the facade accessor credits the whole repository from
    one property. Resolving the ABC's operations is what lets a session method
    that renders nothing be named instead of counted as support.
    """
    cells = {c.backend: c for c in parity._build_matrix() if c.capability == "sessions"}
    # Updated 2026-12-03: the MySQL family now serves ``.sessions`` through
    # ``MysqlSessionsRepository``, so every engine resolves the repository.
    for backend in ("sqlite", "postgres", "oracle", "db2", "mysql", "mariadb"):
        assert cells[backend].repository_present is True
        assert cells[backend].operation_support is True


def test_sessions_accessor_inherited_on_db2_is_named():
    """Db2 inherits the ``.sessions`` accessor from Oracle; the row says so."""
    cell = next(c for c in parity._build_matrix() if c.capability == "sessions" and c.backend == "db2")
    assert "sessions from OracleBackend" in cell.inherited


def test_sessions_named_operation_missing_is_not_support(monkeypatch, isolated_persistence_dir):
    """A wired sessions repository missing an ABC operation is not support."""
    (isolated_persistence_dir / "sess.py").write_text(
        "class SessionsRepository:\n"
        "    async def create_session(self, tx):\n"
        "        return self._pool.execute('c')\n"
        "class OracleSessionsRepository(SessionsRepository):\n"
        "    async def create_session(self, tx):\n"
        "        return None\n"
    )
    monkeypatch.setitem(parity.REPOSITORY_OPERATIONS, "SessionsRepository", ("create_session",))
    view = parity._ClassView(
        raw_source="class Backend:\n    async def open(self):\n        return OracleSessionsRepository()\n"
    )
    monkeypatch.setattr(parity, "_get_backend_view", lambda backend: view)
    inherited, missing, stubbed = parity._resolve_repository_operations(view, "backend", "SessionsRepository")
    assert stubbed == ("create_session",)
    assert missing == ()


def test_property_implemented_in_tolerates_non_function_node():
    """A stored property body that is not a ``FunctionDef`` never crashes.

    ``property_fget_bodies`` normally holds an unparsed function definition;
    a malformed or differently-shaped entry must be treated as "not proven a
    stub" rather than raising ``AttributeError`` from ``_is_stub_body``.
    """
    view = parity._ClassView()
    view.property_fget_bodies["sessions"] = "return self.repo\n"
    view.member_owner["sessions"] = "Backend"
    # A bare ``return`` statement is not a FunctionDef: the scan skips it and
    # reports "not implemented", rather than raising.
    assert parity._property_implemented_in(view, ("sessions",), "Backend") is False


def test_registry_missing_operations_are_named(monkeypatch, isolated_persistence_dir):
    """A wired registry repository missing ABC operations names them, not support.

    The live tree currently satisfies every ``ModelRegistryRepository``
    operation on the backend that wires one, so this fixture supplies the
    missing-operation shape directly: the row must report the absent
    operations and refuse to call the repository supported.
    """
    (isolated_persistence_dir / "registry.py").write_text(
        "class ModelRegistryRepository:\n"
        "    pass\n"
        "class RegistryRepo(ModelRegistryRepository):\n"
        "    async def upsert_model(self, tx):\n"
        "        return self._pool.execute('u')\n"
        "    async def list_models(self, tx):\n"
        "        return self._pool.execute('l')\n"
    )
    monkeypatch.setitem(
        parity.REPOSITORY_OPERATIONS,
        "ModelRegistryRepository",
        ("upsert_model", "list_models", "export_snapshot"),
    )
    # The operation sets are loaded from ``base.py`` once per process; pin the
    # loader off so the fixture's operation list is the one under test.
    monkeypatch.setattr(parity, "_REPOSITORY_OPERATIONS_LOADED", True)
    view = parity._ClassView(
        raw_source="class Backend:\n    async def open(self):\n        return RegistryRepo()\n"
    )
    monkeypatch.setattr(parity, "_get_backend_view", lambda backend: view)
    inherited, missing, stubbed = parity._resolve_repository_operations(view, "backend", "ModelRegistryRepository")
    assert missing == ("export_snapshot",)
    assert stubbed == ()


# ---------------------------------------------------------------------------
# Third review: Python rebinding semantics and inherited-tuple uniqueness.
# ---------------------------------------------------------------------------


def test_is_facade_no_op_honours_last_duplicate_definition():
    """A duplicate ``def`` binds to the last one, matching Python's semantics.

    Returning on the first match would read a class whose final ``m`` renders
    nothing as real work (or the reverse). The check follows the binding the
    interpreter would install.
    """
    last_is_stub = (
        "class B:\n"
        "    def m(self):\n"
        "        return 1\n"
        "    def m(self):\n"
        "        pass\n"
    )
    view = parity._ClassView()
    view.method_names.add("m")
    view.member_owner["m"] = "B"
    view.class_sources["B"] = last_is_stub
    assert parity._is_facade_no_op(view, "m") is True

    last_is_real = (
        "class B:\n"
        "    def m(self):\n"
        "        pass\n"
        "    def m(self):\n"
        "        return 1\n"
    )
    view2 = parity._ClassView()
    view2.method_names.add("m")
    view2.member_owner["m"] = "B"
    view2.class_sources["B"] = last_is_real
    assert parity._is_facade_no_op(view2, "m") is False


def test_merge_unique_deduplicates_every_group():
    """``_merge_unique`` keeps order and never emits a repeated entry.

    The inherited note is comma-joined, so a name that appears in two groups
    (or twice within one) must collapse to a single piece of evidence.
    """
    merged = parity._merge_unique(
        ("a from X", "b from Y"),
        ("a from X", "c from Z"),
        ("b from Y",),
    )
    assert merged == ("a from X", "b from Y", "c from Z")


def test_build_matrix_inherited_notes_are_unique():
    """No live cell repeats an entry in its inherited evidence."""
    for cell in parity._build_matrix():
        assert len(set(cell.inherited)) == len(cell.inherited), cell.capability
