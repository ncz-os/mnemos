from __future__ import annotations

import asyncio
import ast
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from mnemos.api.routes.admin import _OAUTH_PROVIDER_UPDATE_COLUMNS
from mnemos.api.routes import admin
from mnemos.core import lifecycle
from mnemos.db import portability_repo
from mnemos.installer.__main__ import _resolved_path_within_base
from mnemos.persistence import federation_journal, postgres
from mnemos.portability.charon import _read_jsonl, _resolve_bundle_path
from scripts.oracle_to_postgres_copy import qi

# Repository root, anchored to this test file so the read-only file assertions
# work regardless of the process CWD (pytest may be invoked from any dir).
_REPO_ROOT = Path(__file__).resolve().parents[1]


def _repo_file(relative: str) -> Path:
    return _REPO_ROOT / relative


def test_oauth_provider_update_columns_match_request_fields():
    from mnemos.domain.models import OAuthProviderUpdateRequest

    assert _OAUTH_PROVIDER_UPDATE_COLUMNS == set(OAuthProviderUpdateRequest.model_fields)
    assert "name" not in _OAUTH_PROVIDER_UPDATE_COLUMNS


def test_oauth_provider_update_rejects_unlisted_model_keys(monkeypatch):
    monkeypatch.setattr(admin, "require_write_allowed", lambda: None)
    monkeypatch.setattr(admin, "require_postgres_pool_or_503", lambda **_kwargs: None)

    class Request:
        def model_dump(self):
            return {"display_name": "Provider", "unlisted": "value"}

    with pytest.raises(admin.HTTPException) as exc:
        asyncio.run(admin.update_oauth_provider("provider", Request(), None))
    assert exc.value.status_code == 422


def test_lifecycle_filter_identifiers_are_fixed_and_bound():
    assert lifecycle._SEARCH_FILTER_COLUMNS == (
        "category",
        "subcategory",
        "source_provider",
        "source_model",
        "source_agent",
        "namespace",
    )
    assert lifecycle._SEARCH_FILTER_COLUMN_ALLOWLIST == frozenset(lifecycle._SEARCH_FILTER_COLUMNS)


@pytest.mark.parametrize("module", [portability_repo, postgres])
def test_sidecar_sql_shapes_accept_literals_and_reject_other_identifiers(module):
    assert module._SIDECAR_COLUMNS_RE.fullmatch("id, memory_id, owner_id")
    assert module._SIDECAR_COLUMNS_RE.fullmatch("id::text AS id, memory_id")
    assert not module._SIDECAR_COLUMNS_RE.fullmatch("unlisted-column")

    async def execute_invalid_table():
        await module._fetch_sidecar(
            None,
            table="unlisted_table",
            columns="id",
            memory_id_column="memory_id",
            memory_ids=[],
            effective_owner=None,
            effective_ns=None,
            bound_to_memories=False,
            hard_limit="12",
        )

    with pytest.raises(ValueError):
        asyncio.run(execute_invalid_table())


def test_sidecar_call_sites_use_allowlisted_literals():
    assert portability_repo._SIDECAR_TABLES == {"kg_triples", "memory_versions", "memory_compressed_variants"}
    assert postgres._SIDECAR_TABLES == {"kg_triples", "memory_versions", "memory_compressed_variants"}
    for module, relative in (
        (portability_repo, "mnemos/db/portability_repo.py"),
        (postgres, "mnemos/persistence/postgres.py"),
    ):
        tree = ast.parse(_repo_file(relative).read_text(encoding="utf-8"))
        # Match both bare ``_fetch_sidecar(...)`` and bound ``self._fetch_sidecar(...)``
        # / ``repo._fetch_sidecar(...)`` attribute calls.
        calls = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and (
                (isinstance(node.func, ast.Name) and node.func.id == "_fetch_sidecar")
                or (isinstance(node.func, ast.Attribute) and node.func.attr == "_fetch_sidecar")
            )
        ]
        assert calls, f"no _fetch_sidecar call sites found in {relative}"
        for call in calls:
            keywords = {keyword.arg: keyword.value for keyword in call.keywords}
            for required in ("table", "columns", "memory_id_column"):
                assert isinstance(keywords[required], ast.Constant)
            table = keywords["table"].value
            columns = keywords["columns"].value
            memory_id_column = keywords["memory_id_column"].value
            order_by = keywords["order_by"].value if "order_by" in keywords else None
            if "order_by" in keywords:
                assert isinstance(keywords["order_by"], ast.Constant)
            # Every literal must actually pass the runtime allow-lists, so a
            # call-site/allow-list mismatch fails in CI rather than in
            # production.
            assert table in module._SIDECAR_TABLES, (relative, call.lineno, table)
            assert memory_id_column == "memory_id", (relative, call.lineno)
            assert module._SIDECAR_COLUMNS_RE.fullmatch(columns), (relative, call.lineno)
            assert order_by is None or order_by == "memory_id ASC, branch ASC, version_num ASC"


@pytest.mark.parametrize("module", [portability_repo, postgres])
def test_sidecar_limit_is_integer_and_values_remain_bound(module):
    class Connection:
        sql = None
        params = None

        async def fetch(self, sql, *params):
            self.sql = sql
            self.params = params
            return []

    connection = Connection()

    async def execute():
        await module._fetch_sidecar(
            connection,
            table="kg_triples",
            columns="id, memory_id",
            memory_id_column="memory_id",
            memory_ids=["memory-1"],
            effective_owner="owner-1",
            effective_ns=None,
            bound_to_memories=True,
            hard_limit="4",
        )

    asyncio.run(execute())
    assert connection.sql.endswith("LIMIT 5")
    assert "memory-1" not in connection.sql
    assert connection.params[-1] == "owner-1"


def test_federation_placeholder_count_tracks_identifier_count():
    assert federation_journal._JOURNAL_EMBEDDING_FRAGMENTS == {
        (
            "VEC_ToText(journal_embedding.embedding)",
            " LEFT JOIN memory_embeddings journal_embedding ON journal_embedding.memory_id = m.id",
        ),
        ("FROM_VECTOR(m.embedding)", ""),
    }
    for identifiers in ([], ["a"], ["a", "b", "c"]):
        placeholders = federation_journal._id_placeholders(identifiers)
        assert placeholders.count("?") == len(identifiers)


def test_real_federation_repositories_are_allowlisted():
    # The projection guard must accept every projection a real backend
    # advertises; otherwise a genuinely-supported backend would fail every
    # include_embedding read at runtime. Assert against the actual repository
    # classes, not just the constant.
    from mnemos.persistence.mariadb import MariadbFederationRepository
    from mnemos.persistence.mysql import MysqlFederationRepository

    for repo in (MariadbFederationRepository, MysqlFederationRepository):
        sql = repo._journal_embedding_sql
        join = getattr(repo, "_journal_embedding_join", "")
        assert (sql, join) in federation_journal._JOURNAL_EMBEDDING_FRAGMENTS, repo


def test_unlisted_federation_projection_is_rejected():
    repo = SimpleNamespace(_journal_embedding_sql="(select 1)", _journal_embedding_join="")

    class Ops:
        dialect = "mysql"

        async def fetchall(self, query, *params):
            pytest.fail("the query must follow projection validation")

    with pytest.raises(ValueError, match="Unsupported journal embedding projection"):
        asyncio.run(
            federation_journal._current_states(Ops(), ["mem-1"], repo=repo, include_embedding=True)
        )


def test_federation_embedding_fragment_defaults_to_empty_join():
    # A backend that projects an embedding (MySQL ``FROM_VECTOR``) may omit
    # ``_journal_embedding_join`` entirely; the check must treat the missing
    # attribute as the empty-string fragment, not reject it as unsupported.
    repo = SimpleNamespace(_journal_embedding_sql="FROM_VECTOR(m.embedding)")

    class Ops:
        dialect = "mysql"

        async def fetchall(self, query, *params):
            assert "FROM_VECTOR(m.embedding) AS journal_embedding_value" in query
            assert params == ("mem-1",)
            return []

    result = asyncio.run(federation_journal._current_states(Ops(), ["mem-1"], repo=repo, include_embedding=True))
    assert result == {}


def test_oracle_identifier_quoting_doubles_quote_characters():
    assert qi('table"name') == '"table""name"'


def test_installer_path_resolver_accepts_base_and_resolves_symlink(tmp_path):
    base = tmp_path / "service"
    base.mkdir()
    inside = base / "mnemos.env"
    inside.write_text("", encoding="utf-8")
    # A symlink that stays inside ``base`` is a legitimate deployment; it is
    # accepted and its *resolved target* (still inside base) is returned so
    # the writer operates on the real file, not the link.
    real_in_base = base / "real.env"
    real_in_base.write_text("", encoding="utf-8")
    in_base_link = base / "linked.env"
    in_base_link.symlink_to(real_in_base)

    # A plain in-base file resolves to its real path.
    assert _resolved_path_within_base(inside, base) == inside.resolve()
    # The return value is always fully resolved (never the unresolved link),
    # so callers can rely on one contract.
    resolved_link = _resolved_path_within_base(in_base_link, base)
    assert resolved_link == real_in_base.resolve()
    assert resolved_link.is_absolute()
    assert resolved_link != in_base_link
    assert resolved_link == resolved_link.resolve()


def test_installer_path_resolver_rejects_symlink_target_outside_base(tmp_path):
    # An in-base symlink whose target resolves outside ``base`` must be
    # rejected: the sole caller rewrites the returned path as root, so
    # following it would let a planted link redirect a privileged write to an
    # arbitrary file (e.g. ~/.ssh/authorized_keys).
    base = tmp_path / "service"
    base.mkdir()
    outside = tmp_path / "outside.env"
    outside.write_text("", encoding="utf-8")
    link = base / "linked.env"
    link.symlink_to(outside)

    assert _resolved_path_within_base(link, base) is None


def test_installer_path_resolver_accepts_in_base_path_from_traversing_cwd(tmp_path, monkeypatch):
    # A relative base is fine and an in-base path is still accepted even when
    # the process CWD contains a ``..`` component: containment is decided
    # against the resolved base, not the unresolved CWD spelling.
    base = tmp_path / "service"
    base.mkdir()
    target = base / "mnemos.env"
    target.write_text("", encoding="utf-8")
    workdir = tmp_path / "nested" / "deeper"
    workdir.mkdir(parents=True)
    monkeypatch.chdir(workdir / ".." / "deeper")

    relative_base = os.path.relpath(base, os.getcwd())
    assert ".." in relative_base
    assert _resolved_path_within_base(target, relative_base) == target.resolve()


def test_installer_path_resolver_anchors_relative_paths_to_base(tmp_path, monkeypatch):
    base = tmp_path / "service"
    base.mkdir()
    target = base / "mnemos.env"
    target.write_text("", encoding="utf-8")
    # Run from a directory that is *outside* ``base`` so a CWD-relative
    # resolve would point somewhere else entirely. The helper must anchor a
    # relative path to ``base``, never to the process CWD.
    monkeypatch.chdir(tmp_path)

    resolved = _resolved_path_within_base("mnemos.env", base)
    assert resolved == target.resolve()
    assert resolved is not None and resolved.is_absolute()
    assert resolved.parent == base.resolve()
    # A relative ``..`` escape is still rejected when anchored to ``base``.
    assert _resolved_path_within_base("../outside.env", base) is None


def test_installer_path_resolver_rejects_traversal_escape(tmp_path):
    base = tmp_path / "service"
    base.mkdir()
    outside = tmp_path / "outside.env"
    outside.write_text("", encoding="utf-8")

    # A ``..`` traversal out of the base directory is rejected regardless of
    # whether the target exists.
    assert _resolved_path_within_base(base / ".." / "outside.env", base) is None
    assert _resolved_path_within_base(outside, base) is None


def test_charon_bundle_path_resolver_rejects_symlink_escape(tmp_path):
    base = tmp_path / "bundle"
    base.mkdir()
    outside = tmp_path / "outside.md"
    outside.write_text("", encoding="utf-8")
    (base / "linked.md").symlink_to(outside)

    with pytest.raises(ValueError):
        _resolve_bundle_path(base, "linked.md")


def test_charon_bundle_path_resolver_normalises_benign_dotdot(tmp_path):
    # A component that normalises back inside the bundle must be accepted:
    # ``sub/../ok.md`` is ``<bundle>/ok.md``. Containment is decided on the
    # normalised path, not by rejecting every ``..`` token.
    base = tmp_path / "bundle"
    (base / "sub").mkdir(parents=True)
    ok = base / "ok.md"
    ok.write_text("", encoding="utf-8")

    assert _resolve_bundle_path(base, "sub/../ok.md") == ok.resolve()


def test_charon_bundle_path_resolver_rejects_dotdot_escape(tmp_path):
    # A ``..`` that normalises outside the bundle is still rejected, whether
    # or not the target exists.
    base = tmp_path / "bundle"
    base.mkdir()
    (tmp_path / "secret.md").write_text("", encoding="utf-8")

    with pytest.raises(ValueError):
        _resolve_bundle_path(base, "../secret.md")


def test_read_jsonl_resolves_relative_path_against_bundle_root(tmp_path):
    # A relative sidecar path must be anchored to the bundle root, not the
    # process CWD, so it resolves inside the bundle regardless of where the
    # importer runs.
    root = tmp_path / "bundle"
    root.mkdir()
    data = root / "memories.jsonl"
    data.write_text('{"id": "m1"}\n', encoding="utf-8")

    rows = _read_jsonl(Path("memories.jsonl"), root=root, required=True)
    assert rows == [{"id": "m1"}]

    with pytest.raises(ValueError, match="outside the bundle root"):
        _read_jsonl(Path("../../outside.jsonl"), root=root, required=True)


def test_docker_downloads_have_sha256_checks():
    dockerfile = _repo_file("Dockerfile").read_text(encoding="utf-8")
    assert "UV_INSTALLER_SHA256" in dockerfile
    assert dockerfile.count("sha256sum -c -") >= 1


def test_requested_workflow_actions_are_full_sha_pinned():
    paths = (
        ".github/workflows/docs-backend-parity.yml",
        ".github/workflows/mnemosctl-build.yml",
        ".github/workflows/pr-check.yml",
    )
    for path in paths:
        for line in _repo_file(path).read_text(encoding="utf-8").splitlines():
            if "uses:" in line:
                ref = line.split("@", 1)[1].split()[0]
                assert len(ref) == 40


def test_security_workflow_permissions_are_explicit():
    workflow = _repo_file(".github/workflows/security-scans.yml").read_text(encoding="utf-8")

    try:
        import yaml  # type: ignore import-not-found
    except ModuleNotFoundError:  # pragma: no cover - fall back to text checks
        # No YAML parser available: assert the entries exist at the expected
        # indentation rather than that they directly follow ``permissions:``
        # (a single block lists several entries; ordering is not guaranteed).
        assert "\n  contents: read" in workflow
        assert "\n      actions: read" in workflow
        assert "\n      security-events: write" in workflow
        return

    doc = yaml.safe_load(workflow)
    # Workflow-wide default must be minimal least-privilege.
    assert doc["permissions"] == {"contents": "read"}
    # Each job re-declares its own minimal permissions instead of inheriting
    # the (now restricted) default.
    codeql = doc["jobs"]["codeql"]["permissions"]
    assert codeql.get("contents") == "read"
    assert codeql.get("actions") == "read"
    # CodeQL must be able to upload SARIF results to Code Scanning.
    assert codeql.get("security-events") == "write"
    scorecard = doc["jobs"]["scorecard"]["permissions"]
    assert scorecard.get("security-events") == "write"
    assert scorecard.get("id-token") == "write"
    assert scorecard.get("contents") == "read"


def test_release_download_artifact_action_uses_full_sha():
    workflow = _repo_file(".github/workflows/release-images.yml").read_text(encoding="utf-8")
    action_lines = [line.strip() for line in workflow.splitlines() if "actions/download-artifact@" in line]
    # Every use of the action must be pinned, and not just the first one: the
    # release and SBOM jobs each download an artifact.
    assert action_lines
    for line in action_lines:
        assert len(line.split("@", 1)[1].split()[0]) == 40
        assert "# v4." in line
