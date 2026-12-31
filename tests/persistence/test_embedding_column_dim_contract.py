"""Contract test: embedding_column_dim returns the live width on every engine.

Verifies that each backend's embedding_column_dim method returns the exact
fleet provisioned width for engines with a DSN configured, or None when
the column cannot be read. Runs on every engine whose DSN env var is set,
with fake-based unit tests that run everywhere.

A configured DSN that cannot connect FAILS the arm, not skips it: a green
run with zero live arms is a defect and contradicts the principle that
"a connection error fails the arm". Only an unset DSN or a missing driver
skips.

Every row the live arms write carries a per-test UUID-suffixed id and a
vector derived from that id at the engine's LIVE width (never the shared
``test-embedding-dim-contract`` id or the shared all-zeros vector that
earlier versions of this file left behind). Each row is deleted by its
exact id in a finally block on every engine, so a run — or a rerun — never
pollutes the shared test databases: a leftover row still holds its vector
and made another module's exact-match ranking test rank the stale row
first.

The live-engine SQL constants themselves (the statements
``read_oracle_embedding_column_dim`` and ``read_db2_embedding_column_dim``
execute) are additionally proven against a real engine in
``tests/test_embedding_column_dim_oracle_db2.py``: a mocked cursor cannot
catch an invalid statement, so the exact SQL is executed there and its
parsed width compared with the live column width.

Engines: sqlite, postgres, mysql, mariadb, oracle, db2.
DSN vars: MNEMOS_TEST_POSTGRES_DSN, MNEMOS_TEST_MYSQL_DSN,
MNEMOS_TEST_MARIADB_DSN, MNEMOS_TEST_ORACLE_DSN, MNEMOS_TEST_DB2_DSN.
SQLite always runs (tmp-file database).
"""

from __future__ import annotations

__tracebackhide__ = True

import hashlib
import os
import re
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

_DSN_ENV = {
    "sqlite": (),
    "postgres": ("MNEMOS_TEST_POSTGRES_DSN",),
    "mysql": ("MNEMOS_TEST_MYSQL_DSN",),
    "mariadb": ("MNEMOS_TEST_MARIADB_DSN",),
    "oracle": ("MNEMOS_TEST_ORACLE_DSN",),
    "db2": ("MNEMOS_TEST_DB2_DSN",),
}

ENGINES = ["sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"]

#: The id prefix every row this module writes carries, and the ids a test
#: deletes in its finally block. Never a fixed id: two runs sharing an id
#: collide, and a leftover row of a fixed id pollutes the shared databases
#: other modules' ranking tests read from.
ROW_ID_PREFIX = "test-embedding-dim-contract-"


def _dsn_for(engine: str) -> str | None:
    """Return the DSN for the engine, or None if not set."""
    for var in _DSN_ENV.get(engine, ()):
        value = os.environ.get(var)
        if value:
            return value
    return None


def _backend_params() -> list[str]:
    """Return the list of engines to test (all of them)."""
    return ENGINES


#: Substrings that identify a dimension/vector-width error regardless of
#: which engine or guard raised it. Oracle's validator says "dimensionality
#: mismatch", the SQLite/Postgres/MySQL ``_require_dim`` guards say "dim
#: mismatch", pgvector's server-side cast error says "different vector
#: dimensions". Matching any of these keeps the classifier correct on every
#: engine instead of only the two spellings an earlier version looked for.
_DIM_ERROR_MARKERS = (
    "dimension",
    "dimensionality",
    "vector dim",
    "dim mismatch",
    "vector(",
    "float[",
)

#: Regex patterns that identify credential-bearing content. These are applied
#: in order; each match is replaced with a redaction marker. The patterns are
#: intentionally broad to catch DSNs, connection strings, and any text that
#: looks like it carries a password, secret, or token — even when concatenated
#: with other text (no whitespace boundary).
_CREDENTIAL_PATTERNS = (
    # URI with scheme and credentials: postgres://user:pass@host:port/db
    # Matches from the scheme through the last non-whitespace, non-punctuation char.
    re.compile(r"\b[a-zA-Z][a-zA-Z0-9+.-]*://[^\s]*@[^\s\)\],;]+", re.IGNORECASE),
    # user:pass@host (no scheme, but still has @) — e.g. in "Error(user:pass@host)"
    # Matches from the first non-punctuation char before the colon through the host.
    re.compile(r"[^\s\(\):]+:[^\s@\(]+@[^\s\)\],;]+", re.IGNORECASE),
    # password=secret, pwd=secret, token=abc, etc.
    re.compile(r"\b(pass(word)?|pwd|secret|token|credential)s?\s*[=:]\s*[^\s,;\)]+", re.IGNORECASE),
    # Bare "password hunter2" or "token abc123" (space-separated value)
    re.compile(r"\b(pass(word)?|pwd|secret|token|credential)\s+[^\s,;\)]+", re.IGNORECASE),
)

#: Replacement text for any matched credential pattern.
_REDACTED = "[redacted]"


def _is_dimension_error(exc: BaseException) -> bool:
    """True when ``exc`` is a dimension/vector-width mismatch, on any engine.

    Recognition order:

    1. The typed error: :class:`~mnemos.persistence.schema.EmbeddingDimMismatch`
       (``code == 'embedding_dim_mismatch'``) is a dimension error by
       definition, whatever its message says.
    2. The message, scanned for :data:`_DIM_ERROR_MARKERS` — covering the
       ``ValueError`` guards (``_require_dim``, Oracle's vector validator)
       and the raw server errors (pgvector, Db2, Oracle ORA-*) that carry
       none of the typed attributes.

    Everything else — duplicate keys, constraint violations, connection
    problems — is NOT a dimension error: those mean the width was accepted
    and the insert failed for an unrelated reason.
    """
    from mnemos.persistence.schema import EmbeddingDimMismatch

    if isinstance(exc, EmbeddingDimMismatch) or getattr(exc, "code", None) == "embedding_dim_mismatch":
        return True
    text = str(exc).lower()
    return any(marker in text for marker in _DIM_ERROR_MARKERS)


def _scrub_failure_text(text: str) -> str:
    """Remove credential-bearing patterns from a failure message.

    Uses regex to identify and replace DSNs, connection strings, and
    password/secret/token assignments — even when they are not delimited by
    whitespace (e.g. ``Error(user:pass@host)`` or ``Failed:password=secret``).
    The debugging context (what kind of failure, which engine) is preserved;
    only the credential material is replaced with :data:`_REDACTED`.

    Returns the input unchanged if no credential pattern is found.
    """
    if not text:
        return text
    scrubbed = text
    for pattern in _CREDENTIAL_PATTERNS:
        scrubbed = pattern.sub(_REDACTED, scrubbed)
    return scrubbed


def _sqlite_vec_available() -> bool:
    """True when the sqlite-vec wheel (the vec0 accelerator) is installed.

    Without it the SQLite backend has no vec0 virtual table, so there is
    no fixed-width column for ``embedding_column_dim`` to read — an
    environment gap, not a configured database that cannot connect.
    Mirrors the ``pytest.importorskip("sqlite_vec")`` gate the other
    vec0 suites use.
    """
    try:
        import sqlite_vec  # noqa: F401
    except Exception:
        return False
    return True


def _row_vector(dim: int, key: str) -> list[float]:
    """A deterministic, per-row unit vector at ``dim``, distinct per key.

    One axis is lit per key, chosen from a SHA-256 digest, so two rows
    built from different ids are never the same vector and no row shares
    the all-zeros or one-hot-on-axis-0 vector other test modules use.
    """
    if dim < 1:
        raise ValueError(f"row vector dim must be >= 1, got {dim}")
    if not key:
        raise ValueError("row vector key must not be empty")
    digest = hashlib.sha256(key.encode("utf-8")).digest()
    axis = int.from_bytes(digest[:8], "big") % dim
    vector = [0.0] * dim
    vector[axis] = 1.0
    return vector


def _new_row_id() -> str:
    """A fresh, unique row id for this module's rows."""
    return f"{ROW_ID_PREFIX}{uuid4().hex[:12]}"


async def _dim_from_live_column(backend: Any) -> int | None:
    """The live width of the backend's embedding column, via the ABC method.

    Returns None only for the documented unreadable outcomes (the ABC
    method itself returned None). Unexpected exceptions propagate so a
    configured backend that cannot answer is a failure, not a skip.
    """
    async with backend.transactional(readonly=True) as tx:
        width = await backend.memories.embedding_column_dim(tx)
    if width is None:
        return None
    return int(width)


async def _build_backend_or_failure_text(engine: str, monkeypatch: Any) -> str | None:
    """Build the configured backend for ``engine``; return scrubbed failure text.

    Returns ``None`` on success (the backend is stashed on ``monkeypatch`` as
    ``_mnemos_dim_contract_backend``) and a human-readable, credential-scrubbed
    description of why construction failed otherwise.

    Keeping the construction outside the fixture's own frame is deliberate:
    when the build fails, the exception object — whose traceback can carry DSN
    and password locals from the driver — is dropped here, while the fixture
    only ever sees the returned text. That makes the no-DSN-leak guarantee
    structural instead of relying on a ``del exc`` dance the reviewer
    (correctly) noted does not actually clear DSN-bearing locals from the
    fixture frame.
    """
    import mnemos.core.config as config
    import mnemos.core.lifecycle as lifecycle
    from tests.persistence._embedding_dim import no_embedder

    # Per-backend environment shortcuts (ORACLE_DSN / DB2_DSN select those backends)
    dsn_select_env = {
        "postgres": "MNEMOS_DATABASE_DSN",
        "mysql": "MNEMOS_DATABASE_DSN",
        "mariadb": "MNEMOS_DATABASE_DSN",
        "oracle": "ORACLE_DSN",
        "db2": "DB2_DSN",
    }
    dsn = _dsn_for(engine)
    assert dsn is not None, "caller must check the DSN before building"

    monkeypatch.setattr(config, "_settings", None, raising=False)
    monkeypatch.setenv("MNEMOS_DATABASE_DSN", dsn)
    monkeypatch.setenv(dsn_select_env[engine], dsn)

    try:
        with no_embedder():
            _, be = await lifecycle.build_configured_persistence_backend(config.get_settings())
    except Exception as exc:
        # A configured DSN that cannot connect FAILS, not skips: only an
        # unset DSN (above) or a missing driver skips. A green run with
        # zero live arms is a defect.
        # The exception object goes out of scope with this frame; the
        # returned text keeps the failure context (type name, engine) but is
        # scrubbed of anything credential-bearing before it can reach a
        # pytest report.
        return _scrub_failure_text(f"{type(exc).__name__}: {exc}")
    monkeypatch.setattr(monkeypatch, "_mnemos_dim_contract_backend", be, raising=False)
    return None


async def _delete_row_by_id(backend: Any, memory_id: str) -> None:
    """Delete exactly one row by id; best effort, never masks the result."""
    from mnemos.persistence.visibility import VisibilityFilter

    try:
        async with backend.transactional() as tx:
            await backend.memories.clear_memory_embedding(tx, memory_id)
            await backend.memories.delete_memory(tx, memory_id, visibility=VisibilityFilter.for_system())
    except Exception:
        # The row is gone from the test's point of view if the delete
        # cannot run (absent row, restricted surface); never raise from
        # the cleanup path.
        return


@pytest_asyncio.fixture(scope="function")
async def backend(request, tmp_path, monkeypatch):
    """Provision a backend for the engine under test through the lifecycle.

    EVERY engine — sqlite included — is built with
    ``build_configured_persistence_backend`` on settings rebuilt from the
    environment, so the arm exercises the same DSN/backend selection and
    the same configured embedding width a real deployment uses. An engine
    arm skips ONLY when its DSN env var is absent; sqlite has no DSN env
    var and is configured with a private tmp database instead. When a DSN
    is set and the backend cannot be built (driver unavailable, server
    refusing connections) the arm FAILS, not skips: a configured DSN that
    cannot connect must fail the arm.
    """
    engine = request.param
    dsn = _dsn_for(engine)

    if engine != "sqlite" and dsn is None:
        # Skip ONLY when the DSN env var is absent, with a loud reason.
        pytest.skip(f"no {engine.upper()} DSN configured")

    # Skip db2 if ibm_db driver unavailable
    if engine == "db2":
        try:
            import ibm_db  # noqa: F401
        except Exception:
            pytest.skip("db2: ibm_db driver unavailable on this host/arch")

    if engine == "sqlite":
        # SQLite has no DSN env var: pin the backend and the database path
        # explicitly — a private tmp file, never a developer's or a previous
        # run's database (target's newer lifecycle-sqlite path).
        import mnemos.core.config as _sqlite_config
        import mnemos.core.lifecycle as _sqlite_lifecycle

        monkeypatch.setattr(_sqlite_config, "_settings", None, raising=False)
        monkeypatch.setenv("MNEMOS_PERSISTENCE_BACKEND", "sqlite")
        monkeypatch.setenv(
            "MNEMOS_SQLITE_PATH",
            str(tmp_path / f"embedding-dim-contract-{uuid4().hex[:12]}.sqlite3"),
        )
        # sqlite-vec is an OPTIONAL accelerator, not a configured DSN:
        # without the wheel there is no vec0 virtual table and therefore
        # no fixed-width column to read (the reader answers None with a
        # loud ``no_table`` reason, by design). That is an environment
        # gap, never a broken database — the same posture the other vec0
        # suites take (``pytest.importorskip("sqlite_vec")`` in
        # test_sqlite_vec_candidate_path.py and friends).
        if not _sqlite_vec_available():
            pytest.skip("sqlite: sqlite-vec (vec0) wheel not installed; no fixed-width column exists")
        try:
            _, be = await _sqlite_lifecycle.build_configured_persistence_backend(_sqlite_config.get_settings())
        except Exception as exc:
            detail = _scrub_failure_text(f"{type(exc).__name__}: {exc}")
            pytest.fail(f"sqlite: backend could not be built ({detail})", pytrace=False)
        try:
            yield be
        finally:
            await be.close()
            monkeypatch.setattr(_sqlite_config, "_settings", None, raising=False)
        return

    failure_text = await _build_backend_or_failure_text(engine, monkeypatch)
    if failure_text is not None:
        # A configured DSN that cannot connect FAILS, not skips. pytrace=False
        # because the message is already scrubbed plain text: there is no
        # traceback to show, and the frame holding the driver's exception is
        # gone by the time this runs.
        pytest.fail(f"{engine}: backend could not be built ({failure_text})", pytrace=False)

    be = monkeypatch._mnemos_dim_contract_backend  # set by _build_backend_or_failure_text on success
    try:
        yield be
    finally:
        import mnemos.core.config as config

        await be.close()
        # Drop the settings memo with the backend
        monkeypatch.setattr(config, "_settings", None, raising=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", _backend_params(), indirect=True)
async def test_embedding_column_dim_returns_positive_int_or_none(backend):
    """embedding_column_dim returns the exact provisioned width or None.

    For engines with a DSN configured, the width must be exactly the fleet
    provisioned width. SQLite is configured from the environment too (its
    path is pinned to a private tmp database by the fixture), so it holds
    the same exact-width bar — the fixture's configured width IS the fleet
    width on a clean environment.
    """
    from mnemos.core.config import FLEET_EMBEDDING_DIM

    async with backend.transactional(readonly=True) as tx:
        width = await backend.memories.embedding_column_dim(tx)

    assert width == FLEET_EMBEDDING_DIM, f"{type(backend).__name__} returned {width}, expected {FLEET_EMBEDDING_DIM}"


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", _backend_params(), indirect=True)
async def test_embedding_column_dim_matches_insert_width(backend):
    """The width from embedding_column_dim matches what the engine accepts for an insert.

    The row is written at a UUID-suffixed id and a vector derived from it
    at the engine's live width, then deleted by that exact id in a finally
    block: the row never survives the test, so a rerun and the other
    modules' contract tests never see it.
    """
    live_width = await _dim_from_live_column(backend)
    if live_width is None:
        # A configured backend that cannot determine its width is a failure,
        # not a skip. Only an unset DSN (handled by the fixture) skips.
        pytest.fail(f"{type(backend).__name__} cannot determine column width")

    memory_id = _new_row_id()
    vector = _row_vector(live_width, memory_id)

    try:
        async with backend.transactional() as tx:
            # This should not raise a dimension mismatch error
            await backend.memories.insert_memory(
                tx,
                memory_id=memory_id,
                content="Test memory for embedding dimension contract",
                category="test",
                subcategory=None,
                metadata_json="{}",
                quality_rating=0,
                owner_id="test-owner",
                namespace="test-ns",
                permission_mode=0,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=None,
                embedding=vector,
                created=None,
                updated=None,
            )
        # If we get here, the insert succeeded — the width is correct
    except Exception as exc:
        # Classify with _is_dimension_error (typed EmbeddingDimMismatch plus
        # the marker scan) instead of matching two substrings, so a dimension
        # error phrased by any engine's guard is caught. The failure text is
        # scrubbed of credential-bearing fragments; the exception object is
        # never carried into the fail call.
        if _is_dimension_error(exc):
            detail = _scrub_failure_text(f"{type(exc).__name__}: {exc}")
            pytest.fail(
                f"Insert failed with dimension mismatch. embedding_column_dim returned {live_width}, "
                f"but the engine rejected a vector at that width ({detail}).",
                pytrace=False,
            )
        # Any other error (duplicate key, constraint violation, connection
        # problem) means the width was not what failed — re-raise so the real
        # cause surfaces instead of being silently swallowed. The cleanup in
        # the finally block below still runs on this path.
        raise
    finally:
        # Delete exactly this row on every engine, by exact id.
        await _delete_row_by_id(backend, memory_id)
