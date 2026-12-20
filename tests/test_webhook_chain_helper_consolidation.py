"""One implementation per webhook chain-status / chain-abandon helper.

The chain-status and chain-abandon helpers used to be defined twice:
once in ``mnemos.webhooks.chain`` and once in ``mnemos.webhooks.lease``.
The lease copy has been removed — the lease path imports the helpers
from :mod:`mnemos.webhooks.chain`, so the lease path and the finalize
path run the same bodies.

These tests pin that structure statically:

* the shared helper tuple in :mod:`mnemos.webhooks.chain` names exactly
  the consolidated helpers, and it drives both the legacy lease export
  surface and the dispatcher's legacy attribute registration,
* each helper has exactly one definition in ``mnemos/webhooks/``,
* the legacy lease module re-exports that one implementation,
* the dispatcher's legacy attribute shim resolves that one
  implementation, and its registration table maps every consolidated
  helper to the chain module,
* the surviving ``_record_value`` reads the record shapes the legacy
  callers rely on.

The attempt cap in the consolidated claim loader is checked against
the shared ``MAX_ATTEMPTS`` constant, because the consolidated loader
bounds attempts with ``webhook_types.MAX_ATTEMPTS`` (derived from
``BACKOFF_SCHEDULE``; equal to 4 today). If the schedule ever grows,
the bound follows the constant instead of drifting from it.
"""
from __future__ import annotations

import ast
import asyncio
import pathlib

from mnemos.webhooks import chain
from mnemos.webhooks import dispatcher
from mnemos.webhooks import lease
from mnemos.webhooks import types as webhook_types

# The expected consolidated set, pinned here so a helper cannot be
# dropped from the shared tuple without this suite noticing. The tuple
# itself lives in mnemos.webhooks.chain and drives both the legacy
# lease export surface and the dispatcher's legacy attribute shim.
CONSOLIDATED_HELPERS = (
    "_load_delivery_for_claim",
    "_lock_delivery_chain",
    "_delivery_chain_lock_key",
    "_is_sqlite_connection",
    "_has_successor_attempt",
    "_has_live_successor_attempt",
    "_has_succeeded_chain_attempt",
    "_abandon_owned_attempt_after_live_successor",
    "_abandon_current_attempt_after_succeeded_chain_peer",
    "_abandon_owned_attempt_after_succeeded_chain_peer",
    "_record_value",
)

WEBHOOKS_DIR = pathlib.Path(chain.__file__).resolve().parent


def _modules_defining(name: str) -> list[str]:
    """Every module in ``mnemos/webhooks/`` that defines ``name``."""
    defining: list[str] = []
    for path in sorted(WEBHOOKS_DIR.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if node.name == name:
                    defining.append(path.name)
    return defining


def test_shared_consolidated_helper_tuple_matches_the_expected_set():
    """The chain module's shared tuple lists exactly the expected helpers."""
    assert tuple(chain._CONSOLIDATED_CHAIN_HELPERS) == CONSOLIDATED_HELPERS


def test_each_consolidated_helper_has_exactly_one_definition():
    """No second copy of a chain-status / chain-abandon helper may return."""
    for name in CONSOLIDATED_HELPERS:
        assert _modules_defining(name) == ["chain.py"], name


def test_lease_re_exports_the_single_implementation():
    """The legacy lease module resolves to the chain implementation."""
    for name in CONSOLIDATED_HELPERS:
        assert getattr(lease, name) is getattr(chain, name), name


def test_dispatcher_legacy_shim_resolves_the_single_implementation():
    """The dispatcher's legacy attribute shim resolves the same object."""
    for name in CONSOLIDATED_HELPERS:
        assert getattr(dispatcher, name) is getattr(chain, name), name


def test_lease_keeps_the_legacy_export_surface():
    """The consolidated names stay importable from the lease module."""
    for name in CONSOLIDATED_HELPERS:
        assert name in lease.__all__, name


def test_dispatcher_registers_every_consolidated_helper_against_chain():
    """The shim's registration table maps each helper to the chain module.

    Attribute resolution alone would also succeed for a name that only
    happens to resolve elsewhere; this check pins the registration
    itself, so dropping a name from the shim's chain registration is
    caught.
    """
    for name in CONSOLIDATED_HELPERS:
        assert dispatcher._LEGACY_ATTR_TARGETS.get(name) is chain, name


def test_record_value_is_defined_once_and_reads_the_legacy_shapes():
    """The surviving ``_record_value`` serves both callers unchanged."""
    assert _modules_defining("_record_value") == ["chain.py"]
    assert lease._record_value is chain._record_value
    assert dispatcher._record_value is chain._record_value

    assert chain._record_value({"url": "https://example.test/hook"}, "url") == (
        "https://example.test/hook"
    )
    assert chain._record_value({"url": "https://example.test/hook"}, "missing") is None

    class _Row:
        url = "https://example.test/hook"

    assert chain._record_value(_Row(), "url") == "https://example.test/hook"
    assert chain._record_value(_Row(), "missing") is None
    assert chain._record_value(object(), "url") is None


def test_claim_attempt_cap_is_the_shared_max_attempts_constant():
    """The consolidated claim loader binds its attempt cap to the shared bound.

    The loader takes its bound from ``webhook_types.MAX_ATTEMPTS`` (derived
    from ``BACKOFF_SCHEDULE``), never from a separate literal.
    """
    captured: dict[str, tuple] = {}

    class _RecordingConn:
        async def fetchrow(self, _sql: str, *args: object) -> None:
            captured["args"] = args
            return None

    asyncio.run(chain._load_delivery_for_claim(_RecordingConn(), "delivery-id"))

    assert captured["args"] == ("delivery-id", webhook_types.MAX_ATTEMPTS)
