"""Pytest configuration and shared fixtures for MNEMOS tests."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from uuid import uuid4
from typing import Any
import json
import sys
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

import mnemos.api.embedding_store_access  # noqa: F401 - registers the model fetch's store functions
from httpx import ASGITransport, AsyncClient

# Fixtures consumed by the MCP OAuth / budget-ledger test modules. They live in
# helper modules so each test file does not redefine them; importing them here
# puts them in the shared conftest namespace for discovery by pytest.
from tests.oauth_backend_helpers import oauth_database  # noqa: F401
from tests.namespace_helpers import pg_app  # noqa: F401
from tests.test_mcp_oauth_integration import mcp_http_app  # noqa: F401


@pytest.fixture(autouse=True)
def _restore_database_width():
    """A store opened by one test must not fix the vector width for later tests."""
    from mnemos.core import config

    width = config.database_width()
    config.note_database_width(None)
    yield
    config.note_database_width(width)


def _flatten_routes(routes):
    for route in routes:
        original_router = getattr(route, "original_router", None)
        if original_router is not None:
            yield from _flatten_routes(original_router.routes)
        else:
            yield route


def _utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _clear_slowapi_limiter(limiter: Any) -> None:
    reset = getattr(limiter, "reset", None)
    if callable(reset):
        reset()
        return

    storage = getattr(limiter, "_storage", None)
    for method_name in ("reset", "clear"):
        method = getattr(storage, method_name, None)
        if callable(method):
            method()
            return

    for attr_name in ("storage", "_cache"):
        cache = getattr(storage, attr_name, None)
        clear = getattr(cache, "clear", None)
        if callable(clear):
            clear()
            return


@pytest.fixture(autouse=True)
def isolate_pantheon_catalog_cache(monkeypatch, tmp_path):
    """Keep a developer's / CI's ambient catalog-cache env out of the tests.

    The PANTHEON pricing/catalog code honors PANTHEON_CATALOG_CACHE and
    MNEMOS_PANTHEON_CATALOG_CACHE_PATH. If either points at a real on-disk
    cache (e.g. one regenerated while running the shadow gateway), catalog
    resolution reads that instead of the test fixtures and resolution-order
    assertions break nondeterministically. Point them at a guaranteed-absent
    per-test path: delenv alone is insufficient because pricing.DEFAULT_JSON_CACHE
    is import-time-bound, so a call-time fallback can still hit a real cache;
    setting a nonexistent path makes the call-time env win deterministically.
    A test that needs its own cache can still monkeypatch.setenv over this.
    """
    isolated = tmp_path / "pantheon-catalog-isolated.json"
    monkeypatch.setenv("PANTHEON_CATALOG_CACHE", str(isolated))
    monkeypatch.delenv("MNEMOS_PANTHEON_CATALOG_CACHE_PATH", raising=False)


@pytest.fixture(autouse=True)
def reset_rate_limiter_state():
    """Prevent SlowAPI's in-memory buckets from leaking across tests."""
    from mnemos.core.rate_limit import limiter

    _clear_slowapi_limiter(limiter)


@pytest.fixture(autouse=True)
def isolate_settings_singleton(monkeypatch):
    """Clear the memoised settings object around every test.

    :func:`mnemos.core.config.get_settings` memoises its result in the
    module global ``_settings`` and ``_sync_compat_exports`` mutates that
    instance in place. A test that rebinds ``config._settings`` to ``None``
    (``monkeypatch.setattr(config, "_settings", None)`` — done by several
    suites to re-read an env var) gets its *own* fresh object while
    recording ``None`` as the undo value. The undo therefore leaves the
    test's environment-derived object installed, and the next test inherits
    it: ``FEDERATION_ALLOW_PRIVATE=false`` from
    ``test_federation_peer_ssrf.py`` reaching
    ``test_federation_lan_peer_policy.py``, ``MNEMOS_PROFILE=server`` from
    ``test_auth_failclosed.py`` reaching the deployment-profile tests.

    Clearing the global here makes the *next* ``get_settings()`` rebuild
    from that test's own environment, so test order cannot decide which
    values are cached. Nothing is rebuilt in teardown, so the environment
    is already restored by the time the global is cleared.
    """
    from mnemos.core import config
    from mnemos.runtime import embedder

    monkeypatch.setattr(config, "_settings", None)
    # Model and width resolution can read TOML before the first settings build.
    monkeypatch.setattr(config, "_loaded_toml", {})
    monkeypatch.setattr(config, "_loaded_toml_path", None)
    monkeypatch.setattr(config, "_store_embedding_dim", None)
    monkeypatch.setattr(config, "_store_embedding_space", None)
    monkeypatch.setattr(config, "_store_claim_reader", None)
    monkeypatch.setattr(embedder, "_embedder", None)
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_AUTOFETCH", "false")  # no test downloads a model
    yield
    monkeypatch.setattr(config, "_settings", None)


@pytest.fixture(autouse=True)
def reset_mysql_vector_distance_memo():
    """Start every test with the MySQL vector-distance capability unrecorded.

    The MySQL repository records process-wide that a server has no native
    vector distance function and serves the Python-side ranking from then on.
    A live MySQL test records it; a later unit test that drives the repository
    with a fake cursor and expects the native statement then gets the
    fallback statement instead, depending on test order.
    """
    module = sys.modules.get("mnemos.persistence.mysql")
    reset = getattr(module, "_reset_vec_distance_capability_memo", None)
    if reset is not None:
        reset()


@pytest.fixture(autouse=True)
def ensure_default_event_loop():
    """Keep legacy sync tests using asyncio.get_event_loop() working on 3.11+."""
    try:
        asyncio.get_event_loop()
    except RuntimeError:
        asyncio.set_event_loop(asyncio.new_event_loop())


def _build_memory_row(
    memory_id: str,
    content: str,
    category: str = "solutions",
    subcategory: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    now = _utcnow()
    return {
        "id": memory_id,
        "content": content,
        "category": category,
        "subcategory": subcategory,
        "created": now,
        "updated": now,
        "metadata": metadata or {"source": "test"},
        "quality_rating": 75,
        "compressed_content": None,
        "verbatim_content": content,
        "owner_id": "default",
        "group_id": None,
        "namespace": "default",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
    }


class _AsyncNullContext:
    async def __aenter__(self):
        return None

    async def __aexit__(self, exc_type, exc, tb):
        return False


# ── FakePool coverage note ────────────────────────────────────────────────────
# FakeConnection dispatches on substring matches against the SQL fragments our
# handlers issue today. If a handler's SQL drifts (column renames, alias
# changes, new WHERE clauses) this dispatch silently misses — returning None
# or the wrong canned response — and the regression only surfaces against
# real postgres. That's what produced the `created AS created_at` issue in
# v3.0.0. When you change a handler query, add a matching branch below. For
# deeper safety, run the suite against a real postgres container in CI.
class FakeConnection:
    def __init__(self, state: dict[str, Any]):
        self.state = state

    def transaction(self):
        return _AsyncNullContext()

    async def execute(self, query: str, *args):
        compact = " ".join(query.split())
        if (
            compact.startswith("SELECT pg_advisory_xact_lock")
            or compact == "SELECT 1"
            or compact in {"BEGIN", "COMMIT", "ROLLBACK"}
            or compact.startswith("BEGIN ")
        ):
            return "SELECT 1"

        if compact.startswith("INSERT INTO memories "):
            memory_id = args[0]
            self.state["memories"][memory_id] = _build_memory_row(
                memory_id=memory_id,
                content=args[1],
                category=args[2],
                subcategory=args[3],
                metadata=args[4],
            )
            return "INSERT 0 1"

        if compact.startswith("INSERT INTO pantheon_routing_audit"):
            payload = args[10]
            if isinstance(payload, str):
                payload = json.loads(payload)
            self.state.setdefault("pantheon_routing_audit", []).append(
                {
                    "request_id": args[0],
                    "tenant_user_id": args[1],
                    "alias_or_model": args[2],
                    "resolved_to": args[3],
                    "outcome": args[4],
                    "latency_ms": args[5],
                    "tokens_in": args[6],
                    "tokens_out": args[7],
                    "cost_usd": args[8],
                    "error_class": args[9],
                    "payload": payload,
                    "created": _utcnow(),
                }
            )
            return "INSERT 0 1"

        if compact.startswith("INSERT INTO memory_versions "):
            return "INSERT 0 1"

        if compact.startswith("UPDATE entities"):
            return "UPDATE 1"

        if compact.startswith("DELETE FROM entities"):
            self.state["entities"].pop(args[0], None)
            return "DELETE 1"

        if compact.startswith("INSERT INTO consultation_memory_refs "):
            consultation_id, memory_id = args[:2]
            existing = {(ref["consultation_id"], ref["memory_id"]) for ref in self.state["memory_refs"]}
            if (consultation_id, memory_id) not in existing:
                self.state["memory_refs"].append(
                    {
                        "consultation_id": consultation_id,
                        "memory_id": memory_id,
                        "relevance_score": None,
                        "injected_at": _utcnow(),
                    }
                )
            return "INSERT 0 1"

        if compact.startswith("INSERT INTO graeae_audit_log "):
            (
                consultation_id,
                prompt,
                prompt_hash,
                provider,
                response_text,
                response_hash,
                chain_hash,
                prev_id,
                prev_chain_hash,
                task_type,
                quality_score,
            ) = args
            sequence_num = len(self.state["audit_log"]) + 1
            self.state["audit_log"].append(
                {
                    "id": f"audit-{sequence_num}",
                    "sequence_num": sequence_num,
                    "consultation_id": consultation_id,
                    "prompt": prompt,
                    "prompt_hash": prompt_hash,
                    "provider": provider,
                    "response_text": response_text,
                    "response_hash": response_hash,
                    "chain_hash": chain_hash,
                    "prev_id": prev_id,
                    "prev_chain_hash": prev_chain_hash,
                    "task_type": task_type,
                    "quality_score": quality_score,
                    "created_at": _utcnow(),
                }
            )
            return "INSERT 0 1"

        if compact.startswith("DELETE FROM memories WHERE id = $1 AND owner_id = $2"):
            memory_id = args[0]
            memory = self.state["memories"].get(memory_id)
            if memory and memory.get("owner_id") in (args[1], None):
                self.state["memories"].pop(memory_id, None)
                return "DELETE 1"
            return "DELETE 0"

        if compact.startswith("DELETE FROM memories WHERE id = $1"):
            memory_id = args[0]
            if self.state["memories"].pop(memory_id, None):
                return "DELETE 1"
            return "DELETE 0"

        return "OK"

    async def fetchrow(self, query: str, *args):
        compact = " ".join(query.split())

        if compact.startswith("INSERT INTO usage_ledger") or "INSERT INTO usage_ledger" in compact:
            ledger_id = len(self.state.setdefault("usage_ledger", [])) + 1
            record = {
                "id": ledger_id,
                "provider": args[0],
                "model": args[1],
                "task_kind": args[2],
                "tokens_in": args[3],
                "tokens_out": args[4],
                "tokens_reasoning": args[5],
                "est_cost_usd": 0,
                "latency_ms": args[6],
                "outcome": args[7],
                "caller_subsystem": args[8],
                "tier": args[9],
                "session_id": args[10],
                "request_count": args[11],
                "plan_window_id": args[12],
                "path_kind": args[13],
                "ts": _utcnow(),
            }
            for model in self.state.get("model_registry", []):
                if model.get("provider") == args[0] and model.get("model_id") == args[1]:
                    record["est_cost_usd"] = (
                        float(args[3] or 0) * float(model.get("input_cost_per_mtok") or 0)
                        + float(args[4] or 0) * float(model.get("output_cost_per_mtok") or 0)
                    ) / 1000000.0
                    break
            if not record["est_cost_usd"]:
                from decimal import Decimal

                record["est_cost_usd"] = Decimal(str(getattr(self, "_next_ledger_cost", 0)))
            self.state["usage_ledger"].append(record)
            return {
                "id": ledger_id,
                "est_cost_usd": record["est_cost_usd"],
                "registry_match": True,
                "auth_method": "api",
            }

        if compact.startswith("INSERT INTO webhook_subscriptions"):
            webhook_id = str(uuid4())
            record = {
                "id": webhook_id,
                "url": args[0],
                "events": list(args[1]),
                "secret": args[2],
                "description": args[3],
                "owner_id": args[4],
                "namespace": args[5],
                "created": _utcnow(),
                "revoked": False,
                "revoked_at": None,
            }
            self.state.setdefault("webhook_subscriptions", {})[webhook_id] = record
            return record

        if compact.startswith("INSERT INTO graeae_consultations"):
            consultation_id = f"consult-{len(self.state['consultations']) + 1}"
            record = {
                "id": consultation_id,
                "prompt": args[0],
                "task_type": args[1],
                "consensus_response": args[2],
                "consensus_score": args[3],
                "winning_muse": args[4],
                "cost": args[5],
                "latency_ms": args[6],
                "mode": args[7],
                "owner_id": args[8],
                "namespace": args[9],
                "created": _utcnow(),
            }
            self.state["consultations"][consultation_id] = record
            return {"id": consultation_id}

        if compact.startswith("INSERT INTO entities"):
            entity_id = args[0]
            metadata = args[6] if len(args) > 6 else {}
            if isinstance(metadata, str):
                metadata = json.loads(metadata)
            record = {
                "id": entity_id,
                "owner_id": args[1],
                "namespace": args[2],
                "entity_type": args[3],
                "name": args[4],
                "description": args[5],
                "metadata": metadata,
                "related_entities": [],
                "created": _utcnow(),
                "updated": _utcnow(),
            }
            self.state["entities"][entity_id] = record
            return record

        if "SELECT id, prompt, task_type, consensus_response" in compact:
            consultation = self.state["consultations"].get(args[0])
            if "AND owner_id=$2" in compact and (not consultation or consultation.get("owner_id") != args[1]):
                return None
            if "AND namespace=$2" in compact and (not consultation or consultation.get("namespace") != args[1]):
                return None
            if "AND owner_id=$2 AND namespace=$3" in compact and (
                not consultation or consultation.get("owner_id") != args[1] or consultation.get("namespace") != args[2]
            ):
                return None
            return consultation

        if "SELECT id, created FROM graeae_consultations" in compact:
            consultation = self.state["consultations"].get(args[0])
            if "AND namespace=$2" in compact and (not consultation or consultation.get("namespace") != args[1]):
                return None
            if "AND owner_id=$2 AND namespace=$3" in compact and (
                not consultation or consultation.get("owner_id") != args[1] or consultation.get("namespace") != args[2]
            ):
                return None
            if not consultation:
                return None
            return {"id": consultation["id"], "created": consultation["created"]}

        if "SELECT id, chain_hash FROM graeae_audit_log" in compact:
            return self.state["audit_log"][-1] if self.state["audit_log"] else None

        # owner-scoped ownership probe from memory PATCH — checked FIRST
        # because the unscoped string below is a substring of this one.
        if "SELECT id FROM memories WHERE id=$1 AND owner_id=$2" in compact:
            memory = self.state["memories"].get(args[0])
            if memory and memory.get("owner_id") in (args[1], None):
                return {"id": memory["id"]}
            return None

        if "SELECT id FROM memories WHERE id=$1" in compact:
            memory = self.state["memories"].get(args[0])
            return {"id": memory["id"]} if memory else None

        if compact.startswith("SELECT 1 FROM memories WHERE id = $1"):
            memory = self.state["memories"].get(args[0])
            if not memory:
                return None
            if "namespace = $2" in compact and memory.get("namespace") != args[1]:
                return None
            if "owner_id = $2" in compact and memory.get("owner_id") not in (args[1], None):
                return None
            if "owner_id = $3" in compact:
                owner_id = args[2]
                groups = set(args[3] or []) if len(args) > 3 else set()
                mode = int(memory.get("permission_mode") or 0)
                if not (
                    memory.get("owner_id") == owner_id
                    or mode % 10 >= 4
                    or ((mode // 10) % 10 >= 4 and memory.get("group_id") in groups)
                ):
                    return None
            return {"ok": 1}

        if compact.startswith("SELECT owner_id, namespace FROM entities WHERE id"):
            entity = self.state["entities"].get(args[0])
            if not entity:
                return None
            return {"owner_id": entity.get("owner_id"), "namespace": entity.get("namespace")}

        if "FROM entities WHERE id" in compact:
            entity = self.state["entities"].get(args[0])
            if not entity:
                return None
            if "owner_id = $2" in compact and entity.get("owner_id") != args[1]:
                return None
            if "namespace = $3" in compact and entity.get("namespace") != args[2]:
                return None
            return entity

        # owner + namespace check used by DAG _assert_memory_access
        # (v3.1.2 Tier 3 follow-up extended this to two-dimensional tenancy)
        if compact.startswith("SELECT owner_id, namespace FROM memories WHERE id ="):
            memory = self.state["memories"].get(args[0])
            if not memory:
                return None
            return {
                "owner_id": memory.get("owner_id"),
                "namespace": memory.get("namespace"),
            }

        # Legacy single-column path kept for any handler still on it
        if compact.startswith("SELECT owner_id FROM memories WHERE id ="):
            memory = self.state["memories"].get(args[0])
            return {"owner_id": memory.get("owner_id")} if memory else None

        # branch existence check used by create_branch
        if compact.startswith("SELECT id FROM memory_branches WHERE memory_id = $1 AND name = $2"):
            return None  # tests don't pre-populate branches

        if "SELECT cmr.consultation_id, cmr.memory_id, cmr.relevance_score FROM consultation_memory_refs" in compact:
            return self.state["memory_refs"][0] if self.state["memory_refs"] else None

        if "FROM memories WHERE id=$1" in compact:
            return self.state["memories"].get(args[0])

        return None

    async def fetch(self, query: str, *args):
        compact = " ".join(query.split())

        if "FROM graeae_audit_log" in compact and "ORDER BY" in compact:
            rows = list(self.state["audit_log"])
            if "expected_prev_hash" in compact:
                prev_hash_by_id = {}
                prev_chain_hash = None
                for row in sorted(rows, key=lambda item: item["sequence_num"]):
                    prev_hash_by_id[row["id"]] = prev_chain_hash
                    prev_chain_hash = row["chain_hash"]
                rows = [
                    {
                        **row,
                        "expected_prev_hash": prev_hash_by_id[row["id"]],
                    }
                    for row in rows
                ]
            if "scoped_sequence_num" in compact:
                if "c.owner_id = $2" in compact:
                    # fetch_audit_chain non-root: params=(namespace, user_id)
                    owner_id = args[1]
                elif "c.owner_id=$1" in compact:
                    # list_audit_log non-root: params=(user_id, namespace, limit, offset)
                    owner_id = args[0]
                else:
                    owner_id = None  # root with namespace scope
                if owner_id is not None:
                    visible_rows = [
                        row
                        for row in rows
                        if (self.state["consultations"].get(row["consultation_id"], {}).get("owner_id") == owner_id)
                    ]
                else:
                    visible_rows = list(rows)
                rows = []
                scoped_prev_id = None
                verifier_query = "expected_prev_hash" in compact
                for scoped_sequence_num, row in enumerate(
                    sorted(visible_rows, key=lambda item: item["sequence_num"]),
                    start=1,
                ):
                    if verifier_query:
                        rows.append(
                            {
                                **row,
                                "scoped_sequence_num": scoped_sequence_num,
                            }
                        )
                    else:
                        rows.append(
                            {
                                **row,
                                "global_sequence_num": row["sequence_num"],
                                "sequence_num": scoped_sequence_num,
                                "prev_id": scoped_prev_id,
                            }
                        )
                    scoped_prev_id = row["id"]
            elif "c.owner_id = $1" in compact:
                owner_id = args[0]
                rows = [
                    row
                    for row in rows
                    if (self.state["consultations"].get(row["consultation_id"], {}).get("owner_id") == owner_id)
                ]
            if (
                "ORDER BY global_sequence_num DESC" in compact
                or ("FROM graeae_audit_log" in compact and "ORDER BY sequence_num DESC" in compact)
                or "ORDER BY al.sequence_num DESC" in compact
            ):
                rows = list(reversed(rows))
            return rows

        if "FROM consultation_memory_refs WHERE consultation_id=$1" in compact:
            return [ref for ref in self.state["memory_refs"] if ref["consultation_id"] == args[0]]

        if "SELECT indexname FROM pg_indexes" in compact:
            return [
                {"indexname": "idx_consultation_memory_refs_consultation"},
                {"indexname": "idx_consultation_memory_refs_memory"},
                {"indexname": "idx_consultation_memory_refs_injected_at"},
            ]

        if "SELECT column_name FROM information_schema.columns WHERE table_name='graeae_audit_log'" in compact:
            return [
                {"column_name": "id"},
                {"column_name": "prompt"},
                {"column_name": "prompt_hash"},
                {"column_name": "response_hash"},
                {"column_name": "chain_hash"},
            ]

        if "FROM usage_ledger" in compact and "SUM(est_cost_usd)" in compact:
            return [
                {"spent_usd": sum(float(row.get("est_cost_usd") or 0) for row in self.state.get("usage_ledger", []))}
            ]

        if "FROM pantheon_routing_audit" in compact:
            return list(self.state.get("pantheon_routing_audit", []))

        if "FROM model_registry" in compact:
            return list(self.state["model_registry"])

        if "FROM entities" in compact:
            rows = list(self.state["entities"].values())
            if "owner_id=$1" in compact:
                rows = [r for r in rows if r.get("owner_id") == args[0]]
            if "namespace=$2" in compact:
                rows = [r for r in rows if r.get("namespace") == args[1]]
            if "entity_type=$3" in compact:
                rows = [r for r in rows if r.get("entity_type") == args[2]]
            return rows

        if "FROM memories" in compact:
            memories = list(self.state["memories"].values())
            if "to_tsvector" in compact or "content ILIKE" in compact:
                needle = str(args[0]).strip("%").lower()
                memories = [m for m in memories if needle in m["content"].lower()]
            if "category=$1" in compact or "category=$3" in compact:
                category = next((arg for arg in args if arg in {"solutions", "system_tests"}), None)
                if category is not None:
                    memories = [m for m in memories if m["category"] == category]
            return memories

        return []

    async def fetchval(self, query: str, *args):
        compact = " ".join(query.split())

        if "WHERE table_name='consultation_memory_refs'" in compact:
            return True
        if "WHERE table_name='graeae_audit_log'" in compact:
            return True
        if compact == "SELECT COUNT(*) FROM memories":
            return len(self.state["memories"])
        if "SELECT EXISTS(SELECT 1 FROM graeae_consultations WHERE id=$1)" in compact:
            return args[0] in self.state["consultations"]
        if "SELECT EXISTS(SELECT 1 FROM memories WHERE id=$1)" in compact:
            return args[0] in self.state["memories"]
        return None


class _AcquireContext:
    def __init__(self, conn: FakeConnection):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


class FakePool:
    def __init__(self):
        seed_memory = _build_memory_row(
            memory_id="mem_seed_001",
            content="Test memory content for integration search",
        )
        self.state = {
            "memories": {seed_memory["id"]: seed_memory},
            "consultations": {},
            "audit_log": [],
            "memory_refs": [],
            "entities": {},
            "webhook_subscriptions": {},
            "pantheon_routing_audit": [],
            "usage_ledger": [],
            "model_registry": [
                {
                    "provider": "openai",
                    "model_id": "gpt-4o-mini",
                    "display_name": "GPT-4o mini",
                    "input_cost_per_mtok": 0.15,
                    "output_cost_per_mtok": 0.6,
                    "capabilities": ["reasoning", "logic"],
                    "graeae_weight": 0.92,
                    "context_window": 128000,
                    "raw": {},
                }
            ],
        }
        self._conn = FakeConnection(self.state)

    def acquire(self):
        return _AcquireContext(self._conn)


@pytest.fixture
def db_pool():
    """Deterministic fake asyncpg pool for in-process API tests."""
    return FakePool()


@pytest.fixture
def auth_headers():
    """Return authorization headers for authenticated routes when enabled."""
    return {"Authorization": "Bearer test-token-for-testing"}


@pytest.fixture
def mock_graeae_engine():
    """Mock GRAEAE engine for testing."""
    engine = MagicMock()
    engine.consult = AsyncMock(
        return_value={
            "all_responses": {
                "openai": {
                    "response_text": "Paris is the capital of France.",
                    "final_score": 0.95,
                    "latency_ms": 1200,
                    "status": "success",
                    "model_id": "gpt-4o-mini",
                }
            },
            "consensus_response": "Paris is the capital of France.",
            "consensus_score": 0.95,
            "winning_muse": "openai",
            "cost": 0.02,
            "latency_ms": 1200,
            "timestamp": _utcnow().isoformat(),
            "memory_ids": ["mem_seed_001"],
        }
    )
    engine.provider_status = MagicMock(
        return_value={
            "providers": {
                "openai": {"status": "healthy"},
                "anthropic": {"status": "healthy"},
            },
            "cache": {"entries": 0, "hits": 0, "misses": 0, "hit_rate": 0.0},
        }
    )
    engine.providers = {
        "openai": {"model": "gpt-4o-mini"},
        "anthropic": {"model": "claude-3-5-sonnet"},
    }
    return engine


@pytest.fixture(autouse=True)
def _postgres_backend_for_direct_postgres_tests(request, monkeypatch):
    """Direct entity route tests install only a pool-shaped fake.

    Keep the Postgres-only gate aligned with the shared client fixture while
    preserving those tests' local connection spy for SQL assertions.
    """
    if request.node.path.name not in {
        "test_webhooks_entities_namespace.py",
        "test_branch_visibility.py",
    }:
        return
    import mnemos.core.lifecycle as lc
    from tests._fake_backend import FakePoolBackedBackend

    monkeypatch.setattr(lc, "_persistence_backend", FakePoolBackedBackend(None))


@pytest.fixture(autouse=True)
def _patch_direct_dag_visibility_fakes(request, monkeypatch):
    """Teach narrow DAG test fakes the current readable-memory probe."""
    if request.node.path.name not in {
        "test_branch_visibility.py",
    }:
        return
    classes = []
    for name in dir(request.module):
        obj = getattr(request.module, name)
        if isinstance(obj, type) and hasattr(obj, "fetchrow"):
            classes.append(obj)
    for cls in classes:
        if getattr(cls, "_mnemos_visibility_patch", False):
            continue
        original = cls.fetchrow

        async def fetchrow(self, sql: str, *args, _original=original):
            compact = " ".join(sql.split())
            if (
                compact.startswith("SELECT 1 FROM memories WHERE id = $1")
                and "FOR SHARE" not in compact
                and "owner_id = $2" not in compact
            ):
                return {"ok": 1}
            return await _original(self, sql, *args)

        monkeypatch.setattr(cls, "fetchrow", fetchrow)
        monkeypatch.setattr(cls, "_mnemos_visibility_patch", True, raising=False)


@pytest_asyncio.fixture
async def client(monkeypatch, db_pool: FakePool, mock_graeae_engine):
    """Create an in-process AsyncClient bound to the FastAPI app."""
    import mnemos.core.lifecycle as lc
    from mnemos.api.dependencies import configure_auth
    from mnemos.api.main import app

    try:
        import mnemos.domain.graeae.engine as graeae_engine
    except ImportError:
        graeae_engine = None

    configure_auth({"enabled": False})
    from tests._fake_backend import FakePoolBackedBackend

    monkeypatch.setattr(lc, "_pool", db_pool)
    monkeypatch.setattr(lc, "_persistence_backend", FakePoolBackedBackend(db_pool))
    monkeypatch.setattr(lc, "_cache", None)
    monkeypatch.setattr(lc, "_worker_status", {"distillation_worker": "idle"})
    if graeae_engine is not None:
        monkeypatch.setattr(graeae_engine, "get_graeae_engine", lambda: mock_graeae_engine)
    app.state.pool = db_pool

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as ac:
        yield ac


@pytest_asyncio.fixture
async def sample_consultation_id(client: AsyncClient, auth_headers: dict):
    """Create a sample consultation and return its ID for testing."""
    resp = await client.post(
        "/v1/consultations",
        json={"prompt": "Sample consultation for testing", "task_type": "reasoning"},
        headers=auth_headers,
    )
    if resp.status_code == 200:
        data = resp.json()
        return data.get("consultation_id") or data.get("id") or "test-id"
    return "test-id"
