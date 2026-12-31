"""CHARON round-trip integration test against real Postgres.

Verifies backup and restore through `GET /v1/export` with sidecars and
secrets enabled, and `POST /v1/import?preserve_owner=true`. It covers
memories, graph triples, version history, and compressed variants on a
real database.

The mocked unit tests in `test_portability.py` cover wire-shape
correctness and access-control rules. This test catches the integration
seams the unit tests can't see — `ON CONFLICT` keys, UUID coercion,
JSONB serialization, type-cast edge cases.

To run locally against a fresh Postgres (with pgvector + pgcrypto):

  MNEMOS_TEST_DB=postgresql://user:pw@host:port/db \\
    pytest tests/test_charon_roundtrip.py -v

The DB must already have all 21 migrations applied. The test
truncates the four CHARON tables between phases; it does NOT touch
schema or any other tables. Don't point this at a database with
real data unless you understand what gets cleared.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict

import pytest
import pytest_asyncio

# MNEMOS_TEST_DB is the fleet-wide convention: 20 test modules in mnemos-core
# use it, charon's own tests/test_streaming_export.py uses it, and it is the
# variable charon's .gitlab-ci.yml actually sets. This module alone gated on
# MNEMOS_TEST_PG_URL, which CI never sets -- so despite CI provisioning a
# Postgres service for it, this live round-trip test had NEVER once executed
# in CI. MNEMOS_TEST_PG_URL is still accepted for local muscle memory (the
# same tolerant pattern as core's tests/test_tz_fix.py).
PG_URL = os.getenv("MNEMOS_TEST_DB") or os.getenv("MNEMOS_TEST_PG_URL")

pytestmark = pytest.mark.skipif(
    not PG_URL,
    reason="requires MNEMOS_TEST_DB pointing at a CHARON test DB",
)


# ─── Fixtures ────────────────────────────────────────────────────────────────


@pytest_asyncio.fixture
async def pool():
    """Real Postgres pool + a real PostgresBackend on the lifecycle singletons.

    The portability handlers take a persistence BACKEND now, not a pooled
    driver connection, so the fixture installs both: the pool (which the test
    body still uses directly for seeding and snapshotting) and the backend the
    routes actually go through. Using the genuine PostgresBackend here -- not a
    double -- is the point: this is the test that exercises the real ABC
    implementations end to end.
    """
    import asyncpg

    import mnemos.core.lifecycle as lc
    from mnemos.persistence.postgres import PostgresBackend

    pool = await asyncpg.create_pool(PG_URL, min_size=1, max_size=4)
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    backend = PostgresBackend(pool, settings)
    prior_pool, prior_backend = lc._pool, lc._persistence_backend
    lc._pool = pool
    lc._persistence_backend = backend
    try:
        yield pool
    finally:
        lc._pool = prior_pool
        lc._persistence_backend = prior_backend
        await pool.close()


async def _truncate_charon_tables(pool):
    """Wipe the four CHARON surfaces. Order matters because of FKs:
    compression variants reference candidates which reference memories;
    versions also depend on memories. CASCADE handles the rest."""
    async with pool.acquire() as conn:
        await conn.execute(
            "TRUNCATE memory_compressed_variants, memory_compression_candidates, "
            "memory_versions, kg_triples, memories CASCADE"
        )


@pytest_asyncio.fixture
async def fresh_db(pool):
    """Truncate before AND after to keep each test isolated even if a
    prior crash left rows behind."""
    await _truncate_charon_tables(pool)
    yield pool
    await _truncate_charon_tables(pool)


# ─── Seed data ───────────────────────────────────────────────────────────────


SEED_MEMORY_ID = "mem_charon_alice_001"
SEED_CONTENT = "Paris is the capital of France."


def _seed_metadata() -> dict[str, Any]:
    """Use the same caller metadata and classification markers as a normal write."""
    from mnemos.core.persisted_text_classification import classify_persisted_text_fields

    return dict(
        classify_persisted_text_fields(
            content=SEED_CONTENT,
            verbatim_content=SEED_CONTENT,
            metadata={"src": "charon-roundtrip-test"},
            namespace="alice-ns",
        ).metadata
    )


_SEED_METADATA = _seed_metadata()
SEED_KG_ID = "kg_charon_alice_001"
SEED_OWNER = "alice"
SEED_NAMESPACE = "alice-ns"
# v5.0.3 upgrades memories.created/updated to TIMESTAMPTZ, matching the
# sidecar tables. Keep fixture datetimes aware so asyncpg encodes them
# against the current schema.
SEED_TIMESTAMP = datetime(2026, 1, 15, 10, 30, 0, tzinfo=timezone.utc)


async def _seed(pool):
    """Insert one row per CHARON surface. The point is to cover every
    column that the export/import codepaths touch, not to be
    exhaustive — minor variations on the same shape would just slow
    the test without adding signal."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            # 1. memory
            await conn.execute(
                """
                INSERT INTO memories (
                    id, content, category, subcategory, metadata,
                    quality_rating, owner_id, namespace, permission_mode,
                    source_model, source_provider, source_session, source_agent,
                    created, updated, verbatim_content
                )
                VALUES (
                    $1, $2, $3, $4, $5::jsonb,
                    $6, $7, $8, $9,
                    $10, $11, $12, $13,
                    $14, $14, $2
                )
                """,
                SEED_MEMORY_ID,
                "Paris is the capital of France.",
                "facts",
                "geography",
                json.dumps(_SEED_METADATA),
                85,
                SEED_OWNER,
                SEED_NAMESPACE,
                600,
                "claude-opus-4-7",
                "anthropic",
                "session_charon",
                "tester",
                SEED_TIMESTAMP,
            )

            # 2. kg_triple
            await conn.execute(
                """
                INSERT INTO kg_triples (
                    id, subject, predicate, object,
                    subject_type, object_type,
                    valid_from, memory_id, confidence,
                    created, owner_id, namespace
                )
                VALUES (
                    $1, $2, $3, $4,
                    $5, $6,
                    $7, $8, $9,
                    $10, $11, $12
                )
                """,
                SEED_KG_ID,
                "Paris",
                "capitalOf",
                "France",
                "place",
                "place",
                SEED_TIMESTAMP,
                SEED_MEMORY_ID,
                0.95,
                SEED_TIMESTAMP,
                SEED_OWNER,
                SEED_NAMESPACE,
            )

            # The trigger created version 1. Add a manual main snapshot
            # with the same live fields and a version-specific message.
            await conn.execute(
                """
                INSERT INTO memory_versions (
                    memory_id, version_num, content, category, subcategory,
                    metadata, verbatim_content,
                    owner_id, namespace, permission_mode,
                    source_model, source_provider, source_session, source_agent,
                    snapshot_at, snapshot_by, change_type,
                    commit_hash, branch
                )
                VALUES (
                    $1, $2, $3, $4, $5,
                    $6::jsonb, $7,
                    $8, $9, $10,
                    $11, $12, $13, $14,
                    $15, $16, $17,
                    $18, $19
                )
                """,
                SEED_MEMORY_ID,
                2,
                "Paris is the capital of France.",
                "facts",
                "geography",
                json.dumps({**_SEED_METADATA, "commit_message": "Second revision"}),
                "Paris is the capital of France.",
                SEED_OWNER,
                SEED_NAMESPACE,
                600,
                "claude-opus-4-7",
                "anthropic",
                "session_charon",
                "tester",
                SEED_TIMESTAMP,
                "alice",
                "update",
                "abcd" * 16,
                "main",
            )
            # A complete main line ends at the recorded branch head. The
            # manual version insert does not advance that pointer itself.
            await conn.execute(
                "UPDATE memory_branches SET head_version_id = ("
                "SELECT id FROM memory_versions WHERE memory_id = $1 AND branch = 'main' AND version_num = 2"
                ") WHERE memory_id = $1 AND name = 'main'",
                SEED_MEMORY_ID,
            )

            # 4. memory_compressed_variants — needs a candidate row first
            # since winner_candidate_id references it.
            cand_id = uuid.uuid4()
            contest_id = uuid.uuid4()
            await conn.execute(
                """
                INSERT INTO memory_compression_candidates (
                    id, memory_id, owner_id, contest_id,
                    engine_id, engine_version,
                    compressed_content, original_tokens, compression_ratio,
                    composite_score, scoring_profile, gpu_used, is_winner,
                    judge_model, created
                )
                VALUES ($1, $2, $3, $4, $5, $6,
                        $7, $8, $9,
                        $10, $11, $12, $13,
                        $14, $15)
                """,
                cand_id,
                SEED_MEMORY_ID,
                SEED_OWNER,
                contest_id,
                "apollo",
                "1.0",
                "PAR=cap(FRA)",
                10,
                2.5,
                0.81,
                "balanced",
                False,
                True,
                "claude-opus-4-7",
                SEED_TIMESTAMP,
            )
            await conn.execute(
                """
                INSERT INTO memory_compressed_variants (
                    memory_id, owner_id, winner_candidate_id,
                    engine_id, engine_version, compressed_content,
                    compressed_tokens, compression_ratio,
                    quality_score, composite_score,
                    scoring_profile, judge_model, selected_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                """,
                SEED_MEMORY_ID,
                SEED_OWNER,
                cand_id,
                "apollo",
                "1.0",
                "PAR=cap(FRA)",
                4,
                2.5,
                0.87,
                0.81,
                "balanced",
                "claude-opus-4-7",
                SEED_TIMESTAMP,
            )


async def _snapshot(pool) -> Dict[str, Any]:
    """Return the current state of the four CHARON tables as plain
    dicts so we can compare pre-export vs post-import for equality."""

    def with_decoded_metadata(row):
        data = dict(row)
        if isinstance(data["metadata"], str):
            data["metadata"] = json.loads(data["metadata"])
        return data

    async with pool.acquire() as conn:
        memories = await conn.fetch(
            "SELECT id, content, verbatim_content, category, subcategory, owner_id, namespace, "
            "permission_mode, quality_rating, source_model, source_provider, "
            "source_session, source_agent, metadata, created, updated "
            "FROM memories WHERE id = $1",
            SEED_MEMORY_ID,
        )
        kg_triples = await conn.fetch(
            "SELECT id, subject, predicate, object, subject_type, object_type, "
            "memory_id, confidence, owner_id, namespace "
            "FROM kg_triples WHERE id = $1",
            SEED_KG_ID,
        )
        versions = await conn.fetch(
            "SELECT id::text AS id, memory_id, version_num, content, category, "
            "subcategory, verbatim_content, metadata, owner_id, namespace, "
            "permission_mode, source_model, snapshot_by, change_type, "
            "commit_hash, branch "
            "FROM memory_versions WHERE memory_id = $1 ORDER BY version_num",
            SEED_MEMORY_ID,
        )
        variants = await conn.fetch(
            "SELECT memory_id, owner_id, winner_candidate_id, engine_id, "
            "engine_version, compressed_content, compressed_tokens, "
            "compression_ratio, quality_score, composite_score, "
            "scoring_profile, judge_model "
            "FROM memory_compressed_variants WHERE memory_id = $1",
            SEED_MEMORY_ID,
        )
    return {
        "memories": [with_decoded_metadata(r) for r in memories],
        "kg_triples": [dict(r) for r in kg_triples],
        "memory_versions": [with_decoded_metadata(r) for r in versions],
        "memory_compressed_variants": [dict(r) for r in variants],
    }


def _root_user():
    from mnemos.api.dependencies import UserContext

    return UserContext(
        user_id="root_admin",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=True,
    )


# ─── Tests ───────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_charon_full_round_trip(fresh_db):
    """Restore a native backup into an empty store and compare the stored rows."""
    pool = fresh_db
    from mnemos.api.routes import portability
    from mnemos.core.secret_detection import SECRET_CLEAN_MARKER_KEY

    await _seed(pool)
    before = await _snapshot(pool)

    assert len(before["memories"]) == 1, "seed should produce exactly one memory"
    assert before["memories"][0]["metadata"].get(SECRET_CLEAN_MARKER_KEY)
    assert len(before["kg_triples"]) == 1
    # Two memory_versions: v1 auto-created by the mnemos_version_snapshot
    # trigger on the memory INSERT, v2 inserted explicitly by _seed.
    assert len(before["memory_versions"]) == 2
    assert len(before["memory_compressed_variants"]) == 1

    # A native backup carries the original metadata, including classification markers.
    envelope = await portability.export_memories(
        category=None,
        limit=1000,
        offset=0,
        owner_id=SEED_OWNER,
        namespace=SEED_NAMESPACE,
        include_sidecars=True,
        include_secrets=True,
        user=_root_user(),
    )

    # Sanity: envelope contains exactly the rows we expect.
    assert envelope.includes_secrets is True
    assert envelope.record_count == 1
    assert envelope.records[0].payload["metadata"] == before["memories"][0]["metadata"]
    assert envelope.kg_triples is not None and len(envelope.kg_triples) == 1
    assert envelope.memory_versions is not None and len(envelope.memory_versions) == 2
    assert envelope.compression_manifest is not None and len(envelope.compression_manifest) == 1

    # Wipe the slate. Re-importing into the same DB exercises ON
    # CONFLICT (which we've separately tested); the CHARON contract
    # is that an export+import against an empty DB reproduces state.
    await _truncate_charon_tables(pool)
    cleared = await _snapshot(pool)
    assert all(len(v) == 0 for v in cleared.values()), "truncate should clear all four tables"

    # Round-trip the envelope back in.
    stats = await portability.import_memories(
        envelope=envelope,
        preserve_owner=True,
        user=_root_user(),
    )

    assert stats.imported == 1, f"memory import failed: {stats.errors}"
    assert stats.failed == 0, f"unexpected failures: {stats.errors}"
    assert stats.sidecars_failed == {}, stats.errors
    assert stats.sidecars_imported == {
        "kg_triples": 1,
        "memory_versions": 2,
        "compression_manifest": 1,
    }, f"sidecar import counts off: {stats.sidecars_imported}; errors={stats.errors}"

    after = await _snapshot(pool)

    assert after["memories"] == before["memories"], (
        f"memory roundtrip lost data:\n  before: {before['memories']}\n  after:  {after['memories']}"
    )
    assert after["kg_triples"] == before["kg_triples"], (
        f"kg_triples roundtrip lost data:\n  before: {before['kg_triples']}\n  after:  {after['kg_triples']}"
    )
    assert after["memory_versions"] == before["memory_versions"], (
        "memory_versions roundtrip lost data:\n"
        f"  before: {before['memory_versions']}\n"
        f"  after:  {after['memory_versions']}"
    )
    # Compression variants round-trip in full EXCEPT winner_candidate_id.
    #
    # That column is an FK into memory_compression_candidates. MPF defines a
    # `compression_candidates` sidecar, but the exporter never populates it
    # (and import_ rejects an envelope that carries one, with a 415), so a
    # restore into a database that lacks the candidate row cannot resolve the
    # reference. The FK is declared ON DELETE SET NULL, i.e. the schema itself
    # treats NULL as the correct state for a variant whose candidate is gone,
    # so the importer degrades the pointer and records a warning rather than
    # discarding the whole variant.
    #
    # Before this was fixed, the importer REJECTED the entry outright, so the
    # compressed content, scores and engine metadata were all lost on every
    # restore into a fresh database -- silent data loss in the primary backup
    # path. Asserting the narrowed contract here keeps the remaining
    # limitation visible and regression-tested instead of hidden.
    #
    # Closing the gap fully means shipping a real compression_candidates
    # export+import surface, which changes what the published MPF format
    # emits; that is a format decision, tracked separately.
    _LINEAGE = "winner_candidate_id"
    before_variants = [{k: v for k, v in row.items() if k != _LINEAGE} for row in before["memory_compressed_variants"]]
    after_variants = [{k: v for k, v in row.items() if k != _LINEAGE} for row in after["memory_compressed_variants"]]
    assert after_variants == before_variants, (
        "memory_compressed_variants roundtrip lost data:\n"
        f"  before: {before['memory_compressed_variants']}\n"
        f"  after:  {after['memory_compressed_variants']}"
    )
    assert before["memory_compressed_variants"][0][_LINEAGE] is not None, (
        "fixture should seed a real winner candidate, otherwise the degradation below proves nothing"
    )
    assert after["memory_compressed_variants"][0][_LINEAGE] is None, (
        "winner_candidate_id must degrade to NULL when the candidate row is absent from the target database"
    )
    assert any("winner_contest_id" in err and "NULL winner" in err for err in stats.errors), (
        f"the lineage degradation must be RECORDED, not silent; errors were: {stats.errors}"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("include_secrets", [True, False], ids=["backup", "redacted"])
async def test_charon_re_import_is_idempotent(fresh_db, include_secrets):
    """Reapplying an export to its source leaves the stored rows intact."""
    pool = fresh_db
    from mnemos.api.routes import portability
    from mnemos.core.secret_detection import SECRET_CLEAN_MARKER_KEY

    await _seed(pool)
    before = await _snapshot(pool)

    envelope = await portability.export_memories(
        category=None,
        limit=1000,
        offset=0,
        owner_id=SEED_OWNER,
        namespace=SEED_NAMESPACE,
        include_sidecars=True,
        include_secrets=include_secrets,
        user=_root_user(),
    )

    skipped = {"kg_triples": 1, "compression_manifest": 1}
    failed = {}
    if include_secrets:
        skipped["memory_versions"] = 2
    else:
        # Redaction removes classification markers. Version replay requires exact metadata.
        assert SECRET_CLEAN_MARKER_KEY not in envelope.records[0].payload["metadata"]
        assert envelope.memory_versions is not None and len(envelope.memory_versions) == 2
        assert all(SECRET_CLEAN_MARKER_KEY not in entry["metadata"] for entry in envelope.memory_versions)
        failed["memory_versions"] = 2

    for _ in range(2):
        stats = await portability.import_memories(
            envelope=envelope.model_copy(deep=True),
            preserve_owner=True,
            user=_root_user(),
        )
        assert (stats.imported, stats.skipped, stats.failed) == (0, 1, 0), stats.errors
        assert stats.sidecars_imported == {}
        assert stats.sidecars_skipped == skipped, stats.errors
        assert stats.sidecars_failed == failed, stats.errors
        assert all("existing row doesn't match envelope claim" in error for error in stats.errors)
        assert await _snapshot(pool) == before


@pytest.mark.asyncio
async def test_charon_export_omits_sidecars_when_flag_off(fresh_db):
    """With include_sidecars=False (the default), the envelope must
    NOT carry the three sidecar arrays — back-compat with 0.1.0
    consumers that only know about kind=memory."""
    pool = fresh_db
    from mnemos.api.routes import portability

    await _seed(pool)

    envelope = await portability.export_memories(
        category=None,
        limit=1000,
        offset=0,
        owner_id=SEED_OWNER,
        namespace=SEED_NAMESPACE,
        include_sidecars=False,
        user=_root_user(),
    )

    assert envelope.record_count == 1
    assert envelope.kg_triples is None
    assert envelope.memory_versions is None
    assert envelope.compression_manifest is None
