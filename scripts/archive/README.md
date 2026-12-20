# Archived one-off scripts

These scripts are retained for historical reference and are not part of the
active operator workflow. Last-touch dates come from `git log -1` for each
script before it was moved.

- `db2_proof_run.py` — Runs the Db2 repository-surface proof harness; last touched 2026-05-21.
- `oracle_proof_run.py` — Runs the Oracle repository-surface proof harness; last touched 2026-05-21.
- `sqlite_proof_run.py` — Runs the SQLite proof harness and emits a signed artifact; last touched 2026-05-21.
- `postgres_proof_run.py` — Runs the PostgreSQL repository-surface proof harness; last touched 2026-05-21.
- `bench_v4.py` — Benchmarks vector search across PostgreSQL, Oracle, Db2, and SQLite; last touched 2026-05-21.
- `bench_three_backends.py` — Measures cross-backend latency for three backend configurations; last touched 2026-05-21.
- `bench_four_backends.py` — Measures cross-backend latency for four backend configurations; last touched 2026-10-17.
- `oracle_vs_postgres_bench.py` — Compares Oracle and PostgreSQL performance; last touched 2026-05-21.
- `live_apollo_judge_smoke.py` — Smoke-tests a live CrossEncoder checkpoint; last touched 2026-04-28.
- `embed_throughput_bench.py` — Measures embedding throughput across configured endpoints; last touched 2026-10-17.
- `oracle_federation_proof.py` — Exercises and records an Oracle federation pull cycle; last touched 2026-05-21.
- `vault_backfill.py` — Backfills vault namespace rows in an existing store; last touched 2026-06-13.
- `oracle_vs_pythia_perf.py` — Compares Oracle and Pythia performance; last touched 2026-05-19.
- `oracle_embedding_sync.py` — Copies embeddings from PostgreSQL to Oracle and creates indexes; last touched 2026-05-21.
- `backfill_sqlite_embeddings.py` — Backfills embeddings in a SQLite store; last touched 2026-05-23.
- `knemon_phase3_tier_split_executable.py` — Generates executable material for the Knemon phase-three tier split; last touched 2026-07-01.
- `knemon_phase1_baseline_generate.py` — Generates the Knemon phase-one baseline; last touched 2026-07-01.
- `oracle_ee_pgq_proof.py` — Proves Oracle property-graph support through SQL/PGQ; last touched 2026-05-21.
- `bench_ha_pg.py` — Benchmarks high-availability PostgreSQL behavior; last touched 2026-10-17.
- `oracle_ee_duality_proof.py` — Proves Oracle JSON relational duality view behavior; last touched 2026-05-21.
- `oracle_ee_hnsw_bench.py` — Benchmarks Oracle HNSW vector indexing; last touched 2026-05-21.
- `oracle_ee_tde_proof.py` — Proves Oracle transparent data encryption configuration; last touched 2026-05-21.
- `bench_native_federation.py` — Benchmarks native federation operations; last touched 2026-05-28.
- `export_bge_int8.py` — Exports a BGE model in INT8 form; last touched 2026-05-21.
- `backfill_embedding_nomic_http.py` — Backfills embeddings through the Nomic HTTP endpoint; last touched 2026-05-23.
- `bench_bge_int8.py` — Benchmarks BGE INT8 embedding inference; last touched 2026-05-21.
- `oracle_mcp_proof.py` — Exercises MCP tools against Oracle-backed MNEMOS; last touched 2026-05-21.
- `reencode_embeddings.py` — Re-encodes stored SQLite embeddings into the repository representation; last touched 2026-05-23.
- `oracle_mcp_smoke.py` — Smoke-tests the MNEMOS MCP HTTP server over SSE; last touched 2026-05-21.
- `migrate_embeddings_to_join_table.py` — Migrates embeddings into the join-table layout; last touched 2026-05-23.
