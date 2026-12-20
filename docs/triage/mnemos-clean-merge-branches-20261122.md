# MNEMOS clean-merge branch triage (2026-11-22)

Read-only triage of the live MNEMOS branches that merge cleanly into `master`.
Nothing was deleted, rebased, merged or otherwise rewritten: every number below
comes from read-only git plumbing plus throwaway worktrees used to run a
branch's own test files against a trial merge of `master`.

## Scope and method

- Baseline: `master` @ `08663e82` (the commit this report is cut from).
- Universe: every remote branch of the `mnemos` repository whose tip is **not** an
  ancestor of `master` — 5239 refs. The *live* set is the open work window:
  tip commit dated **2026-11-18 or later** — **596 branches**. The backlog
  note quotes ~618 live branches; the observed window holds 596,
  split 368 clean-merge / 225 conflicting /
  3 unrelated-history.
- Merge outcome is decided with `git merge-tree --write-tree master <branch>`: exit 0
  = clean, exit 1 = conflict, anything else = unrelated history (no merge base).
- Sampling: the clean-merge branches are taken **oldest first** by tip commit date and
  capped at **120** branches, as instructed. The
  248 clean-merge branches that were **not** examined are listed at the end.
- *Contained in master* is true when any of these hold:
  1. the trial merge is empty (the merged tree equals `master`'s tree),
  2. every commit unique to the branch has a patch-id already present in `master`
     (patch-id equivalence),
  3. every file the branch changes is byte-identical to what `master` already has.
- *Touched tests*: only the test files the branch itself touches are run, and only in
  the trial merge of `master` + the branch. Files that need a live service
  (`tests/integration_nats/`, `tests/integration_patroni/`, `tests/test_live_e2e.py`, or a
  `MNEMOS_TEST_DB` / `MNEMOS_NATS_TEST_URL` DSN) are skipped, never run.
- *Overlaps*: other branches **inside this sample** that touch at least one of the
  same files.

## Summary

| metric | value |
| --- | --- |
| live branches in the window (tip not merged into `master`) | 596 |
| ... merge cleanly into `master` | 368 |
| ... conflict | 225 |
| ... unrelated history | 3 |
| clean-merge branches sampled (oldest first) | 120 |
| clean-merge branches NOT examined | 248 |
| sampled branches already contained in `master` | 3 |
| sampled branches touching at least one test file | 78 |
| ... of which the touched tests pass | 73 |
| ... of which the touched tests fail | 4 |
| ... of which the touched tests collect nothing (skipped) | 1 |
| sampled branches touching no test file | 42 |
| sampled branches overlapping another sampled branch | 78 |

## Branches (oldest first)

| Branch | Last commit | Files | Contained in master? | Touched tests | Overlaps |
| --- | --- | --- | --- | --- | --- |
| `INTERNAL-FB194-20261118` | 2026-11-18 | 2: `PLAN-FB194.md`, `tests/test_search_ordering_20261105.py` | no | pass (16 passed) | 1: `review/freebuff/FB194-20261105-01a1ee1d-2fbc-70c7-9e92-c4438dbb8887` |
| `INTERNAL-FB202-20261118` | 2026-11-18 | 19: `PLAN-FB322.md`, `PLAN-FB338.md`, `REVIEW_VERDICT_freebuff-FB461-20261106.json` (+16 more) | no | pass (104 passed) | 16: `INTERNAL-FB234-20261118`, `FREEBUFF-FB220-LAND-20261117`, `FREEBUFF-FB228-LAND-20261117` (+13 more) |
| `INTERNAL-FB234-20261118` | 2026-11-18 | 19: `PLAN-FB322.md`, `PLAN-FB338.md`, `REVIEW_VERDICT_freebuff-FB461-20261106.json` (+16 more) | no | pass (107 passed) | 16: `INTERNAL-FB202-20261118`, `FREEBUFF-FB220-LAND-20261117`, `FREEBUFF-FB228-LAND-20261117` (+13 more) |
| `FREEBUFF-FB181-LAND-20261117` | 2026-11-18 | 5: `PLAN-FB181-LAND.md`, `PLAN-FB181.md`, `REVIEW_VERDICT_FREEBUFF-FB181-LAND-20261117.json` (+2 more) | no | pass (16 passed) | 12: `freebuff/FB139-20261103-r1`, `freebuff/FB174-20261104`, `freebuff/FB175-20261104` (+9 more) |
| `FREEBUFF-FB220-LAND-20261117` | 2026-11-18 | 21: `PLAN-FB220-LAND.md`, `PLAN-FB220.md`, `PLAN-FB322.md` (+18 more) | no | pass (103 passed) | 16: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB228-LAND-20261117` (+13 more) |
| `FREEBUFF-FB228-LAND-20261117` | 2026-11-18 | 22: `PLAN-FB228-LAND.md`, `PLAN-FB228.md`, `PLAN-FB322.md` (+19 more) | no | pass (106 passed) | 16: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB220-LAND-20261117` (+13 more) |
| `FREEBUFF-FB235-LAND-20261117` | 2026-11-18 | 21: `PLAN-FB235-LAND.md`, `PLAN-FB322.md`, `PLAN-FB338.md` (+18 more) | no | pass (99 passed) | 16: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB220-LAND-20261117` (+13 more) |
| `FREEBUFF-FB242-LAND-20261117` | 2026-11-18 | 21: `PLAN-FB242-LAND.md`, `PLAN-FB322.md`, `PLAN-FB338.md` (+18 more) | no | pass (103 passed) | 16: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB220-LAND-20261117` (+13 more) |
| `freebuff/FB1005-20261107` | 2026-11-18 | 4: `PLAN-FB1005.md`, `REVIEW_VERDICT_freebuff-FB1005-20261107.json`, `tests/test_sqlite_cosine_rust_optin.py` (+1 more) | no | pass (16 passed) | 1: `review/freebuff/FB1005-20261107-01a1ed16-bcf9-708e-83dc-c3aea9492dc9` |
| `freebuff/FB139-20261103-r1` | 2026-11-18 | 10: `REVIEW_VERDICT_hv-ty-mnemos-api-routes-tunnels-20261105.json`, `mnemos/domain/consultation_recall.py`, `mnemos/domain/memory_dedup.py` (+7 more) | no | pass (165 passed) | 11: `FREEBUFF-FB181-LAND-20261117`, `freebuff/FB174-20261104`, `freebuff/FB175-20261104` (+8 more) |
| `freebuff/FB174-20261104` | 2026-11-18 | 27: `PLAN-FB156.md`, `PLAN-FB174.md`, `PLAN-FB201.md` (+24 more) | no | pass (338 passed) | 24: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB181-LAND-20261117` (+21 more) |
| `freebuff/FB175-20261104` | 2026-11-18 | 4: `PLAN-FB175.md`, `REVIEW_VERDICT_freebuff-FB175-20261104.json`, `REVIEW_VERDICT_hv-ty-mnemos-api-routes-tunnels-20261105.json` (+1 more) | no | pass (8 passed) | 11: `FREEBUFF-FB181-LAND-20261117`, `freebuff/FB139-20261103-r1`, `freebuff/FB174-20261104` (+8 more) |
| `freebuff/FB195-20261105` | 2026-11-18 | 26: `PLAN-FB195.md`, `tests/golden/mcp_tools/branch_memory.json`, `tests/golden/mcp_tools/bulk_create_memories.json` (+23 more) | no | pass (27 passed) | 1: `review/freebuff/FB195-20261105-01a1ee1b-a5ea-7e9f-a8e0-8c01597eeb63` |
| `freebuff/FB196-20261105` | 2026-11-18 | 6: `PLAN-FB196.md`, `mnemos/db_migrations/migrations_oracle/0021_hive_agents.sql`, `mnemos/db_migrations/migrations_oracle/0022_hive_jobs.sql` (+3 more) | no | FAIL (3 failed, 17 passed) | 1: `review/freebuff/FB196-20261105-01a1ee3f-ef4d-745e-95e3-8c7ad0aa0c4e` |
| `freebuff/FB209-20261105` | 2026-11-18 | 2: `PLAN-FB209.md`, `tests/test_federation_cursor_edges_20261105.py` | no | pass (6 passed) | 1: `review/freebuff/FB209-20261105-01a1edca-542c-7be3-ba99-84100806f654` |
| `freebuff/FB213-20261105` | 2026-11-18 | 2: `PLAN-FB213.md`, `tests/test_installer_upgrade_rollback_20261105.py` | no | pass (5 passed) | 1: `review/freebuff/FB213-20261105-01a1edcf-9f9f-7fd5-8f5d-0d6e2d668416` |
| `freebuff/FB218-20261105` | 2026-11-18 | 2: `PLAN-FB218.md`, `tests/test_recall_and_consolidation_20261105.py` | no | pass (7 passed) | 3: `freebuff/FB219-20261105`, `review/freebuff/FB218-20261105-01a1ed80-4492-7417-82b3-b9aa92820b39`, `review/freebuff/FB219-20261105-01a1ed7e-9421-73ba-9ef5-d41ccaff5f26` |
| `freebuff/FB219-20261105` | 2026-11-18 | 4: `PLAN-FB218.md`, `PLAN-FB219.md`, `tests/test_portability_roundtrip_20261105.py` (+1 more) | no | pass (15 passed) | 3: `freebuff/FB218-20261105`, `review/freebuff/FB218-20261105-01a1ed80-4492-7417-82b3-b9aa92820b39`, `review/freebuff/FB219-20261105-01a1ed7e-9421-73ba-9ef5-d41ccaff5f26` |
| `freebuff/FB233-20261105` | 2026-11-18 | 20: `PLAN-FB233.md`, `PLAN-FB322.md`, `PLAN-FB338.md` (+17 more) | no | pass (108 passed) | 15: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB220-LAND-20261117` (+12 more) |
| `freebuff/FB262-20261106` | 2026-11-18 | 20: `PLAN-FB262-LAND.md`, `PLAN-FB322.md`, `PLAN-FB338.md` (+17 more) | no | pass (112 passed) | 15: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB220-LAND-20261117` (+12 more) |
| `freebuff/FB434-20261106` | 2026-11-18 | 2: `REVIEW_VERDICT_freebuff-FB434-20261106.json`, `tests/test_morpheus_errors_20261106.py` | no | pass (9 passed) | 14: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB220-LAND-20261117` (+11 more) |
| `freebuff/FB732-20261106` | 2026-11-18 | 3: `PLAN-FB732.md`, `REVIEW_VERDICT_freebuff-FB732-20261106.json`, `tests/test_graeae_engine_20261106.py` | no | pass (9 passed) | 1: `review/freebuff/FB732-20261106-01a1ee69-e01e-7c21-a921-6dd9b25cb781` |
| `freebuff/FB78-20261031-r1` | 2026-11-18 | 34: `.scratch/review_diff.patch`, `.scratch/review_prompt_r2.txt`, `.scratch/review_r2.err` (+31 more) | no | pass (133 passed) | 24: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB181-LAND-20261117` (+21 more) |
| `freebuff/FB78-20261031-r2-fix-20261104` | 2026-11-18 | 31: `.scratch/after_failures.txt`, `.scratch/merge-verify/b.txt`, `.scratch/merge-verify/branch_failures_bare_venv.txt` (+28 more) | no | no test files touched | 11: `FREEBUFF-FB181-LAND-20261117`, `freebuff/FB139-20261103-r1`, `freebuff/FB174-20261104` (+8 more) |
| `hv/bf-mnemos-lint-202611082342-17-verify` | 2026-11-18 | 5: `tests/test_mcp_graeae_budget_ledger.py`, `tests/test_mcp_oauth.py`, `tests/test_mcp_oauth_backend_lifecycle.py` (+2 more) | no | pass (74 passed) | none in the sample |
| `hv/cf-mn-audit-proof-visibility-20261106-rebase` | 2026-11-18 | 4: `docs/AUDIT_CHAIN.md`, `mnemos/api/routes/audit.py`, `tests/test_audit_proof_tenant_isolation.py` (+1 more) | no | pass (10 passed) | none in the sample |
| `hv/fb979-cols-char-merge-20261118` | 2026-11-18 | 1: `tests/test_memory_cols_20261107.py` | no | pass (14 passed) | none in the sample |
| `hv/lb-cf2-compose-upgrade-file-list-20261118` | 2026-11-18 | 5: `docker-compose.staging.yml`, `docker-compose.yml`, `mnemos/installer/db.py` (+2 more) | no | pass (34 passed) | 4: `job-mn-26-merge`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f05d-0d42-7108-96bc-1584609c71f2`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f07c-c441-7850-9667-24754ad8407b` (+1 more) |
| `hv/lb-merge-bk-nf-mn-09-20261118` | 2026-11-18 | 1: `tests/test_secret_stripe_jwt_aws_split_tokens.py` | yes — empty trial-merge diff | pass (34 passed) | 6: `hv/lb-merge-bl-mn-07-20261118`, `hv/lb-merge-lt-mn-fb1120-sessions-ctx-20261118`, `hv/resolve-FB772-master-20261118` (+3 more) |
| `hv/lb-merge-bl-mn-07-20261118` | 2026-11-18 | 1: `tests/test_secret_stripe_jwt_aws_split_tokens.py` | yes — empty trial-merge diff | pass (34 passed) | 6: `hv/lb-merge-bk-nf-mn-09-20261118`, `hv/lb-merge-lt-mn-fb1120-sessions-ctx-20261118`, `hv/resolve-FB772-master-20261118` (+3 more) |
| `hv/lb-merge-cf-mn-compression-manifests-redact-20261106-20261118` | 2026-11-18 | 17: `mnemos/api/memory_mutations.py`, `mnemos/api/routes/document_import.py`, `mnemos/api/routes/ingest.py` (+14 more) | no | pass (290 passed) | 1: `review/hv/lb-merge-cf-mn-compression-manifests-redact-20261106-20261118-01a1efcd-dc8a-7a9c-b693-771768f0a366` |
| `hv/lb-merge-lt-db2-sha256-20261104-20261118` | 2026-11-18 | 1: `tests/test_db2_sha256_portability_20261104.py` | no | pass (0 passed) | none in the sample |
| `hv/lb-merge-lt-mn-fb1120-sessions-ctx-20261118` | 2026-11-18 | 2: `tests/test_secret_stripe_jwt_aws_split_tokens.py`, `tests/test_sessions_characterisation_20261107.py` | no | pass (71 passed) | 6: `hv/lb-merge-bk-nf-mn-09-20261118`, `hv/lb-merge-bl-mn-07-20261118`, `hv/resolve-FB772-master-20261118` (+3 more) |
| `hv/lb-merge-lt-mn-nats-events-chars-20261118` | 2026-11-18 | 1: `tests/test_mnemos_persistence_nats_events_characterisation_20261105.py` | no | pass (53 passed) | none in the sample |
| `hv/lt-installer-detect-land-20261118` | 2026-11-18 | 1: `tests/test_mnemos_installer_detect_characterisation_20261105.py` | no | pass (145 passed) | none in the sample |
| `hv/mn-14-20261118-delivery-merge` | 2026-11-18 | 1: `docs/refreshes/2026-11-18-hv-bl-mn-14-delivery-merge.md` | no | no test files touched | none in the sample |
| `hv/mn33-master-merge-20261118` | 2026-11-18 | 1: `tests/test_edge_profile_unsupported_routes.py` | no | pass (9 passed) | none in the sample |
| `hv/resolve-FB772-master-20261118` | 2026-11-18 | 1: `tests/test_secret_stripe_jwt_aws_split_tokens.py` | no | pass (34 passed) | 6: `hv/lb-merge-bk-nf-mn-09-20261118`, `hv/lb-merge-bl-mn-07-20261118`, `hv/lb-merge-lt-mn-fb1120-sessions-ctx-20261118` (+3 more) |
| `job-mn-26-merge` | 2026-11-18 | 17: `mnemos/db_migrations/migrations/0072_federation_peer_sync_counters.sql`, `mnemos/db_migrations/migrations_db2/0001_core_schema.sql`, `mnemos/db_migrations/migrations_db2/0072_federation_peer_sync_counters.sql` (+14 more) | no | FAIL (5 failed, 21 passed) | 4: `hv/lb-cf2-compose-upgrade-file-list-20261118`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f05d-0d42-7108-96bc-1584609c71f2`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f07c-c441-7850-9667-24754ad8407b` (+1 more) |
| `newjob/bl-mn-33-merge-20261118` | 2026-11-18 | 1: `tests/test_secret_stripe_jwt_aws_split_tokens.py` | yes — empty trial-merge diff | pass (34 passed) | 6: `hv/lb-merge-bk-nf-mn-09-20261118`, `hv/lb-merge-bl-mn-07-20261118`, `hv/lb-merge-lt-mn-fb1120-sessions-ctx-20261118` (+3 more) |
| `review-verdict-mn14-recheck` | 2026-11-18 | 2: `REVIEW_VERDICT_hv-mn-14-20261111.json`, `REVIEW_VERDICT_hv-mn-14-recheck-20261111.json` | no | no test files touched | 1: `review/hv/mn-14-recheck-20261111-01a1efa7-0a7f-7e49-a708-3e82e3d1a9b2` |
| `review/freebuff/FB1005-20261107-01a1ed16-bcf9-708e-83dc-c3aea9492dc9` | 2026-11-18 | 4: `PLAN-FB1005.md`, `REVIEW_VERDICT_freebuff-FB1005-20261107.json`, `tests/test_sqlite_cosine_rust_optin.py` (+1 more) | no | pass (16 passed) | 1: `freebuff/FB1005-20261107` |
| `review/freebuff/FB1119-20261107-01a1efa6-ec38-7e3b-aa49-49f585dc90ee` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB1119-20261107.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB1123-20261107-01a1efa6-ed3d-7c4a-a8a7-185630189c96` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB1123-20261107.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB139-20261103-r1-01a1ef12-1dff-7657-ad81-6c894c1c8e32` | 2026-11-18 | 11: `REVIEW_VERDICT_freebuff-FB139-20261103-r1.json`, `REVIEW_VERDICT_hv-ty-mnemos-api-routes-tunnels-20261105.json`, `mnemos/domain/consultation_recall.py` (+8 more) | no | pass (166 passed) | 11: `FREEBUFF-FB181-LAND-20261117`, `freebuff/FB139-20261103-r1`, `freebuff/FB174-20261104` (+8 more) |
| `review/freebuff/FB155-20261103-r1-01a1ed09-4fd5-78ea-9b93-e1c5ba7de11a` | 2026-11-18 | 6: `.scratch/verification_report_0356e3c8_readonly_2026-11-05b.json`, `PLAN-FB155.md`, `REVIEW_VERDICT_freebuff-FB155-20261103-r1.json` (+3 more) | no | pass (12 passed) | 11: `FREEBUFF-FB181-LAND-20261117`, `freebuff/FB139-20261103-r1`, `freebuff/FB174-20261104` (+8 more) |
| `review/freebuff/FB174-20261104-01a1eea4-1b3c-70da-a0d3-0d91a6dbc56e` | 2026-11-18 | 28: `PLAN-FB156.md`, `PLAN-FB174.md`, `PLAN-FB201.md` (+25 more) | no | pass (338 passed) | 24: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB181-LAND-20261117` (+21 more) |
| `review/freebuff/FB175-20261104-01a1ee93-83dc-7d85-b0eb-74332c6f1fa8` | 2026-11-18 | 4: `PLAN-FB175.md`, `REVIEW_VERDICT_freebuff-FB175-20261104.json`, `REVIEW_VERDICT_hv-ty-mnemos-api-routes-tunnels-20261105.json` (+1 more) | no | pass (8 passed) | 11: `FREEBUFF-FB181-LAND-20261117`, `freebuff/FB139-20261103-r1`, `freebuff/FB174-20261104` (+8 more) |
| `review/freebuff/FB181-20261104-01a1ee77-c536-73b8-a7d5-5ca21abe6557` | 2026-11-18 | 3: `PLAN-FB181.md`, `REVIEW_VERDICT_freebuff-FB181-20261104.json`, `tests/test_portability_roundtrip_20261104.py` | no | pass (16 passed) | 1: `FREEBUFF-FB181-LAND-20261117` |
| `review/freebuff/FB194-20261105-01a1ee1d-2fbc-70c7-9e92-c4438dbb8887` | 2026-11-18 | 3: `PLAN-FB194.md`, `REVIEW_VERDICT_freebuff-FB194-20261105.json`, `tests/test_search_ordering_20261105.py` | no | pass (16 passed) | 1: `INTERNAL-FB194-20261118` |
| `review/freebuff/FB195-20261105-01a1ee1b-a5ea-7e9f-a8e0-8c01597eeb63` | 2026-11-18 | 27: `PLAN-FB195.md`, `REVIEW_VERDICT_freebuff-FB195-20261105.json`, `tests/golden/mcp_tools/branch_memory.json` (+24 more) | no | pass (27 passed) | 1: `freebuff/FB195-20261105` |
| `review/freebuff/FB196-20261105-01a1ee3f-ef4d-745e-95e3-8c7ad0aa0c4e` | 2026-11-18 | 7: `PLAN-FB196.md`, `REVIEW_VERDICT_freebuff-FB196-20261105.json`, `mnemos/db_migrations/migrations_oracle/0021_hive_agents.sql` (+4 more) | no | FAIL (3 failed, 17 passed) | 1: `freebuff/FB196-20261105` |
| `review/freebuff/FB201-20261105-01a1eded-56bf-77c3-9cf2-b82ee8283530` | 2026-11-18 | 3: `PLAN-FB201.md`, `REVIEW_VERDICT_freebuff-FB201-20261105.json`, `tests/test_content_hash_invariants_20261105.py` | no | pass (5 passed) | 4: `freebuff/FB174-20261104`, `freebuff/FB78-20261031-r1`, `review/freebuff/FB174-20261104-01a1eea4-1b3c-70da-a0d3-0d91a6dbc56e` (+1 more) |
| `review/freebuff/FB202-20261105-01a1edf0-baad-7f34-9c08-43cc722d5efd` | 2026-11-18 | 2: `REVIEW_VERDICT_freebuff-FB202-20261105.json`, `tests/test_webhook_delivery_states_20261105.py` | no | pass (5 passed) | 1: `INTERNAL-FB202-20261118` |
| `review/freebuff/FB209-20261105-01a1edca-542c-7be3-ba99-84100806f654` | 2026-11-18 | 3: `PLAN-FB209.md`, `REVIEW_VERDICT_freebuff-FB209-20261105.json`, `tests/test_federation_cursor_edges_20261105.py` | no | pass (6 passed) | 1: `freebuff/FB209-20261105` |
| `review/freebuff/FB213-20261105-01a1edcf-9f9f-7fd5-8f5d-0d6e2d668416` | 2026-11-18 | 3: `PLAN-FB213.md`, `REVIEW_VERDICT_freebuff-FB213-20261105.json`, `tests/test_installer_upgrade_rollback_20261105.py` | no | pass (5 passed) | 1: `freebuff/FB213-20261105` |
| `review/freebuff/FB218-20261105-01a1ed80-4492-7417-82b3-b9aa92820b39` | 2026-11-18 | 3: `PLAN-FB218.md`, `REVIEW_VERDICT_freebuff-FB218-20261105.json`, `tests/test_recall_and_consolidation_20261105.py` | no | pass (7 passed) | 3: `freebuff/FB218-20261105`, `freebuff/FB219-20261105`, `review/freebuff/FB219-20261105-01a1ed7e-9421-73ba-9ef5-d41ccaff5f26` |
| `review/freebuff/FB219-20261105-01a1ed7e-9421-73ba-9ef5-d41ccaff5f26` | 2026-11-18 | 5: `PLAN-FB218.md`, `PLAN-FB219.md`, `REVIEW_VERDICT_freebuff-FB219-20261105.json` (+2 more) | no | pass (15 passed) | 3: `freebuff/FB218-20261105`, `freebuff/FB219-20261105`, `review/freebuff/FB218-20261105-01a1ed80-4492-7417-82b3-b9aa92820b39` |
| `review/freebuff/FB220-20261105-01a1ed65-0961-7f4c-a423-70a40e45c4b7` | 2026-11-18 | 3: `PLAN-FB220.md`, `REVIEW_VERDICT_freebuff-FB220-20261105.json`, `tests/test_retention_concurrent_20261105.py` | no | pass (4 passed) | 1: `FREEBUFF-FB220-LAND-20261117` |
| `review/freebuff/FB228-20261105-01a1ed41-8572-7fa9-be63-4c36b4ceb5fb` | 2026-11-18 | 3: `PLAN-FB228.md`, `REVIEW_VERDICT_freebuff-FB228-20261105.json`, `tests/test_federation_peer_lifecycle_20261105.py` | no | pass (7 passed) | 1: `FREEBUFF-FB228-LAND-20261117` |
| `review/freebuff/FB233-20261105-01a1ed4b-56cb-7e0f-81ff-5d520d1dbfa8` | 2026-11-18 | 21: `PLAN-FB233.md`, `PLAN-FB322.md`, `PLAN-FB338.md` (+18 more) | no | pass (108 passed) | 15: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB220-LAND-20261117` (+12 more) |
| `review/freebuff/FB234-20261105-01a1ed2f-b434-78b4-8505-c376f4f062ba` | 2026-11-18 | 2: `REVIEW_VERDICT_freebuff-FB234-20261105.json`, `tests/test_sql_translation_safety_20261105.py` | no | pass (8 passed) | 1: `INTERNAL-FB234-20261118` |
| `review/freebuff/FB235-20261105-01a1ed30-69e7-7dfc-a143-086f628395e6` | 2026-11-18 | 2: `REVIEW_VERDICT_freebuff-FB235-20261105.json`, `tests/test_archive_retrieval_20261105.py` | no | skipped at collection (1 skipped, no runnable test) | 1: `FREEBUFF-FB235-LAND-20261117` |
| `review/freebuff/FB242-20261105-01a1ed1b-5dfe-710d-b959-3c835825e652` | 2026-11-18 | 2: `REVIEW_VERDICT_freebuff-FB242-20261105.json`, `tests/test_vector_search_degradation_20261105.py` | no | pass (4 passed) | 1: `FREEBUFF-FB242-LAND-20261117` |
| `review/freebuff/FB249-20261105-01a1ecf7-7ad7-74a4-a405-7499c0be198a` | 2026-11-18 | 2: `REVIEW_VERDICT_freebuff-FB249-20261105.json`, `tests/test_namespace_leakage_20261105.py` | no | pass (8 passed) | none in the sample |
| `review/freebuff/FB295-20261106-01a1ec18-3261-7954-8414-d2574d3dce4f` | 2026-11-18 | 3: `PLAN-FB295.md`, `REVIEW_VERDICT_freebuff-FB295-20261106.json`, `tests/test_backend_parity_order_20261106.py` | no | pass (12 passed) | none in the sample |
| `review/freebuff/FB310-20261106-01a1ebc7-dc50-78b9-bcb1-0bb0ec023502` | 2026-11-18 | 3: `PLAN-FB310.md`, `review-verdict-01a1ebc7-dc50-78b9-bcb1-0bb0ec023502.json`, `tests/test_delete_recall_race_20261106.py` | no | pass (9 passed) | none in the sample |
| `review/freebuff/FB413-20261106-01a1efa6-edf7-7128-91fc-2fbfcb05196b` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB413-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB414-20261106-01a1efa6-eeb2-73f1-905c-24a8eaf6a7d4` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB414-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB415-20261106-01a1efa6-ef77-7f16-8462-e928db79780f` | 2026-11-18 | 2: `REVIEW_VERDICT_freebuff-FB415-20261106.json`, `tests/test_federation_row_mapping_20261106.py` | no | pass (16 passed) | none in the sample |
| `review/freebuff/FB416-20261106-01a1efa6-f031-79da-a5f7-6b0e950c70b5` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB416-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB423-20261106-01a1efa6-f18f-749e-b1f9-55b352fa260f` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB423-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB427-20261106-01a1efa6-f393-7dd4-9bdb-cdc96ca90960` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB427-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB430-20261106-01a1efa6-f44d-7ace-af9e-a61b21d668f1` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB430-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB431-20261106-01a1efa6-f50e-727c-83ee-c18be2b0fb1b` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB431-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB432-20261106-01a1efa6-f683-70ec-ad0c-cd214b734c95` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB432-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB434-20261106-01a1efa6-f745-7346-8dff-575491ce7228` | 2026-11-18 | 2: `REVIEW_VERDICT_freebuff-FB434-20261106.json`, `tests/test_morpheus_errors_20261106.py` | no | pass (9 passed) | 14: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB220-LAND-20261117` (+11 more) |
| `review/freebuff/FB443-20261106-01a1efa6-f805-76c7-ac1d-b7713ffb782c` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB443-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB444-20261106-01a1efa6-f8cf-7524-ac3e-744a62e82fb6` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB444-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB445-20261106-01a1efa6-f992-70cf-bc59-dff852c1a1ab` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB445-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB452-20261106-01a1efa6-fa5c-79c2-a95d-0c00c90b6b58` | 2026-11-18 | 2: `REVIEW_VERDICT_freebuff-FB452-20261106.json`, `tests/test_document_audit_entry_20261106.py` | no | FAIL (2 failed, 14 passed) | none in the sample |
| `review/freebuff/FB460-20261106-01a1efa6-fb2b-7489-bb2e-bd5e15e6e35f` | 2026-11-18 | 1: `REVIEW_VERDICT_freebuff-FB460-20261106.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB460-20261106-old-base-46ee441f-01a1efa6-fbec-7b75-ba5c-a7f158caba82` | 2026-11-18 | 2: `REVIEW_VERDICT_freebuff-FB460-20261106-old-base-46ee441f.json`, `tests/test_state_value_codec_20261106.py` | no | pass (49 passed) | none in the sample |
| `review/freebuff/FB732-20261106-01a1ee69-e01e-7c21-a921-6dd9b25cb781` | 2026-11-18 | 4: `PLAN-FB732.md`, `REVIEW_VERDICT_freebuff-FB732-20261106.json`, `review-verdict-01a1ee69-e01e-7c21-a921-6dd9b25cb781.json` (+1 more) | no | pass (9 passed) | 1: `freebuff/FB732-20261106` |
| `review/freebuff/FB78-20261031-r1-01a1ef31-9da8-74d6-84fc-de541bc475b7` | 2026-11-18 | 35: `.scratch/review_diff.patch`, `.scratch/review_prompt_r2.txt`, `.scratch/review_r2.err` (+32 more) | no | pass (133 passed) | 24: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB181-LAND-20261117` (+21 more) |
| `review/freebuff/FB78-20261031-r2-fix-20261104-01a1ef1a-a2b0-7004-9919-ecf46665a06b` | 2026-11-18 | 32: `.scratch/after_failures.txt`, `.scratch/merge-verify/b.txt`, `.scratch/merge-verify/branch_failures_bare_venv.txt` (+29 more) | no | no test files touched | 11: `FREEBUFF-FB181-LAND-20261117`, `freebuff/FB139-20261103-r1`, `freebuff/FB174-20261104` (+8 more) |
| `review/freebuff/FB78-20261031-r2-r1-01a1efa6-fcbf-7633-ab28-9a7bed0cb7de` | 2026-11-18 | 2: `FB78-LANDING-REVIEW-20261115.md`, `REVIEW_VERDICT_freebuff-FB78-20261031-r2-r1.json` | no | no test files touched | none in the sample |
| `review/freebuff/FB830-20261107-01a1efb3-ef99-7df2-9c7a-62626fdedaca` | 2026-11-18 | 7: `PLAN-FB830.md`, `REVIEW_VERDICT_freebuff-FB830-20261107.json`, `REVIEW_VERDICT_hv-bk-mn-31-20261109.json` (+4 more) | no | pass (34 passed) | 13: `INTERNAL-FB202-20261118`, `INTERNAL-FB234-20261118`, `FREEBUFF-FB220-LAND-20261117` (+10 more) |
| `review/hv/adr-d-mn2-20261107-refresh-01a1efa6-fda6-7c76-a775-c47e930bb57a` | 2026-11-18 | 2: `REVIEW_VERDICT_hv-adr-d-mn2-20261107-refresh.json`, `docs/adr/ADR-D-MN2-provenance-and-recall-format-mn-11.md` | no | no test files touched | none in the sample |
| `review/hv/adr-d-mn4-20261107-01a1efa6-fe7d-7655-95b2-c3da2728a0de` | 2026-11-18 | 2: `REVIEW_VERDICT_hv-adr-d-mn4-20261107.json`, `docs/adr/ADR-D-MN4-mcp-oauth-principal-mn-16.md` | no | no test files touched | none in the sample |
| `review/hv/bk-ng2-mn-004-20261113-01a1efa6-ff41-7249-ab80-9d4bd51ff3d3` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-bk-ng2-mn-004-20261113.json` | no | no test files touched | none in the sample |
| `review/hv/bl-mn-05-recheck-20261111-01a1efa7-0015-73c6-b31a-5a488246e5f7` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-bl-mn-05-recheck-20261111.json` | no | no test files touched | none in the sample |
| `review/hv/cf-mn-dead-search-cache-scan-loops-20261106-refresh-01a1efa7-00e3-725f-9f28-402421b91f19` | 2026-11-18 | 2: `REVIEW_VERDICT_hv-cf-mn-dead-search-cache-scan-loops-20261106-refresh.json`, `memory/2026-11-08-cf-dead-search-cache-refresh-verification.md` | no | no test files touched | none in the sample |
| `review/hv/cf-mn-docimport-webhook-redact-20261106-01a1efa7-01ad-7931-9b8c-4f1ab4d38b6c` | 2026-11-18 | 3: `.scratch/refresh_9047444c_notes.txt`, `REVIEW_VERDICT_hv-cf-mn-docimport-webhook-redact-20261106.json`, `review-verdict-01a1efa7-01ad-7931-9b8c-4f1ab4d38b6c.json` | no | no test files touched | none in the sample |
| `review/hv/lb-b10-delete-session-20261118-01a1f02b-9f0d-7017-8c21-2ef3c8c71de4` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-b10-delete-session-20261118.json` | no | no test files touched | 2: `review/hv/lb-b10-delete-session-20261118-01a1f09b-3f9e-7b48-9fd9-c88a0c55688d`, `review/hv/lb-b10-delete-session-20261118-01a1f0fb-1a84-716b-bbfc-fdc1adadf6e8` |
| `review/hv/lb-b10-delete-session-20261118-01a1f09b-3f9e-7b48-9fd9-c88a0c55688d` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-b10-delete-session-20261118.json` | no | no test files touched | 2: `review/hv/lb-b10-delete-session-20261118-01a1f02b-9f0d-7017-8c21-2ef3c8c71de4`, `review/hv/lb-b10-delete-session-20261118-01a1f0fb-1a84-716b-bbfc-fdc1adadf6e8` |
| `review/hv/lb-b10-delete-session-20261118-01a1f0fb-1a84-716b-bbfc-fdc1adadf6e8` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-b10-delete-session-20261118.json` | no | no test files touched | 2: `review/hv/lb-b10-delete-session-20261118-01a1f02b-9f0d-7017-8c21-2ef3c8c71de4`, `review/hv/lb-b10-delete-session-20261118-01a1f09b-3f9e-7b48-9fd9-c88a0c55688d` |
| `review/hv/lb-merge-bk-nf-mn-09-20261118-01a1efcd-dabc-7334-8e9a-102e35666975` | 2026-11-18 | 2: `REVIEW_VERDICT_hv-lb-merge-bk-nf-mn-09-20261118.json`, `tests/test_secret_stripe_jwt_aws_split_tokens.py` | no | pass (34 passed) | 6: `hv/lb-merge-bk-nf-mn-09-20261118`, `hv/lb-merge-bl-mn-07-20261118`, `hv/lb-merge-lt-mn-fb1120-sessions-ctx-20261118` (+3 more) |
| `review/hv/lb-merge-cf-mn-compression-manifests-redact-20261106-20261118-01a1efcd-dc8a-7a9c-b693-771768f0a366` | 2026-11-18 | 18: `REVIEW_VERDICT_hv-lb-merge-cf-mn-compression-manifests-redact-20261106-20261118.json`, `mnemos/api/memory_mutations.py`, `mnemos/api/routes/document_import.py` (+15 more) | no | pass (290 passed) | 1: `hv/lb-merge-cf-mn-compression-manifests-redact-20261106-20261118` |
| `review/hv/lb-merge-lt-mn-fb1120-sessions-ctx-20261118-01a1efcd-ddfb-7bde-882d-cad058467505` | 2026-11-18 | 3: `review-verdict-01a1efcd-ddfb-7bde-882d-cad058467505.json`, `tests/test_secret_stripe_jwt_aws_split_tokens.py`, `tests/test_sessions_characterisation_20261107.py` | no | pass (71 passed) | 6: `hv/lb-merge-bk-nf-mn-09-20261118`, `hv/lb-merge-bl-mn-07-20261118`, `hv/lb-merge-lt-mn-fb1120-sessions-ctx-20261118` (+3 more) |
| `review/hv/lb-rebase-bk-mn-33-20261109-20261118-01a1effa-0a35-79f9-b431-59b48364dc75` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-rebase-bk-mn-33-20261109-20261118.json` | no | no test files touched | 1: `review/hv/lb-rebase-bk-mn-33-20261109-20261118-01a1f0e0-3493-75a9-b777-bd43acc1ff18` |
| `review/hv/lb-rebase-bk-mn-33-20261109-20261118-01a1f0e0-3493-75a9-b777-bd43acc1ff18` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-rebase-bk-mn-33-20261109-20261118.json` | no | no test files touched | 1: `review/hv/lb-rebase-bk-mn-33-20261109-20261118-01a1effa-0a35-79f9-b431-59b48364dc75` |
| `review/hv/lb-rebase-bl-mn-07-20261107-refreshed-20261118-01a1efb5-cfc2-7df3-be54-ac8f6530c202` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-rebase-bl-mn-07-20261107-refreshed-20261118.json` | no | no test files touched | 1: `review/hv/lb-rebase-bl-mn-07-20261107-refreshed-20261118-01a1eff7-6392-78ca-9068-f25dae393ba1` |
| `review/hv/lb-rebase-bl-mn-07-20261107-refreshed-20261118-01a1eff7-6392-78ca-9068-f25dae393ba1` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-rebase-bl-mn-07-20261107-refreshed-20261118.json` | no | no test files touched | 1: `review/hv/lb-rebase-bl-mn-07-20261107-refreshed-20261118-01a1efb5-cfc2-7df3-be54-ac8f6530c202` |
| `review/hv/lb-rebase-cf-mn-nats-sse-subject-collision-20261106-20261118-01a1f038-7573-7220-b647-bc43b0da22b4` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-rebase-cf-mn-nats-sse-subject-collision-20261106-20261118.json` | no | no test files touched | 1: `review/hv/lb-rebase-cf-mn-nats-sse-subject-collision-20261106-20261118-01a1f11a-302d-72f8-8efb-84ee63b85b69` |
| `review/hv/lb-rebase-cf-mn-nats-sse-subject-collision-20261106-20261118-01a1f11a-302d-72f8-8efb-84ee63b85b69` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-rebase-cf-mn-nats-sse-subject-collision-20261106-20261118.json` | no | no test files touched | 1: `review/hv/lb-rebase-cf-mn-nats-sse-subject-collision-20261106-20261118-01a1f038-7573-7220-b647-bc43b0da22b4` |
| `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1efc9-1400-7ea6-972d-cae6ee839bff` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118.json` | no | no test files touched | 5: `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1efe0-0d78-7c63-8958-04e5deb71f1b`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f05d-0d42-7108-96bc-1584609c71f2`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f07c-c441-7850-9667-24754ad8407b` (+2 more) |
| `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1efe0-0d78-7c63-8958-04e5deb71f1b` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118.json` | no | no test files touched | 5: `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1efc9-1400-7ea6-972d-cae6ee839bff`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f05d-0d42-7108-96bc-1584609c71f2`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f07c-c441-7850-9667-24754ad8407b` (+2 more) |
| `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f05d-0d42-7108-96bc-1584609c71f2` | 2026-11-18 | 6: `REVIEW_VERDICT_hv-lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118.json`, `docker-compose.staging.yml`, `docker-compose.yml` (+3 more) | no | pass (34 passed) | 7: `hv/lb-cf2-compose-upgrade-file-list-20261118`, `job-mn-26-merge`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1efc9-1400-7ea6-972d-cae6ee839bff` (+4 more) |
| `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f07c-c441-7850-9667-24754ad8407b` | 2026-11-18 | 6: `REVIEW_VERDICT_hv-lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118.json`, `docker-compose.staging.yml`, `docker-compose.yml` (+3 more) | no | pass (34 passed) | 7: `hv/lb-cf2-compose-upgrade-file-list-20261118`, `job-mn-26-merge`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1efc9-1400-7ea6-972d-cae6ee839bff` (+4 more) |
| `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f0da-b359-73b3-858f-e447f246691d` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118.json` | no | no test files touched | 5: `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1efc9-1400-7ea6-972d-cae6ee839bff`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1efe0-0d78-7c63-8958-04e5deb71f1b`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f05d-0d42-7108-96bc-1584609c71f2` (+2 more) |
| `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f11f-ceb5-72c8-b2dd-52f340a60c4e` | 2026-11-18 | 1: `review-verdict-01a1f11f-ceb5-72c8-b2dd-52f340a60c4e.json` | no | no test files touched | none in the sample |
| `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f15d-090d-7c5d-8219-5a3e55232287` | 2026-11-18 | 6: `REVIEW_VERDICT_hv-lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118.json`, `docker-compose.staging.yml`, `docker-compose.yml` (+3 more) | no | pass (34 passed) | 7: `hv/lb-cf2-compose-upgrade-file-list-20261118`, `job-mn-26-merge`, `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1efc9-1400-7ea6-972d-cae6ee839bff` (+4 more) |
| `review/hv/lt-mn-deletion-log-char-20261110-01a1efa7-0279-73f6-bf5b-0a9230233801` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lt-mn-deletion-log-char-20261110.json` | no | no test files touched | none in the sample |
| `review/hv/lt-mn-fb1130-lifespan-char-20261111-01a1efa7-05aa-7dbc-be14-13c7a401298f` | 2026-11-18 | 2: `REVIEW_VERDICT_hv-lt-mn-fb1130-lifespan-char-20261111.json`, `tests/test_workers_characterisation_20261107.py` | no | pass (28 passed) | none in the sample |
| `review/hv/lt-mn-fb811-oracle-vecdim-20261113-01a1efa7-066b-740c-a0be-051f9504106a` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-lt-mn-fb811-oracle-vecdim-20261113.json` | no | no test files touched | none in the sample |
| `review/hv/lt-mn-fed-bridge-pins-20261110-01a1efa7-0731-72fa-a845-942c97067115` | 2026-11-18 | 2: `REVIEW_VERDICT_hv-lt-mn-fed-bridge-pins-20261110.json`, `tests/test_document_import_webhook_redacted.py` | no | pass (9 passed) | none in the sample |
| `review/hv/lt-mn-ng2mn006-20261113-01a1efa7-07ee-77b4-b21e-60fad349fd1d` | 2026-11-18 | 2: `REVIEW_VERDICT_hv-lt-mn-ng2mn006-20261113.json`, `mnemos/core/body_limits.py` | no | no test files touched | none in the sample |
| `review/hv/lt-mnemos-categorization-state-land-20261105-01a1efa7-08ce-7089-8d51-b0bca5651f94` | 2026-11-18 | 2: `REVIEW_VERDICT_hv-lt-mnemos-categorization-state-land-20261105.json`, `tests/test_mnemos_domain_memory_categorization_state_characterisation_20261105.py` | no | pass (66 passed) | none in the sample |
| `review/hv/mn-14-recheck-20261111-01a1efa7-0a7f-7e49-a708-3e82e3d1a9b2` | 2026-11-18 | 1: `REVIEW_VERDICT_hv-mn-14-recheck-20261111.json` | no | no test files touched | 1: `review-verdict-mn14-recheck` |

## Branches whose touched tests fail

### `freebuff/FB196-20261105` (2026-11-18)

- Touched test files: `tests/test_migration_parity_20261105.py`
- Result in the trial merge: 3 failed, 17 passed.
- `tests/test_migration_parity_20261105.py`: file does not exist on master (new test file), so this is a branch-introduced failure.
- Failing tests:
  - `tests/test_migration_parity_20261105.py::test_mysql_numbered_subset_has_counterparts`
  - `tests/test_migration_parity_20261105.py::test_sqlite_numbered_subset_has_counterparts`
  - `tests/test_migration_parity_20261105.py::test_mariadb_numbered_subset_has_counterparts`

### `job-mn-26-merge` (2026-11-18)

- Touched test files: `tests/test_federation_sync_counter_observability.py`, `tests/test_migration_lists_sync.py`
- Result in the trial merge: 5 failed, 21 passed.
- `tests/test_federation_sync_counter_observability.py`: file does not exist on master (new test file), so this is a branch-introduced failure.
- `tests/test_migration_lists_sync.py`: passes on master (22 passed) — the branch introduces the failure.
- Failing tests:
  - `tests/test_federation_sync_counter_observability.py::test_sync_writes_total_applied_and_last_sync_counters`
  - `tests/test_federation_sync_counter_observability.py::test_failed_sync_does_not_record_counters`
  - `tests/test_federation_sync_counter_observability.py::test_timestamp_replay_reports_cursor_kind_timestamp`
  - `tests/test_federation_sync_counter_observability.py::test_status_projection_exposes_total_applied_and_cursor_kind`
  - `tests/test_migration_lists_sync.py::test_sqlite_migration_list_matches_expected_order`

### `review/freebuff/FB196-20261105-01a1ee3f-ef4d-745e-95e3-8c7ad0aa0c4e` (2026-11-18)

- Touched test files: `tests/test_migration_parity_20261105.py`
- Result in the trial merge: 3 failed, 17 passed.
- `tests/test_migration_parity_20261105.py`: file does not exist on master (new test file), so this is a branch-introduced failure.
- Failing tests:
  - `tests/test_migration_parity_20261105.py::test_sqlite_numbered_subset_has_counterparts`
  - `tests/test_migration_parity_20261105.py::test_mysql_numbered_subset_has_counterparts`
  - `tests/test_migration_parity_20261105.py::test_mariadb_numbered_subset_has_counterparts`

### `review/freebuff/FB452-20261106-01a1efa6-fa5c-79c2-a95d-0c00c90b6b58` (2026-11-18)

- Touched test files: `tests/test_document_audit_entry_20261106.py`
- Result in the trial merge: 2 failed, 14 passed.
- `tests/test_document_audit_entry_20261106.py`: file does not exist on master (new test file), so this is a branch-introduced failure.
- Failing tests:
  - `tests/test_document_audit_entry_20261106.py::test_successful_import_writes_one_entry`
  - `tests/test_document_audit_entry_20261106.py::test_chunk_fields_and_default`

## Branches whose touched tests were skipped

- `review/freebuff/FB235-20261105-01a1ed30-69e7-7dfc-a143-086f628395e6` — `tests/test_archive_retrieval_20261105.py` (1 skipped at collection — module-level skip, the optional dependency it needs is not installed; no test was run)

## Clean-merge branches NOT examined (sampling cap reached)

The 248 clean-merge branches below were not examined (the cap of
120 oldest-first samples was reached first):

- `review/hv/mn-36-recheck-20261111-01a1efa7-0c0a-72ea-bd7e-d875ae269c75`
- `review/hv/mn-cross-t13-20261117-01a1ee11-d23d-792a-94d0-c39f1056a86b`
- `review/hv/mnemos-hardening-S1-20261117-01a1ecbb-473d-7fa8-9643-1424591253d1`
- `review/hv/ng2-mn-010-20261115-01a1efa7-0cd9-7acb-ad42-e24f1faee953`
- `review/hv/ng3-dec-17-20261115-01a1efa7-0e8f-74a3-a994-94defe3691cb`
- `review/hv/rc-mn-31-20261111-01a1f010-cc18-729b-ae92-c29c92899492`
- `review/hv/recheck-mn-20-20261111-01a1f010-cd57-79d4-8925-f8ba3279f4d9`
- `review/hv/release-7.1.1-arm64-image-01a1f010-ce2d-7b1e-ad35-883b55e8a72c`
- `review/hv/review-verdict-mn-26-20261111-01a1f010-cf05-730d-97b5-eb55d8be18eb`
- `review/hv/ty-mn-mnemos-persistence-deletion-ops-20261105-r2-01a1f010-cfd1-762d-9f1c-09a296dab140`
- `review/hv/ty-mnemos-api-routes-tunnels-20261105-01a1ee6a-797f-79ff-ab18-5d8eeefb14e3`
- `review/hv/ty-mnemos-api-routes-tunnels-20261105-01a1eebe-8587-7df5-be4b-99235ad14870`
- `review/hv/ty-mnemos-domain-memory-dedup-20261105-01a1f010-d15b-7cef-b22e-6b8ab7383e00`
- `review/hv/ty-mnemos-domain-portability-timestamps-20261105-r1-01a1f010-d23c-706d-b0f7-0892ecbc65f7`
- `review/hv/ty-mnemos-persistence-mysql-oauth-20261105-01a1f010-d325-7228-838e-bfab69867ec4`
- `review/hv/ty-mnemos-tools-adapters-mempalace-20261105-01a1f010-d401-7b9a-a08e-6700e722c372`
- `review/hv/ty-mnemos-webhooks-repair-20261105-01a1f010-d5da-7870-8568-4a60027f9f48`
- `HV-FB548-LAND-20261119`
- `freebuff/FB462-20261106`
- `freebuff/FB560-20261106`
- `freebuff/FB571-20261106`
- `freebuff/FB574-20261106`
- `hive/fb575-land-20261119`
- `hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118`
- `review/freebuff/FB462-20261106-01a1f738-bd85-7755-bfa6-199aa2424e5c`
- `review/freebuff/FB515-20261106-01a1f5f0-3c0f-7a50-8432-dd4eac11dd98`
- `review/freebuff/FB515-20261106-01a1f62a-53ab-7574-9044-83e60bc0a4e8`
- `review/freebuff/FB515-20261106-01a1f666-4b36-7dd8-871f-fb09fc922a18`
- `review/freebuff/FB548-20261106-01a1f4f5-971b-7dc3-8833-6ff27613c034`
- `review/freebuff/FB555-20261106-01a1f4ba-a489-731d-9a9a-a833920f5831`
- `review/freebuff/FB560-20261106-01a1f5b1-5b65-7a36-acda-bc96103f95f3`
- `review/freebuff/FB567-20261106-01a1f483-0b9b-7f6d-8d9c-b7f8169a98c6`
- `review/freebuff/FB567-20261106-01a1f48c-ef71-7fd6-99c6-07472ce9d465`
- `review/freebuff/FB570-20261106-01a1f47c-d999-7add-9951-2b3fd71f8873`
- `review/freebuff/FB571-20261106-01a1f44d-b915-7735-9dfa-2f846ebcc388`
- `review/freebuff/FB571-20261106-01a1f454-5c69-78c2-92ec-0fad6367852d`
- `review/freebuff/FB574-20261106-01a1f430-806b-74c1-9203-408010f85e90`
- `review/freebuff/FB575-20261106-01a1f405-8cfe-7026-bd24-dcb5a863bb37`
- `review/freebuff/FB590-20261106-01a1f39d-7e84-7759-88e8-ba505aae95ec`
- `review/hv/lb-b10-delete-session-20261118-01a1f30e-a45a-726d-98b4-a14842b11c31`
- `review/hv/lb-rebase-bk-mn-33-20261109-20261118-01a1f14b-e189-7596-800b-57989d1ae554`
- `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f1fc-48ca-73eb-a3ac-315aea0540f9`
- `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f279-6bea-76b0-b904-acc7d012afb7`
- `review/hv/lb-rebase-cf2-mn-compose-upgrade-file-list-20261106-20261118-01a1f2b2-6b02-75f8-9fb1-1cfcfd23a799`
- `freebuff/FB401-20261106`
- `freebuff/FB415-20261106`
- `freebuff/FB417-20261106`
- `hive-merge/01a1f59b-f465-7eea-b0f2-6cacf4a7c40c`
- `hive-merge/01a1fa96-c29d-77d2-8b2e-06cc60097941`
- `hv/lane-a-fresh-install-r2-20261121`
- `hv/lane-a-fresh-install-r2-start-20261121`
- `hv/lane-a-v8-cross-t01-r2-start-20261121`
- `hv/punch-fed-sync-regress-20261121`
- `hv/punch-fed-sync-regress-start-20261121`
- `hv/punch-fresh-install-fix-20261121`
- `hv/punch-fresh-install-fix-start-20261121`
- `hv/punch-pg-export-master-20261121`
- `review/freebuff/FB401-20261106-01a1f955-d80f-72c3-8d8e-b6520b5dab86`
- `review/freebuff/FB404-20261106-01a1f94e-10d2-7bcd-b968-129a237f803a`
- `review/freebuff/FB404-20261106-01a1f95b-9b8d-7780-aa76-83cca1c9373e`
- `review/freebuff/FB415-20261106-01a1f8fc-44ab-7a15-9844-dd49c295ef29`
- `review/freebuff/FB415-20261106-01a1f909-6ee0-7f7c-877f-a8eaa7bca331`
- `review/freebuff/FB415-20261106-01a1fc44-4616-730e-9a69-ed794f07c61a`
- `review/freebuff/FB417-20261106-01a1f8da-fa11-7162-b840-75b7e3eed28e`
- `review/freebuff/FB417-20261106-01a1f8e4-a8f8-793d-a599-0ef0b27a554b`
- `review/freebuff/FB417-20261106-01a1fc44-46fa-7465-8263-24a27f881410`
- `review/freebuff/FB515-20261106-01a1fc44-479f-7369-9c0b-398c4263b0de`
- `review/hive-merge/01a1f59b-f465-7eea-b0f2-6cacf4a7c40c-01a1fc44-4a3f-7c5d-9b81-35ec4e22ca3c`
- `review/hv/bl-embedder-breaker-halfopen-20261121-01a1fc44-433a-7e3d-9bd6-30b1fdcf5bac`
- `review/hv/bl-federation-parallel-sync-20261121-01a1fc44-40a5-75ac-bf8c-41ae527d5870`
- `review/hv/bl-known-limitations-refresh-20261121-01a1fc44-4011-7411-bbf8-ddb2b6d1e297`
- `review/hv/lane-a-mnemos-721-candidates-20261121-01a1fc44-4ba7-7bfa-a970-6b2463bd72e9`
- `review/hv/lane-a-mnemos-fresh-install-20261121-01a1fc36-7e87-7e6a-abe6-8ee65e99793a`
- `review/hv/lane-a-mnemos-fresh-install-20261121-01a1fc5b-60ff-7674-9d03-f1e20a6f660c`
- `review/hv/lane-a-mnemos-fresh-install-20261121-01a1fc72-a9f6-7b37-827b-50a4dea09f19`
- `review/hv/lane-a-v8-cross-t01-20261121-01a1fc6f-503c-7335-a06c-d79bc21ad1ea`
- `review/hv/lane-a-v8-cross-t01-20261121-01a1fc79-84ea-7823-a2a4-b08e57bacc11`
- `review/hv/punch-pg-export-master-20261121-01a1fc5b-3f26-7bf9-aec4-a2c8a9cc7a4b`
- `freebuff/FB980-20261107`
- `hv/bl-federation-parallel-sync-20261121`
- `hv/bl-known-limitations-refresh-20261121`
- `hv/lane-a-fresh-install-r3-20261121`
- `hv/lane-a-fresh-install-r3-start-20261121`
- `hv/lane-a-mnemos-fresh-install-20261121`
- `hv/lane-a-soak-domain-anti-entropy-20261121`
- `hv/lane-a-soak-domain-kronos-forecast-20261121`
- `hv/lane-a-soak-domain-openai-compat-router-20261121`
- `hv/lane-a-soak-domain-portability-serializers-20261121`
- `hv/lane-a-soak-domain-replication-digest-20261121`
- `hv/lane-a-v8-cross-t01-20261121`
- `hv/lane-a-v8-cross-t01-r2-20261121`
- `hv/lane-a-v8-cross-t10-20261121`
- `hv/lane-a-v8-cross-t12-20261121`
- `review/freebuff/FB404-20261106-01a1fc44-4503-78bc-8ddd-9467a6b6a9b8`
- `review/freebuff/FB515-20261106-01a1fc98-6456-76ec-a171-5c2bef864a22`
- `review/freebuff/FB515-20261106-01a20186-c347-7363-aa5e-a726445bbf61`
- `review/freebuff/FB980-20261107-01a20027-02e8-7a42-8213-1848cde0daaf`
- `review/freebuff/FB980-20261107-01a2002e-e831-7ab0-a5ab-19c4c7cc3334`
- `review/hv/bl-embedder-breaker-halfopen-20261121-01a1fc98-6012-76b6-b0dd-7cc048c4acfd`
- `review/hv/bl-embedder-breaker-halfopen-20261121-01a1fd02-37f7-76de-828f-4aaff2454459`
- `review/hv/bl-federation-parallel-sync-20261121-01a1fc98-6043-785d-bc0e-262812db773f`
- `review/hv/bl-known-limitations-refresh-20261121-01a1fc98-60a8-78a0-9fdc-33911fc49371`
- `review/hv/bl-known-limitations-refresh-20261121-01a1fea7-3b36-75ff-9cde-a39270d0bfe3`
- `review/hv/lane-a-fresh-install-r3-20261121-01a1fca3-3a3b-740b-ab74-55ea88c991b7`
- `review/hv/lane-a-monitor-role-r2-20261121-01a1fcfa-4e1b-7e39-aaa5-7afa3cac10dc`
- `review/hv/lane-a-monitor-role-r2-20261121-01a1fd8b-6599-719f-8d3c-673d852b2937`
- `review/hv/lane-a-monitor-role-r2-20261121-01a1fe2a-c716-73bf-be86-1bdb3ec3404e`
- `review/hv/lane-a-monitor-role-r2-20261121-01a1fee2-a939-735c-a35c-e94842cade7a`
- `review/hv/lane-a-monitor-role-r2-20261121-01a1ff83-e905-72c1-a7c9-90c97e495c5e`
- `review/hv/lane-a-monitor-role-r3-20261121-01a1fe72-c2a3-741f-89ab-e9441f85ea93`
- `review/hv/lane-a-monitor-role-r5-20261121-01a1fe1e-beb7-72bc-a65e-178834bfa880`
- `review/hv/lane-a-monitor-role-r5-20261121-01a1ff71-257d-713a-aee7-05256359a72a`
- `review/hv/lane-a-monitor-role-r5-20261121-01a200d5-c4cb-7f96-994e-5215f66ed6f4`
- `review/hv/lane-a-monitor-role-r7-20261121-01a1fe8e-55b0-7571-bcc2-adb3490d27bf`
- `review/hv/lane-a-monitor-role-r7-20261121-01a20014-b9a8-7215-a0e8-5b17ea7ee6bb`
- `review/hv/lane-a-persistence-parity-fix-20261121-01a1ff7d-49ae-7cd4-a603-9c39782e82a9`
- `review/hv/lane-a-soak-core-injection-defense-20261121-01a1fc8d-d0f9-7172-abf6-929f72bdea5c`
- `review/hv/lane-a-soak-core-injection-defense-20261121-01a1fd42-9413-71f9-8991-7b0b008351ba`
- `review/hv/lane-a-soak-core-injection-defense-20261121-01a1fdf5-bd14-7a23-af6a-d151184c90c1`
- `review/hv/lane-a-soak-core-injection-defense-20261121-01a1fead-d631-7891-9ec0-f7b2cf3f9152`
- `review/hv/lane-a-soak-core-injection-defense-20261121-01a1ff4e-2ded-702d-b74c-7d49aa296fcf`
- `review/hv/lane-a-soak-core-injection-defense-20261121-01a20111-0283-7332-b2d1-7ea885e19732`
- `review/hv/lane-a-soak-domain-anti-entropy-20261121-01a1fcd4-56a4-7578-80d2-ae44734761c8`
- `review/hv/lane-a-soak-domain-kronos-forecast-20261121-01a1fce5-dfa7-7a2f-b66f-77570582909d`
- `review/hv/lane-a-soak-domain-openai-compat-providers-20261121-01a1fcb7-3f45-7d0d-92be-7b9a1ac43862`
- `review/hv/lane-a-soak-domain-openai-compat-router-20261121-01a1fc9d-33cd-735a-bafe-3a4310bcd66f`
- `review/hv/lane-a-soak-domain-portability-serializers-20261121-01a1fca2-f95c-7545-ada7-f1a58a1fc5e0`
- `review/hv/lane-a-soak-domain-portability-serializers-20261121-01a1fccb-3aa8-7d57-a68f-37feb71b5b2c`
- `review/hv/lane-a-soak-domain-replication-digest-20261121-01a1fcb4-fdc9-75b9-97f7-0b01f4f0da4b`
- `review/hv/lane-a-v8-cross-t01-20261121-01a1fe25-5acb-78c3-a6f0-fd8c4ee7d3fb`
- `review/hv/lane-a-v8-cross-t01-20261121-01a1fe60-7434-75f8-8d9a-3d18f0201e24`
- `review/hv/lane-a-v8-cross-t01-20261121-01a1fe9b-6436-7d58-b4c3-9cae23339835`
- `review/hv/lane-a-v8-cross-t01-r2-20261121-01a1fc96-8aaf-7bc4-b580-3b7a0e1b01d7`
- `review/hv/lane-a-v8-cross-t01-r2-20261121-01a1fc98-641d-778e-bce0-db0ca4ab6900`
- `review/hv/lane-a-v8-cross-t02-20261121-01a20194-8fea-793d-bed4-9f59d4c31189`
- `review/hv/lane-a-v8-cross-t03-20261121-01a1fc96-7ce0-7850-b86f-2131d0ab84a0`
- `review/hv/lane-a-v8-cross-t03-20261121-01a1fcb3-2976-7a58-860c-141d7e7f9466`
- `review/hv/lane-a-v8-cross-t03-20261121-01a20194-904c-7248-8601-b788df04bc67`
- `review/hv/lane-a-v8-cross-t09-20261121-01a1fc96-80b4-74fe-b0ed-79f4e8de2e3c`
- `review/hv/lane-a-v8-cross-t09-20261121-01a1fd3c-0efe-7c88-af35-6ab53961b2dd`
- `review/hv/lane-a-v8-cross-t09-20261121-01a1fdef-262d-783d-ab19-1eef6023a254`
- `review/hv/lane-a-v8-cross-t10-20261121-01a1fd46-3629-75ef-b275-76c3dd5ad167`
- `review/hv/lane-a-v8-cross-t10-20261121-01a1fd89-b92f-71e4-b1a6-f6e38d5030b2`
- `review/hv/lane-a-v8-cross-t10-20261121-01a1fd98-63fb-7535-ae2c-759c36bb351e`
- `review/hv/lane-a-v8-cross-t10-20261121-01a1fda5-8ad4-7611-afd0-085da8955dad`
- `review/hv/lane-a-v8-cross-t32-20261121-01a20194-8fcb-7252-9f58-530a5ab87862`
- `INTERNAL`
- `freebuff/FB515-20261106`
- `freebuff/FB555-20261106`
- `freebuff/FB567-20261106`
- `freebuff/FB570-20261106`
- `freebuff/FB590-20261106`
- `hive-merge/01a20016-6c27-74a6-83ca-fedc3c0eea62`
- `hv/lane-a-soak-core-injection-defense-20261121`
- `hv/lane-a-soak-domain-openai-compat-providers-20261121`
- `hv/lane-a-v8-cross-t32-20261121`
- `hv/lb-delete-session-unify-20261122`
- `review/freebuff/FB515-20261106-01a20266-b3ae-7c34-847a-f9f22fe00c16`
- `review/freebuff/FB515-20261106-01a204c6-e0bd-7a46-96a7-66372e14f775`
- `review/freebuff/FB567-20261106-01a20445-8eef-7034-90ac-4405bc1e0968`
- `review/freebuff/FB567-20261106-01a20452-4bb9-70fe-b803-829b2f76a5a4`
- `review/freebuff/FB567-20261106-01a2045a-e420-7cd8-b8f1-632df27af496`
- `review/freebuff/FB570-20261106-01a2041a-63e0-76e0-814a-d8f2aaeaa9b4`
- `review/freebuff/FB570-20261106-01a20421-4a61-7c54-87b7-b7a988e6fb7f`
- `review/freebuff/FB590-20261106-01a2037a-8c90-7497-bcd2-4df45760d22e`
- `review/hv/bl-embedder-breaker-halfopen-20261121-01a20194-907f-76ea-89ab-255566f9bd4c`
- `review/hv/bl-health-federation-worker-20261121-01a20282-db16-7de0-85ba-82f2a5c9fbfb`
- `review/hv/bl-health-federation-worker-20261121-01a202c2-1d3d-7c6b-838d-7af32d52ef89`
- `review/hv/bl-health-federation-worker-20261121-01a202f9-f94f-7286-8d18-a0a2f4e9338c`
- `review/hv/bl-health-federation-worker-20261121-01a2031b-f126-7a97-9508-84505aded2dd`
- `review/hv/bl-health-federation-worker-20261121-01a20359-98f0-70f8-994a-71d2cea2984c`
- `review/hv/bl-health-federation-worker-20261121-01a2036c-d2a1-722f-b5d8-5de6d7d8a2e9`
- `review/hv/bl-health-federation-worker-20261121-01a2039e-9da3-7d50-bf37-388f9e073ec9`
- `review/hv/bl-health-federation-worker-20261121-01a203d7-d1e7-736a-8aba-76eabfd8e589`
- `review/hv/bl-health-federation-worker-20261121-01a203f7-b287-79a3-ad43-64f63749a3ea`
- `review/hv/bl-health-federation-worker-20261121-01a20430-9a8f-775f-922d-e36056e0287e`
- `review/hv/bl-health-federation-worker-20261121-01a20482-e4da-7fb3-82df-8ec884bb0225`
- `review/hv/bl-health-federation-worker-20261121-01a204bf-6ad5-7921-8a24-a5fa003c8ca6`
- `review/hv/bl-health-federation-worker-20261121-01a204ee-84b0-77c2-b570-9d7a4d8ccba9`
- `review/hv/bl-health-federation-worker-20261121-01a20527-ae0e-7fbb-a8a1-1d0b44c40968`
- `review/hv/bl-health-federation-worker-20261121-01a20567-524d-7e40-94c8-35ef69b92155`
- `review/hv/bl-health-federation-worker-20261121-01a205a5-48b3-7470-9e4e-d8f0441bb82e`
- `review/hv/bl-health-federation-worker-20261121-01a205b9-ad92-71b7-afc1-ae8e3fee8339`
- `review/hv/bl-health-federation-worker-20261121-01a205f7-3938-76cb-b224-b6f8ffb6545d`
- `review/hv/bl-health-federation-worker-20261121-01a20600-ad10-76cd-8150-6b2937fde560`
- `review/hv/bl-health-federation-worker-20261121-01a20622-e283-721a-9781-333f15d50f7f`
- `review/hv/bl-health-federation-worker-20261121-01a20660-7617-7aad-959a-2bd7c99b4505`
- `review/hv/bl-health-federation-worker-20261121-01a2069c-c44b-71ea-817d-03b5ab3e1270`
- `review/hv/lane-a-soak-core-injection-defense-20261121-01a20295-4b46-72ce-9cd4-442086623a98`
- `review/hv/lane-a-soak-core-injection-defense-20261121-01a20519-91ff-7e89-ae38-4cd75bc72a29`
- `review/hv/lane-a-soak-domain-openai-compat-providers-20261121-01a2024c-9ccc-75b8-9109-ab36f0136bd5`
- `review/hv/lane-a-soak-domain-openai-compat-providers-20261121-01a202af-e7c8-78a8-ba33-e1961aa8e4f1`
- `review/hv/lane-a-soak-domain-openai-compat-providers-20261121-01a202c2-b4fd-7789-a826-6bc0ab84aa59`
- `review/hv/lane-a-v8-cross-t03-20261121-01a201b4-9667-79ee-bedf-e9672b87cf42`
- `review/hv/lane-a-v8-cross-t03-20261121-01a20228-8744-78a8-89a3-9bcfe6acff3a`
- `review/hv/lane-a-v8-cross-t03-20261121-01a2048c-7968-707c-8020-a5f41124ff98`
- `review/hv/lane-a-v8-cross-t03-20261121-01a204c6-e0df-7e03-983f-cb693b6bc886`
- `review/hv/lane-a-v8-cross-t03-20261121-01a20504-93eb-7f6c-9aa8-9b516fa44283`
- `review/hv/lane-a-v8-cross-t03-20261121-01a2053c-f0af-72f7-bc8e-2c5003686476`
- `review/hv/lane-a-v8-cross-t09-20261121-01a201ae-3456-7798-bfc6-384d79e14995`
- `review/hv/lane-a-v8-cross-t09-20261121-01a203c8-3fc7-76fc-813e-6b78114ba3a5`
- `review/hv/lane-a-v8-cross-t09-20261121-01a2058e-3fd3-70ea-bc4d-171b335f0c0e`
- `review/hv/lane-a-v8-cross-t32-20261121-01a201ce-31b7-7d7f-9a5f-a5135276e922`
- `review/hv/lane-a-v8-cross-t32-20261121-01a2020a-d3f2-761f-bebe-9034749fc8e3`
- `review/hv/lane-a-v8-cross-t32-20261121-01a205c2-cc02-775e-a468-896cd9e93c92`
- `review/hv/lane-a-v8-cross-t32-20261121-01a205fe-c50c-7ee6-b556-b188db6cdcb3`
- `review/hv/lane-b-replica-final3-20261122-01a2024f-d716-706d-8c20-6d797eb5ff60`
- `review/hv/lb-delete-session-unify-20261122-01a204bf-6b18-75d9-b815-934303fdd55f`
- `review/hv/lb-mnemos-730-release-plan-20261122-01a20570-6a2b-7e41-afed-3a66ac6669e5`
- `review/hv/lb-mnemos-730-release-plan-20261122-01a20582-a05b-7d07-b582-5678d409ab8c`
- `review/hv/lb-mnemos-env-discipline-20261122-01a2053c-f13b-7acd-b085-f831431e0d64`
- `review/hv/lb-mnemos-fresh-install-500-20261122-01a20570-6a10-759c-8132-ac90f402e3f5`
- `review/hv/lb-mnemos-fresh-install-500-20261122-01a20582-9fe1-7f6e-9704-31afc9641379`
- `review/hv/lb-mnemos-migration-0073-parity-20261122-01a20552-da25-724a-9ee9-fcb3b74dc629`
- `review/hv/lb-mnemos-ruff-dupdef-20261122-01a2054b-8786-72f3-970b-d21a46129359`
- `review/hv/lb-mnemos-unit-abort-20261122-01a2058e-3fc3-7640-832a-31e24a1a2ba5`
- `FREEBUFF-FB417-LAND-20261123`
- `freebuff/FB155-20261103-r1`
- `hv/bl-health-federation-worker-20261121`
- `hv/lane-a-v8-cross-t02-20261121`
- `hv/lane-a-v8-cross-t03-20261121`
- `hv/lane-a-v8-cross-t09-20261121`
- `hv/lb-mnemos-unit-abort-20261122`
- `hv/lb-mnemos-unit-abort-fix2-20261123`
- `review/freebuff/FB1002-20261107-01a20994-aa86-74f6-85b6-5ddcf971d68c`
- `review/freebuff/FB155-20261103-r1-01a20b6a-0c00-709f-bd17-d5f11e3563b6`
- `review/freebuff/FB417-20261106-01a20855-b19e-71f7-939f-5638b4cefae5`
- `review/freebuff/FB417-20261106-01a20a51-bfc8-7e92-886b-7044baae1644`
- `review/freebuff/FB515-20261106-01a208ac-ba90-790f-8085-d61adf3a49e5`
- `review/freebuff/FB515-20261106-01a20a72-0e55-7113-bbb0-32d331b8259d`
- `review/freebuff/FB515-20261106-01a20bb1-271c-79db-b2c7-e4dbfce5c54f`
- `review/hv/bl-health-federation-worker-20261121-01a20865-75d1-7a25-bea7-3e6947b9e813`
- `review/hv/lane-a-soak-core-injection-defense-20261121-01a20807-90f7-756b-be28-cbde771d8ab3`
- `review/hv/lane-a-soak-domain-openai-compat-providers-20261121-01a208f4-3e64-7d01-a40b-a1ee86e2c827`
- `review/hv/lane-a-soak-domain-openai-compat-providers-20261121-01a20a92-de4e-7d38-9a20-adaa0b097ed5`
- `review/hv/lane-a-v8-cross-t02-20261121-01a20754-fa4f-7fef-bd51-582d9a8dca27`
- `review/hv/lane-a-v8-cross-t02-20261121-01a207d7-a237-760b-a0a7-d3acdad9363f`
- `review/hv/lane-a-v8-cross-t02-20261121-01a2085c-460b-71ba-9fb9-2ba4d6a449ab`
- `review/hv/lane-a-v8-cross-t02-20261121-01a208e4-6d0b-76a6-a7f4-adfce422f24c`
- `review/hv/lane-a-v8-cross-t02-20261121-01a20963-1535-785e-ba78-f83e2200e154`
- `review/hv/lane-a-v8-cross-t02-20261121-01a209fb-240c-7f58-b47c-2bf9227a8035`
- `review/hv/lane-a-v8-cross-t03-20261121-01a2089c-ce80-7727-ac27-112b3415ec52`
- `review/hv/lane-a-v8-cross-t03-20261121-01a208d4-8720-721d-93c2-041a39933509`
- `review/hv/lane-a-v8-cross-t03-20261121-01a20954-37b5-7e03-bd59-d2c3c45e824b`
- `review/hv/lane-a-v8-cross-t03-20261121-01a2098a-352f-7fb0-8dfa-175af2aa3f50`
- `review/hv/lane-a-v8-cross-t03-20261121-01a20bc2-4047-7c12-ae25-8b3a21188955`
- `review/hv/lane-a-v8-cross-t09-20261121-01a209b5-5d1d-7f71-9b93-7c3c5b57cda4`
- `review/hv/lb-mnemos-fresh-install-500-fix2-20261123-01a20933-fe5a-7e73-951a-7cd32dad79a5`

## Live branches that do not merge cleanly (out of scope for this table)

225 conflicting branches and 3 unrelated-history branches
are in the live window; they are not listed here because this report covers the
clean-merge set only.

