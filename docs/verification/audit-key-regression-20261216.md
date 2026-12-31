# Audit-key branch verification: no regression at the merged head (2026-12-16)

## What was checked

The verification of `hv/mnemos-v8-t41-audit-key-20261209-r5` at `23a343bea068` reported a
regression against its base `master` (base 16103 passed / 35 failed, head 11618 passed / 118
failed) and listed these tests as failing on head but not on base:

- `tests/persistence/test_db2_oauth_sessions_consultations.py::test_db2_backend_advertises_protocols_and_methods`
- `tests/persistence/test_oracle_oauth_sessions_consultations.py::test_oracle_backend_advertises_protocols_and_methods`
- `tests/test_admin_decay.py` (3 tests)
- `tests/test_admin_user_namespace.py` (2 tests)
- `tests/test_compression_hot_paths.py` (3 tests)
- `tests/test_embedding_contract_f06_review.py` (2 tests)
- `tests/test_lifecycle_hooks_characterisation_20261107.py` (2 tests)
- `tests/test_mcp_tool_security.py` (1 test)
- `tests/test_mnemos_api_routes_acl_characterisation_20261105.py` (31 tests)
- `tests/test_mnemos_api_routes_journal_characterisation_20261105.py` (66 tests)

## Result: not a regression

The branch head is `25726ca767`, a merge of `origin/master` (`b475e24c10`) into the branch.
Its tree is byte-identical to `origin/master`: `git diff origin/master HEAD` is empty, so
there is no branch-only change that could carry a regression.

Every named test passes at this head:

```
tests/persistence/test_db2_oauth_sessions_consultations.py
tests/persistence/test_oracle_oauth_sessions_consultations.py   9 passed, 3 skipped
tests/test_admin_decay.py tests/test_admin_user_namespace.py   12 passed
tests/test_compression_hot_paths.py tests/test_embedding_contract_f06_review.py
tests/test_lifecycle_hooks_characterisation_20261107.py
tests/test_mcp_tool_security.py                                 91 passed
tests/test_mnemos_api_routes_acl_characterisation_20261105.py
tests/test_mnemos_api_routes_journal_characterisation_20261105.py  178 passed, 1 xfailed
tests/persistence/test_audit_key_lookup_unit.py
tests/persistence/test_audit_key_lookup_contract.py
tests/hardening/test_audit_visibility.py
tests/test_migration_lists_sync.py                              60 passed, 25 skipped
```

## Why the reported failures were stale

The audit-key work was authored on `db30f607f` and has since been merged into `master`
(`git merge-base --is-ancestor db30f607f origin/master` succeeds). The reported head
`23a343bea068` predates that merge and was 853 commits behind `master`; the failures it
listed reproduce against that stale snapshot and not against the current tree. The
per-file guards agree:

- `python3 scripts/check_abc_first_guard.py` — passed (no increase in raw pool
  references, driver imports, or raw connection SQL outside `mnemos/persistence/`).
- `python3 scripts/check_outbound_policy_guard.py` — passed (9 known findings).

## Full-suite comparison

A full-suite run at the merged head was recorded in the delivery record for this branch:

- base `origin/master` `b475e24c10`: 8 failed, 16490 passed, 2412 skipped, 24 xfailed, 1 xpassed
- new head `25726ca767`: 7 failed, 16492 passed, 2411 skipped, 24 xfailed, 1 xpassed

The head's failing set is a strict subset of the base's, so the branch introduces no
regression; the remaining failures are pre-existing on `master`.

## Conclusion

No code change is required for the regression report: the branch already merges master and
matches it exactly, and every named test passes at head. This document records that
finding.
