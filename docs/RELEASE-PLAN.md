# Release plan

One rule keeps releases from drifting: **there is one shipping line, and it is `master`.**

## Rules

1. Every release tag (`vX.Y.Z`) points at a commit that `master` already contains.
2. Releases are cut one of two ways, never a third:
   - **From master.** Tag the master commit that was tested.
   - **From one `release/X.Y` branch** (patch releases on an older minor). The branch is merged
     back into `master` the same day, with a real merge commit (no squash, no rebase), before the
     tag is pushed.
3. A patch fix lands on `master` first or is merged into it in the same change. A fix that exists
   only on a release branch is drift.
4. Tags are immutable. A bad release is superseded by the next patch version; it is never re-tagged.
5. A migration number means one file across branches. A new migration takes the next free number on
   `master`.
6. The primary repository keeps the full history. Public forges receive only the curated release line, never
   the raw `master` history and never internal notes: GitLab gets the curated commits as a fast-forward of its
   own `master`, GitHub gets one squashed commit on its own `master`, and the trees must match the release.
   The release tag in the primary repository points at the merged commit on `master`; the public tag points at
   the curated commit. Never push the primary repository's tag ref to a public forge and never use
   `push --mirror`: push the curated tag explicitly.

## How it is enforced

| Check | Where | What it does |
|---|---|---|
| `ops/release-guard/update` | `update` hook on the primary bare repository | Refuses a `v*` tag whose commit is not contained in `master`; refuses a `master` update that does not contain every existing `v*` tag; refuses deleting or moving tags and non-fast-forward or deleting `master`. |
| `ops/release-guard/release-drift-check.sh` | nightly job | Prints one JSON line. Exit 1 when any release tag is not an ancestor of `master`, with a merge conflict count. The job reports to the Hive bus and MNEMOS. |
| `tests/test_migration_numbers_no_collision.py` | CI (`test:unit`) | Fails a branch whose new migration reuses a number that `master` holds under another name. |
| Doc version pins | `tests/test_doc_version_pins_match_code.py` | Fails when docs still name the previous version. Bump them in the release commit. |

## Cutting a release

1. Branch from `master` (or from the `release/X.Y` branch for a patch on an older minor).
2. Bump `pyproject.toml` and `mnemos/_version.py`, add the `CHANGELOG.md` entry, and update every doc pin
   (run `tests/test_doc_version_pins_match_code.py`).
3. Run the full suite, plus `tests/test_federation_journal.py` against real MariaDB 12.3 and MySQL 9.1
   (the `test:journal-sql` job). A mocked cursor does not exercise trigger validation.
4. Review the branch with a non-author model (structured verdict) and merge it into `master`.
5. Tag the merged commit. The hook refuses the tag if `master` does not contain it.
6. Push the primary repository first. For each public forge, run the secret gate and the disclosure scan over
   the curated range, and grep that range for internal filenames (plan, verify, review-verdict, triage and
   lane notes) and for wording that narrates defects. Then push GitLab, then GitHub (the tag push builds the
   image). Wait for the pipeline to be green before announcing.
7. Update every host from the dashboard's node list, not from memory. A node on another version shows as
   degraded.

## If the nightly check reports drift

Merge the release line into `master` with a real merge (resolve conflicts on a branch, run the suite,
review). Do not rewrite history and do not move tags.
