# Release plan

Internal process for releases. **Every release commit must be on `master`.**

## Rules

1. Every release tag (`vX.Y.Z`) points at a commit that `master` already contains.
2. Releases are cut one of two ways, never a third:
   - **From master.** Tag the master commit that was tested.
   - **From one `release/X.Y` branch** (patch releases on an older minor). The branch is merged
     back into `master` the same day, with a real merge commit (no squash, no rebase), before the
     tag is pushed.
3. A patch fix lands on `master` first or is merged into it in the same change. A fix that exists
   only on a release branch is drift.
4. Tags are immutable. If the image fails to publish, mark the version as
   skipped in the changelog. Keep the tag in place, fix the cause and cut
   the next patch. The 8.0.0 and 8.0.1 tags produced no published image.
5. A migration number means one file across branches. A new migration takes the next free number on
   `master`.
6. The primary repository keeps the full history. Public forges receive only the curated release line, never
   the raw `master` history and never internal notes: GitLab gets the curated commits as a fast-forward of its
   own `master`, GitHub gets one squashed commit per release on its own `master`, and the trees must match the release.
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

## Release checks learned from 8.0

- **Before tagging**, verify that GRAEAE, KNEMON and PANTHEON each allow
  the target `mnemos-core` version in their dependency metadata. Pin their
  tested commits in [the add-on lock file](../.github/addons.lock.json)
  and test installation together. Incompatible upper bounds blocked 8.0.0.
- Regenerate [backend parity](BACKEND_PARITY.md) when the contract changes.
  Run `python3 -S scripts/generate_backend_parity_matrix.py --check` on bare
  Python with no installed project or drivers. The generator reads the ABC
  source directly. Its output must match the checked-in matrix.
- For each platform, the [image workflow](../.github/workflows/release-images.yml)
  generates a software bill of materials and runs [the gate](../scripts/sbom_gate.py).
  A fixable Critical or High finding blocks publication unless covered by a
  matching, unexpired [accepted risk](../.github/sbom-accepted-risk.json).
  Any expired entry also fails the gate, even without a matching finding.
  Review exceptions before tagging. The gate blocked 8.0.1.
- Before announcing, confirm that the public trees match the tested release
  and that the versioned multi-architecture image can be pulled.

## Cutting a release

1. Branch from `master` (or from the `release/X.Y` branch for a patch on an older minor).
2. Bump `pyproject.toml` and `mnemos/_version.py`, add the `CHANGELOG.md` entry, and update every doc pin
   (run `tests/test_doc_version_pins_match_code.py`).
3. Run the full suite, plus `tests/test_federation_journal.py` against real MariaDB 12.3 and MySQL 9.1
   (the `test:journal-sql` job). A mocked cursor does not exercise trigger validation.
4. Complete independent review and the pre-tag checks above, then merge into `master`.
5. Tag the merged commit. The hook refuses the tag if `master` does not contain it.
6. Push the primary repository first. For each public forge, run the secret gate and the disclosure scan over
   the curated range, and grep that range for internal filenames (plan, verify, review-verdict, triage and
   lane notes) and for wording that narrates defects. Then push GitLab, then GitHub (the tag push builds the
   image). Wait for the pipeline to be green before announcing.
7. Follow the [production upgrade procedure](DEPLOY_PRODUCTION.md#upgrade).

## If the nightly check reports drift

Merge the release line into `master` with a real merge (resolve conflicts on a branch, run the suite,
review). Do not rewrite history and do not move tags.
