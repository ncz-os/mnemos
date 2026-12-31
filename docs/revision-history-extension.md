# The `revision-history` extension for MIF concepts

An optional, vendor-neutral record of how one [MIF](https://github.com/modeled-information-format/MIF) concept reached its present text: which revisions it went through, who made each, when, and why. It is carried as `extensions.revision-history` and requires no change to MIF (written against v1.5.0). Any tool may use it.

**Status:** version 1. MNEMOS does not write this key yet. The `urn:mif:revision:` identifiers are used by this extension only; MIF does not reserve that sub-namespace.

## Fields

One optional object, `extensions.revision-history`, on the concept.

| Field | Required | Meaning |
| --- | --- | --- |
| `head` | yes | Id of the revision that the concept's current body represents |
| `revisions[]` | yes | The known revisions, in any order. Must include `head` |
| `revisions[].id` | yes | `urn:mif:revision:<token>`, globally unique (a UUID or commit hash), so it survives synchronization between tools |
| `revisions[].recordedAt` | yes | When this revision was recorded. Same meaning as `temporal.recordedAt` |
| `revisions[].contentHash` | head only | `sha256:<hex>` of that revision's body. Required on the `head` revision; optional on earlier ones, since a tool importing history may not hold their text. The text itself is not carried |
| `revisions[].root` | no | `true` marks the first revision |
| `revisions[].parents` | no | Ids it was made from. Two or more: a merge. Never an empty list |
| `revisions[].wasAttributedTo` | no | Person or agent who made it, as a `ProvNode` URN |
| `revisions[].changeSummary` | no | One line on what changed |

A revision is in exactly one of three states: first (`root: true`, no `parents`), made from known revisions (`parents`), or unknown (neither). This avoids reading an empty list as "first", since many writers drop empty lists. A parent id that is not listed means earlier history was left out.

**Content hash.** SHA-256 over the UTF-8 body, without the front matter, with LF line endings and leading and trailing whitespace removed. The body is everything after the front matter, including the `## Relationships` section: hash the whole of it, not the prose alone. Adding or removing a relationship therefore counts as an edit. A validator compares the head's hash with the current body: a mismatch means a tool that does not know the history edited the text, and the history no longer describes it.

## How it fits what MIF has

- **`supersedes`** links two concepts. A revision is a change inside one concept whose id stays the same.
- **`temporal`** says when the fact is true. A revision says when the record changed.
- **`provenance`** stays the statement about the concept as a whole. The history reuses its terms (`wasAttributedTo`; `parents` corresponds to `prov:wasRevisionOf`).
- **`editChain`** concerns transfers of a corpus file and does not change.
- **`modified`** should match the head revision's `recordedAt`. This is recommended, not required. On any disagreement, the existing MIF fields win.

## Worked example

A policy is written, then changed by an agent. It also supersedes a separate, older policy.

```yaml
---
id: 3f0c2f4e-6a1b-4d57-9c1e-8b7a5d2e9f10
type: semantic
created: 2026-03-02T09:00:00Z
modified: 2026-04-10T14:30:00Z
title: API rate limit
relationships:
  - type: supersedes
    target: /semantic/api-rate-limit-2025.md
temporal:
  validFrom: 2026-04-15T00:00:00Z
extensions:
  revision-history:
    head: urn:mif:revision:b2a4c6d8-1e3f-4a5b-8c7d-9e0f1a2b3c4d
    revisions:
      - id: urn:mif:revision:a1b3c5d7-0e2f-4b6a-9d8c-7e6f5a4b3c2d
        root: true
        recordedAt: 2026-03-02T09:00:00Z
        contentHash: sha256:0cf5eedb5e2154e63807b6ae1a97dd37a46505a3a04648cb9d9cc325b67ff3bd
        wasAttributedTo: urn:mif:entity:person:jane-doe
        changeSummary: First version, 600 requests per minute
      - id: urn:mif:revision:b2a4c6d8-1e3f-4a5b-8c7d-9e0f1a2b3c4d
        recordedAt: 2026-04-10T14:30:00Z
        contentHash: sha256:b7e06bbe532244987d8783ba9757f5701e9ffaca65a101474e4b04430f9f6108
        parents:
          - urn:mif:revision:a1b3c5d7-0e2f-4b6a-9d8c-7e6f5a4b3c2d
        wasAttributedTo: urn:mif:agent:policy-assistant
        changeSummary: Raised the limit to 900 after the gateway upgrade
---

The public API allows 900 requests per minute per key.

## Relationships

- supersedes [API rate limit 2025](/semantic/api-rate-limit-2025.md)
```

## Not covered

The text of earlier revisions, diffs, branches, merge rules, deleted concepts, access rules, signing, and the history of a whole bundle or corpus.
