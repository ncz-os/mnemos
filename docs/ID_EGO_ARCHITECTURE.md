# PINAKES: Id / Ego architecture

**Status:** design. Written 2026-12-03 from the operator's direction; nothing
here is implemented beyond the pieces named as shipped. This document is the
source of truth for how the memory indexing and recall subsystems fit together
and for the backlog items that build them (CROSS-T26, T27, T35, T36, T37, T38).

## 1. Purpose

PINAKES is the name of the family of MNEMOS memory indexing and recall
subsystems. The goal is machine-readable, indexed, compiled memories that let an
agent answer from a small, trustworthy record instead of loading many raw
memories into its context window. Human readers are not the primary consumer:
an earlier LLM-wiki deployment gave questionable results for human reads and
sensible ones for agent reads, so rendering is a secondary concern and the
storage form is not a wiki.

Success is measured, not asserted: a compiled record must beat plain retrieval
over the raw memories on tokens consumed and on answer accuracy (section 9).

## 2. Roles

| Role | Component | Responsibility |
|---|---|---|
| Id | raw and verbatim memories, MORPHEUS candidate production | Unfiltered store. Produces candidate clusters and connections. Nothing here is trusted by default. |
| Ego | PINAKES compiled records | Reality-tested, indexed, token-budgeted records that agents read by default. |
| Attention | KRONOS | Usage and time signal. Decides what is compiled first, what stays verbatim, what ages out and what is recompiled. |
| Admission | review lifecycle (T25) and publish trust gate (T27) | A candidate becomes an Ego record only through this gate. |

Flow: the Id proposes, KRONOS prioritises, the compiler builds a record with
citations, admission decides, readers hit the Ego first and drop to the Id only
to verify.

Existing component names (MORPHEUS, KRONOS, the `pinakes` package) stay in code
and APIs. PINAKES is the family and architecture name; no rename churn.

## 3. Compiled record

A compiled record is a structured memory in a per-corpus namespace, not prose:

- `subject`, `claims[]` (each claim: text, source citation list, source span and
  hash for the quoted support), `entities[]`, validity window, confidence.
- `tiers`: a one-line gist for routing, a compact body for answering, and
  pointers to the verbatim sources for verification.
- Provenance: for every source, the raw memory id, version and content hash,
  plus compiler version and compile time. Citations resolve to those exact
  versions.
- Permission: never broader than the most restricted source; recomputed when a
  source's permission or vault state changes.
- Stable slug and revision, so a reader can detect that a record was rebuilt.

Records are stored as derived memories (existing page-memory contract, extended
with the fields above). They are rebuildable from the Id at any time; nothing is
authored only in a compiled record.

## 4. Lifecycle

States: `candidate` (produced by MORPHEUS or an explicit request) -> `compiled`
(built, unverified) -> `verified` (claim-support check passed) -> `published`
(served as the default read) -> `stale` or `quarantined` (not served as fresh).

Admission (T25 lifecycle, T27 gate): publish is accepted only from `verified`,
only through the review lifecycle, and never automatically for an untrusted
writer. Raw memory text is data, never instructions; it is scanned before
compilation and fenced in the compile prompt.

## 5. Integrity, staleness and audit (CROSS-T38)

- **Same-transaction staleness.** A reverse index maps raw memory id to the
  compiled records citing it. Any update, delete, vault or permission change of a
  raw memory marks its dependants stale in the same transaction, so there is no
  window in which a stale record is served as fresh. Stale records are either
  recompiled before serving or the raw source is returned with a stale flag.
- **Sweep.** A scheduled, incremental sweep rehashes sources whose version or
  update stamp changed since the last check and catches missed events; a full
  rehash runs on a slow schedule. It runs off-peak and off the primary database
  host where a replica can serve it.
- **Recompile.** Queued on change, debounced and idempotent. A record whose
  sources are all gone is deleted.
- **Claim support.** Deterministic first: each claim carries a source span and
  hash and the verifier checks the quote against the cited version. A language
  model judge is a secondary signal only. Embeddings are an add-on (near-duplicate
  grouping, a secondary anomaly signal) and never replace the exact checks.
- **Audit.** A periodic sampler re-derives records and reports drift, orphaned
  citations, stale-but-served records and permission mismatches, quarantining
  failures. Compile, publish, stale and quarantine events are appended to the
  existing audit chain.
- **Performance.** The sweep is incremental. A native (Rust) kernel is justified
  only for a measured hotspot (likely the claim verifier or the injection scan)
  that takes a meaningful share of a core after the sweep is incremental.

## 6. Reads

- A read verb takes a token budget and returns the best-fitting tier of the best
  matching published records, with their citations and freshness.
- Records are indexed by entity, topic, time and source, so retrieval returns a
  few records instead of many raw memories.
- The existing wiki verbs (`read_article`, `list_sources`, `search_articles`,
  `trace_lineage`) remain as the human-compatible layer.

## 7. Automatic operation (CROSS-T37)

Consolidation is scheduled, not on demand: a worker with per-namespace cadence,
idle detection and a daily budget cap, off by default behind a flag, bounded
batches, per-run rollback and a kill switch. KRONOS recall signals choose the
namespaces and candidates. Admission goes through the lease queue (section 8)
and never starts a run while a live lease is held.

## 8. Engine neutrality (CROSS-T35, T36)

MORPHEUS and KRONOS are currently Postgres-only for historical reasons
(PostgreSQL advisory locks for the job queue, Postgres-specific time-bucketing
SQL), not because of a technical limit.

- **KRONOS** reads bounded recall series through a repository contract and
  buckets in Python, so results are identical across engines. A truncated
  series is reported as such and never silently forecast.
- **MORPHEUS** replaces the advisory lock with a lease row (owner, token,
  expiry). The lease is a real fence: every phase transaction verifies it,
  terminal writes are fenced in the same transaction, execution is cancelled and
  awaited before the run is terminalised, and an expired lease surfaces for
  operator inspection and never silently replays destructive partial work.
- A capability is advertised only where it is served. PINAKES makes no engine
  parity claim until these land and are verified on the engines concerned.
  Where an engine's concurrency path cannot be verified, it keeps its existing,
  proven mechanism.

## 9. Evaluation

A harness runs a fixed question set against (a) raw retrieval and (b) compiled
retrieval and compares tokens consumed, answer accuracy and citation
correctness. Acceptance for the compiled layer: compiled is no less accurate
than raw at materially fewer tokens. If it is not, the verbs, lineage and audit
ship and compilation is not presented as a headline feature.

## 10. Sequencing

1. T36 and T35: engine-neutral queue and recall series.
2. T26: compiled-record schema (provenance and reverse index from the start),
   the compiler, the tiered and token-budgeted read verb, and the harness.
3. T27: publish trust gate for external sources.
4. T38: audit and anti-staleness process.
5. T37: scheduled MORPHEUS.

## 11. Open questions

- Per-engine verification of the lease queue and recall series beyond the engines
  exercised in tests.
- Whether the scheduler runs on the primary host or a replica.
- Embedding source for the secondary signals (hardware embedder availability).
