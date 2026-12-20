# Compiled retrieval evaluation (V8-P05)

Status: design. This document specifies an offline evaluation harness; it
does not change retrieval behavior or claim a measured result. The headline
hypothesis to test is **equal answer accuracy at fewer tokens**: compiled-record
retrieval should retain raw retrieval's answer accuracy while returning fewer
estimated tokens. The harness must be able to reject that hypothesis.

Grounding in the current implementation:

Lifecycle ownership and the distinction between estimated evidence tokens
and runtime budget charges are defined in
[`PINAKES_LIFECYCLE.md`](PINAKES_LIFECYCLE.md) §§2 and 5. P05 owns the offline
measurement protocol in this document.

- Raw PINAKES question answering is `tool_answer_question` in
  `mnemos/mcp/tools/pinakes.py`. It searches one namespace for page memories,
  takes up to the bounded result limit, selects citations from rows actually
  read, and formats the answer from their summaries. Its semantic mode embeds
  the query; lexical mode uses full text.
- The compiled path is `read_compiled_records` in
  `mnemos/domain/pinakes/tiered_read.py`. It reads servable compiled records
  in a namespace at tiers 0 (index), 1 (gist), or 2 (full cited record),
  enforces a token budget, and reports tier, usage, and cuts. The payload is
  compact sorted JSON.
- `mnemos/core/tokens.py::estimate_tokens` is deterministic and offline. It
  counts ASCII runs, punctuation runs, and individual CJK characters. It is
  an estimate, not a model tokenizer's exact count.
- `mnemos/domain/pinakes/compiler.py` requires citations for claims and
  defines deterministic citation completion and compiled record hashing.
  Existing compiler tests use a fake model compiler; evaluation fixture
  generation must likewise avoid model calls.

## 1. Question and comparison

For each fixed question, compare two evidence contexts drawn from the same
fixed corpus and namespace:

1. **Raw:** page memories returned through the existing raw article search
   contract, with the configured search mode, limit, and citation selection.
2. **Compiled:** records returned through `read_compiled_records`, using a
   predeclared tier-selection rule and a budget large enough to record the
   untruncated context for that tier. The run records tier and cuts; a
   truncated context is not silently treated as complete.

The primary comparison tests non-inferiority of compiled answer accuracy
against raw answer accuracy, alongside lower estimated evidence-context token
use. These are separate conditions: fewer tokens alone is not a win if
accuracy falls. The target margin and token-reduction threshold are frozen in
the run configuration before results are examined. A result may be
inconclusive or fail either condition.

The harness evaluates retrieval evidence, not stochastic model quality.
For the primary offline suite, a deterministic answerer extracts a normalized
answer from retrieved evidence using the question's declared answer key and
reports abstention when that key is absent. It must not inspect gold answers
while selecting evidence. A future model-backed run may be supplementary, but
is outside the required CI job and cannot replace the deterministic result.

## 2. Deterministic offline data

Ship a small versioned JSONL fixture under `benchmarks/compiled_retrieval/`.
Every record has a stable id, namespace, raw page text and metadata, compiled
record payload, citations/provenance, and fixture version. Stable ids derive
from fixture keys (for example UUIDv5), not wall-clock time or randomness.
All generated content is synthetic and checked into the repository; no
network, external corpus, tokenizer download, embedding service, or live
database is needed.

Include question strata for direct facts, paraphrased facts, multi-claim
answers, temporal/versioned facts, linked concepts, and deliberately
unanswerable questions. Each question carries a stable id, stratum, gold
normalized answer or explicit unanswerable label, and the relevant source
memory ids/compiled record slugs for diagnostic attribution. Construct
paraphrases from a fixed set of templates and synonym mappings with a fixed
seed recorded in the manifest; do not use a language model to generate
questions at run time.

Fixture validation checks that each answerable gold value is supported by the
declared raw source and cited by its compiled record, that unanswerable items
have no supporting fixture evidence, and that two generations from the same
manifest produce byte-identical JSONL. Include both easy and compression
challenging examples so compiled gists and claims are not guaranteed to win.

## 3. Metrics and token accounting

Report per method and question stratum:

- exact normalized answer accuracy, counting abstention on an answerable item
  as incorrect and a supported abstention on an unanswerable item as correct;
- answerable-only accuracy and unanswerable specificity (correct abstentions
  divided by unanswerable questions);
- coverage (fraction with a non-abstaining answer), so accuracy cannot hide
  indiscriminate abstention;
- estimated evidence tokens, mean and median per question, plus paired
  compiled/raw token ratio and percentage reduction;
- retrieval completeness: selected tier, number of evidence records, and
  whether any record/question was cut or the configured budget truncated the
  context;
- citation support rate: answer claims supported by the evidence returned,
  using fixture annotations and deterministic matching.

Use `estimate_tokens` on the exact serialized evidence text supplied to the
answerer. For raw results, serialize the same bounded citation fields the
answerer receives (slug, title, summary and source type when present). For
compiled results, use the exact JSON payload rendered by the tiered reader.
Count question text and fixed answerer instructions in a separate overhead
field, and include them in a second end-to-end total. Do not count gold labels,
fixture metadata, discarded candidates, or report JSON as context tokens.
Persist both evidence-only and end-to-end values. These values are estimates,
not model-exact token counts.

## 4. Statistical method

Use paired comparisons by question id because both methods answer the same
items. The primary accuracy endpoint is the paired difference
`compiled_correct - raw_correct`. Compute a two-sided 95% paired bootstrap
confidence interval, resampling question ids with replacement within each
stratum and then combining strata at their fixed fixture weights. The
non-inferiority criterion is that the lower interval bound of the
stratum-weighted estimate exceeds the pre-registered negative margin; the
unweighted estimate is reported beside it and never replaces it. Also report exact discordant-pair counts and
McNemar's test as a transparent secondary check.

For token use, report the paired median ratio and a 95% paired bootstrap
interval for median percentage reduction. Use a fixed published seed and
replicate count from the run config. Report unweighted and stratum-weighted
estimates; no item may be dropped because either method failed or returned no
answer. If a method errors, mark that item incorrect and include it in the
failure count. The small CI fixture is a regression signal, not evidence of
production-wide performance; larger offline corpora can use the same protocol.

## 5. Reproducibility and report

The command accepts fixture path/version, raw search mode and limit, compiled
tier and budget, non-inferiority margin, token threshold, bootstrap seed and
replicates, and output path. Defaults are committed and printed. Runs use a
fixed clock, deterministic fixture ids, stable JSON serialization, and no
network. The report records the git revision, Python/package version, command
arguments, fixture SHA-256, estimator name/version, and all retrieval
configuration. No credentials, hostnames, or environment-specific paths are
written into artifacts.

Write a JSON report for machine comparison and a concise Markdown summary for
review. Include overall and per-stratum sample sizes, accuracy and intervals,
coverage, specificity, token means/medians and reduction interval, paired
discordances, citation support, cut counts, errors, and the pre-registered
pass/fail/inconclusive decision for each primary condition. Include a
question-level JSONL trace with ids, predicted normalized answer, correctness,
citations, tier/cut status, and token breakdown; omit raw evidence text by
default. Reports must state explicitly that the token counts are estimates.

## 6. CI placement

Run the deterministic fixture generation check and harness smoke evaluation
in the existing test/CI workflow, alongside the PINAKES domain tests. The
required CI path must remain offline and use no database service. It should
assert stable fixture generation, output schema, paired metric calculations,
and deterministic repeatability; do not gate on a claim of non-inferiority
from a tiny smoke sample. A separately invoked evaluation job may run the
full committed fixture and upload its JSON/Markdown artifacts. Do not put
model-backed evaluation in required CI.

## 7. Job breakdown

1. **J1 — Fixture schema and corpus.** Define the versioned JSONL manifest,
   deterministic synthetic records and stratified question set; add fixture
   validation and byte-for-byte regeneration checks.
2. **J2 — Retrieval adapters.** Build an offline raw adapter over the existing
   page-search/citation contract and a compiled adapter over
   `read_compiled_records`; preserve namespace, limits, tiers, citations and
   cut metadata. Do not add production retrieval behavior.
3. **J3 — Deterministic answer and metrics.** Implement the fixed answer
   normalization/extraction protocol, abstention, support annotations,
   estimator accounting, paired statistics and seeded bootstrap.
4. **J4 — Runner and report.** Add the CLI, stable machine-readable and
   Markdown reports, per-question trace, configuration/revision metadata, and
   clear inconclusive/failure states.
5. **J5 — CI and acceptance.** Wire offline smoke and reproducibility checks
   into the PINAKES test workflow; document full evaluation invocation and
   ensure CI does not treat the small fixture as performance proof.

## 8. Offline implementation

The deterministic harness is in `benchmarks/compiled_retrieval/eval.py`; its
version 1 JSONL corpus is `benchmarks/compiled_retrieval/fixture.jsonl`. Run
the fixture-only evaluation from the repository root with:

```bash
python -m benchmarks.compiled_retrieval.eval --output compiled-retrieval-report
```

Regenerate the committed fixture deterministically with
`python -m benchmarks.compiled_retrieval.eval --regenerate-fixture`. Defaults
are printed in the JSON configuration. The smoke test is in
`tests/test_compiled_retrieval_eval.py` and runs in the existing unit-test
workflow. It requires no database or network and makes no performance claim.

The raw arm lifts only answer spans that appear verbatim in the raw text, so the
multi-part and paraphrased fixture rows are expected raw misses. That contrast
is deliberate and is not a performance claim.
