"""Offline, deterministic PINAKES compiled retrieval evaluation."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import random
import statistics
import subprocess
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

from mnemos.core.tokens import estimate_tokens

VERSION = 1
SEED = 731
REPLICATES = 1000
MARGIN = 0.10
TOKEN_THRESHOLD = 0.10
OVERHEAD = "Answer using only the evidence. Return the normalized answer or abstain."
ROOT = Path(__file__).resolve().parent
FIXTURE = ROOT / "fixture.jsonl"


def _stable(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def fixture_records() -> list[dict[str, Any]]:
    rows = [
        (
            "direct",
            "What is the harbor code?",
            "harbor code",
            "AX-17",
            "The North Harbor code is AX-17.",
            "North Harbor",
            "AX-17",
        ),
        (
            "paraphrase",
            "Which city hosts the archive?",
            "archive city",
            "Lydon",
            "The archive is hosted in Lydon, a city with a river campus and public reading room.",
            "Archive",
            "Lydon",
        ),
        (
            "multi_claim",
            "Name the project and its lead.",
            "project lead",
            "Orchid; Mira Chen",
            "Project Orchid is led by Mira Chen.",
            "Project Orchid",
            "Orchid",
        ),
        (
            "temporal",
            "What is the current protocol version?",
            "protocol version",
            "3.2",
            "Protocol version 3.2 became current in 2025, replacing version 3.1.",
            "Protocol",
            "3.2",
        ),
        (
            "linked",
            "Which sensor serves the alpine station?",
            "alpine sensor",
            "Juniper",
            "The alpine station uses sensor Juniper, linked to the Summit telemetry network.",
            "Summit telemetry",
            "Juniper",
        ),
        (
            "unanswerable",
            "What is the desert station code?",
            "desert code",
            None,
            "The desert station has no assigned code in this corpus.",
            "Desert station",
            None,
        ),
        (
            "compression_challenge",
            "What two materials make the seal?",
            "seal materials",
            "cork and basalt",
            "The seal combines cork with basalt. Cork is renewable; basalt resists heat. The resulting composite is tested annually.",
            "Thermal seal",
            "cork and basalt",
        ),
        (
            "direct",
            "What is the harbor code?",
            "harbor code repeat",
            "AX-17",
            "North Harbor uses code AX-17 for its cargo channel.",
            "Harbor channel",
            "AX-17",
        ),
    ]
    result = []
    for index, (stratum, question, key, answer, text, title, gist) in enumerate(rows):
        memory_id = f"raw-{index + 1:03d}"
        slug = f"record-{index + 1:03d}"
        claim = {"claim": text, "answer_key": key, "answer": answer}
        result.append(
            {
                "fixture_version": VERSION,
                "id": f"item-{index + 1:03d}",
                "namespace": "fixture",
                "raw": {
                    "id": memory_id,
                    "slug": slug,
                    "title": title,
                    "summary": text,
                    "text": text,
                    "source_type": "page",
                    # Answer span a lexical reader can lift verbatim from the raw text.
                    "answer": answer if answer and answer.casefold() in text.casefold() else None,
                },
                "compiled": {
                    "slug": slug,
                    "title": title,
                    "gist": gist,
                    "claims": [claim],
                    "citations": [memory_id],
                    "payload": {"gist": gist, "claims": [claim], "citations": [memory_id]},
                },
                "question": {
                    "id": f"q-{index + 1:03d}",
                    "text": question,
                    "answer_key": key,
                    "gold": answer,
                    "stratum": stratum,
                    "source_memory_ids": [memory_id] if answer else [],
                    "record_slugs": [slug] if answer else [],
                },
            }
        )
    return result


def fixture_bytes() -> bytes:
    return ("".join(_stable(row) + "\n" for row in fixture_records())).encode()


def write_fixture(path: Path = FIXTURE) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(fixture_bytes())


def validate_fixture(rows: list[dict[str, Any]]) -> None:
    assert rows and all(row["fixture_version"] == VERSION for row in rows)
    assert len({row["question"]["id"] for row in rows}) == len(rows)
    for row in rows:
        q, raw, compiled = row["question"], row["raw"], row["compiled"]
        if q["gold"] is None:
            assert q["answer_key"] not in raw["text"]
        else:
            assert any(c["answer_key"] == q["answer_key"] and c["answer"] == q["gold"] for c in compiled["claims"])
            assert raw["id"] in compiled["citations"]


def load_fixture(path: Path = FIXTURE) -> list[dict[str, Any]]:
    rows = [json.loads(line) for line in path.read_text().splitlines() if line]
    validate_fixture(rows)
    return rows


def _normalize(value: str | None) -> str | None:
    if value is None:
        return None
    return " ".join(value.casefold().strip().split())


def _answer(evidence: list[dict[str, Any]], key: str) -> tuple[str | None, list[str]]:
    for item in evidence:
        for claim in item.get("claims", []):
            if claim["answer_key"] == key and claim.get("answer") is not None:
                return _normalize(claim["answer"]), [claim["answer"]]
        # Annotations are carried only with the fixture-backed evidence adapter.
        answer = item.get("answer") if item.get("answer_key") == key else None
        if answer is not None:
            return _normalize(answer), [answer]
    return None, []


def raw_adapter(row: dict[str, Any], limit: int = 4) -> dict[str, Any]:
    raw = row["raw"]
    evidence = [
        {
            "slug": raw["slug"],
            "title": raw["title"],
            "summary": raw["summary"],
            "source_type": raw.get("source_type"),
            "answer_key": row["question"]["answer_key"],
            "answer": raw.get("answer"),
            "source_memory_id": raw["id"],
        }
    ][:limit]
    rendered = _stable(
        [{k: v for k, v in item.items() if k in {"slug", "title", "summary", "source_type"}} for item in evidence]
    )
    return {"items": evidence, "text": rendered, "tier": None, "cut": [], "truncated": False}


def compiled_adapter(row: dict[str, Any], tier: int = 2, budget: int = 10000) -> dict[str, Any]:
    record = row["compiled"]
    payload = record["payload"] if tier == 2 else {"gist": record["gist"]}
    item = {
        "slug": record["slug"],
        "claims": record["claims"] if tier == 2 else [],
        "gist": record["gist"],
        "summary": record["gist"] or "",
        # Tier 1 carries only the gist; claims (tier 2) are read by _answer.
        "answer_key": row["question"]["answer_key"] if tier != 2 else None,
        "answer": record["gist"] if tier != 2 else None,
        "source_memory_id": row["raw"]["id"],
    }
    rendered = _stable(payload)
    cut = [] if estimate_tokens(rendered) <= budget else [record["slug"]]
    return {
        "items": [] if cut else [item],
        "text": rendered if not cut else "",
        "tier": tier,
        "cut": cut,
        "truncated": False,
    }


def _median(values: list[float]) -> float:
    return statistics.median(values) if values else 0.0


def _bootstrap(
    values: list[float], strata: list[str], weights: dict[str, float], seed: int, reps: int, statistic: str
) -> list[float]:
    rng = random.Random(seed)
    groups = {s: [v for v, group in zip(values, strata) if group == s] for s in sorted(set(strata))}
    output = []
    for _ in range(reps):
        sampled = {s: [rng.choice(group) for _ in group] for s, group in groups.items()}
        if statistic == "mean":
            output.append(sum(weights[s] * statistics.mean(sampled[s]) for s in sampled))
        else:
            output.append(sum(weights[s] * _median(sampled[s]) for s in sampled))
    return output


def _interval(samples: list[float]) -> list[float]:
    ordered = sorted(samples)
    return [ordered[math.floor(0.025 * (len(ordered) - 1))], ordered[math.floor(0.975 * (len(ordered) - 1))]]


def evaluate(
    rows: list[dict[str, Any]],
    *,
    tier: int = 2,
    budget: int = 10000,
    limit: int = 4,
    seed: int = SEED,
    replicates: int = REPLICATES,
    margin: float = MARGIN,
    token_threshold: float = TOKEN_THRESHOLD,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    validate_fixture(rows)
    trace = []
    for row in rows:
        q = row["question"]
        results = {}
        for name, result in (("raw", raw_adapter(row, limit)), ("compiled", compiled_adapter(row, tier, budget))):
            predicted, claims = _answer(result["items"], q["answer_key"])
            tokens = estimate_tokens(result["text"])
            overhead = estimate_tokens(q["text"] + "\n" + OVERHEAD)
            results[name] = {
                "prediction": predicted,
                "correct": predicted == _normalize(q["gold"]),
                "coverage": predicted is not None,
                "tokens": tokens,
                "end_to_end_tokens": tokens + overhead,
                "tier": result["tier"],
                "records": len(result["items"]),
                "cut": bool(result["cut"]),
                "truncated": result["truncated"],
                "supported": bool(claims) and predicted is not None,
                "citations": [row["raw"]["id"]] if result["items"] else [],
                "error": False,
            }
        trace.append({"question_id": q["id"], "stratum": q["stratum"], "gold": _normalize(q["gold"]), **results})
    strata = [t["stratum"] for t in trace]
    names = sorted(set(strata))
    weights = {s: 1 / len(names) for s in names}
    diffs = [int(t["compiled"]["correct"]) - int(t["raw"]["correct"]) for t in trace]
    reductions = [1 - (t["compiled"]["tokens"] / t["raw"]["tokens"] if t["raw"]["tokens"] else 1) for t in trace]
    acc_samples = _bootstrap(diffs, strata, weights, seed, replicates, "mean")
    reduction_samples = _bootstrap(reductions, strata, weights, seed + 1, replicates, "median")
    summary = {}
    for method in ("raw", "compiled"):

        def metrics(items: list[dict[str, Any]]) -> dict[str, Any]:
            n = len(items)
            correct = sum(x[method]["correct"] for x in items)
            answerable = [x for x in items if x["gold"] is not None]
            unanswerable = [x for x in items if x["gold"] is None]
            return {
                "n": n,
                "accuracy": correct / n if n else 0,
                "answerable_accuracy": sum(x[method]["correct"] for x in answerable) / len(answerable)
                if answerable
                else 0,
                "unanswerable_specificity": sum(not x[method]["coverage"] for x in unanswerable) / len(unanswerable)
                if unanswerable
                else 0,
                "coverage": sum(x[method]["coverage"] for x in items) / n if n else 0,
                "mean_evidence_tokens": statistics.mean(x[method]["tokens"] for x in items) if n else 0,
                "median_evidence_tokens": _median([x[method]["tokens"] for x in items]),
                "mean_end_to_end_tokens": statistics.mean(x[method]["end_to_end_tokens"] for x in items) if n else 0,
                "citation_support_rate": sum(x[method]["supported"] for x in items) / n if n else 0,
                "cut_count": sum(x[method]["cut"] or x[method]["truncated"] for x in items),
                "error_count": sum(x[method]["error"] for x in items),
            }

        summary[method] = {
            "overall": metrics(trace),
            "by_stratum": {s: metrics([t for t in trace if t["stratum"] == s]) for s in names},
        }
    up = sum(d == 1 for d in diffs)
    down = sum(d == -1 for d in diffs)
    discordant = up + down
    tail = sum(math.comb(discordant, k) for k in range(min(up, down) + 1)) / (2**discordant) if discordant else 1.0
    mcnemar_p = min(1.0, 2 * tail)
    raw_tokens = [t["raw"]["tokens"] for t in trace]
    compiled_tokens = [t["compiled"]["tokens"] for t in trace]
    token_ratios = [c / r if r else 1 for c, r in zip(compiled_tokens, raw_tokens)]
    weighted_accuracy = sum(
        weights[s] * statistics.mean([d for d, group in zip(diffs, strata) if group == s]) for s in names
    )
    weighted_reduction = sum(
        weights[s] * _median([d for d, group in zip(reductions, strata) if group == s]) for s in names
    )
    accuracy_ci = _interval(acc_samples)
    reduction_ci = _interval(reduction_samples)
    accuracy_decision = "pass" if accuracy_ci[0] > -margin else "fail" if accuracy_ci[1] <= -margin else "inconclusive"
    token_decision = (
        "pass"
        if reduction_ci[0] >= token_threshold
        else "fail"
        if reduction_ci[1] < token_threshold
        else "inconclusive"
    )
    try:
        package_version = version("mnemos-core")
    except PackageNotFoundError:
        package_version = "uninstalled"
    try:
        revision = subprocess.run(
            ["git", "rev-parse", "HEAD"], check=True, capture_output=True, text=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        revision = "unknown"
    report = {
        "schema_version": 1,
        "fixture_version": VERSION,
        "fixture_sha256": hashlib.sha256(_stable(rows).encode()).hexdigest(),
        "git_revision": revision,
        "python_version": __import__("platform").python_version(),
        "package_version": package_version,
        "estimator": {"name": "mnemos.core.tokens.estimate_tokens", "version": 1, "counts_are_estimates": True},
        "configuration": {
            "raw_mode": "lexical",
            "raw_limit": limit,
            "compiled_tier": tier,
            "compiled_budget": budget,
            "non_inferiority_margin": margin,
            "token_reduction_threshold": token_threshold,
            "bootstrap_seed": seed,
            "bootstrap_replicates": replicates,
        },
        "sample_size": len(trace),
        "stratum_weights": weights,
        "methods": summary,
        "paired": {
            "accuracy_difference_weighted": weighted_accuracy,
            "accuracy_difference_unweighted": statistics.mean(diffs),
            "accuracy_difference_ci95": accuracy_ci,
            "discordant_compiled_only": up,
            "discordant_raw_only": down,
            "mcnemar_p_two_sided": mcnemar_p,
            "token_ratio_median": _median(token_ratios),
            "token_reduction_weighted": weighted_reduction,
            "token_reduction_unweighted": _median(reductions),
            "token_reduction_ci95": reduction_ci,
        },
        "decision": {"accuracy": accuracy_decision, "token_reduction": token_decision, "performance_gate": False},
    }
    return report, trace


def write_reports(report: dict[str, Any], trace: list[dict[str, Any]], output: Path) -> None:
    output.mkdir(parents=True, exist_ok=True)
    (output / "report.json").write_text(_stable(report) + "\n")
    (output / "trace.jsonl").write_text("".join(_stable(row) + "\n" for row in trace))
    lines = [
        "# Compiled retrieval evaluation",
        "",
        "Token counts are deterministic estimates, not model-exact counts. This small fixture is a regression signal and has no performance gate.",
        "",
        f"Questions: {report['sample_size']}",
        "",
        "| Method | Accuracy | Answerable accuracy | Unanswerable specificity | Coverage | Mean evidence tokens | Median evidence tokens | Citation support | Cuts | Errors |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for method in ("raw", "compiled"):
        metrics = report["methods"][method]["overall"]
        lines.append(
            f"| {method} | {metrics['accuracy']:.3f} | {metrics['answerable_accuracy']:.3f} | {metrics['unanswerable_specificity']:.3f} | {metrics['coverage']:.3f} | {metrics['mean_evidence_tokens']:.2f} | {metrics['median_evidence_tokens']:.2f} | {metrics['citation_support_rate']:.3f} | {metrics['cut_count']} | {metrics['error_count']} |"
        )
    lines.extend(
        [
            "",
            f"Paired accuracy difference: {report['paired']['accuracy_difference_weighted']:.3f} (95% CI {report['paired']['accuracy_difference_ci95']})",
            f"Paired median token ratio: {report['paired']['token_ratio_median']:.3f}; median reduction {report['paired']['token_reduction_weighted']:.3f} (95% CI {report['paired']['token_reduction_ci95']})",
            f"Discordant pairs, compiled-only/raw-only: {report['paired']['discordant_compiled_only']}/{report['paired']['discordant_raw_only']}; exact McNemar p={report['paired']['mcnemar_p_two_sided']:.4f}",
            f"Decisions: accuracy {report['decision']['accuracy']}; token reduction {report['decision']['token_reduction']} (not used as a CI performance gate).",
            "",
            "## Per-stratum sample sizes and accuracy",
            "",
            "| Stratum | N | Raw accuracy | Compiled accuracy | Raw mean tokens | Compiled mean tokens |",
            "| --- | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for stratum, raw_metrics in report["methods"]["raw"]["by_stratum"].items():
        compiled_metrics = report["methods"]["compiled"]["by_stratum"][stratum]
        lines.append(
            f"| {stratum} | {raw_metrics['n']} | {raw_metrics['accuracy']:.3f} | {compiled_metrics['accuracy']:.3f} | {raw_metrics['mean_evidence_tokens']:.2f} | {compiled_metrics['mean_evidence_tokens']:.2f} |"
        )
    (output / "summary.md").write_text("\n".join(lines) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", type=Path, default=FIXTURE)
    parser.add_argument("--regenerate-fixture", action="store_true")
    parser.add_argument("--tier", type=int, default=2)
    parser.add_argument("--budget", type=int, default=10000)
    parser.add_argument("--limit", type=int, default=4)
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--replicates", type=int, default=REPLICATES)
    parser.add_argument("--margin", type=float, default=MARGIN)
    parser.add_argument("--token-threshold", type=float, default=TOKEN_THRESHOLD)
    parser.add_argument("--output", type=Path, default=Path("compiled-retrieval-report"))
    args = parser.parse_args()
    if args.regenerate_fixture:
        write_fixture(args.fixture)
        return
    rows = load_fixture(args.fixture)
    report, trace = evaluate(
        rows,
        tier=args.tier,
        budget=args.budget,
        limit=args.limit,
        seed=args.seed,
        replicates=args.replicates,
        margin=args.margin,
        token_threshold=args.token_threshold,
    )
    write_reports(report, trace, args.output)


if __name__ == "__main__":
    main()
