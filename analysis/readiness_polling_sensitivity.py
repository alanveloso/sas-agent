"""Offline readiness polling sensitivity summaries: independent starts and within-profile paired contrasts."""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter
from dataclasses import asdict
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and not __package__:
    sys.path[:1] = [str(ROOT), str(ROOT / "benchmarks/load")]

if str(Path(__file__).resolve().parents[1]) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from analysis import provisioning_uncertainty as u  # noqa: E402
from benchmarks.load import readiness_polling_sensitivity as bench  # noqa: E402

Row = dict[str, Any]
SETTINGS = u.Settings(seed=20261227)
PRIMARY = ("cold_start_total_ms", "first_valid_sas_operation_ms")
COUNTS = ("ready_poll_count", "failed_poll_count")
METRICS = (*bench.SPANS, *COUNTS, "effective_probe_period_ms", "probe_time_sum_ms", "internal_total_ms")
TABLES = ("treatment_statistics", "paired_effects", "functional_outcomes")
FAILURES = {"readiness_timeout", "transport_failure", "administrative_failure", "http_failure",
            "sas_failure", "invalid_response"}


def contrast(low: float | None, high: float | None) -> tuple[float | None, float | None]:
    if low is None or high is None:
        return None, None
    difference = high - low
    return difference, difference / high if high else None


def state(row: Row, metric: str) -> str:
    if not row["verified"]:
        return "inconclusive"
    if row[metric] is not None:
        return "pass"
    if row["outcome"] == "readiness_timeout" and metric in (
        *PRIMARY, "ready_response_observed_ms", "successful_probe_duration_ms",
    ):
        return "fail"
    if row["outcome"] in FAILURES and metric in (
        "first_valid_sas_operation_ms", "ready_to_first_valid_sas_ms",
        "sas_request_latency_ms", "administrative_preparation_ms",
    ):
        return "fail"
    return "inconclusive"


def summarize(plan: Row, runs: list[Row], settings: u.Settings = SETTINGS) -> Row:
    retained = {r["deployment_id"]: r for r in runs if r["retained"]}
    treatments, effects, functional, contrasts = [], [], [], []
    for profile in bench.PROFILES:
        slots = [s for s in plan["schedule"] if s["profile_id"] == profile]
        blocks = {}
        for slot in slots:
            blocks.setdefault(slot["block_id"], {})[slot["wait_ms"]] = slot
        for wait in bench.WAITS:
            rows = [retained[s["deployment_id"]] for s in slots
                    if s["wait_ms"] == wait and s["deployment_id"] in retained]
            counts = Counter(r["outcome"] for r in rows)
            group = {"profile_id": profile, "wait_ms": wait, "planned": len(blocks),
                     "observed": len(rows), "missing": len(blocks) - len(rows)}
            for metric in METRICS:
                values = [r[metric] for r in rows if state(r, metric) == "pass"]
                states = Counter(state(r, metric) for r in rows)
                treatments.append({
                    **group, "metric": metric, "unit": "count" if metric in COUNTS else "ms",
                    "failures": states["fail"], "inconclusive": states["inconclusive"],
                    **u.describe(values, f"{profile}:{wait}:{metric}", settings),
                })
            for metric in PRIMARY:
                states = [state(r, metric) for r in rows]
                functional.append({
                    **group, "endpoint": metric, "outcomes": dict(counts),
                    **u.binary(states, len(blocks), settings), "failures": states.count("fail"),
                })
        for metric in METRICS:
            pairs = []
            for block_id, pair in blocks.items():
                low, high = (retained.get(pair[w]["deployment_id"]) for w in bench.WAITS)
                x, y = (r[metric] if r and state(r, metric) == "pass" else None for r in (low, high))
                diff, rel = contrast(x, y)
                pairs.append({
                    "profile_id": profile, "block_id": block_id, "order": pair[10]["order"],
                    "metric": metric, "unit": "count" if metric in COUNTS else "ms",
                    "run_10": low and low["run_id"], "run_50": high and high["run_id"],
                    "value_10": x, "value_50": y, "difference": diff, "relative_reduction": rel,
                    "difference_ms": diff if metric not in COUNTS else None,
                })
            contrasts.extend(pairs)
            diffs = [p["difference"] for p in pairs if p["difference"] is not None]
            ratios = [p["relative_reduction"] for p in pairs if p["relative_reduction"] is not None]
            stream = f"blocks:{profile}:{metric}"
            effect = {
                "profile_id": profile, "metric": metric, "unit": "count" if metric in COUNTS else "ms",
                "planned": len(pairs), "eligible": len(diffs), "ineligible": len(pairs) - len(diffs),
                "median_difference": u.stats.median(diffs), "relative_eligible": len(ratios),
                "median_relative_reduction": u.stats.median(ratios), "stream": stream,
                **u.prefixed("difference", u.median_interval(diffs, stream, settings)),
                **u.prefixed("relative", u.median_interval(ratios, stream, settings)),
            }
            for order in ("10-50", "50-10"):
                subset = [p["difference"] for p in pairs
                          if p["order"] == order and p["difference"] is not None]
                effect[f"n_{order}"] = len(subset)
                effect[f"median_difference_{order}"] = u.stats.median(subset)
            effects.append(effect)
    return dict(treatment_statistics=treatments, paired_effects=effects,
                functional_outcomes=functional, block_contrasts=contrasts)


def input_hashes(root: Path) -> dict[str, str]:
    paths = [root / name for name in ("plan.json", "manifest.json", "runs.csv", "probes.csv")]
    for folder in ("attempts", "thermal"):
        paths.extend(sorted((root / folder).glob("*.json")))
    return {str(p.relative_to(root)): bench.c.sha256_file(p) for p in paths}


def analyze(root: Path, settings: u.Settings = SETTINGS) -> Row:
    hashes = input_hashes(root)
    plan, manifest, attempts, runs = bench.verify(root)
    for a, row in zip(attempts, runs):
        row["verified"] = bench.verified(a, plan)
    summaries = summarize(plan, runs, settings)
    if input_hashes(root) != hashes:
        raise ValueError("campaign changed during analysis")
    return {
        "analysis_commit": bench.c.git_snapshot(ROOT).get("commit"),
        "plan": plan, "manifest": manifest, "input_sha256": hashes, "integrity": "verified",
        "primary_metrics": PRIMARY, "bootstrap": asdict(settings),
        "attempt_outcomes": dict(Counter(r["outcome"] for r in runs)),
        "spans_ms": {metric: f"1000 * ({end} - {start})" for metric, (start, end) in bench.SPANS.items()},
        "methods": {
            "unit": "Observed slots count retained deployments. Eligibility requires verified image/configuration. "
                    "Metrics require their own timestamps. No imputation or outlier removal.",
            "polling": "Wait follows a failed GET. Effective period is median start-to-start per run; "
                       "probe_time_sum_ms sums request attempts, excluding sleep. Counts include timeouts.",
            "readiness": "First RSA /ready HTTP 200; cold_start_total_ms includes parsing and client close. "
                         "Timeout means no observed 200, not a diagnosis of the server. "
                         "It is a workflow failure, never a completed latency.",
            "functional": "First validated Registration receipt, including admin and transport, not validation "
                          "time. Failed HTTP/SAS responses may still have a request duration. Wilson intervals "
                          "use conclusive observed outcomes only. Failures describe the end-to-end workflow.",
            "comparison": "50 minus 10 in metric units, divided by 50-ms arm value for relative reduction "
                          "only if nonzero. Positive means lower at 10 ms. Order strata descriptive only.",
            "bootstrap": "Percentile median CI, type 7 quantiles. Resample deployments per profile/arm or "
                         "eligible within-profile block contrasts, never probes. Local seeded streams; "
                         "n<2 no CI. Relative contrasts use only defined ratios.",
        },
        "limitations": [
            "New local-image instance, not a cold disk cache. No cache flush. Unique names omit the "
            "historical pre-run docker rm; compare these arms, not absolute changes vs historical data.",
            "The last failed start to first 200 receipt is an observational window, not a confidence "
            "interval or guaranteed bound. Failure may be transport-related. No prior failure means null.",
            "Probe duration, scheduling, transport and load affect resolution; nominal sleep neither "
            "bounds error nor explains the entire contrast. Internal startup includes waiting for the probe.",
            "Admin and Registration share a client, not proof of socket reuse. No subtraction of admin "
            "time, no assertion of protocol timing conformance, no inference about ECDSA readiness.",
            "Missingness, interruptions between treatments and host drift can affect paired estimates.",
        ],
        **summaries,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        root, out = args.campaign.resolve(), args.out_dir.resolve()
        if (args.out_dir.is_symlink() or out.exists() or out.is_relative_to(root)
                or out.is_relative_to((ROOT / "evidence/experiments").resolve())):
            raise ValueError("choose a new directory outside the campaign and published evidence")
        report = analyze(root)
        payload = json.dumps(report, indent=2, allow_nan=False)
        out.mkdir(parents=True, exist_ok=False)
        for name in TABLES:
            rows = report[name]
            bench.pv.write_csv(out / f"{name}.csv", rows, list(rows[0]))
        with (out / f"{bench.CAMPAIGN}.json").open("x", encoding="utf-8") as fh:
            fh.write(payload + "\n")
    except (OSError, ValueError, KeyError, TypeError, csv.Error) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
