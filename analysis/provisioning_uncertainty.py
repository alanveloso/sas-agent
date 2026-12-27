"""Offline uncertainty estimates for provisioning validation and predefined calibration sensitivities."""

from __future__ import annotations

import argparse
import csv
import math
import random
import sys
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and not __package__:
    # Keep analysis/statistics.py and the two provisioning_validation modules distinct.
    sys.path[:1] = [str(ROOT), str(ROOT / "benchmarks/load")]

if str(Path(__file__).resolve().parents[1]) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from analysis import provisioning_selection as selection  # noqa: E402
from analysis import provisioning_validation as validation  # noqa: E402
from analysis import statistics as stats  # noqa: E402
from benchmarks.load import provisioning_validation as pv  # noqa: E402
from benchmarks.load.common import git_snapshot, sha256_file  # noqa: E402

Row = dict[str, Any]
PHASE = "independent_validation"
COLD = ROOT / "evidence/experiments/coldstart/unified_coldstart_runs.csv"
METRICS = dict(selection.CONSTRAINTS)
UNITS = {"startup_sec": "s", "provisioning_sec": "s", "grant_batch_p95_ms": "ms",
         "memory_mb": "MB"}
MARGINS = (0, 5, 10, 15, 20)
TABLES = ("configuration_intervals", "paired_effects", "constraint_compliance",
          "safety_margin_sensitivity", "coldstart_uncertainty")


@dataclass(frozen=True)
class Settings:
    resamples: int = 20000
    seed: int = 20261226
    confidence_level: float = 0.95

    def __post_init__(self):
        if self.resamples < 2 or self.seed < 0 or not 0 < self.confidence_level < 1:
            raise ValueError("require resamples >= 2, seed >= 0 and confidence in (0, 1)")


def quantile(ordered: list[float], p: float) -> float:
    """Linear interpolation at zero-based (n-1)p (Hyndman–Fan type 7)."""
    position = (len(ordered) - 1) * p
    left = math.floor(position)
    return ordered[left] + (position - left) * (ordered[math.ceil(position)] - ordered[left])


def median_interval(values: list[float], group: str, settings: Settings) -> Row:
    """One scalar per deployment or one precomputed contrast per paired block."""
    n = len(values)
    if n < 2:
        low = high = None
        status = "insufficient_units"
    elif min(values) == max(values):
        low = high = values[0]
        status = "degenerate_constant_sample"
    else:
        rng = random.Random(f"{settings.seed}:{group}")
        medians = sorted(
            stats.median(rng.choices(values, k=n)) for _ in range(settings.resamples)
        )
        alpha = (1 - settings.confidence_level) / 2
        low, high = quantile(medians, alpha), quantile(medians, 1 - alpha)
        status = "degenerate_interval" if low == high else "estimated"
    return {"ci_low": low, "ci_high": high, "ci_status": status}


def describe(values: list[float], group: str, settings: Settings) -> Row:
    ordered = sorted(values)
    return {
        "eligible": len(values), "mean": stats.fmean(values),
        "sample_sd": stats.sample_stdev(values), "median": stats.median(values),
        "q1": quantile(ordered, 0.25) if len(values) >= 2 else None,
        "q3": quantile(ordered, 0.75) if len(values) >= 2 else None,
        "iqr": stats.iqr(values), "min": min(values, default=None),
        "max": max(values, default=None),
        "method": "percentile_bootstrap_median", "confidence_level": settings.confidence_level,
        "stream": group, **median_interval(values, group, settings),
    }


def slack(limit: float, median: float | None, worst: float | None) -> Row:
    result = {}
    for name, value in (("median", median), ("worst", worst)):
        delta = None if value is None else limit - value
        result[f"{name}_absolute_margin"] = delta
        result[f"{name}_relative_margin"] = None if delta is None else delta / limit
    return result


def prefixed(prefix: str, row: Row) -> Row:
    return {f"{prefix}_{k}": v for k, v in row.items()}


def read_csv(path: Path) -> list[Row]:
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


GRANT_KEY = ("run_id", "worker_id", "batch_index")


def grant_key(batch: Row, source: str) -> tuple[str, ...]:
    key = tuple(pv.csv_value(batch.get(field)) for field in GRANT_KEY)
    if any(value == "" for value in key):
        raise ValueError(f"{source}: Grant batch has an incomplete identifier {key}")
    return key


def verify_grant_evidence(campaign: Path, plan: Row, *, completed: bool) -> list[Row] | None:
    """Compare every raw Grant batch with the original attempt, including retries."""
    attempts = pv.load_attempts(campaign)
    retained = pv.retained_runs(plan, attempts)
    retained_ids = {a["run_id"] for a in retained.values()}
    schedule = {d["deployment_id"]: d for d in plan["schedule"]}
    known = {pv.csv_value(a["run_id"]): a for a in attempts}
    path = campaign / "grant_batches.csv"

    for attempt in attempts:
        rid = attempt["run_id"]
        capture = attempt.get("capture")
        if capture is None:
            capture = {}
        if not isinstance(capture, dict):
            raise ValueError(f"{rid}: invalid capture in original attempt")
        captured = capture.get("grant_batches", [])
        if not isinstance(captured, list) or any(not isinstance(b, dict) for b in captured):
            raise ValueError(f"{rid}: invalid capture.grant_batches in original attempt")
        workers = capture.get("workers") or []
        if not isinstance(workers, list) or any(not isinstance(w, dict) for w in workers):
            raise ValueError(f"{rid}: invalid worker evidence in original attempt")
        worker_batches = []
        for worker in workers:
            entries = worker.get("grant_batches", [])
            if not isinstance(entries, list):
                raise ValueError(f"{rid}: invalid worker Grant batches in original attempt")
            worker_batches.extend(entries)
        if worker_batches and worker_batches != captured:
            raise ValueError(
                f"{rid}: capture.grant_batches differs from Grant batches recorded by workers"
            )
        if captured:
            slot = schedule[attempt["deployment_id"]]
            for field in ("block_id", "k_containers"):
                if pv.csv_value(attempt.get(field)) != pv.csv_value(slot[field]):
                    raise ValueError(f"{rid}: original Grant attempt {field} differs from planned deployment")
            for batch in captured:
                for field in ("run_id", "deployment_id", "block_id", "k_containers",
                              "image_verification_status"):
                    if field in batch and pv.csv_value(batch[field]) != pv.csv_value(attempt.get(field)):
                        raise ValueError(
                            f"{rid}: original Grant batch {field} differs from its attempt"
                        )

    expected: dict[tuple[str, ...], Row] = {}
    for batch in pv.grant_batch_rows(attempts):
        key = grant_key(batch, "original attempt")
        if key in expected:
            raise ValueError(f"duplicate Grant batch in original attempt: {key}")
        expected[key] = {field: pv.csv_value(batch.get(field)) for field in pv.GRANT_BATCH_FIELDS}

    # The consolidated record must also agree with the original attempt, so that
    # removing batches from both the attempt and the raw CSV cannot hide lost data.
    for attempt in retained.values():
        rid = attempt["run_id"]
        row = attempt.get("row") or {}
        captured = (attempt.get("capture") or {}).get("grant_batches", [])
        if not row:
            continue
        successful = 0
        for batch in captured:
            try:
                status = int(batch["http_status"])
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(f"{rid}: invalid HTTP status in original Grant batch") from exc
            successful += int(200 <= status < 300)
        count = row.get("grant_batch_count")
        recorded = row.get("grant_batch_latency_p95_ms")
        try:
            expected_count = int(count) if count not in ("", None) else 0
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{rid}: invalid Grant batch count in original attempt") from exc
        if successful != expected_count:
            raise ValueError(
                f"{rid}: original attempt records {successful} successful Grant batches, "
                f"but its consolidated row records {expected_count}"
            )
        if recorded not in ("", None):
            if pv.number(recorded) is None:
                raise ValueError(f"{rid}: invalid recorded Grant p95")
            if not successful:
                raise ValueError(f"{rid}: recorded Grant p95 has no corresponding original Grant batches")
        elif successful:
            raise ValueError(f"{rid}: original Grant batches exist but recorded Grant p95 is missing")

    if not path.exists() and not path.is_symlink():
        if completed:
            raise ValueError(f"completed campaign requires raw Grant evidence: {path} is missing")
        required = [
            a["run_id"] for a in retained.values()
            if (a.get("capture") or {}).get("grant_batches")
        ]
        if required:
            raise ValueError(
                f"raw Grant evidence {path} is missing for retained attempts with recorded batches: "
                + ", ".join(required)
            )
        if expected:
            raise ValueError(
                f"raw Grant evidence {path} is missing for previous attempts with recorded batches"
            )
        return None

    try:
        with path.open(encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh, strict=True)
            if reader.fieldnames != pv.GRANT_BATCH_FIELDS:
                raise ValueError(
                    f"{path}: invalid or missing Grant CSV header; expected columns "
                    + ", ".join(pv.GRANT_BATCH_FIELDS)
                )
            actual_rows = list(reader)
    except (csv.Error, UnicodeError) as exc:
        raise ValueError(f"{path}: corrupted Grant CSV: {exc}") from exc

    actual: dict[tuple[str, ...], Row] = {}
    for line, batch in enumerate(actual_rows, 2):
        if None in batch or any(value is None for value in batch.values()):
            raise ValueError(f"{path}: corrupted Grant CSV record {line}: incorrect number of columns")
        if any("\x00" in value for value in batch.values()):
            raise ValueError(f"{path}: corrupted Grant CSV record {line}: NUL character")
        key = grant_key(batch, str(path))
        if batch["run_id"] not in known:
            raise ValueError(f"{path}: Grant batch refers to unknown attempt {batch['run_id']!r}")
        if key in actual:
            raise ValueError(f"{path}: duplicate Grant batch {key}")
        if key not in expected:
            raise ValueError(f"{path}: additional Grant batch {key} not recorded in original attempt")
        original = expected[key]
        for field in pv.GRANT_BATCH_FIELDS:
            if batch[field] != original[field]:
                raise ValueError(
                    f"{path}: Grant batch {key} {field} differs from original attempt: "
                    f"CSV={batch[field]!r}, attempt={original[field]!r}"
                )
        actual[key] = batch

    missing = [key for key in expected if key not in actual]
    if missing:
        raise ValueError(
            f"{path}: missing {len(missing)} Grant batch(es) recorded in original attempts; "
            f"first missing batch: {missing[0]}"
        )
    # Previous and retried attempts remain in the raw CSV for audit only.
    retained_keys = {pv.csv_value(rid) for rid in retained_ids}
    return [batch for batch in actual_rows if batch["run_id"] in retained_keys]


def grant_audit(runs: list[Row], batches: list[Row] | None, plan: Row,
                complete_ids: set[str]) -> list[Row]:
    """Only the provisioning validation consolidated runs are retained; raw CSV includes retries."""
    schedule = {d["deployment_id"]: d for d in plan["schedule"]}
    batch_max = plan["load"]["grant_batch_max"]
    by_id = defaultdict(list)
    for batch in batches or []:
        by_id[batch["run_id"]].append(batch)
    reports = []
    for row in runs:
        rid = row["run_id"]
        slot = schedule[row["deployment_id"]]
        for field in ("block_id", "k_containers", "repeat", "population_sha256"):
            if str(row[field]) != str(slot[field]):
                raise ValueError(f"{rid}: {field} differs from planned deployment")
        if row.get("image_verification_status") == "confirmed" and not pv.confirmed_image(row):
            raise ValueError(f"{rid}: inconsistent confirmed image")
        count = int(row["grant_batch_count"]) if row.get("grant_batch_count") not in ("", None) else None
        recorded = pv.number(row["grant_batch_latency_p95_ms"])
        sizes = []
        latencies = []
        seen = set()
        for batch in by_id[rid]:
            if any(str(batch[f]) != str(slot[f]) for f in
                   ("deployment_id", "block_id", "k_containers")):
                raise ValueError(f"{rid}: batch from different deployment")
            worker, index = int(batch["worker_id"]), int(batch["batch_index"])
            if (worker, index) in seen or not 0 <= worker < slot["k_containers"] or index < 0:
                raise ValueError(f"{rid}: invalid or duplicate Grant batch")
            seen.add((worker, index))
            remaining = slot["devices_per_instance"][worker] - index * batch_max
            items = int(batch["items"])
            if items <= 0 or items != min(remaining, batch_max):
                raise ValueError(f"{rid}: inconsistent Grant batch size")
            # _grant_latency_fields receives successful HTTP round trips only.
            if 200 <= int(batch["http_status"]) < 300:
                latency = pv.number(batch["latency_ms"])
                if latency is None or latency < 0:
                    raise ValueError(f"{rid}: invalid Grant latency")
                latencies.append(latency)
                sizes.append(items)
        expected = sum(math.ceil(n / batch_max) for n in slot["devices_per_instance"])
        if count is not None and not 0 <= count <= expected:
            raise ValueError(f"{rid}: invalid Grant batch count")
        if rid in complete_ids and count != expected:
            raise ValueError(f"{rid}: unexpected batch count for a complete load")
        raw = stats.p95_report(latencies)
        if batches is None:
            if count or recorded is not None or rid in complete_ids or row.get(
                "grant_batch_latency_p95_ms"
            ) not in ("", None):
                raise ValueError(
                    f"{rid}: raw Grant evidence grant_batches.csv is missing for a deployment "
                    "with expected Grant batches"
                )
        else:
            if len(latencies) != (count or 0):
                raise ValueError(f"{rid}: inconsistent Grant batch count")
            if recorded is not None and (
                raw["p95"] is None or round(raw["p95"], 4) != recorded
            ):
                raise ValueError(f"{rid}: inconsistent Grant p95")
        rank = math.ceil(0.95 * count) if count else None
        reports.append({
            "run_id": rid, "deployment_id": slot["deployment_id"], "k_containers": slot["k_containers"],
            "devices": slot["total_devices"], "batch_max": batch_max, "expected_batches": expected,
            "observed_batches": count, "batch_sizes": sizes if batches is not None else None,
            "recomputed_p95_ms": raw["p95"], "observed_max_ms": max(latencies, default=None),
            "estimator": "nearest_rank", "rank": rank, "recorded_p95_ms": recorded,
            "rank_is_last": rank == count if rank else None,
            "p95_equals_max_expected": rank == count if rank else None,
            "p95_equals_max": raw["p95"] == max(latencies) if latencies else None,
            "p95_equals_max_empirically_verified": bool(latencies),
            "raw_check": ("no_batches" if not by_id[rid] else
                          "missing_p95" if recorded is None else "verified"),
        })
    return reports


def exclusion(row: Row, metric: str) -> str | None:
    if row["image_verification_status"] != "confirmed":
        return f"image_{row['image_verification_status']}"
    if row["functional_failure"]:
        return "functional_failure"
    if not row["complete"]:
        return "incomplete_deployment"
    if row[f"value_{metric}"] is None:
        return "missing_measurement"
    return None


def configuration(k: int, metric: str, rows: list[Row], planned: int, settings: Settings) -> Row:
    reasons = Counter()
    values = []
    for row in rows:
        reason = exclusion(row, metric)
        if reason:
            reasons[reason] += 1
        else:
            values.append(row[f"value_{metric}"])
    missing = planned - len(rows)
    unavailable = reasons.pop("missing_measurement", 0)
    summary = describe(values, f"k{k}:{metric}", settings)
    limit = pv.LIMITS[metric]
    return {
        "k_containers": k, "metric": metric, "source_fields": list(METRICS[metric]),
        "unit": UNITS[metric], "experimental_unit": "deployment",
        "planned": planned, "observed": len(rows), "missing_deployments": missing,
        "missing_measurements": unavailable, "missing": missing + unavailable,
        "excluded": sum(reasons.values()), "exclusion_reasons": dict(reasons),
        **summary, "limit": limit, **slack(limit, summary["median"], summary["max"]),
    }


def paired_effects(pairs: list[Row], settings: Settings) -> list[Row]:
    results = []
    for other in (1, 5):
        for metric in METRICS:
            group = sorted((p for p in pairs if p["phase"] == PHASE
                            and p["comparison_k"] == other and p["metric"] == metric),
                           key=lambda p: p["block_id"])
            eligible = [p for p in group if p["eligible"]]
            rejected = {p["block_id"]: p["ineligibility_reason"] for p in group if not p["eligible"]}
            # Precompute both effects within each block. Drawing these rows is
            # equivalent to drawing both treatments together, never two samples.
            diffs = [p["comparison_minus_reference"] for p in eligible]
            reductions = [p["reference_reduction_fraction"] for p in eligible
                          if p["reference_reduction_fraction"] is not None]
            stream = f"blocks:3:{other}:{metric}"
            results.append({
                "reference_k": 3, "comparison_k": other, "metric": metric,
                "unit": UNITS[metric], "experimental_unit": "paired_block",
                "planned": len(group), "eligible": len(eligible), "ineligible": len(rejected),
                "ineligibility_by_block": rejected, "eligible_blocks": [p["block_id"] for p in eligible],
                "median_difference": stats.median(diffs), "difference_iqr": stats.iqr(diffs),
                "median_relative_reduction": stats.median(reductions),
                "relative_eligible": len(reductions), "undefined_reductions": len(diffs) - len(reductions),
                "method": "paired_block_percentile_bootstrap", "stream": stream,
                "confidence_level": settings.confidence_level,
                **prefixed("difference", median_interval(diffs, stream, settings)),
                **prefixed("reduction", median_interval(reductions, stream, settings)),
            })
    return results


def binary(states: list[str], planned: int, settings: Settings) -> Row:
    counts = Counter(states)
    if set(counts) - {"pass", "fail", "functional_failure", "inconclusive", "excluded"}:
        raise ValueError("unknown compliance state")
    if not 0 <= len(states) <= planned:
        raise ValueError("observations exceed planned deployments")
    passed = counts["pass"]
    determined = passed + counts["fail"] + counts["functional_failure"]
    low, high = stats.wilson(passed, determined, settings.confidence_level)
    return {
        "planned": planned, "observed": len(states), "missing": planned - len(states),
        "successes": passed, "violations": counts["fail"],
        "functional_failures": counts["functional_failure"], "excluded": counts["excluded"],
        "inconclusive": counts["inconclusive"], "conclusive": determined,
        "proportion": passed / determined if determined else None,
        "percent": 100 * passed / determined if determined else None,
        "wilson_low": low, "wilson_high": high, "confidence_level": settings.confidence_level,
        "coverage": determined / planned if planned else None,
        "observed_coverage": len(states) / planned if planned else None,
        "descriptive_lower": passed / planned if planned else None,
        "descriptive_upper": (passed + planned - determined) / planned if planned else None,
    }


def decision(row: Row, metric: str, internal_limit: float | None = None) -> str:
    if row["overall"] == "excluded_image_mismatch":
        return "excluded"
    if metric in ("functional", "simultaneous") and row["functional_failure"]:
        return "functional_failure"
    if metric == "simultaneous":
        return row["overall"]
    if metric in METRICS:
        if exclusion(row, metric):
            return "inconclusive"
        if metric == "provisioning_sec" and internal_limit is not None:
            return "pass" if row["value_provisioning_sec"] <= internal_limit else "fail"
    return row[f"constraint_{metric}"]


def select_margins(calibration: list[Row]) -> list[Row]:
    """Selection has no access to the independent results, even for tie breaking."""
    if any(r.get("phase") not in (None, "", "calibration") for r in calibration):
        raise ValueError("only historical calibration rows may select K")
    if {int(r["k_containers"]) for r in calibration} != set(validation.CALIBRATION_K):
        raise ValueError("historical candidate set differs")
    original = pv.LIMITS["provisioning_sec"]
    results = []
    for pct in MARGINS:
        effective = round(original * (1 - pct / 100), 3)
        limits = {**pv.LIMITS, "provisioning_sec": effective}
        chosen = selection.select(selection.evaluate(calibration, limits, pv.PERSISTENCE))
        result = {
            "margin_percent": pct, "original_limit_sec": original, "effective_limit_sec": effective,
            "feasibility": "feasible" if chosen else "infeasible",
            "selected_k": chosen["k_containers"] if chosen else None,
        }
        if chosen:
            median = chosen["median"]["provisioning_sec"]
            worst = chosen["worst"]["provisioning_sec"]
            result.update({
                "calibration_repeats": chosen["n_repeats"], "calibration_median_sec": median,
                "calibration_worst_sec": worst, "calibration_worst_memory_mb": chosen["worst"]["memory_mb"],
                **prefixed("calibration", slack(effective, median, worst)),
            })
        results.append(result)
    return results


def validate_margins(choices: list[Row], groups: dict[int, list[Row]], intervals: list[Row],
                     effects: list[Row], settings: Settings) -> list[Row]:
    summaries = {(r["k_containers"], r["metric"]): r for r in intervals}
    memory_cost = {p["comparison_k"]: p for p in effects if p["metric"] == "memory_mb"}
    output = []
    for choice in choices:
        k = choice["selected_k"]
        result = dict(choice)
        output.append(result)
        if k not in groups:
            result["validation"] = "not_independently_validated" if k else "infeasible"
            continue
        rows = groups[k]
        time = summaries[k, "provisioning_sec"]
        memory = summaries[k, "memory_mb"]
        cost = memory_cost.get(k)
        result.update({
            "validation": "independently_observed" if time["eligible"] else "not_independently_validated",
            "validation_group": f"K={k}", "median_sec": time["median"], "worst_sec": time["max"],
            "median_memory_mb": memory["median"], "worst_memory_mb": memory["max"],
            "memory_eligible": memory["eligible"],
            "median_paired_memory_increment_vs_k3_mb": (
                cost["median_difference"] if cost else 0.0 if k == 3 and memory["eligible"] else None
            ),
            "memory_pairs_vs_k3": cost["eligible"] if cost else None,
        })
        for name in ("original", "effective"):
            limit = choice[f"{name}_limit_sec"]
            override = limit if name == "effective" else None
            states = [decision(r, "provisioning_sec", override) for r in rows]
            result.update(prefixed(name, binary(states, time["planned"], settings)))
            result.update(prefixed(name, slack(limit, time["median"], time["max"])))
    return output


def coldstart(rows: list[Row], manifest: Row, settings: Settings) -> list[Row]:
    """_run_once creates/removes one container; probes and listeners share its run_id."""
    if manifest["experiment"] != "unified_coldstart" or manifest["warmup"] != 0:
        raise ValueError("unexpected cold-start design")
    profiles = {Path(p).stem for p in manifest["profiles"]}
    n = manifest["n"]
    values = defaultdict(list)
    ids, slots, orders = set(), set(), set()
    for row in rows:
        profile, rid = row["profile_id"], row["run_id"].strip()
        repeat, order = int(row["repeat"]), int(row["order_in_block"])
        if (not rid or rid in ids or profile not in profiles or (profile, repeat) in slots
                or (repeat, order) in orders or not 1 <= repeat <= n or not 1 <= order <= len(profiles)):
            raise ValueError(f"invalid or duplicate cold-start deployment: {rid}")
        ids.add(rid)
        slots.add((profile, repeat))
        orders.add((repeat, order))
        value = pv.number(row["cold_start_total_ms"])
        if str(row["exit_code"]) == "0" and value is not None and value > 0:
            values[profile].append((repeat, value))
    results = []
    for profile in sorted(profiles):
        sample = [v for _, v in sorted(values[profile])]
        tail = stats.p95_report(sample)
        rank = tail["order_rank"]
        observed = sum(p == profile for p, _ in slots)
        results.append({
            "profile_id": profile, "metric": "cold_start_total_ms", "unit": "ms",
            "experimental_unit": stats.EXPERIMENT_UNITS["unified_coldstart"]["independent_unit"],
            "planned": n, "observed": observed, "missing": n - observed, "excluded": observed - len(sample),
            **describe(sample, f"coldstart:{profile}", settings),
            "p95": tail["p95"], "p95_rank": rank, "p95_note": tail["note"],
            "upper_tail_from_rank": len(sample) - rank + 1 if rank else 0,
            "strictly_above_p95": sum(x > tail["p95"] for x in sample),
        })
    return results


def check_design(plan: Row) -> None:
    """Scope checks beyond provisioning validation's hash, provenance and accounting validation."""
    slots = {(repeat, k) for repeat in range(1, 21) for k in pv.K_VALUES}
    if (plan["phase"] != PHASE or plan["scenario"] != "A" or plan["total_devices"] != 1500
            or plan["k_values"] != list(pv.K_VALUES) or plan["repeats"] != 20
            or plan["planned_deployments"] != len(slots) or len(plan["schedule"]) != len(slots)
            or plan["persistence"]["mode"] != pv.PERSISTENCE
            or plan["load"]["grant_batch_max"] != pv.BATCH_MAX
            or plan["population_mode"] != "fixed_total"):
        raise ValueError("unexpected independent validation design")
    block_seeds = {}
    for item in plan["schedule"]:
        repeat, k = item["repeat"], item["k_containers"]
        block = f"b{repeat:02d}"
        if ((repeat, k) not in slots or item["block_id"] != block
                or item["deployment_id"] != f"{block}_k{k}"
                or item["total_devices"] != plan["total_devices"]
                or item["device_seed"] != block_seeds.setdefault(block, item["device_seed"])
                or item["devices_per_instance"] != pv.ccb._partition_devices(plan["total_devices"], k)
                or item["population_sha256"] != plan["population_sha256_by_block"][str(repeat)]):
            raise ValueError("unexpected block or deployment in provisioning validation schedule")
        slots.remove((repeat, k))
    if len(set(block_seeds.values())) != plan["repeats"]:
        raise ValueError("device seeds reused across independent blocks")


def input_hashes(campaign: Path) -> dict[str, str]:
    paths = [campaign / name for name in (
        "plan.json", "container_concurrency_manifest.json", "container_concurrency_runs.csv",
        "grant_batches.csv",
    )]
    paths.extend(sorted((campaign / "attempts").glob("*.json")))
    hashes = {f"campaign/{p.relative_to(campaign)}": sha256_file(p) for p in paths if p.is_file()}
    for path in (validation.CALIBRATION, validation.CALIBRATION.with_name("container_concurrency_manifest.json"),
                 pv.SELECTION, COLD, COLD.with_name("unified_coldstart_manifest.json")):
        hashes[f"historical/{path.name}"] = sha256_file(path)
    return hashes


def analyze(campaign: Path, settings: Settings = Settings()) -> Row:
    hashes = input_hashes(campaign)
    plan = pv.read_json(campaign / "plan.json")
    check_design(plan)
    calibration = plan["calibration"]
    if (hashes[f"historical/{pv.SELECTION.name}"] != calibration["selection_sha256"]
            or hashes["historical/container_concurrency_manifest.json"] != calibration["manifest_sha256"]):
        raise ValueError("frozen calibration provenance differs")
    # Provisioning validation verifies the plan, frozen limits, calibration hash, attempts, images,
    # accounting, seed separation and consolidated CSV, including partial campaigns.
    data = validation.analyze(campaign)
    manifest_path = campaign / "container_concurrency_manifest.json"
    manifest = pv.read_json(manifest_path) if manifest_path.exists() else {}
    if manifest.get("status") == "completed":
        pv.verify_evidence(campaign, plan, require_complete=True)
    choices = select_margins(selection.load_rows([validation.CALIBRATION], scenario="A"))
    if choices[0]["selected_k"] != data["selected_k_original"] or data["selected_k_original"] != 3:
        raise ValueError("zero-margin selection differs from original calibration")

    deployments = [r for r in data["deployments"] if r["phase"] == PHASE]
    completed = manifest.get("status") == "completed" or bool(data["collection_complete"])
    batches = verify_grant_evidence(campaign, plan, completed=completed)
    runs = campaign / "container_concurrency_runs.csv"
    audit = grant_audit(
        read_csv(runs) if runs.exists() else [], batches,
        plan, {r["run_id"] for r in deployments if r["complete"]},
    )
    groups = {k: [r for r in deployments if r["k_containers"] == k] for k in pv.K_VALUES}
    intervals, compliance = [], []
    for k, rows in groups.items():
        planned = plan["repeats"]
        for metric in METRICS:
            intervals.append(configuration(k, metric, rows, planned, settings))
        for metric in (*METRICS, "persistence", "functional", "simultaneous"):
            states = [decision(r, metric) for r in rows]
            compliance.append({
                "k_containers": k, "constraint": metric,
                "limit": pv.PERSISTENCE if metric == "persistence" else pv.LIMITS.get(metric),
                **binary(states, planned, settings),
            })
    pairs = [p for p in data["paired_comparisons"] if p["phase"] == PHASE]
    effects = paired_effects(pairs, settings)
    cold_manifest = pv.read_json(COLD.with_name("unified_coldstart_manifest.json"))
    cold = coldstart(read_csv(COLD), cold_manifest, settings)
    if input_hashes(campaign) != hashes:
        raise ValueError("inputs changed during offline analysis")
    return {
        "analysis_commit": git_snapshot(ROOT).get("commit"),
        "campaign_id": data["campaign_id"], "plan_sha256": data["plan_sha256"],
        "campaign_commit": manifest.get("git", {}).get("commit"),
        "campaign_image": manifest.get("image", {}).get("id"),
        "campaign_status": manifest.get("status"), "collection_complete": data["collection_complete"],
        "input_sha256": hashes, "experimental_seed": plan["base_seed"],
        "bootstrap": asdict(settings), "limits": data["limits"], "persistence": pv.PERSISTENCE,
        "coldstart_commit": cold_manifest.get("git", {}).get("commit"),
        "calibration": calibration, "candidate_k": validation.CALIBRATION_K,
        "recalibration_performed": False,
        "methods": {
            **data["definitions"],
            "performance": "One positive measurement per complete functional deployment with confirmed image; "
                           "retain outliers and budget violations. No imputation.",
            "memory": "Maximum positive available aggregate of peak and after-load readings per deployment.",
            "bootstrap": "Median percentile interval; sample n units with replacement, equal tails. "
                         "Local random.Random('seed:stream'); n<2: no interval; constant sample: point interval.",
            "quantiles": "Quartiles and bootstrap endpoints: linear interpolation at (n-1)p, type 7.",
            "paired": "Provisioning validation eligible blocks; resample whole within-block contrasts using identical draws "
                      "for both medians when defined. Relative effect is a fraction, not a ratio of medians.",
            "grant": "Median of deployment p95s of HTTP 2xx Grant batches. Nearest rank ceil(0.95*n), "
                     "rank 15 of 15 is the maximum. Raw check rounds to four decimals. "
                     "p95_equals_max_expected describes the nearest-rank definition; "
                     "p95_equals_max is empirical and is null without successful raw Grant batches. "
                     "Raw Grant CSV is compared field by field with capture.grant_batches "
                     "using the collector's CSV serialization.",
            "compliance": "Two-sided Wilson for successes/conclusive only, assuming independent deployments "
                          "within K. Quantitative metrics require complete comparable runs. Simultaneous "
                          "and functional failures follow the provisioning validation criteria. Coverage = conclusive/planned.",
            "unknown": "Missing, excluded and inconclusive slots are unknown. Descriptive bounds count "
                       "none or all of them as successes over planned n; these are not confidence intervals.",
            "sensitivity": "Smallest measured K satisfying every calibration repeat. Only population budget "
                           "changes. Original and internal budgets reuse the same validation group per K; "
                           "no pooling or optimization. Memory increment = median paired difference vs K=3.",
            "relative_margin": "(limit - observed)/limit for the median and maximum separately",
            "coldstart": cold_manifest["definition"]["cold_start_total_ms"],
        },
        "limitations": [
            pv.MEMORY_LIMITATION, pv.PERSISTENCE_LIMITATION,
            "Calibration persistence is declared, not independently verified.",
            "Small samples, dependence across starts or informative missingness can limit inference.",
            "Cold starts: unique run and profile/repeat slots; creation/removal by design, no container "
            "IDs in CSV to independently prove isolation. Readiness includes probe delay.",
            "Observed p95s are descriptive; no population request percentile CI. Median CIs are not "
            "worst cases, prediction bounds, or operational SLA guarantees.",
        ],
        "configuration_intervals": intervals, "constraint_compliance": compliance,
        "paired_effects": effects, "block_contrasts": pairs, "grant_batches_by_run": audit,
        "safety_margin_sensitivity": validate_margins(choices, groups, intervals, effects, settings),
        "coldstart_uncertainty": cold,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--resamples", type=int, default=Settings.resamples)
    parser.add_argument("--seed", type=int, default=Settings.seed)
    parser.add_argument("--confidence-level", type=float, default=Settings.confidence_level)
    args = parser.parse_args(argv)
    try:
        settings = Settings(args.resamples, args.seed, args.confidence_level)
        campaign = args.campaign.expanduser().resolve()
        out = args.out_dir.expanduser().resolve()
        published = (ROOT / "evidence/experiments").resolve()
        if out.exists() or out.is_relative_to(campaign) or out.is_relative_to(published):
            raise ValueError("choose a new output directory outside the campaign and published evidence")
        result = analyze(campaign, settings)
        out.mkdir(parents=True, exist_ok=False)
        for name in TABLES:
            rows = result[name]
            fields = list(dict.fromkeys(field for row in rows for field in row))
            pv.write_csv(out / f"{name}.csv", rows, fields)
        pv.save_json(out / "provisioning_uncertainty.json", result)
    except (ValueError, OSError, KeyError, TypeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    print(f"Wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
