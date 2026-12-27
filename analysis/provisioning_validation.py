"""Offline descriptive consolidation of calibration and independent provisioning validation."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and sys.path and sys.path[0] == str(ROOT / "analysis"):
    # Direct execution must not shadow the standard library statistics module.
    sys.path.pop(0)
for p in (ROOT, ROOT / "benchmarks/load"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from analysis.provisioning_selection import CONSTRAINTS, evaluate, load_rows  # noqa: E402
from benchmarks.load import container_concurrency_bench as ccb  # noqa: E402
from benchmarks.load.common import sha256_file  # noqa: E402
from benchmarks.load.provisioning_validation import (  # noqa: E402
    CALIBRATION, LIMITS, MEMORY_LIMITATION, PERSISTENCE_LIMITATION,
    check_accounting, confirmed_image, digest, evaluate_run, image_mismatch,
    load_attempts, number, read_json, save_json, truth, verify_evidence, write_csv,
)

CALIBRATION_K = (1, 2, 3, 5, 10, 15)


def summarize(
    phase: str, k: int, rows: list[dict[str, Any]], planned: int,
) -> dict[str, Any]:
    historical = phase == "calibration"
    observed_count = len(rows)
    excluded = [
        r for r in rows
        if not historical and r.get("image_verification_status") == "mismatch"
    ]
    unverified = [
        r for r in rows
        if not historical and not confirmed_image(r)
        and r.get("image_verification_status") != "mismatch"
    ]
    # Unverified images cannot establish performance of the planned treatment.
    if not historical:
        rows = [r for r in rows if confirmed_image(r)]
    evaluations = [evaluate_run(r, historical=historical) for r in rows]
    result: dict[str, Any] = {
        "phase": phase,
        "k_containers": k,
        "planned_deployments": planned,
        "observed_deployments": observed_count,
        "analyzed_deployments": len(rows),
        "excluded_image_mismatch": len(excluded),
        "image_unavailable_deployments": len(unverified),
        "complete_deployments": sum(e["complete"] for e in evaluations),
    }
    for name, _ in CONSTRAINTS:
        values = [e["values"][name] for e in evaluations if e["values"][name] is not None]
        worst = max(values) if values else None
        result[f"worst_{name}"] = worst
        result[f"observed_{name}"] = len(values)
        result[f"margin_{name}"] = None if worst is None else LIMITS[name] - worst

    for column in ("ram_peak_mb_sum", "ram_after_load_mb_sum"):
        values = [number(r.get(column)) for r in rows]
        values = [v for v in values if v is not None and v > 0]
        result[f"max_{column}"] = max(values) if values else None
    sweeps = [number(r.get("stats_sweeps")) for r in rows]
    known_sweeps = [int(v) for v in sweeps if v is not None]
    result["memory_complete_sweeps_total"] = sum(known_sweeps) if known_sweeps else None
    result["memory_complete_sweeps_min"] = min(known_sweeps) if known_sweeps else None
    result["memory_sampling_limitation"] = MEMORY_LIMITATION

    if historical:
        result["persistence_verified"] = "unverified_historical"
        result["persistence_evidence"] = {"declared": len(rows)}
    elif not rows:
        result["persistence_verified"] = "inconclusive"
    else:
        states = [e["constraints"]["persistence"] for e in evaluations]
        result["persistence_verified"] = (
            "fail" if "fail" in states else
            "pass" if all(s == "pass" for s in states) else "inconclusive"
        )

    if not historical:
        evidence_counts: dict[str, int] = {}
        for r in rows + unverified:
            evidence = r.get("persistence_evidence") or "unavailable"
            evidence_counts[evidence] = evidence_counts.get(evidence, 0) + 1
        result["persistence_evidence"] = evidence_counts
    result["persistence_durability"] = "not_demonstrated"

    for name in [n for n, _ in CONSTRAINTS] + ["persistence", "functional"]:
        states = [e["constraints"][name] for e in evaluations]
        if "fail" in states:
            state = "fail"
        elif not states or len(rows) < planned or "inconclusive" in states:
            state = "inconclusive"
        else:
            state = "pass"
        result[f"constraint_{name}"] = state

    violations = sum(e["overall"] == "fail" for e in evaluations)
    inconclusive = sum(e["overall"] == "inconclusive" for e in evaluations) + len(unverified)
    satisfied = sum(e["overall"] == "pass" for e in evaluations)
    if not historical:
        for name in (*ccb.OPERATION_FIELDS, "devices_ok", "devices_failed",
                     "devices_unaccounted"):
            result[f"total_{name}"] = (
                sum(int(float(r[name])) for r in rows) if rows else None
            )
    result.update({
        "runs_with_violations": violations,
        "inconclusive_runs": inconclusive,
        "functional_failures": (
            sum(e["functional_failure"] for e in evaluations)
            + sum(evaluate_run(r)["functional_failure"] for r in unverified)
        ),
        "runs_satisfying_all": satisfied if not historical else None,
        "frequency_satisfying_all_observed": (
            satisfied / len(rows) if rows and not historical else None
        ),
        "frequency_satisfying_all_planned": (
            satisfied / planned if planned and not historical else None
        ),
    })
    if violations:
        overall = "fail"
    elif not rows or len(rows) < planned or inconclusive:
        overall = "inconclusive"
    elif historical:
        overall = "pass_persistence_unverified"
    else:
        overall = "pass"
    result["all_constraints"] = overall
    return result


def compare(
    phase: str, block: str, reference: dict[str, Any] | None,
    other: dict[str, Any] | None, other_k: int,
) -> list[dict[str, Any]]:
    out = []
    historical = phase == "calibration"
    a = evaluate_run(reference, historical=historical) if reference else None
    b = evaluate_run(other, historical=historical) if other else None
    for name, _ in CONSTRAINTS:
        reasons = []
        if reference is None:
            reasons.append("reference_missing")
        if other is None:
            reasons.append("comparison_missing")
        if reference is not None and other is not None:
            if str(reference.get("device_seed")) != str(other.get("device_seed")):
                reasons.append("different_seed")
            if not historical:
                for field in ("population_sha256", "commit"):
                    if not reference.get(field) or reference.get(field) != other.get(field):
                        reasons.append(f"{field}_mismatch")
                reference_image = confirmed_image(reference)
                other_image = confirmed_image(other)
                if not reference_image or not other_image or reference_image != other_image:
                    reasons.append("image_id_mismatch_or_unverified")
        if not historical:
            for label, candidate in (("reference", reference), ("comparison", other)):
                if candidate is not None:
                    if not confirmed_image(candidate):
                        reasons.append(
                            f"{label}_image_{candidate.get('image_verification_status') or 'unavailable'}"
                        )
                    if not truth(candidate.get("load_complete")):
                        reasons.append(f"{label}_load_incomplete")
                    try:
                        check_accounting(candidate)
                    except ValueError:
                        reasons.append(f"{label}_invalid_device_accounting")
        av = a["values"][name] if a else None
        bv = b["values"][name] if b else None
        if a is not None and (not a["complete"] or av is None):
            reasons.append("reference_incomplete")
        if b is not None and (not b["complete"] or bv is None):
            reasons.append("comparison_incomplete")
        eligible = not reasons
        out.append({
            "phase": phase,
            "block_id": block,
            "metric": name,
            "reference_k": 3,
            "comparison_k": other_k,
            "reference_run_id": reference.get("run_id") if reference else None,
            "comparison_run_id": other.get("run_id") if other else None,
            "reference_image_id": (
                confirmed_image(reference) if reference and not historical else None
            ),
            "comparison_image_id": (
                confirmed_image(other) if other and not historical else None
            ),
            "reference_value": av,
            "comparison_value": bv,
            "eligible": eligible,
            "ineligibility_reason": ";".join(reasons) or None,
            "comparison_minus_reference": bv - av if eligible else None,
            # Positive values mean K=3 uses less than the comparison configuration.
            "reference_reduction_fraction": (
                (bv - av) / bv if eligible and bv > 0 else None
            ),
        })
    return out


def analyze(campaign: Path) -> dict[str, Any]:
    plan = read_json(campaign / "plan.json")
    body = {k: v for k, v in plan.items() if k not in ("created_utc", "plan_sha256")}
    if plan.get("plan_sha256") != digest(body):
        raise ValueError("frozen plan hash mismatch")
    if plan.get("campaign_id") != "provisioning_validation":
        raise ValueError("not an independent provisioning validation campaign")
    if plan.get("limits") != LIMITS or plan.get("recalibration_allowed") is not False:
        raise ValueError("campaign does not preserve the frozen constraints")
    calibration_info = plan["calibration"]
    if sha256_file(CALIBRATION) != calibration_info["runs_sha256"]:
        raise ValueError("historical calibration file changed")

    calibration = load_rows([CALIBRATION], scenario="A")
    attempts = load_attempts(campaign)
    retained = verify_evidence(campaign, plan)
    validation = [
        retained[d["deployment_id"]]["row"]
        for d in plan["schedule"]
        if d["deployment_id"] in retained and retained[d["deployment_id"]].get("row")
    ]

    seen_ids: set[str] = set()
    seen_slots: set[tuple[str, str, str]] = set()
    for phase, rows in (("calibration", calibration), ("independent_validation", validation)):
        for row in rows:
            run_id = str(row.get("run_id") or "")
            if not run_id or run_id in seen_ids:
                raise ValueError(f"missing or duplicate run_id: {run_id}")
            seen_ids.add(run_id)
            slot = (phase, str(row.get("repeat")), str(row.get("k_containers")))
            if slot in seen_slots:
                raise ValueError(f"duplicate deployment: {slot}")
            seen_slots.add(slot)
            if phase == "independent_validation":
                if row.get("phase") != phase or row.get("campaign_id") != plan["campaign_id"]:
                    raise ValueError(f"run does not belong to independent validation: {run_id}")
            if str(row.get("scenario")) != "A" or str(row.get("total_devices")) != "1500":
                raise ValueError(f"unexpected scenario or population: {run_id}")

    historical_seeds = {str(r.get("device_seed")) for r in calibration}
    if historical_seeds & {str(r.get("device_seed")) for r in validation}:
        raise ValueError("independent validation reuses calibration seeds")

    table = []
    details = []
    pairs = []
    blocks = []
    for phase, rows, ks in (
        ("calibration", calibration, CALIBRATION_K),
        ("independent_validation", validation, tuple(plan["k_values"])),
    ):
        repeats = sorted(
            {int(r["repeat"]) for r in calibration}
            if phase == "calibration" else {int(d["repeat"]) for d in plan["schedule"]}
        )
        index = {(int(r["repeat"]), int(r["k_containers"])): r for r in rows}
        for k in ks:
            group = [r for r in rows if int(r["k_containers"]) == k]
            planned = (
                len(repeats) if phase == "calibration"
                else sum(int(d["k_containers"]) == k for d in plan["schedule"])
            )
            table.append(summarize(phase, k, group, planned))
        for repeat in repeats:
            block = f"b{repeat:02d}"
            present = [
                k for k in ks if (repeat, k) in index
                and (
                    phase == "calibration"
                    or index[(repeat, k)].get("image_verification_status") != "mismatch"
                )
            ]
            blocks.append({
                "phase": phase, "block_id": block,
                "observed_k": present,
                "missing_k": [k for k in ks if k not in present],
                "complete": len(present) == len(ks),
            })
            for k in ks:
                row = index.get((repeat, k))
                if row is not None:
                    e = evaluate_run(row, historical=phase == "calibration")
                    details.append({
                        "phase": phase, "block_id": block, "k_containers": k,
                        "run_id": row["run_id"],
                        "status": row.get("status") or (
                            "completed" if e["complete"] else "incomplete"
                        ),
                        "complete": e["complete"],
                        "overall": e["overall"],
                        "image_verification_status": (
                            "historical" if phase == "calibration"
                            else row.get("image_verification_status")
                        ),
                        "persistence_evidence": (
                            "declared" if phase == "calibration"
                            else row.get("persistence_evidence") or "unavailable"
                        ),
                        "functional_failure": e["functional_failure"],
                        **{f"value_{n}": v for n, v in e["values"].items()},
                        **{f"margin_{n}": v for n, v in e["margins"].items()},
                        **{f"constraint_{n}": v for n, v in e["constraints"].items()},
                    })
                if k != 3:
                    pairs.extend(compare(phase, block, index.get((repeat, 3)), row, k))

    # Reproduce the original aggregation separately for each phase, without selecting K.
    original_evaluation = {
        "calibration_declared_persistence": evaluate(
            calibration, dict(LIMITS), plan["persistence"]["mode"]
        ) if calibration else [],
        "independent_validation": [],
    }
    for k in plan["k_values"]:
        group = [
            r for r in validation
            if int(r["k_containers"]) == k and confirmed_image(r)
        ]
        if group:
            verified = all(
                evaluate_run(r)["constraints"]["persistence"] == "pass" for r in group
            )
            original_evaluation["independent_validation"].extend(
                evaluate(group, dict(LIMITS),
                         plan["persistence"]["mode"] if verified else "unverified")
            )

    for entry in original_evaluation["calibration_declared_persistence"]:
        for summary in table:
            if summary["phase"] == "calibration" and summary["k_containers"] == entry["k_containers"]:
                summary["original_calibration_declared_persistence"] = plan["persistence"]["mode"]
                summary["original_calibration_feasible"] = entry["feasible"]

    return {
        "campaign_id": plan["campaign_id"],
        "plan_sha256": plan["plan_sha256"],
        "selected_k_original": calibration_info["selected_k"],
        "recalibration_performed": False,
        "limits": dict(LIMITS),
        "definitions": {
            "margin": "limit minus observed value; positive means within the limit",
            "comparison_minus_reference": "comparison K minus reference K=3",
            "reference_reduction_fraction": (
                "(comparison K - reference K=3) / comparison K; positive means K=3 is lower"
            ),
            "worst": "maximum of available observations; missing observations remain inconclusive",
            "historical_persistence": (
                "historical calibration did not record effective SQLite pragmas"
            ),
            "persistence_durability": PERSISTENCE_LIMITATION,
            "image": (
                "paired comparisons use images observed in all containers of each deployment "
                "and verified against the campaign manifest"
            ),
        },
        "summary": table,
        "original_evaluation": original_evaluation,
        "deployments": details,
        "paired_comparisons": pairs,
        "blocks": blocks,
        "collection_complete": (
            len(retained) == len(plan["schedule"])
            and not any(image_mismatch(a) for a in retained.values())
        ),
        "attempts": [
            {
                "run_id": a["run_id"], "deployment_id": a["deployment_id"],
                "status": a.get("status"), "failure_class": a.get("failure_class"),
                "system_failure": a.get("system_failure"),
                "expected_image_id": a.get("expected_image_id"),
                "observed_image_ids": a.get("observed_image_ids"),
                "image_verification_status": a.get("image_verification_status"),
                "recovery": a.get("recovery"),
            }
            for a in attempts
        ],
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--campaign", type=Path, required=True)
    p.add_argument("--out-dir", type=Path, required=True)
    args = p.parse_args(argv)
    out = args.out_dir.expanduser().resolve()
    published = (ROOT / "evidence/experiments").resolve()
    try:
        if out == published or published in out.parents:
            raise ValueError("refusing to write into published evidence")
        if out.exists() and any(out.iterdir()):
            raise ValueError(f"refusing to overwrite analysis directory: {out}")
        result = analyze(args.campaign.expanduser().resolve())
        out.mkdir(parents=True, exist_ok=True)
        save_json(out / "provisioning_validation.json", result)
        for name, key in (
            ("summary.csv", "summary"),
            ("deployments.csv", "deployments"),
            ("paired_comparisons.csv", "paired_comparisons"),
        ):
            rows = result[key]
            fields = list(dict.fromkeys(k for row in rows for k in row))
            write_csv(out / name, rows, fields)
    except (ValueError, OSError, KeyError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    print(f"Wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
