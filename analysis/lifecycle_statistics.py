"""Offline paired analysis of lifecycle_decomp: one block per independent deployment."""

from __future__ import annotations

import argparse
import csv
import json
import math
import platform
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and not __package__:
    sys.path[:1] = [str(ROOT)]

from analysis import statistics as stats  # noqa: E402
from benchmarks.load.common import git_snapshot, sha256_file  # noqa: E402

Row = dict[str, Any]
PROFILES = (
    "br_anatel_privativa", "cbrs_winnforum", "lab_custom_3p8", "synth_narrow_5mhz",
    "synth_protections_all_off", "synth_protections_all_on", "synth_short_timers",
    "synth_wide_20mhz",
)
OPS = ("registration", "spectrumInquiry", "grant", "heartbeat", "relinquishment", "deregistration")
REPS, WARMUP, MEASURED = 5, 3, 30
CYCLES = range(1, WARMUP + MEASURED + 1)
CYCLE_IDS = {str(i) for i in CYCLES}
ALPHA = 0.05
RAW = "lifecycle_decomp_raw.csv"
MANIFEST = "lifecycle_decomp_manifest.json"
GATE = "thermal_gate_lifecycle_decomp.json"
FIELDS = ("run_id", "profile_id", "cycle", "warmup", "operation", "client_ms",
          "success", "exit_code", "http_status", "response_code", "error")
TABLES = ("deployment_medians", "operation_statistics", "profile_statistics", "cycle_audit")


def chi2_sf_5(q: float) -> float:
    """Upper regularized gamma Γ(5/2,x)/Γ(5/2), x=q/2, by two half-integer recurrences."""
    if not math.isfinite(q) or q < 0:
        raise ValueError("invalid Friedman statistic")
    x = q / 2
    return math.erfc(math.sqrt(x)) + 2 * math.sqrt(x / math.pi) * math.exp(-x) * (1 + 2 * x / 3)


def midranks(values: list[float]) -> tuple[list[float], int]:
    """Ascending, one-based ranks; exact ties on the deployment medians."""
    if len(values) != len(OPS) or any(not math.isfinite(v) or v < 0 for v in values):
        raise ValueError("expected six finite nonnegative deployment medians")
    counts = Counter(values)
    start = 1
    ranks = {}
    for value, size in sorted(counts.items()):
        ranks[value] = start + (size - 1) / 2
        start += size
    return [ranks[v] for v in values], sum(t**3 - t for t in counts.values())


def friedman(matrix: list[list[float]], *, infer: bool = True) -> Row:
    """Use the same tie-corrected Q for inference and descriptive agreement."""
    n, k = len(matrix), len(OPS)
    ranked = [midranks(block) for block in matrix]
    sums = [sum(ranks[j] for ranks, _ in ranked) for j in range(k)]
    ties = sum(penalty for _, penalty in ranked)
    result: Row = {
        "n_blocks": n, "n_operations": k, "df": k - 1,
        "blocks_with_ties": sum(penalty > 0 for _, penalty in ranked),
        "rank_sums": dict(zip(OPS, sums)) if n else None,
        "mean_ranks": dict(zip(OPS, (s / n for s in sums))) if n else None,
        "q0": None, "tie_correction": None, "q": None, "kendall_w": None,
    }
    if infer:
        result.update(method="Friedman, tie-corrected, chi-square approximation (df=5)",
                      alpha=ALPHA, p_value=None, reject_null=None)
    if n < 2:
        return {**result, "status": "insufficient_blocks"}
    # Centered form of 12*sum(Rj²)/(n*k*(k+1)) - 3*n*(k+1), avoiding cancellation.
    q0 = 12 * sum((s - n * (k + 1) / 2)**2 for s in sums) / (n * k * (k + 1))
    denominator = n * (k**3 - k)
    correction = (denominator - ties) / denominator
    result.update(q0=q0, tie_correction=correction)
    if not correction:
        return {**result, "status": "all_tied"}
    q = q0 / correction
    w = q / (n * (k - 1))
    # Half-ranks and squared sums are exact for this design. Allow only roundoff
    # from the final divisions (eight binary64 ulps at 1), never a material excess.
    tolerance = 8 * math.ulp(1.0)
    if not -tolerance <= w <= 1 + tolerance:
        raise ValueError(f"Kendall W outside [0,1]: {w}")
    result.update(q=q, kendall_w=min(1.0, max(0.0, w)), status="valid")
    if infer:
        p = chi2_sf_5(q)
        result.update(p_value=p, reject_null=p < ALPHA)
    return result


def quartile(values: list[float], multiple: int) -> float | None:
    """Type 7 at p=multiple/4 on sorted observations."""
    if len(values) < 2:
        return None
    i, rem = divmod((len(values) - 1) * multiple, 4)
    return values[i] + rem / 4 * (values[i + 1] - values[i]) if rem else values[i]


def describe(blocks: list[Row], ranks: Row) -> list[Row]:
    """Deployment-level distributions, with inclusive (type 7) quartiles as in the first-ready measurement analysis."""
    result = []
    for op in OPS:
        values = sorted(b[op] for b in blocks)
        result.append({
            "operation": op, "deployments": len(values), "median_ms": stats.median(values),
            "q1_ms": quartile(values, 1), "q3_ms": quartile(values, 3), "iqr_ms": stats.iqr(values),
            "min_ms": min(values, default=None), "max_ms": max(values, default=None),
            "rank_sum": ranks["rank_sums"][op] if values else None,
            "mean_rank": ranks["mean_ranks"][op] if values else None,
        })
    return result


def inventory(root: Path) -> dict[str, str]:
    """Enumerate planned slots only; reject extra profiles, repetitions and flat layouts."""
    if not root.is_dir():
        raise ValueError(f"missing lifecycle input directory: {root}")
    slots = {f"{p}/rep{i}" for p in PROFILES for i in range(1, REPS + 1)}
    for profile in root.iterdir():
        if not profile.is_dir():
            if profile.name in (RAW, MANIFEST, GATE):
                raise ValueError(f"expected profile/repN layout: {profile}")
            continue
        if profile.name not in PROFILES or profile.is_symlink():
            raise ValueError(f"unexpected profile: {profile}")
        for rep in profile.iterdir():
            if rep.is_dir() and (str(rep.relative_to(root)) not in slots or rep.is_symlink()):
                raise ValueError(f"unexpected repetition: {rep}")
            if rep.name in (RAW, MANIFEST, GATE):
                raise ValueError(f"missing repN directory: {rep}")
    hashes = {}
    for slot in sorted(slots):
        for name in (RAW, MANIFEST, GATE):
            path = root / slot / name
            if path.is_symlink() or (path.exists() and not path.is_file()):
                raise ValueError(f"invalid evidence file: {path}")
            if path.is_file():
                hashes[f"{slot}/{name}"] = sha256_file(path)
    if not hashes:
        raise ValueError(f"no lifecycle evidence in {root}")
    return hashes


def read_object(path: Path) -> Row:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected a JSON object")
    return data


def provenance(path: Path, profile: str, repetition: int) -> tuple[Row, Row]:
    """Separate per-deployment identity from features that must match across deployments."""
    m = read_object(path)
    for field, expected in (
        ("experiment", "lifecycle_decomp"), ("profiles", [profile]), ("operations", list(OPS)),
        ("n", MEASURED), ("warmup", WARMUP),
    ):
        if type(m.get(field)) is not type(expected) or m[field] != expected:
            raise ValueError(f"{path}: incompatible {field}, expected {expected}")
    for field in ("image", "git", "script_hashes", "packages"):
        if not isinstance(m.get(field), dict):
            raise ValueError(f"{path}: invalid {field}")
    if (type(m.get("seed")) is not int or type(m.get("failures")) is not int
            or not 0 <= m["failures"] <= MEASURED + WARMUP
            or type(m["git"].get("dirty")) is not bool):
        raise ValueError(f"{path}: invalid deployment provenance or failure count")
    try:
        datetime.strptime(m.get("timestamp_utc"), "%Y-%m-%dT%H:%M:%SZ")
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{path}: invalid timestamp_utc") from exc
    # stage_lifecycle increments i once per profile/repN, passing SEED+i.
    position = PROFILES.index(profile) * REPS + repetition
    common = {
        "base_seed": m["seed"] - position,
        "image_digest": m["image"].get("digest"), "image_tag": m["image"].get("tag"),
        "commit": m["git"].get("commit"), "dirty": m["git"]["dirty"],
        "collector_sha256": m["script_hashes"].get("lifecycle_decomp_bench.py"),
        "httpx": m["packages"].get("httpx"),
        **{key: m.get(key) for key in ("node", "platform", "python_version", "certs_fingerprint")},
    }
    for key, value in common.items():
        if key not in ("base_seed", "dirty") and not (isinstance(value, str) and value.strip()):
            raise ValueError(f"{path}: missing {key}")
    for key, pattern in (
        ("collector_sha256", r"[a-f0-9]{64}"), ("certs_fingerprint", r"[a-f0-9]{64}"),
        ("commit", r"[a-f0-9]{40}"), ("image_digest", r"(?:\S+@)?sha256:[a-f0-9]{64}"),
    ):
        if not re.fullmatch(pattern, common[key]):
            raise ValueError(f"{path}: invalid {key}")
    return {key: m[key] for key in ("timestamp_utc", "seed", "failures")}, common


def read_cycles(path: Path, profile: str, seen_ids: dict[str, Path]) -> dict[int, list[Row]]:
    cycles = defaultdict(list)
    with path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh, strict=True)
        header = reader.fieldnames or []
        if len(header) != len(set(header)) or not set(FIELDS).issubset(header):
            raise ValueError(f"{path}: invalid lifecycle CSV header")
        for row in reader:
            where = f"{path}:{reader.line_num}"
            if None in row or None in row.values() or row["profile_id"] != profile:
                raise ValueError(f"{where}: malformed record or incompatible profile_id")
            if row["cycle"] not in CYCLE_IDS:
                raise ValueError(f"{where}: unexpected cycle {row['cycle']}")
            cycle = int(row["cycle"])
            # Row IDs can detect copied records across deployments, never define blocks.
            rid = row["run_id"]
            if rid and rid in seen_ids:
                raise ValueError(f"{where}: duplicate run_id {rid} (also in {seen_ids[rid]})")
            seen_ids[rid] = path
            cycles[cycle].append(row)
    return cycles


def audit_cycle(cycle: int, rows: list[Row]) -> tuple[Row, dict[str, Decimal]]:
    warm = cycle <= WARMUP
    counts = Counter(r["operation"] for r in rows)
    missing = [op for op in OPS if op not in counts]
    problems = []
    failures = []
    values = {}
    if any(n > 1 for n in counts.values()):
        problems.append("duplicate_operation")
    if "cycle" in counts and len(rows) != 1:
        problems.append("exception_mixed_with_operations")
    for r in rows:
        op = r["operation"]
        if r["warmup"] != str(int(warm)):
            problems.append("inconsistent_warmup")
        if not r["run_id"].strip():
            problems.append("missing_run_id")
        if op == "cycle":
            # _run_cycle raises before emitting any operations. These fields are empty by design.
            if r["exit_code"] != "1" or any(r[f] for f in (
                "success", "http_status", "response_code", "client_ms",
            )):
                problems.append("invalid_cycle_exception")
            else:
                failures.append("cycle_exception")
            continue
        if op not in OPS:
            problems.append(f"unknown_operation:{op}")
            continue
        try:
            latency = Decimal(r["client_ms"])
            if not latency.is_finite() or latency < 0 or not math.isfinite(float(latency)):
                raise ValueError
            values[op] = latency
        except (InvalidOperation, ValueError):
            problems.append(f"invalid_client_ms:{op}")
        try:
            http, rc = int(r["http_status"]), int(r["response_code"])
            if (not 100 <= http <= 599 or rc < -1 or r["exit_code"] not in ("0", "1")
                    or r["success"] not in ("0", "1")):
                raise ValueError
        except ValueError:
            problems.append(f"invalid_status:{op}")
            continue
        ok = http == 200 and rc == 0
        if (r["success"] == "1") != ok or (ok and (r["exit_code"] != "0" or r["error"])):
            problems.append(f"inconsistent_status:{op}")
        elif not ok:
            failures.append(op)
    if not rows:
        status = "missing"
    elif problems:
        status = "structural_error"
    elif failures:
        status = "functional_failure"
    elif missing:
        status = "incomplete"
    else:
        status = "warmup" if warm else "valid"
    audit = {
        "cycle": cycle, "warmup": warm, "status": status, "records": len(rows),
        "complete": counts == Counter(OPS), "used": status == "valid",
        "missing_operations": missing, "problems": problems, "failures": failures,
        "run_ids": [r["run_id"] for r in rows],
        "exception_or_invalid_rows": rows if problems or failures or missing else [],
    }
    return audit, values


def deployment(folder: Path, profile: str, rep: int, seen_ids: dict[str, Path],
               hashes: dict[str, str]) -> tuple[Row, list[Row], Row]:
    slot = f"{profile}/rep{rep}"
    identity = {"profile_id": profile, "repetition": rep, "deployment_id": slot,
                "manifest_sha256": hashes.get(f"{slot}/{MANIFEST}")}
    issues = [f"missing:{name}" for name in (RAW, MANIFEST, GATE) if f"{slot}/{name}" not in hashes]
    metadata, common = {}, {}
    if identity["manifest_sha256"]:
        metadata, common = provenance(folder / MANIFEST, profile, rep)
    if (folder / GATE).is_file():
        gate = read_object(folder / GATE)
        if (gate.get("label") != "lifecycle_decomp" or gate.get("passed") is not True
                or gate.get("timed_out") is not False):
            issues.append("thermal_gate_unverified")
    cycles = read_cycles(folder / RAW, profile, seen_ids) if (folder / RAW).is_file() else {}
    audits, valid = [], []
    for cycle in CYCLES:
        audit, values = audit_cycle(cycle, cycles.get(cycle, []))
        audits.append({**identity, **audit})
        if audit["used"]:
            valid.append(values)
    measured = audits[WARMUP:]
    if any(a["status"] != "warmup" for a in audits[:WARMUP]):
        issues.append("warmup_incomplete")
    if len(valid) != MEASURED:
        issues.append("measured_incomplete")
    exceptions = sum("cycle_exception" in a["failures"] for a in audits)
    if metadata and (folder / RAW).is_file() and metadata["failures"] != exceptions:
        issues.append("manifest_failure_count_mismatch")
    # Decimal input avoids splitting an exact tie when averaging the two middle
    # four-decimal measurements. Convert to float only after taking the median.
    medians = {op: stats.median([v[op] for v in valid]) for op in OPS}
    result = {
        **identity, "seed": metadata.get("seed"), "timestamp_utc": metadata.get("timestamp_utc"),
        "manifest_failures": metadata.get("failures"), "issues": issues, "eligible": not issues,
        "raw_records": sum(a["records"] for a in audits),
        "warmup_observed": sum(a["records"] > 0 for a in audits[:WARMUP]),
        "planned": MEASURED, "observed": sum(a["records"] > 0 for a in measured),
        "complete": sum(a["complete"] for a in measured),
        "invalid": sum(a["status"] not in ("valid", "missing") for a in measured),
        "missing": sum(a["status"] == "missing" for a in measured),
        "used": len(valid), "failed_cycles": sum(bool(a["failures"]) for a in measured),
        "structural_errors": sum(a["status"] == "structural_error" for a in audits),
        **medians,
    }
    return result, audits, common


def matrix(blocks: list[Row]) -> list[list[float]]:
    return [[b[op] for op in OPS] for b in blocks]


def profile_statistics(deployments: list[Row]) -> list[Row]:
    result = []
    for profile in PROFILES:
        slots = [d for d in deployments if d["profile_id"] == profile]
        blocks = [d for d in slots if d["eligible"]]
        agreement = friedman(matrix(blocks), infer=False)
        operations = describe(blocks, agreement)
        order = defaultdict(list)
        for entry in operations:
            if entry["mean_rank"] is not None:
                order[entry["mean_rank"]].append(entry["operation"])
        for entry in operations:
            result.append({
                "profile_id": profile, "planned_deployments": REPS,
                "observed_deployments": sum(d["raw_records"] > 0 for d in slots),
                "valid_cycles": sum(d["used"] for d in slots),
                "eligible_cycles": sum(d["used"] for d in blocks), **entry,
                "ascending_rank_groups": [order[r] for r in sorted(order)],
                "kendall_w": agreement["kendall_w"], "agreement_status": agreement["status"],
                "q": agreement["q"], "tie_correction": agreement["tie_correction"],
                "n_operations": len(OPS),
            })
    return result


def analyze(root: Path) -> Row:
    hashes = inventory(root)
    deployments, audits = [], []
    common = {}
    seen_ids: dict[str, Path] = {}
    for profile in PROFILES:
        for rep in range(1, REPS + 1):
            folder = root / profile / f"rep{rep}"
            block, cycles, source = deployment(folder, profile, rep, seen_ids, hashes)
            if source:
                if not common:
                    common = source
                for key, value in source.items():
                    if value != common[key]:
                        raise ValueError(f"{folder}: incompatible {key} across deployments")
            deployments.append(block)
            audits.extend(cycles)
    blocks = [d for d in deployments if d["eligible"]]
    complete = len(blocks) == len(deployments)
    test = friedman(matrix(blocks))
    if inventory(root) != hashes:
        raise ValueError("lifecycle inputs changed during offline analysis")
    return {
        "analysis_commit": git_snapshot(ROOT).get("commit"),
        "statistical_dependencies": {"math, decimal, statistics (stdlib)": platform.python_version()},
        "input_sha256": hashes, "collection_provenance": common,
        "design": {
            "experiment": "lifecycle_decomp", "metric": "client_ms", "unit": "ms",
            "profiles": PROFILES, "deployments_per_profile": REPS,
            "planned_blocks": len(deployments), "warmup": WARMUP, "measured": MEASURED,
            "operations": OPS, "experimental_unit": stats.EXPERIMENT_UNITS["lifecycle_decomp"]["independent_unit"],
            "hierarchy": "Operations paired within cycles, cycles within deployments, deployments within profiles.",
            "identity": "profile_id/repN and manifest SHA-256; cycle local to deployment; run_id per record.",
        },
        "criteria": {
            "cycle": "Exactly one of each operation; finite nonnegative client_ms, success=1, exit_code=0, "
                     "HTTP 200, SAS response_code=0. Exclude entire invalid cycle, no imputation or trimming.",
            "medians": "Same valid measured cycles for all six medians. Partial medians for audit only.",
            "block": "Matching manifest and exception count, passed thermal gate, 3 valid warmups "
                     "excluded, 30 valid measured cycles. Historical summaries are not inputs.",
            "primary": "All 40 planned blocks required. Otherwise report complete blocks separately.",
            "descriptive": "Eligible deployment medians only, type 7 quartiles for n>=2; not pooled cycles.",
            "ranking": "Ascending within deployment, midranks for ties; C=1-sum(t^3-t)/(n*(k^3-k)); Q=Q0/C.",
            "null": "No systematic differences in within-deployment operation latency ranks.",
            "alternative": "At least one operation has systematically different ranks.",
            "p_value": "Chi-square survival, df=5, half-integer upper gamma via erfc. Require n>=2 and C>0.",
            "kendall_w": "Q/(n*(k-1)), same blocks and tie correction; agreement in operation ordering. "
                         "Status applies to Q and W. Boundary tolerance: 8 ulps at 1.",
        },
        "counts": {
            "eligible_blocks": len(blocks), "observed_blocks": sum(d["raw_records"] > 0 for d in deployments),
            "raw_records": sum(a["records"] for a in audits),
            "measured_cycles": dict(Counter(a["status"] for a in audits if not a["warmup"])),
            "warmup_cycles": dict(Counter(a["status"] for a in audits if a["warmup"])),
            "cycles_in_eligible_blocks": sum(d["used"] for d in blocks),
        },
        "primary": test if complete else {"status": "incomplete", "n_blocks": len(blocks),
                                          "q": None, "p_value": None, "kendall_w": None},
        "partial_complete_cases": None if complete else test,
        "deployment_medians": deployments, "cycle_audit": audits,
        "operation_statistics": describe(blocks, test),
        "profile_statistics": profile_statistics(deployments),
        "assumptions_and_limitations": [
            "Independent deployments and exchangeable operation ranks under the null are assumed. "
            "Fixed protocol order, accumulated state and operational dependence can affect latency.",
            "Only five deployments planned per profile. Profile summaries and W are descriptive, no profile tests.",
            "Global significance does not imply all pairwise differences or causation. No post-hoc tests.",
            "W is rank agreement, not a latency reduction, explained variance or causal effect.",
            "Complete cases may change profile weights and be selected by failures. The chi-square "
            "approximation can be unreliable with few blocks or extensive ties.",
            "The collector creates a container and fresh database per deployment. Manifests do not prove "
            "isolation or bind raw rows to container IDs. A dirty collection commit alone cannot reproduce code.",
        ],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        root = args.input_dir.expanduser().resolve()
        target = args.out_dir.expanduser()
        out = target.resolve()
        if (target.is_symlink() or out.exists() or out.is_relative_to(root)
                or out.is_relative_to((ROOT / "evidence/experiments").resolve())):
            raise ValueError("choose a new output directory outside input and published evidence")
        report = analyze(root)
        payload = json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False)
        out.mkdir(parents=True, exist_ok=False)
        for name in TABLES:
            rows = report[name]
            with (out / f"{name}.csv").open("x", encoding="utf-8", newline="") as fh:
                writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
                writer.writeheader()
                for row in rows:
                    writer.writerow({k: json.dumps(v) if isinstance(v, list) else v for k, v in row.items()})
        with (out / "lifecycle_statistics.json").open("x", encoding="utf-8") as fh:
            fh.write(payload + "\n")
    except (ValueError, OSError, csv.Error) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    print(f"Wrote {out}; primary: {report['primary']['status']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
