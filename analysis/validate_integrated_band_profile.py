#!/usr/bin/env python3
"""Validate integrity of an integrated BandProfile benchmark attempt.

Integrity validation is separate from the experimental outcome: a complete,
unaltered record of an unsuccessful experiment can still have valid integrity.
"""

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
for p in (ROOT, ROOT / "benchmarks" / "load"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from benchmarks.load.common import sha256_file  # noqa: E402
from benchmarks.load.integrated_band_profile_evidence import read_jsonl  # noqa: E402
from benchmarks.load.integrated_band_profile_plan import PHASES, canonical_hash, schedule_key  # noqa: E402


def validate(path: Path) -> dict[str, Any]:
    path = path.resolve()
    if (path / "latest_attempt.json").is_file():
        latest = json.loads((path / "latest_attempt.json").read_text(encoding="utf-8"))
        path = path / latest["attempt"]
    errors: list[str] = []
    outcomes: list[dict[str, Any]] = []

    def require(ok: bool, message: str) -> None:
        if not ok:
            errors.append(message)

    try:
        manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
        plan = json.loads((path / "plan.json").read_text(encoding="utf-8"))
        require(canonical_hash(plan) == manifest.get("plan_sha256"), "plan hash mismatch")
        scheduled = {schedule_key(item) for item in plan["schedule"]}
        seen: set[str] = set()
        for summary in manifest.get("runs", []):
            key = schedule_key(summary)
            require(key not in seen, f"duplicate scheduled run: {key}")
            seen.add(key)
            outcomes.append({
                "run_id": summary.get("run_id"),
                "condition": summary.get("condition"),
                "repeat": summary.get("repeat"),
                "status": summary.get("status"),
            })
            directory = summary.get("directory")
            if not directory:
                require(summary.get("status") == "preparation_failed",
                        f"{key}: missing run directory")
                continue
            run_dir = Path(directory)
            if not run_dir.is_dir():
                # Permit moving a self-contained attempt directory.
                run_dir = path / "runs" / run_dir.name
            if not run_dir.is_dir():
                errors.append(f"{key}: run directory not found")
                continue
            sums = json.loads((run_dir / "checksums.json").read_text(encoding="utf-8"))
            for name, digest in sums.items():
                file = run_dir / name
                require(file.is_file() and sha256_file(file) == digest,
                        f"{key}: checksum mismatch: {name}")
            run = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
            require(run.get("run_id") == summary.get("run_id"), f"{key}: run id mismatch")
            require(run.get("status") == summary.get("status"), f"{key}: status mismatch")
            instances = {i["instance_id"]: i for i in run.get("instances", [])}
            for stream in ("requests", "events", "telemetry", "checks", "failures"):
                require(f"{stream}.jsonl" in sums, f"{key}: missing checksum for {stream}")
                for row in read_jsonl(run_dir / f"{stream}.jsonl"):
                    require(row.get("run_id") == run["run_id"], f"{key}: foreign {stream} row")
                    iid = row.get("instance_id")
                    if iid is not None:
                        inst = instances.get(iid)
                        require(
                            inst is not None
                            and inst["agent"] == row.get("agent")
                            and inst["profile_id"] == row.get("profile_id"),
                            f"{key}: invalid instance association in {stream}",
                        )
                    if stream == "requests" and row.get("sent"):
                        start, end = row.get("start_monotonic_s"), row.get("end_monotonic_s")
                        require(
                            start is not None and end is not None and end >= start,
                            f"{key}: invalid request timing",
                        )
                        expected_kind = "individual" if row.get("item_count") == 1 else "batch"
                        require(row.get("latency_kind") == expected_kind,
                                f"{key}: invalid latency classification")
            phases = [p["phase"] for p in run.get("phases", [])]
            if run.get("status") in ("completed", "completed_with_violations",
                                     "completed_with_failures", "inconclusive"):
                require(phases == list(PHASES), f"{key}: incomplete or reordered phases")
            else:
                require(phases == list(PHASES[:len(phases)]),
                        f"{key}: invalid phase sequence")
            if "plan_sha256" in run:
                require(run["plan_sha256"] == manifest.get("plan_sha256"),
                        f"{key}: run plan mismatch")
            if "availability.jsonl" in sums or run.get("plan_sha256"):
                require("availability.jsonl" in sums,
                        f"{key}: missing checksum for availability")
                availability_path = run_dir / "availability.jsonl"
                if availability_path.is_file():
                    for row in read_jsonl(availability_path):
                        inst = instances.get(row.get("instance_id"))
                        require(
                            row.get("run_id") == run["run_id"]
                            and inst is not None
                            and inst["agent"] == row.get("agent"),
                            f"{key}: invalid availability association",
                        )
                        if "sas_request_sent" in row:
                            sent = row["sas_request_sent"]
                            available = row.get("sas_available")
                            if sent is False:
                                valid = (
                                    available is None
                                    and row.get("sas_http_status") is None
                                    and row.get("sas_response_code") is None
                                    and bool(row.get("sas_error"))
                                    and row.get("sas_observation") in (
                                        "no_registered_population_device", "not_observed"
                                    )
                                )
                            else:
                                valid = (
                                    sent is True
                                    and isinstance(available, bool)
                                    and row.get("sas_observation") == (
                                        "available" if available else "unavailable"
                                    )
                                )
                            require(valid, f"{key}: inconsistent SAS availability observation")
            require("run.json" in sums, f"{key}: missing checksum for run.json")
        require(seen == scheduled, "not all scheduled runs are recorded")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        errors.append(f"{type(exc).__name__}: {exc}")

    statuses = [o.get("status") for o in outcomes]
    if any(s in ("system_failed", "system_timeout", "completed_with_violations",
                 "completed_with_failures") for s in statuses):
        functional = "violations_observed"
    elif not statuses or any(s not in ("completed", "inconclusive") for s in statuses):
        functional = "incomplete"
    elif any(s == "inconclusive" for s in statuses):
        functional = "inconclusive"
    else:
        functional = "success"
    return {
        "attempt": str(path),
        "integrity": "fail" if errors else "pass",
        "functional_outcome": functional,
        "errors": errors,
        "outcomes": outcomes,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path, help="Benchmark output directory or attempt directory")
    args = parser.parse_args(argv)
    report = validate(args.path)
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report["integrity"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
