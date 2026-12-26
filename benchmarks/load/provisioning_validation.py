"""Independent validation of fixed provisioning configurations.

Reuses container_concurrency_bench._run_scenario for every deployment.
The original calibration and its selected K remain unchanged.
"""

from __future__ import annotations

import argparse
import csv
import fcntl
import hashlib
import json
import math
import os
import platform
import random
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

LOAD_DIR = Path(__file__).resolve().parent
ROOT = LOAD_DIR.parents[1]
for p in (LOAD_DIR, ROOT):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import container_concurrency_bench as ccb  # noqa: E402
from common import (  # noqa: E402
    BATCH_MAX, build_mtls_context, capture_manifest, git_snapshot, image_digest,
    new_run_id, sha256_file, utc_now_iso, wait_thermal_gate,
)
from analysis.provisioning_selection import CONSTRAINTS, DURABLE_PERSISTENCE  # noqa: E402

CAMPAIGN = "provisioning_validation"
HISTORICAL_COMMIT = "4550ad9840e661af85b046f7c9775cf2dd87253e"
CALIBRATION = ROOT / "evidence/experiments/provisioning/calibration/container_concurrency_runs.csv"
SELECTION = ROOT / "evidence/experiments/analysis/selection_illustrative_limits.json"
PROPOSED_SEED = 104242
# 104242 overlaps with historical colocated client seeds; choose before any run.
DEFAULT_SEED = 204242
K_VALUES = (1, 3, 5)
LIMITS = {
    "startup_sec": 60.0,
    "provisioning_sec": 1.5,
    "grant_batch_p95_ms": 1000.0,
    "memory_mb": 2048.0,
}
PERSISTENCE = "sqlite_file_full"
RETRYABLE = frozenset({"preparation", "harness", "interrupted"})
EXTRA_FIELDS = [
    "campaign_id", "phase", "block_id", "base_seed", "deployment_id",
    "devices_per_instance", "population_sha256", "devices_unaccounted",
    "status", "failure_class", "persistence", "persistence_verified",
    "image_id", "commit", "memory_sampling_limitation",
]
MEMORY_LIMITATION = (
    "sampled docker stats container memory at 0.5 s; incomplete sweeps discarded; "
    "not an absolute peak"
)


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def save_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({
                k: "" if row.get(k) is None else (
                    json.dumps(row[k], ensure_ascii=False)
                    if isinstance(row.get(k), (list, dict)) else row[k]
                )
                for k in fields
            })
    os.replace(tmp, path)


def digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


def number(value: Any) -> float | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def historical_seeds(root: Path = ROOT / "evidence/experiments") -> set[int]:
    """Collect recorded seeds from the published historical collection."""
    found: set[int] = set()

    def add(value: Any) -> None:
        if isinstance(value, bool):
            return
        try:
            found.add(int(value))
        except (TypeError, ValueError):
            pass

    def walk(value: Any, seed_context: bool = False) -> None:
        if isinstance(value, dict):
            for key, child in value.items():
                walk(child, "seed" in key.lower())
        elif isinstance(value, list):
            for child in value:
                walk(child, seed_context)
        elif seed_context:
            add(value)

    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        if path.suffix == ".json":
            try:
                walk(read_json(path))
            except (OSError, ValueError) as exc:
                raise ValueError(f"cannot read historical metadata {path}: {exc}") from exc
        elif path.suffix == ".csv":
            with path.open(newline="", encoding="utf-8") as fh:
                reader = csv.DictReader(fh)
                columns = [c for c in (reader.fieldnames or []) if "seed" in c.lower()]
                if columns:
                    for row in reader:
                        for column in columns:
                            add(row.get(column))
    return found


def population(seed: int, k: int, total: int = 1500) -> list[dict[str, Any]]:
    devices = []
    offset = 0
    for worker, count in enumerate(ccb._partition_devices(total, k)):
        _, user, fixtures = ccb._device_identity(seed, worker, count, offset)
        for fcc, serial in fixtures:
            devices.append(ccb._reg_item(fcc, user, serial))
        offset += count
    return devices


def build_plan(seed: int = DEFAULT_SEED) -> dict[str, Any]:
    if seed < 0:
        raise ValueError("seed must be non-negative")
    selection = read_json(SELECTION)
    if selection.get("limits") != LIMITS or selection.get("persistence") != PERSISTENCE:
        raise ValueError("historical calibration limits differ from the frozen limits")
    if (selection.get("selected") or {}).get("k_containers") != 3:
        raise ValueError("historical calibration does not record K=3 as selected")

    previous = historical_seeds()
    schedule = []
    populations = {}
    for repeat in range(1, 21):
        device_seed = seed + 1000 * repeat
        order = list(K_VALUES)
        random.Random(seed + repeat * 17).shuffle(order)
        hashes = {k: digest(population(device_seed, k)) for k in K_VALUES}
        if len(set(hashes.values())) != 1:
            raise ValueError(f"logical populations differ within block {repeat}")
        populations[str(repeat)] = hashes[1]
        for index, k in enumerate(order, start=1):
            schedule.append({
                "deployment_id": f"b{repeat:02d}_k{k}",
                "block_id": f"b{repeat:02d}",
                "repeat": repeat,
                "k_order_in_block": index,
                "k_containers": k,
                "device_seed": device_seed,
                "total_devices": 1500,
                "devices_per_instance": ccb._partition_devices(1500, k),
                "population_sha256": hashes[k],
            })
    derived = [seed + 1000 * r for r in range(1, 21)]
    overlap = sorted(({seed} | set(derived)) & previous)
    if overlap:
        raise ValueError(f"seeds overlap historical campaigns: {overlap}")
    if len(set(derived)) != len(derived):
        raise ValueError("derived seeds are not unique")

    calibration_manifest = CALIBRATION.with_name("container_concurrency_manifest.json")
    historical = read_json(calibration_manifest)
    scripts = [
        Path(__file__).resolve(),
        LOAD_DIR / "container_concurrency_bench.py",
        LOAD_DIR / "common.py",
        ROOT / "analysis/provisioning_selection.py",
        ROOT / "analysis/provisioning_validation.py",
    ]
    return {
        "campaign_id": CAMPAIGN,
        "phase": "independent_validation",
        "scenario": "A",
        "total_devices": 1500,
        "population_mode": "fixed_total",
        "k_values": list(K_VALUES),
        "repeats": 20,
        "planned_deployments": 60,
        "base_seed": seed,
        "proposed_seed": PROPOSED_SEED,
        "seed_note": (
            "104242 derived seeds overlap historical colocated experiments; "
            "204242 is the default independent seed"
            if seed == DEFAULT_SEED else "explicitly configured base seed"
        ),
        "seed_derivation": {
            "devices": "base_seed + 1000 * repeat",
            "order": "random.Random(base_seed + 17 * repeat).shuffle([1, 3, 5])",
            "historical_overlap": [],
        },
        "population_definition": (
            "global logical device identities and identical registration attributes "
            "across K; contiguous partition across instances; each instance uses its "
            "own CBRS spectrum slice, as in the original calibration"
        ),
        "population_sha256_by_block": populations,
        "load": {
            "grant_batch_max": BATCH_MAX,
            "max_inflight_requests_per_agent": 1,
            "base_port": 19200,
            "ready_timeout_sec": 90.0,
            "cooldown_sec": 5.0,
            "stats_interval_sec": ccb.DEFAULT_STATS_INTERVAL_SEC,
        },
        "thermal_gate": {
            "max_temp_c": 65.0, "max_load1": 1.0, "max_cpu_pct": 10.0,
            "timeout_sec": 600.0,
        },
        "limits": dict(LIMITS),
        "persistence": {
            "mode": PERSISTENCE, "storage": "file",
            "journal_mode": "delete", "synchronous": 2,
        },
        "calibration": {
            "collection_commit": HISTORICAL_COMMIT,
            "execution_commit": (historical.get("git") or {}).get("commit"),
            "runs": str(CALIBRATION.relative_to(ROOT)),
            "runs_sha256": sha256_file(CALIBRATION),
            "manifest_sha256": sha256_file(calibration_manifest),
            "selection": str(SELECTION.relative_to(ROOT)),
            "selection_sha256": sha256_file(SELECTION),
            "selected_k": 3,
        },
        "comparison_configurations": {"1": "fixed_lower", "3": "originally_selected",
                                      "5": "fixed_higher"},
        "recalibration_allowed": False,
        "resume_policy": {
            "retryable": sorted(RETRYABLE),
            "retained": "all system failures, constraint violations, missing measurements "
                        "and completed deployments",
        },
        "script_sha256": {str(p.relative_to(ROOT)): sha256_file(p) for p in scripts},
        "schedule": schedule,
    }


def freeze(out: Path, plan: dict[str, Any]) -> dict[str, Any]:
    path = out / "plan.json"
    if path.exists():
        existing = read_json(path)
        comparable = {k: v for k, v in existing.items() if k not in ("created_utc", "plan_sha256")}
        if comparable != plan or existing.get("plan_sha256") != digest(plan):
            raise ValueError(f"frozen plan differs: {path}; use a new output directory")
        return existing
    if out.exists() and any(p.name != ".lock" for p in out.iterdir()):
        raise ValueError(f"refusing to overwrite existing output directory: {out}")
    frozen = {**plan, "created_utc": utc_now_iso(), "plan_sha256": digest(plan)}
    save_json(path, frozen)
    return frozen


def persistence_status(instances: list[dict[str, Any]], k: int) -> tuple[str | None, bool | None]:
    if len(instances) != k:
        return None, None
    unknown = False
    for inst in instances:
        p = inst.get("persistence")
        if not p:
            unknown = True
            continue
        files = p.get("database_list") or []
        path = files[0][2] if files and len(files[0]) >= 3 else ""
        valid = (
            p.get("dialect") == "sqlite"
            and bool(path)
            and path == inst.get("expected_database_path")
            and p.get("file_exists") is True
            and p.get("journal_mode") == "delete"
            and p.get("synchronous") == 2
        )
        if not valid:
            return "mismatch", False
    if unknown:
        return None, None
    return PERSISTENCE, True


def evaluate_run(row: dict[str, Any], *, historical: bool = False) -> dict[str, Any]:
    """Evaluate one deployment against the original fixed constraints."""
    values: dict[str, float | None] = {}
    constraints: dict[str, str] = {}
    margins: dict[str, float | None] = {}
    for name, columns in CONSTRAINTS:
        present = [
            v for v in (number(row.get(c)) for c in columns)
            if v is not None and v > 0
        ]
        value = max(present) if present else None
        values[name] = value
        constraints[name] = (
            "inconclusive" if value is None else ("pass" if value <= LIMITS[name] else "fail")
        )
        margins[name] = None if value is None else LIMITS[name] - value

    verified = row.get("persistence_verified")
    if isinstance(verified, str):
        verified = {"true": True, "false": False, "1": True, "0": False}.get(
            verified.lower()
        )
    if historical:
        # Historical files declare persistence only in the selection analysis.
        constraints["persistence"] = "inconclusive"
    elif verified is True and row.get("persistence") in DURABLE_PERSISTENCE:
        constraints["persistence"] = "pass"
    elif verified is False:
        constraints["persistence"] = "fail"
    else:
        constraints["persistence"] = "inconclusive"

    exit_code = str(row.get("exit_code", ""))
    failed_devices = number(row.get("devices_failed"))
    ok_devices = number(row.get("devices_ok"))
    total = number(row.get("total_devices"))
    functional_failure = (
        row.get("failure_class") == "measured_system"
        or (failed_devices is not None and failed_devices > 0)
        or exit_code == "1"
    )
    complete = (
        exit_code == "0"
        and ok_devices is not None and total is not None and ok_devices == total
        and failed_devices == 0
    )
    if functional_failure:
        constraints["functional"] = "fail"
    elif complete:
        constraints["functional"] = "pass"
    else:
        constraints["functional"] = "inconclusive"

    measured = [constraints[name] for name, _ in CONSTRAINTS] + [constraints["functional"]]
    if "fail" in measured or constraints["persistence"] == "fail":
        overall = "fail"
    elif "inconclusive" in measured:
        overall = "inconclusive"
    elif historical:
        overall = "pass_persistence_unverified"
    elif constraints["persistence"] == "pass":
        overall = "pass"
    else:
        overall = "inconclusive"
    return {
        "values": values,
        "constraints": constraints,
        "margins": margins,
        "complete": complete,
        "functional_failure": functional_failure,
        "overall": overall,
    }


def retryable(record: dict[str, Any]) -> bool:
    return record.get("failure_class") in RETRYABLE and not record.get("system_failure")


def load_attempts(out: Path) -> list[dict[str, Any]]:
    return [
        read_json(p) for p in sorted((out / "attempts").glob("*.json"))
    ]


def retained_runs(plan: dict[str, Any], attempts: list[dict[str, Any]]) -> dict[str, dict]:
    planned = {d["deployment_id"]: d for d in plan["schedule"]}
    retained: dict[str, dict] = {}
    run_ids: set[str] = set()
    for attempt in attempts:
        key = attempt.get("deployment_id")
        if key not in planned:
            raise ValueError(f"unplanned deployment: {key}")
        run_id = attempt.get("run_id")
        if not run_id or run_id in run_ids:
            raise ValueError(f"missing or duplicate run_id: {run_id}")
        run_ids.add(run_id)
        if attempt.get("plan_sha256") != plan["plan_sha256"]:
            raise ValueError(f"attempt belongs to another plan: {run_id}")
        if key in retained:
            raise ValueError(f"duplicate deployment after retained result: {key}")
        expected = planned[key]
        row = attempt.get("row") or {}
        if row:
            for field in ("repeat", "k_order_in_block", "k_containers", "device_seed",
                          "total_devices"):
                if str(row.get(field)) != str(expected[field]):
                    raise ValueError(f"{key}: {field} differs from frozen plan")
        if not retryable(attempt):
            retained[key] = attempt
    return retained


def persist(out: Path, plan: dict[str, Any]) -> dict[str, dict]:
    attempts = load_attempts(out)
    retained = retained_runs(plan, attempts)
    rows = []
    batches = []
    for item in plan["schedule"]:
        attempt = retained.get(item["deployment_id"])
        if attempt and attempt.get("row"):
            rows.append(attempt["row"])
    # Preserve raw latency data from every attempt, including retryable ones.
    for attempt in attempts:
        for batch in (attempt.get("capture") or {}).get("grant_batches", []):
            batches.append({
                "run_id": attempt["run_id"],
                "deployment_id": attempt["deployment_id"],
                "block_id": attempt["block_id"],
                "k_containers": attempt["k_containers"],
                **batch,
            })
    write_csv(out / "container_concurrency_runs.csv", rows, ccb.RUN_FIELDS + EXTRA_FIELDS)
    write_csv(
        out / "grant_batches.csv", batches,
        ["run_id", "deployment_id", "block_id", "k_containers",
         "worker_id", "batch_index", "items", "latency_ms"],
    )
    return retained


def inspect_image(image: str) -> str:
    proc = subprocess.run(
        ["docker", "image", "inspect", "--format", "{{.Id}}", image],
        capture_output=True, text=True, timeout=15, check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        raise ValueError(f"Docker image unavailable: {image}: {proc.stderr.strip()}")
    return proc.stdout.strip()


def cleanup_leftovers(out: Path) -> None:
    for attempt in load_attempts(out):
        run_id = attempt["run_id"]
        proc = subprocess.run(
            ["docker", "ps", "-a", "--filter",
             f"label=sas-provisioning-validation={run_id}", "--format", "{{.Names}}"],
            capture_output=True, text=True, timeout=15, check=False,
        )
        if proc.returncode != 0:
            raise ValueError(f"cannot list leftover containers: {proc.stderr.strip()}")
        capture: dict[str, Any] = {}
        for name in proc.stdout.splitlines():
            ccb._remove_owned_container(name, run_id, capture)
        if capture.get("cleanup_errors"):
            raise ValueError(f"cleanup failed: {capture['cleanup_errors']}")


def classify(row: dict[str, Any], capture: dict[str, Any]) -> tuple[str, str | None]:
    failure = capture.get("failure_class")
    if failure == "measured_system" or (number(row.get("devices_failed")) or 0) > 0:
        return "system_failed", "measured_system"
    if failure:
        return "incomplete", failure
    evaluation = evaluate_run(row)
    if not evaluation["complete"]:
        return "incomplete", "missing_measurements"
    if evaluation["overall"] == "fail":
        return "completed_with_violations", "constraint_violation"
    if evaluation["overall"] == "inconclusive":
        return "completed_missing_measurements", "missing_measurements"
    return "completed", None


def execute(args: argparse.Namespace, out: Path, plan: dict[str, Any]) -> int:
    # Check other stages of the current campaign tree as well as published evidence.
    if out.name == "15_provisioning_validation":
        sibling_seeds: set[int] = set()
        for sibling in sorted(out.parent.iterdir()):
            if sibling != out and sibling.is_dir() and sibling.name[:2].isdigit():
                sibling_seeds.update(historical_seeds(sibling))
        used = {plan["base_seed"]} | {d["device_seed"] for d in plan["schedule"]}
        overlap = sorted(used & sibling_seeds)
        if overlap:
            raise ValueError(f"seeds overlap other stages in this campaign: {overlap}")

    attempts_dir = out / "attempts"
    previous = load_attempts(out)
    if previous and not args.resume:
        raise ValueError("campaign already contains executions; use --resume")
    retained = retained_runs(plan, previous)

    image_id = inspect_image(args.image)
    if args.image_id and args.image_id != image_id:
        raise ValueError("Docker image differs from the frozen image")
    certs = ccb._resolve_certs(args.certs_dir)
    commit = git_snapshot(ROOT).get("commit")
    manifest_path = out / "container_concurrency_manifest.json"
    if manifest_path.exists():
        manifest = read_json(manifest_path)
        if manifest.get("image", {}).get("id") != image_id:
            raise ValueError("cannot resume with a different Docker image")
        if manifest.get("git", {}).get("commit") != commit:
            raise ValueError("cannot resume with a different commit")
        if manifest.get("plan_sha256") != plan["plan_sha256"]:
            raise ValueError("manifest belongs to another plan")
        if manifest.get("node") != platform.node() or manifest.get("platform") != platform.platform():
            raise ValueError("cannot resume in a different execution environment")
        fingerprint = sha256_file(certs / "ca.cert")
        if manifest.get("certs_fingerprint") != fingerprint:
            raise ValueError("cannot resume with a different certificate authority")
    else:
        manifest = capture_manifest(
            seed=plan["base_seed"], n=1500, warmup=0,
            script_paths=[ROOT / p for p in plan["script_sha256"]],
            certs_dir=certs,
            extra={
                "experiment": CAMPAIGN,
                "phase": "independent_validation",
                "plan_sha256": plan["plan_sha256"],
                "calibration": plan["calibration"],
                "limits": plan["limits"],
                "selected_k": 3,
                "image": {
                    "tag": args.image, "id": image_id,
                    "digest": image_digest(args.image),
                },
                "memory_semantics": MEMORY_LIMITATION,
                "persistence_semantics": (
                    "after measurement, each container is inspected using the application's "
                    "database engine; synchronous is connection-specific"
                ),
                "invocations": [],
            },
        )
    invocation = {"started_utc": utc_now_iso(), "status": "preparing", "commit": commit,
                  "image_id": image_id}
    manifest["invocations"].append(invocation)
    manifest["status"] = "preparing"
    save_json(manifest_path, manifest)

    def finish(status: str, code: int) -> int:
        current = persist(out, plan)
        invocation.update({"finished_utc": utc_now_iso(), "status": status})
        manifest["status"] = status
        manifest["retained_deployments"] = len(current)
        manifest["attempt_count"] = len(load_attempts(out))
        manifest["run_ids"] = [
            current[d["deployment_id"]]["run_id"]
            for d in plan["schedule"] if d["deployment_id"] in current
        ]
        save_json(manifest_path, manifest)
        return code

    try:
        ctx = build_mtls_context(certs)
        if previous:
            cleanup_leftovers(out)
        gate = plan["thermal_gate"]
        thermal_path = out / "thermal" / f"gate_{len(manifest['invocations']):03d}.json"
        thermal = wait_thermal_gate(
            max_tctl_c=gate["max_temp_c"], max_load1=gate["max_load1"],
            max_cpu_pct=gate["max_cpu_pct"], timeout_sec=gate["timeout_sec"],
            out_path=thermal_path, label=CAMPAIGN,
        )
        if not thermal.get("passed"):
            invocation["error"] = "thermal gate timeout"
            invocation["failure_class"] = "preparation"
            return finish("preparation_failed", 2)
    except KeyboardInterrupt:
        return finish("interrupted", 130)
    except Exception as exc:  # noqa: BLE001
        invocation.update({"error": f"{type(exc).__name__}: {exc}",
                           "failure_class": "preparation"})
        return finish("preparation_failed", 2)

    manifest["status"] = "running"
    save_json(manifest_path, manifest)
    for item in plan["schedule"]:
        key = item["deployment_id"]
        if key in retained:
            continue
        sequence = len(load_attempts(out)) + 1
        run_id = new_run_id()
        path = attempts_dir / f"{sequence:04d}_{key}_{run_id}.json"
        record: dict[str, Any] = {
            "deployment_id": key,
            "block_id": item["block_id"],
            "k_containers": item["k_containers"],
            "run_id": run_id,
            "plan_sha256": plan["plan_sha256"],
            "started_utc": utc_now_iso(),
            "commit": commit,
            "image_id": image_id,
            "status": "running",
            # A process killed before finalization is an external interruption.
            "failure_class": "interrupted",
            "row": None,
        }
        save_json(path, record)
        capture: dict[str, Any] = {"run_id": run_id}
        interrupted = False
        try:
            row = ccb._run_scenario(
                scenario="A",
                k=item["k_containers"],
                total_devices=1500,
                seed=item["device_seed"],
                image=image_id,
                base_port=plan["load"]["base_port"],
                certs=certs,
                ctx=ctx,
                ready_timeout=plan["load"]["ready_timeout_sec"],
                repeat=item["repeat"],
                order_idx=item["k_order_in_block"],
                devices_per_agent=None,
                capture=capture,
            )
        except KeyboardInterrupt:
            interrupted = True
            row = {
                "run_id": run_id, "timestamp_utc": utc_now_iso(), "scenario": "A",
                "repeat": item["repeat"], "k_order_in_block": item["k_order_in_block"],
                "k_containers": item["k_containers"], "total_devices": 1500,
                "device_seed": item["device_seed"], "exit_code": 130,
                "error": "external interruption",
            }
        except Exception as exc:  # noqa: BLE001
            capture["failure_class"] = "harness"
            row = {
                "run_id": run_id, "timestamp_utc": utc_now_iso(), "scenario": "A",
                "repeat": item["repeat"], "k_order_in_block": item["k_order_in_block"],
                "k_containers": item["k_containers"], "total_devices": 1500,
                "device_seed": item["device_seed"], "exit_code": 2,
                "error": f"{type(exc).__name__}: {exc}"[:300],
            }

        instances = capture.get("instances") or []
        persistence, verified = persistence_status(instances, item["k_containers"])
        actual_images = {i.get("image_id") for i in instances if i.get("image_id")}
        if actual_images and actual_images != {image_id}:
            record["image_mismatch"] = sorted(actual_images)
        if row.get("exit_code") not in (0, 1):
            # Counts are only partial when a worker or an earlier phase failed.
            row["devices_ok_observed"] = row.get("devices_ok")
            row["devices_failed_observed"] = row.get("devices_failed")
            if capture.get("phase") in (None, "container_start", "readiness"):
                row["devices_ok"] = None
                row["devices_failed"] = None
        ok = number(row.get("devices_ok"))
        failed = number(row.get("devices_failed"))
        row.update({
            "campaign_id": CAMPAIGN,
            "phase": "independent_validation",
            "block_id": item["block_id"],
            "base_seed": plan["base_seed"],
            "deployment_id": key,
            "devices_per_instance": item["devices_per_instance"],
            "population_sha256": item["population_sha256"],
            "devices_unaccounted": (
                int(1500 - ok - failed) if ok is not None and failed is not None else 1500
            ),
            "persistence": persistence,
            "persistence_verified": verified,
            "image_id": image_id,
            "commit": commit,
            "memory_sampling_limitation": MEMORY_LIMITATION,
        })
        status, failure = classify(row, capture)
        if record.get("image_mismatch"):
            # Retain the deployment; do not silently replace an observed result.
            status, failure = "incomplete", "image_mismatch"
        row.update({"status": status, "failure_class": failure})
        record.update({
            "finished_utc": utc_now_iso(),
            "status": status,
            "failure_class": failure,
            "system_failure": failure == "measured_system",
            "row": row,
            "capture": capture,
        })
        save_json(path, record)
        retained = persist(out, plan)
        print(f"{key} {status} {row.get('error') or ''}", flush=True)
        if interrupted:
            return finish("interrupted", 130)
        if capture.get("cleanup_errors") or record.get("image_mismatch"):
            return finish("incomplete", 2)
        if failure in RETRYABLE:
            # Stop the current invocation; an explicit resume may retry this deployment.
            return finish("incomplete", 2)
        try:
            time.sleep(plan["load"]["cooldown_sec"])
        except KeyboardInterrupt:
            return finish("interrupted", 130)

    retained = persist(out, plan)
    if len(retained) != len(plan["schedule"]):
        return finish("incomplete", 2)
    return finish("completed", 0)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out-dir", type=Path, required=True)
    p.add_argument("--seed", type=int, default=DEFAULT_SEED)
    p.add_argument("--image", default="sas-agent:article")
    p.add_argument("--image-id")
    p.add_argument("--certs-dir", type=Path)
    p.add_argument("--prepare-only", action="store_true")
    p.add_argument("--plan-only", action="store_true")
    p.add_argument("--resume", action="store_true")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    out = args.out_dir.expanduser().resolve()
    published = (ROOT / "evidence/experiments").resolve()
    if out == published or published in out.parents:
        print("refusing to write into published evidence", file=sys.stderr)
        return 2
    previous_handler = None
    try:
        plan = build_plan(args.seed)
        if args.plan_only:
            print(json.dumps(plan, indent=2, ensure_ascii=False))
            return 0
        out.mkdir(parents=True, exist_ok=True)
        with (out / ".lock").open("a", encoding="utf-8") as lock:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError(f"another process is using {out}") from exc
            frozen = freeze(out, plan)
            if args.prepare_only:
                print(f"Prepared {len(frozen['schedule'])} deployments: {out / 'plan.json'}")
                return 0

            def terminate(signum: int, frame: Any) -> None:
                raise KeyboardInterrupt

            previous_handler = signal.signal(signal.SIGTERM, terminate)
            return execute(args, out, frozen)
    except (ValueError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    finally:
        if previous_handler is not None:
            signal.signal(signal.SIGTERM, previous_handler)


if __name__ == "__main__":
    raise SystemExit(main())
