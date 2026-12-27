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

from benchmarks.load import container_concurrency_bench as ccb  # noqa: E402
from benchmarks.load.common import (  # noqa: E402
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
    "devices_per_instance", "population_sha256",
    *ccb.OPERATION_FIELDS, "devices_unaccounted", "load_complete", "load_pattern",
    "system_failure", "status", "failure_class", "persistence", "persistence_verified",
    "persistence_configuration", "persistence_evidence", "persistence_durability",
    "persistence_details",
    "image_id", "expected_image_id", "observed_image_ids", "image_verification_status",
    "commit", "memory_sampling_limitation",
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
            writer.writerow({k: csv_value(row.get(k)) for k in fields})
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


def build_plan(seed: int = DEFAULT_SEED, expected_image_id: str | None = None) -> dict[str, Any]:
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
        "expected_image_id": expected_image_id,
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


EQUIVALENT_CONNECTION = "post_measurement_additional_connection:database.engine"
PERSISTENCE_LIMITATION = (
    "configuration evidence only; power-loss safety, replication, failover and "
    "physical durability were not demonstrated"
)


def instance_persistence(inst: dict[str, Any]) -> dict[str, Any]:
    p = inst.get("persistence") or {}
    files = p.get("database_list") or []
    path = p.get("database_path")
    if path is None and files and len(files[0]) >= 3:
        path = files[0][2]
    detail = {
        "container": inst.get("container"),
        "expected_database_path": inst.get("expected_database_path"),
        "database_path": path,
        "file_exists": p.get("file_exists"),
        "dialect": p.get("dialect"),
        "journal_mode": p.get("journal_mode"),
        "synchronous": p.get("synchronous"),
        "connection_origin": p.get("connection_origin"),
        "configuration_source": p.get("configuration_source"),
        "database_url_override": p.get("database_url_override"),
        "registrations": p.get("registrations"),
        "grants": p.get("grants"),
        "unexpected_registrations": p.get("unexpected_registrations"),
        "unexpected_grants": p.get("unexpected_grants"),
    }
    expected = inst.get("expected_database_path")
    mismatch = bool(p.get("configuration_mismatch"))
    mismatch |= p.get("dialect") not in (None, "sqlite")
    mismatch |= bool(path and expected and path != expected)
    mismatch |= p.get("journal_mode") not in (None, "delete")
    mismatch |= p.get("synchronous") not in (None, 2)
    mismatch |= p.get("same_file") is False
    mismatch |= any(
        (number(p.get(name)) or 0) > 0
        for name in ("unexpected_registrations", "unexpected_grants")
    )
    mismatch |= bool(inst.get("persistence_deployment_mismatch"))

    required = (
        "database_path", "file_exists", "dialect", "journal_mode", "synchronous",
        "connection_origin", "registrations", "grants",
    )
    sufficient = (
        all(detail[name] is not None for name in required)
        and detail["file_exists"] is True
        and detail["connection_origin"] == EQUIVALENT_CONNECTION
        and p.get("same_file") is True
        and p.get("unexpected_registrations") == 0
        and p.get("unexpected_grants") == 0
        and not inst.get("identity_unavailable")
    )
    evidence = (
        "mismatch" if mismatch else
        "inspected_equivalent_connection" if sufficient else "unavailable"
    )
    detail["evidence"] = evidence
    return detail


def persistence_evidence(instances: list[dict[str, Any]], k: int) -> str:
    states = [instance_persistence(inst)["evidence"] for inst in instances]
    if "mismatch" in states:
        return "mismatch"
    if len(states) == k and k > 0 and all(
        state == "inspected_equivalent_connection" for state in states
    ):
        return "inspected_equivalent_connection"
    return "unavailable"


def persistence_status(instances: list[dict[str, Any]], k: int) -> tuple[str | None, bool | None]:
    evidence = persistence_evidence(instances, k)
    if evidence == "mismatch":
        return "mismatch", False
    if evidence == "inspected_equivalent_connection":
        return PERSISTENCE, True
    return None, None


def image_verification(
    capture: dict[str, Any], k: int, expected: str, run_id: str,
) -> dict[str, Any]:
    instances = capture.get("instances") or []
    names = capture.get("containers") or []
    created = capture.get("created_container_ids") or []
    observed: list[str | None] = []
    container_ids: list[str | None] = []
    complete = len(instances) == k
    for i in range(k):
        inst = instances[i] if i < len(instances) else {}
        container_id = inst.get("container_id")
        owned = (
            bool(container_id)
            and inst.get("owner_run_id") == run_id
            and i < len(names) and inst.get("container") == names[i]
            and (
                # Docker may create the container before a timeout prevents
                # recording its ID; the unique ownership label still identifies it.
                i == len(created)
                or (i < len(created) and bool(created[i]) and created[i] == container_id)
            )
        )
        if owned and container_id not in container_ids:
            container_ids.append(container_id)
            observed.append(inst.get("image_id") or None)
        else:
            container_ids.append(None)
            observed.append(None)
        if not observed[-1]:
            complete = False
    if any(image is not None and image != expected for image in observed):
        status = "mismatch"
    elif complete and expected:
        status = "confirmed"
    else:
        status = "unavailable"
    return {
        "expected_image_id": expected,
        "observed_image_ids": observed,
        "image_verification_status": status,
    }


def truth(value: Any) -> bool:
    return value is True or (isinstance(value, str) and value.lower() in ("true", "1"))


def decoded_list(value: Any) -> list[Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return []
    return value if isinstance(value, list) else []


def confirmed_image(row: dict[str, Any]) -> str | None:
    expected = row.get("expected_image_id")
    observed = decoded_list(row.get("observed_image_ids"))
    k = number(row.get("k_containers"))
    if (
        row.get("image_verification_status") == "confirmed"
        and expected and k is not None and len(observed) == k
        and all(image == expected for image in observed)
        and row.get("image_id") == expected
    ):
        return str(expected)
    return None


def check_accounting(row: dict[str, Any]) -> None:
    fields = (*ccb.OPERATION_FIELDS, "devices_ok", "devices_failed",
              "devices_unaccounted", "total_devices")
    values = {}
    for field in fields:
        value = number(row.get(field))
        if value is None or value < 0 or not value.is_integer():
            raise ValueError(f"invalid device accounting: {field}={row.get(field)!r}")
        values[field] = int(value)
    if (
        values["devices_ok"] + values["devices_failed"] + values["devices_unaccounted"]
        != values["total_devices"]
    ):
        raise ValueError("device accounting does not equal the total population")
    for operation in ("registration", "grant"):
        attempted = values[f"{operation}_attempted"]
        if (
            attempted > values["total_devices"]
            or values[f"{operation}_success"] + values[f"{operation}_failed"] > attempted
        ):
            raise ValueError(f"invalid {operation} operation accounting")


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
    elif verified is False or row.get("persistence_evidence") == "mismatch":
        constraints["persistence"] = "fail"
    elif (
        verified is True and row.get("persistence") in DURABLE_PERSISTENCE
        and row.get("persistence_evidence") == "inspected_equivalent_connection"
    ):
        constraints["persistence"] = "pass"
    else:
        constraints["persistence"] = "inconclusive"

    exit_code = str(row.get("exit_code", ""))
    failed_devices = number(row.get("devices_failed"))
    ok_devices = number(row.get("devices_ok"))
    total = number(row.get("total_devices"))
    functional_failure = (
        row.get("failure_class") == "measured_system"
        or truth(row.get("system_failure"))
        or (failed_devices is not None and failed_devices > 0)
        or exit_code == "1"
    )
    complete = (
        exit_code == "0"
        and ok_devices is not None and total is not None and ok_devices == total
        and failed_devices == 0
    )
    if not historical:
        try:
            check_accounting(row)
            accounting_valid = True
        except ValueError:
            accounting_valid = False
        complete = (
            complete and accounting_valid
            and number(row.get("devices_unaccounted")) == 0
            and truth(row.get("load_complete"))
        )
    if functional_failure:
        constraints["functional"] = "fail"
    elif complete:
        constraints["functional"] = "pass"
    else:
        constraints["functional"] = "inconclusive"

    if not historical and not confirmed_image(row):
        if row.get("image_verification_status") == "mismatch":
            return {
                "values": {name: None for name, _ in CONSTRAINTS},
                "constraints": {name: "excluded" for name in constraints},
                "margins": {name: None for name, _ in CONSTRAINTS},
                "complete": False,
                "functional_failure": functional_failure,
                "overall": "excluded_image_mismatch",
            }
        # Preserve observed system failures, but do not assert experimental success.
        constraints = {
            name: ("fail" if state == "fail" else "inconclusive")
            for name, state in constraints.items()
        }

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


def image_mismatch(record: dict[str, Any]) -> bool:
    return (
        record.get("image_verification_status") == "mismatch"
        or (record.get("row") or {}).get("image_verification_status") == "mismatch"
        or record.get("failure_class") == "image_mismatch"
    )


def retryable(record: dict[str, Any]) -> bool:
    capture = record.get("capture") or {}
    row = record.get("row") or {}
    system = (
        record.get("system_failure")
        or truth(row.get("system_failure"))
        or capture.get("system_failure")
        or capture.get("failure_class") == "measured_system"
        or (number(row.get("devices_failed")) or 0) > 0
        or any(w.get("system_failure") for w in capture.get("workers", []))
    )
    return (
        record.get("failure_class") in RETRYABLE
        and not system and not image_mismatch(record)
    )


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
        recovery = attempt.get("recovery")
        if key in retained:
            previous = retained[key]
            if not (
                image_mismatch(previous)
                and isinstance(recovery, dict)
                and recovery.get("previous_run_id") == previous["run_id"]
                and str(recovery.get("reason") or "").strip()
            ):
                raise ValueError(f"duplicate deployment after retained result: {key}")
            del retained[key]
        elif recovery:
            raise ValueError(f"{key}: recovery does not follow an image mismatch")
        expected = planned[key]
        row = attempt.get("row") or {}
        if row:
            for field in ("repeat", "k_order_in_block", "k_containers", "device_seed",
                          "total_devices"):
                if str(row.get(field)) != str(expected[field]):
                    raise ValueError(f"{key}: {field} differs from frozen plan")
            if row.get("run_id") != run_id:
                raise ValueError(f"{key}: row run_id differs from attempt")
            check_accounting(row)
            verification = image_verification(
                attempt.get("capture") or {}, int(expected["k_containers"]),
                str(attempt.get("expected_image_id") or ""), run_id,
            )
            for field, value in verification.items():
                if row.get(field) != value or attempt.get(field) != value:
                    raise ValueError(f"{run_id}: inconsistent image evidence: {field}")
            if attempt.get("commit") != row.get("commit"):
                raise ValueError(f"{run_id}: inconsistent commit evidence")
        if not retryable(attempt):
            retained[key] = attempt
    return retained


def csv_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def retained_rows(plan: dict[str, Any], retained: dict[str, dict]) -> list[dict[str, Any]]:
    return [
        retained[d["deployment_id"]]["row"]
        for d in plan["schedule"]
        if d["deployment_id"] in retained and retained[d["deployment_id"]].get("row")
    ]


def verify_evidence(
    out: Path, plan: dict[str, Any], *, require_complete: bool = False,
    frozen_image: str | None = None,
) -> dict[str, dict]:
    """Check consistency of the frozen plan, manifest, attempts and consolidated CSV."""
    attempts = load_attempts(out)
    retained = retained_runs(plan, attempts)
    manifest_path = out / "container_concurrency_manifest.json"
    manifest = read_json(manifest_path) if manifest_path.exists() else None
    if manifest is None:
        if attempts or require_complete:
            raise ValueError("campaign manifest is missing")
    else:
        if manifest.get("plan_sha256") != plan["plan_sha256"]:
            raise ValueError("manifest belongs to another plan")
        expected_image = (manifest.get("image") or {}).get("id")
        commit = (manifest.get("git") or {}).get("commit")
        if not expected_image:
            raise ValueError("manifest has no expected image")
        if frozen_image is not None and expected_image != frozen_image:
            raise ValueError("manifest image differs from the frozen campaign image")
        if plan.get("expected_image_id") and plan["expected_image_id"] != expected_image:
            raise ValueError("manifest image differs from the frozen plan image")
        for attempt in attempts:
            if attempt.get("expected_image_id") != expected_image:
                raise ValueError(f"{attempt['run_id']}: expected image differs from manifest")
            if attempt.get("commit") != commit:
                raise ValueError(f"{attempt['run_id']}: commit differs from manifest")

    rows = retained_rows(plan, retained)
    csv_path = out / "container_concurrency_runs.csv"
    if csv_path.exists():
        with csv_path.open(newline="", encoding="utf-8") as fh:
            actual = list(csv.DictReader(fh))
        fields = ccb.RUN_FIELDS + EXTRA_FIELDS
        expected_rows = [{field: csv_value(row.get(field)) for field in fields} for row in rows]
        if actual != expected_rows:
            raise ValueError("consolidated CSV differs from retained attempts")
    elif rows or require_complete:
        raise ValueError("consolidated CSV is missing")

    if require_complete:
        if len(retained) != len(plan["schedule"]) or len(rows) != len(plan["schedule"]):
            raise ValueError("provisioning validation collection is incomplete")
        if any(image_mismatch(a) for a in retained.values()):
            raise ValueError("provisioning validation contains unresolved image mismatches")
        if manifest is not None and manifest.get("status") == "completed":
            ids = [retained[d["deployment_id"]]["run_id"] for d in plan["schedule"]]
            if manifest.get("run_ids") != ids:
                raise ValueError("manifest run identifiers differ from retained attempts")
    return retained


GRANT_BATCH_FIELDS = [
    "run_id", "deployment_id", "block_id", "k_containers",
    "image_verification_status", "worker_id", "batch_index", "items",
    "latency_ms", "http_status",
]


def grant_batch_rows(attempts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Serialize Grant batches from every attempt, including retryable ones."""
    batches = []
    for attempt in attempts:
        for batch in (attempt.get("capture") or {}).get("grant_batches", []):
            batches.append({
                "run_id": attempt["run_id"],
                "deployment_id": attempt["deployment_id"],
                "block_id": attempt["block_id"],
                "k_containers": attempt["k_containers"],
                "image_verification_status": attempt.get("image_verification_status"),
                **batch,
            })
    return batches


def persist(out: Path, plan: dict[str, Any]) -> dict[str, dict]:
    attempts = load_attempts(out)
    retained = retained_runs(plan, attempts)
    rows = retained_rows(plan, retained)
    # Preserve raw latency data from every attempt, including retryable ones.
    batches = grant_batch_rows(attempts)
    write_csv(out / "container_concurrency_runs.csv", rows, ccb.RUN_FIELDS + EXTRA_FIELDS)
    write_csv(out / "grant_batches.csv", batches, GRANT_BATCH_FIELDS)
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
    if (
        failure == "measured_system"
        or capture.get("system_failure")
        or truth(row.get("system_failure"))
        or any(w.get("system_failure") for w in capture.get("workers", []))
        or (number(row.get("devices_failed")) or 0) > 0
    ):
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
    mismatches = {key: a for key, a in retained.items() if image_mismatch(a)}
    recovery_reason = str(getattr(args, "recover_image_mismatch", None) or "").strip()
    if mismatches and not (args.resume and recovery_reason):
        raise ValueError(
            "image mismatch requires explicit recovery after correcting the infrastructure: "
            "--resume --recover-image-mismatch REASON"
        )
    if recovery_reason and not mismatches:
        raise ValueError("image recovery requested but no unresolved image mismatch exists")
    for key in mismatches:
        del retained[key]

    image_id = inspect_image(args.image)
    if args.image_id and args.image_id != image_id:
        raise ValueError("Docker image differs from the frozen image")
    if plan.get("expected_image_id") and plan["expected_image_id"] != image_id:
        raise ValueError("Docker image differs from the frozen plan image")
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
        for attempt in previous:
            if attempt.get("expected_image_id") != image_id or attempt.get("commit") != commit:
                raise ValueError("previous attempt differs from the manifest image or commit")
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
                    "inspected_equivalent_connection: after measurement, each container is "
                    "inspected through an additional connection using the application's "
                    "database engine; synchronous is connection-specific. "
                    + PERSISTENCE_LIMITATION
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
        manifest["image_mismatch_deployments"] = sum(
            image_mismatch(a) for a in current.values()
        )
        manifest["image_unavailable_deployments"] = sum(
            a.get("image_verification_status") == "unavailable" for a in current.values()
        )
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
            "expected_image_id": image_id,
            "observed_image_ids": [None] * item["k_containers"],
            "image_verification_status": "unavailable",
            "status": "running",
            # A process killed before finalization is an external interruption.
            "failure_class": "interrupted",
            "row": None,
        }
        if key in mismatches:
            record["recovery"] = {
                "previous_run_id": mismatches[key]["run_id"],
                "reason": recovery_reason,
                "authorized_utc": utc_now_iso(),
            }
            del mismatches[key]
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

        if "grant_batch_count" not in row and capture.get("workers"):
            batches = [
                b for w in capture["workers"] for b in w["grant_batches"]
                if 200 <= b["http_status"] < 300
            ]
            row.update(ccb._grant_latency_fields(
                [b["latency_ms"] for b in batches],
                [b["items"] for b in batches],
                [],
            ))
            capture["grant_batches"] = [
                dict(b) for w in capture["workers"] for b in w["grant_batches"]
            ]

        instances = capture.get("instances") or []
        k = item["k_containers"]
        verification = image_verification(capture, k, image_id, run_id)
        record.update(verification)
        if verification["image_verification_status"] == "mismatch":
            record["image_mismatch"] = sorted({
                image for image in verification["observed_image_ids"]
                if image and image != image_id
            })

        workers = capture.get("workers") or []
        for i, inst in enumerate(instances):
            created = capture.get("created_container_ids") or []
            if (
                inst.get("owner_run_id") != run_id
                or (
                    i != len(created)
                    and (i >= len(created) or not created[i]
                         or inst.get("container_id") != created[i])
                )
            ):
                inst["identity_unavailable"] = True
            p = inst.get("persistence") or {}
            if i < len(workers):
                worker = workers[i]
                # The server may commit before the client receives a response;
                # fewer stored records than acknowledged successes is inconsistent.
                for stored, observed in (
                    ("registrations", worker["registration_success"]),
                    ("grants", worker["grant_success"]),
                ):
                    value = number(p.get(stored))
                    if value is not None and value < observed:
                        inst["persistence_deployment_mismatch"] = True

        persistence, verified = persistence_status(instances, k)
        evidence = persistence_evidence(instances, k)
        accounting = capture.get("accounting")
        if accounting is None:
            if workers:
                accounting = {
                    name: sum(w[name] for w in workers) for name in ccb.OPERATION_FIELDS
                }
                counts = [ccb._worker_counts(w) for w in workers]
                for name in ("devices_ok", "devices_failed", "devices_unaccounted"):
                    accounting[name] = sum(c[name] for c in counts)
            else:
                # No worker evidence: every device remains unknown.
                accounting = {
                    **{name: 0 for name in ccb.OPERATION_FIELDS},
                    "devices_ok": 0, "devices_failed": 0, "devices_unaccounted": 1500,
                }
        row.update(accounting)
        row.update({
            "load_complete": bool(capture.get("load_complete")),
            "load_pattern": capture.get("load_pattern"),
        })
        check_accounting(row)
        system_failure = (
            capture.get("failure_class") == "measured_system"
            or bool(capture.get("system_failure"))
            or any(w.get("system_failure") for w in workers)
            or row["devices_failed"] > 0
        )
        row["system_failure"] = system_failure
        observed_images = verification["observed_image_ids"]
        observed_image = (
            observed_images[0]
            if observed_images and observed_images[0]
            and all(image == observed_images[0] for image in observed_images)
            else None
        )
        row.update({
            "campaign_id": CAMPAIGN,
            "phase": "independent_validation",
            "block_id": item["block_id"],
            "base_seed": plan["base_seed"],
            "deployment_id": key,
            "devices_per_instance": item["devices_per_instance"],
            "population_sha256": item["population_sha256"],
            "persistence": persistence,
            "persistence_verified": verified,
            "persistence_configuration": (
                "compatible" if verified is True else
                "incompatible" if verified is False else "unknown"
            ),
            "persistence_evidence": evidence,
            "persistence_durability": "not_demonstrated",
            "persistence_details": [instance_persistence(inst) for inst in instances],
            "image_id": observed_image,
            **verification,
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
            "system_failure": system_failure,
            "row": row,
            "capture": capture,
        })
        save_json(path, record)
        retained = persist(out, plan)
        print(f"{key} {status} {row.get('error') or ''}", flush=True)
        if record.get("image_mismatch"):
            return finish("image_mismatch", 130 if interrupted else 2)
        if interrupted:
            return finish("interrupted", 130)
        if capture.get("cleanup_errors"):
            return finish("incomplete", 2)
        if failure in RETRYABLE:
            # Stop the current invocation; an explicit resume may retry this deployment.
            return finish("incomplete", 2)
        try:
            time.sleep(plan["load"]["cooldown_sec"])
        except KeyboardInterrupt:
            return finish("interrupted", 130)

    retained = persist(out, plan)
    if len(retained) != len(plan["schedule"]) or any(
        image_mismatch(a) for a in retained.values()
    ):
        return finish("incomplete", 2)
    verify_evidence(out, plan, require_complete=True, frozen_image=image_id)
    return finish("completed", 0)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out-dir", type=Path, required=True)
    p.add_argument("--seed", type=int, default=DEFAULT_SEED)
    p.add_argument("--image", default="sas-agent:evaluation")
    p.add_argument("--image-id")
    p.add_argument("--certs-dir", type=Path)
    p.add_argument("--prepare-only", action="store_true")
    p.add_argument("--plan-only", action="store_true")
    p.add_argument("--resume", action="store_true")
    p.add_argument(
        "--recover-image-mismatch", metavar="REASON",
        help="with --resume, rerun only deployments excluded for a proven image mismatch",
    )
    p.add_argument("--verify-complete", action="store_true",
                   help="verify completed campaign evidence without running deployments")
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
        if args.verify_complete:
            frozen = read_json(out / "plan.json")
            body = {k: v for k, v in frozen.items() if k not in ("created_utc", "plan_sha256")}
            if frozen.get("plan_sha256") != digest(body):
                raise ValueError("frozen plan hash mismatch")
            if frozen.get("base_seed") != args.seed:
                raise ValueError("completed campaign used a different seed")
            manifest = read_json(out / "container_concurrency_manifest.json")
            if manifest.get("status") != "completed" or manifest.get("retained_deployments") != 60:
                raise ValueError("provisioning validation collection is incomplete")
            verify_evidence(out, frozen, require_complete=True, frozen_image=args.image_id)
            return 0
        plan = build_plan(args.seed, expected_image_id=args.image_id)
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
