"""Incremental evidence recording and offline metrics for integrated BandProfile runs."""

from __future__ import annotations

import csv
import json
import math
import os
import statistics
import sys
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

LOAD_DIR = Path(__file__).resolve().parent
if str(LOAD_DIR) not in sys.path:
    sys.path.insert(0, str(LOAD_DIR))
if str(LOAD_DIR.parents[1]) not in sys.path:
    sys.path.insert(0, str(LOAD_DIR.parents[1]))

from benchmarks.load.common import percentile, sha256_file  # noqa: E402


def utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def stamp() -> dict[str, Any]:
    return {"timestamp_utc": utc(), "monotonic_s": time.perf_counter()}


def parse_time(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def atomic_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def write_csv(path: Path, rows: Iterable[dict[str, Any]],
              fields: list[str] | None = None) -> None:
    rows = list(rows)
    if fields is None:
        fields = []
        for row in rows:
            for key in row:
                if key not in fields:
                    fields.append(key)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({
                k: json.dumps(row.get(k), ensure_ascii=False)
                if isinstance(row.get(k), (dict, list, tuple))
                else ("" if row.get(k) is None else row.get(k))
                for k in fields
            })


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows = []
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                rows.append(json.loads(line))
    return rows


class Recorder:
    def __init__(self, directory: Path, context: dict[str, Any]) -> None:
        self.directory = directory
        self.context = dict(context)
        self.phase = "preparation"
        self.lock = threading.RLock()
        self.rows: dict[str, list[dict[str, Any]]] = {
            "requests": [], "events": [], "telemetry": [], "checks": [], "failures": [],
            "availability": [],
        }
        self.files = {
            name: (directory / f"{name}.jsonl").open("x", encoding="utf-8")
            for name in self.rows
        }
        self.sequence = 0

    def append(self, stream: str, row: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            self.sequence += 1
            record = {
                **self.context,
                "sequence": self.sequence,
                **stamp(),
                "phase": self.phase,
                **row,
            }
            self.files[stream].write(json.dumps(record, ensure_ascii=False) + "\n")
            self.files[stream].flush()
            self.rows[stream].append(record)
            return record

    def event(self, name: str, instance: Any = None, **data: Any) -> dict[str, Any]:
        identity = instance.identity() if instance is not None else {}
        return self.append("events", {**identity, "event": name, **data})

    def failure(self, category: str, message: str, instance: Any = None,
                **data: Any) -> dict[str, Any]:
        identity = instance.identity() if instance is not None else {}
        return self.append("failures", {
            **identity, "category": category, "message": message, **data,
        })

    def check(self, name: str, expected: Any, observed: Any, passed: bool | None,
              *, instance: Any = None, attribution: str = "harness",
              request_ids: list[int] | None = None) -> dict[str, Any]:
        identity = instance.identity() if instance is not None else {}
        status = "inconclusive" if passed is None else ("pass" if passed else "fail")
        return self.append("checks", {
            **identity,
            "check": name,
            "attribution": attribution,
            "expected": expected,
            "observed": observed,
            "status": status,
            "request_ids": request_ids or [],
        })

    def snapshot(self, stream: str) -> list[dict[str, Any]]:
        with self.lock:
            return list(self.rows[stream])

    def close(self) -> None:
        with self.lock:
            for fh in self.files.values():
                if not fh.closed:
                    fh.close()


def latency(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"n": 0, "min": None, "median": None, "mean": None, "p95": None, "max": None}
    return {
        "n": len(values),
        "min": min(values),
        "median": statistics.median(values),
        "mean": statistics.fmean(values),
        "p95": percentile(values, 95),
        "max": max(values),
    }


def summarize_requests(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarize one group, keeping single-item and batch latencies separate."""
    sent = [r for r in rows if r.get("sent", True)]
    result: dict[str, Any] = {
        "requests": len(sent),
        "blocked_by_harness": len(rows) - len(sent),
        "successful_requests": sum(bool(r.get("success")) for r in sent),
        "expected_rejections": sum(bool(r.get("expected_rejection")) for r in sent),
        "sas_failures": sum(int(r.get("sas_failure_count", 0)) for r in sent),
        "unexpected_sas_failures": sum(int(r.get("unexpected_sas_failure_count", 0)) for r in sent),
        "http_failures": sum(
            r.get("http_status") is not None and not 200 <= int(r["http_status"]) < 300
            for r in sent
        ),
        "transport_failures": sum(r.get("error_type") == "transport" for r in sent),
        "timeouts": sum(r.get("error_type") == "timeout" for r in sent),
        "protocol_failures": sum(r.get("error_type") == "protocol" for r in sent),
        "heartbeats": sum(
            int(r.get("item_count", 0)) for r in sent if r.get("operation") == "heartbeat"
        ),
        "successful_heartbeats": sum(
            int(r.get("success_count", 0)) for r in sent if r.get("operation") == "heartbeat"
        ),
        "late_heartbeats": sum(int(r.get("late_count", 0)) for r in sent),
        "deadline_violations": sum(int(r.get("deadline_violation_count", 0)) for r in sent),
        "cross_phase_requests": sum(
            r.get("phase") != r.get("end_phase", r.get("phase")) for r in sent
        ),
    }
    for op, prefix in (("grant", "grant"), ("heartbeat", "heartbeat"),
                       ("spectrumInquiry", "spectrum_inquiry")):
        for kind in ("individual", "batch"):
            values = [
                float(r["latency_ms"]) for r in sent
                if r.get("operation") == op and r.get("latency_kind") == kind
                and r.get("latency_ms") is not None
            ]
            for stat, value in latency(values).items():
                result[f"{prefix}_{kind}_latency_ms_{stat}"] = value
    return result


def request_metrics(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        key = (row.get("agent"), row.get("instance_id"), row.get("profile_id"), row.get("phase"))
        groups[key].append(row)
    out = []
    for (agent, instance, profile, phase), group in groups.items():
        out.append({
            "agent": agent,
            "instance_id": instance,
            "profile_id": profile,
            "phase": phase,
            **summarize_requests(group),
        })
    return out


def within(row: dict[str, Any], start: float, end: float) -> bool:
    return (
        row.get("sent", True)
        and row.get("start_monotonic_s") is not None
        and row.get("end_monotonic_s") is not None
        and start <= row["start_monotonic_s"] <= row["end_monotonic_s"] <= end
    )


def assess_continuity(
    *,
    before: dict[str, Any],
    after: dict[str, Any],
    requests: list[dict[str, Any]],
    windows: dict[str, tuple[float, float]],
    min_observations: int,
) -> dict[str, Any]:
    """Evaluate an unaffected instance. Missing observations never imply continuity."""
    failures: list[str] = []
    before_grants = dict(before.get("grants", {}))
    after_grants = dict(after.get("grants", {}))
    before_regs = set(before.get("registrations", []))
    after_regs = set(after.get("registrations", []))

    preserved = sorted(
        gid for gid, owner in before_grants.items() if after_grants.get(gid) == owner
    )
    lost = sorted(set(before_grants) - set(preserved))
    missing_regs = sorted(before_regs - after_regs)
    if not before_grants or not before_regs:
        failures.append("baseline_state_missing")
    if lost:
        failures.append("grants_lost")
    if missing_regs:
        failures.append("registrations_lost")
    if after_regs - before_regs:
        failures.append("unexpected_registrations")

    for field in ("container_id", "started_at", "restart_count"):
        if before.get(field) is None or after.get(field) is None:
            failures.append(f"{field}_unknown")
        elif before.get(field) != after.get(field):
            failures.append(f"{field}_changed")
    if after.get("snapshot_error") and not after.get("running", False):
        failures.append("container_running_unknown")
    elif not after.get("running", False):
        failures.append("container_not_running")
    for field in ("configuration_sha256", "profile_sha256", "image_id"):
        if before.get(field) is None or after.get(field) is None:
            failures.append(f"{field}_unknown")
        elif before.get(field) != after.get(field):
            failures.append(f"{field}_changed")

    if before.get("persisted") is not None or after.get("persisted") is not None:
        bpers, apers = before.get("persisted"), after.get("persisted")
        if bpers is None or apers is None:
            failures.append("persisted_state_unknown")
        else:
            if set(bpers.get("registrations", [])) != set(apers.get("registrations", [])):
                failures.append("persisted_registrations_changed")
            if bpers.get("grants", {}) != apers.get("grants", {}):
                failures.append("persisted_grants_changed")

    report_windows: dict[str, Any] = {}
    insufficient: list[str] = []
    instance_id = before.get("instance_id")
    own = [
        r for r in requests
        if r.get("instance_id") == instance_id
        and r.get("operation") in ("heartbeat", "grant", "spectrumInquiry", "registration")
        and r.get("purpose") not in ("cross_instance", "enforcement")
    ]
    for name, (start, end) in windows.items():
        selected = [r for r in own if within(r, start, end)]
        summary = summarize_requests(selected)
        successful = [r for r in selected if r.get("success")]
        heartbeat_ids = sorted({
            item["grantId"]
            for r in selected if r.get("operation") == "heartbeat"
            for item, code in zip(r.get("request_items", []), r.get("response_codes", []))
            if code == 0 and item.get("grantId")
        })
        unexpected = [
            r for r in selected
            if not r.get("success") and not r.get("expected_rejection")
        ]
        if unexpected:
            failures.append(f"{name}:request_failures")
        if summary["deadline_violations"]:
            failures.append(f"{name}:deadline_violations")
        # Requests crossing a boundary do not count as contained observations,
        # but failures overlapping the intervention must still be detected.
        crossing = []
        if name == "during":
            crossing = [
                r for r in own
                if r.get("sent", True)
                and r.get("start_monotonic_s") is not None
                and r.get("end_monotonic_s") is not None
                and r["start_monotonic_s"] < end
                and r["end_monotonic_s"] > start
                and not within(r, start, end)
            ]
            if any(
                not r.get("success") and not r.get("expected_rejection")
                for r in crossing
            ):
                failures.append("during:crossing_request_failures")
            if any(int(r.get("deadline_violation_count", 0)) for r in crossing):
                failures.append("during:crossing_deadline_violations")
        if len(successful) < min_observations:
            insufficient.append(f"{name}:insufficient_sas_observations")
        if name in ("before", "after") and not heartbeat_ids:
            insufficient.append(f"{name}:no_successful_heartbeat")
        report_windows[name] = {
            "start_monotonic_s": start,
            "end_monotonic_s": end,
            "duration_s": max(0.0, end - start),
            **summary,
            "successful_heartbeat_grant_ids": heartbeat_ids,
            "crossing_request_ids": [r.get("sequence") for r in crossing],
        }

    during = report_windows.get("during", {})
    heartbeat_during = bool(during.get("successful_heartbeat_grant_ids"))
    observation_errors = sorted({
        f for f in failures if f.endswith("_unknown")
    })
    failures = [f for f in failures if f not in observation_errors]
    insufficient.extend(observation_errors)
    status = "fail" if failures else ("inconclusive" if insufficient else "pass")
    return {
        "status": status,
        "failures": sorted(set(failures)),
        "observation_errors": observation_errors,
        "insufficient": insufficient,
        "grants_before": len(before_grants),
        "grants_preserved": len(preserved),
        "preserved_grant_ids": preserved,
        "lost_grant_ids": lost,
        "registrations_before": len(before_regs),
        "registrations_preserved": len(before_regs & after_regs),
        "missing_registrations": missing_regs,
        "heartbeat_observed_during_intervention": heartbeat_during,
        "heartbeat_during_status": (
            "observed" if heartbeat_during else "inconclusive_no_heartbeat_observation"
        ),
        "windows": report_windows,
    }


def memory_metrics(samples: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[Any, ...], list[float]] = defaultdict(list)
    for sample in samples:
        for item in sample.get("containers", []):
            if item.get("memory_bytes") is not None:
                groups[(item["agent"], item["instance_id"], sample["phase"])].append(
                    float(item["memory_bytes"])
                )
        if sample.get("aggregate_memory_bytes") is not None:
            groups[("ALL", None, sample["phase"])].append(
                float(sample["aggregate_memory_bytes"])
            )
    return [
        {
            "agent": agent,
            "instance_id": instance,
            "phase": phase,
            "samples": len(values),
            "memory_bytes_mean": statistics.fmean(values),
            "memory_bytes_max": max(values),
            "memory_bytes_last": values[-1],
        }
        for (agent, instance, phase), values in groups.items()
    ]


def checksums(directory: Path) -> dict[str, str]:
    return {
        str(p.relative_to(directory)): sha256_file(p)
        for p in sorted(directory.rglob("*"))
        if p.is_file() and p.name != "checksums.json"
    }


def _numeric(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


# Metric kinds:
# - state: fully observed state or count, including runs with other violations
# - duration: must have been observed through completion
# - observation: depends on sufficient observations during the intervention
# - reliability: includes terminal experimental failures
COMPARISON_METRICS = {
    "restarted_instances": "state",
    "affected_devices": "state",
    "grants_to_reestablish": "state",
    "grants_reestablished": "state",
    "withdrawal_duration_s": "duration",
    "provisioning_duration_s": "duration",
    "operational_recovery_s": "duration",
    "authorization_recovery_s": "duration",
    "post_replacement_validation_s": "duration",
    "total_procedure_duration_s": "duration",
    "system_failure": "reliability",
}
LOGICAL_COMPARISON_METRICS = {
    "restarts": "state",
    "registrations_preserved": "state",
    "grants_preserved": "state",
    "registrations_reestablished": "state",
    "grants_reestablished": "state",
    "devices_requiring_reauthorization": "state",
    "devices_reauthorized": "state",
    "devices_not_reauthorized": "state",
    "planned_service_interruption_s": "duration",
    "operational_recovery_s": "duration",
    "authorization_recovery_s": "duration",
    "successful_sas_requests": "observation",
    "failed_sas_requests": "observation",
    "heartbeats": "observation",
    "deadline_violations": "observation",
    "temporal_coverage_fraction": "observation",
}


def metric_observation(run: dict[str, Any], metric: str, kind: str,
                       agent: str | None = None) -> dict[str, Any]:
    if not run:
        return {"value": None, "state": "missing", "reason": "run_missing"}
    if kind == "reliability":
        status = run.get("status")
        if status in ("system_failed", "system_timeout", "completed_with_violations"):
            if run.get("failure_class") in ("harness", "cleanup", "infrastructure_timeout",
                                            "preparation", "interrupted") and not run.get(
                                                "observed_system_failure"):
                return {"value": None, "state": "missing", "reason": "non_system_failure"}
            return {"value": 1, "state": "observed", "reason": None}
        if status == "completed":
            return {"value": 0, "state": "observed", "reason": None}
        if status == "inconclusive":
            return {"value": None, "state": "missing", "reason": "inconclusive_run"}
        return {"value": None, "state": "missing", "reason": "reliability_not_observed"}

    intervention = run.get("intervention") or {}
    if agent is None:
        source = intervention
    else:
        source = (intervention.get("logical_agents") or {}).get(agent) or {}
    value = source.get(metric)
    censored = (source.get("metric_states") or {}).get(metric)
    if censored in ("censored", "missing", "not_applicable", "partial"):
        return {
            "value": value,
            "state": censored,
            "reason": f"metric_{censored}",
        }
    if not _numeric(value):
        return {"value": value, "state": "missing", "reason": "metric_missing"}
    status = run.get("status")
    if status not in TERMINAL_STATUSES:
        return {"value": value, "state": "partial", "reason": "run_not_terminal"}
    if kind == "duration" and status in ("system_failed", "system_timeout"):
        # A duration recorded before a later failure can still be complete.
        if censored != "observed":
            return {"value": value, "state": "partial", "reason": "duration_not_confirmed"}
    if kind == "observation":
        if status == "inconclusive":
            return {"value": value, "state": "partial", "reason": "inconclusive_run"}
        if agent is not None and source.get("observation_status") != "sufficient":
            return {"value": value, "state": "partial", "reason": "insufficient_observations"}
    return {"value": value, "state": "observed", "reason": None}


def pairing_mismatch(a: dict[str, Any], b: dict[str, Any]) -> list[str]:
    reasons = []
    if a.get("repeat") != b.get("repeat"):
        reasons.append("different_block")
    if a.get("seed") != b.get("seed"):
        reasons.append("different_seed")
    for field in ("pairing_sha256", "image_id", "commit"):
        if not a.get(field) or not b.get(field):
            reasons.append(f"{field}_missing")
        elif a.get(field) != b.get(field):
            reasons.append(f"{field}_mismatch")
    return reasons


def compare_runs(runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Paired descriptive differences; retain incomplete and failed runs."""
    blocks: dict[int, dict[str, dict[str, Any]]] = defaultdict(dict)
    for run in runs:
        blocks[int(run["repeat"])][run["condition"]] = run
    metrics: list[tuple[str, str, str | None]] = [
        (name, kind, None) for name, kind in COMPARISON_METRICS.items()
    ]
    for agent in ("A", "B"):
        metrics.extend(
            (name, kind, agent) for name, kind in LOGICAL_COMPARISON_METRICS.items()
        )
    out = []
    for repeat, pair in sorted(blocks.items()):
        selective = pair.get("selective", {})
        joint = pair.get("joint", {})
        mismatch = pairing_mismatch(selective, joint) if selective and joint else []
        for metric, kind, agent in metrics:
            a = metric_observation(selective, metric, kind, agent)
            b = metric_observation(joint, metric, kind, agent)
            reasons = list(mismatch)
            for condition, observation in (("selective", a), ("joint", b)):
                if observation["reason"]:
                    reasons.append(f"{condition}:{observation['reason']}")
            eligible = not reasons and _numeric(a["value"]) and _numeric(b["value"])
            out.append({
                "block_id": f"r{repeat:03d}",
                "repeat": repeat,
                "agent": agent,
                "metric": metric if agent is None else f"{agent}.{metric}",
                "metric_kind": kind,
                "selective_run_id": selective.get("run_id"),
                "joint_run_id": joint.get("run_id"),
                "selective_status": selective.get("status", "not_run"),
                "joint_status": joint.get("status", "not_run"),
                "selective": a["value"],
                "joint": b["value"],
                "selective_measurement": a["state"],
                "joint_measurement": b["state"],
                "eligible": eligible,
                "ineligibility_reason": ";".join(reasons) if reasons else None,
                "joint_minus_selective": b["value"] - a["value"] if eligible else None,
            })
    return out


METRIC_DEFINITIONS = {
    "individual_latency_ms": "HTTP round trip of a request containing one SAS item",
    "batch_latency_ms": "HTTP round trip of a request containing multiple SAS items",
    "phase_duration_s": "wall duration of the complete experimental phase",
    "outliers": "all observations retained",
    "continuity_windows": (
        "before: concurrent observation; during: intervention start until the last "
        "replacement completes authorization recovery (or the procedure ends if recovery "
        "is incomplete); post_validation: end of operational recovery until all post-replacement "
        "checks finish; after: final continuity observation. Only fully contained requests "
        "count as window observations; overlapping failures are also detected"
    ),
    "withdrawal_duration_s": "admission suspension until the previous container has stopped",
    "provisioning_duration_s": (
        "start of replacement provisioning until provisioning, including auxiliary registration, ends"
    ),
    "operational_recovery_s": (
        "intervention start until all previously registered and granted population devices "
        "have registrations and issued grants on the replacement; includes the separately "
        "recorded initial-state verification and excludes post-replacement validation"
    ),
    "authorization_recovery_s": (
        "intervention start until all previously authorized population devices are authorized "
        "on the replacement through successful initial Heartbeats"
    ),
    "post_replacement_validation_s": (
        "start to end of enforcement checks after replacement provisioning; excluded from recovery"
    ),
    "total_procedure_duration_s": (
        "intervention start until all replacements and post-replacement validation finish, "
        "excluding subsequent state snapshots and post-replacement observations"
    ),
    "parallel_aggregation": (
        "recovery uses the latest instance recovery timestamp minus the common intervention start; "
        "post-replacement validation is the span from the first validation start to the last "
        "validation end; parallel durations are never summed; aggregate withdrawal and "
        "provisioning durations are the longest corresponding individual durations"
    ),
    "planned_service_interruption_s": (
        "harness-known interval from closing admission until authorization recovery; "
        "0 for a preserved instance because no withdrawal was performed"
    ),
    "initial_state_verification_s": (
        "duration of the read-only SQLite inspection before registration; it is recorded "
        "separately and remains included in the elapsed recovery time experienced by devices"
    ),
    "replacement_identity": (
        "CBSD identifiers are deterministic and may be reused by a new generation; "
        "registration identity is distinguished by instance and generation, and grant "
        "identity by the server-issued grant identifier"
    ),
    "observed_unavailability": (
        "bounds derived from discrete independent probes; absence of observed failures "
        "does not establish that exact downtime is zero; endpoint and SAS observations "
        "are counted separately; an unsent SAS probe is an unobserved sample and does "
        "not contribute to SAS successes, failures, episodes or coverage"
    ),
    "temporal_coverage_fraction": (
        "logical-agent coverage is the span between the first and last valid SAS probes "
        "divided by the operational window; the overall probe-cycle coverage and endpoint "
        "coverage are recorded separately in availability"
    ),
    "population_operation": (
        "client-observed counts of registered and authorized population devices at each "
        "probe cycle, independent of endpoint and SAS service availability"
    ),
    "preserved_vs_reestablished": (
        "preserved registrations and grants retain the same identifiers on the same instance; "
        "reestablished registrations and grants are new server records for the same logical device"
    ),
    "authorization": (
        "a device is authorized only after a successful Heartbeat and while both grant and "
        "transmit expirations remain in the future"
    ),
    "missing_values": "unobserved metrics are null; interrupted durations are marked censored",
}

RETRYABLE_FAILURES = (
    "preparation", "harness", "interrupted", "infrastructure_timeout",
)
SYSTEM_FAILURES = ("measured_system", "system_timeout")
TERMINAL_STATUSES = (
    "completed", "completed_with_violations", "inconclusive",
    "system_failed", "system_timeout",
)
RESUME_POLICY = {
    "retryable_failure_classes": list(RETRYABLE_FAILURES),
    "retained_statuses": list(TERMINAL_STATUSES),
    "rule": (
        "Only preparation failures, harness failures, external interruptions and infrastructure "
        "timeouts are eligible for a new attempt, provided no measured-system failure was already "
        "recorded. System failures, system timeouts, violations, inconclusive observations and "
        "successful runs are retained. All attempts remain in history."
    ),
}


def resume_eligible(run: dict[str, Any]) -> bool:
    if run.get("status") in TERMINAL_STATUSES:
        return False
    if run.get("observed_system_failure"):
        return False
    return run.get("failure_class") in RETRYABLE_FAILURES


def duration(start: dict[str, Any] | None, end: dict[str, Any] | None) -> float | None:
    if not start or not end:
        return None
    return end["monotonic_s"] - start["monotonic_s"]


def compare_devices(
    before: dict[str, Any] | None, after: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """Compare explicit device snapshots in linear time, separating auxiliary devices."""
    if before is None or after is None:
        return None
    if "devices" not in before or "devices" not in after:
        return None
    same_instance = before.get("instance_id") == after.get("instance_id")
    result: dict[str, Any] = {}
    for group in ("population", "auxiliary"):
        def belongs(d: dict[str, Any]) -> bool:
            return (d["role"] == "population") == (group == "population")

        prior = [d for d in before["devices"] if belongs(d)]
        current = {
            (d["index"], d["serial"], d["role"]): d
            for d in after["devices"] if belongs(d)
        }
        counts = {
            "registered_before": 0,
            "authorized_before": 0,
            "active_grants_before": 0,
            "registrations_preserved": 0,
            "grants_preserved": 0,
            "registrations_reestablished": 0,
            "grants_reestablished": 0,
            "devices_reauthorized": 0,
            "devices_not_reauthorized": 0,
            "devices_requiring_reauthorization": 0,
            "authorizations_preserved": 0,
            "registered_after": 0,
            "active_grants_after": 0,
            "authorized_after": 0,
        }
        not_recovered: list[int] = []
        for d in current.values():
            counts["registered_after"] += int(bool(d["cbsd_id"]))
            counts["active_grants_after"] += int(d["grant_state"] == "ACTIVE")
            counts["authorized_after"] += int(d["authorization_state"] == "AUTHORIZED")
        for d in prior:
            now = current.get((d["index"], d["serial"], d["role"]))
            registered = bool(d["cbsd_id"])
            granted = d["grant_state"] == "ACTIVE" and bool(d["grant_id"])
            authorized = d["authorization_state"] == "AUTHORIZED"
            counts["registered_before"] += int(registered)
            counts["active_grants_before"] += int(granted)
            counts["authorized_before"] += int(authorized)
            if registered and now and now["cbsd_id"]:
                if same_instance and now["cbsd_id"] == d["cbsd_id"]:
                    counts["registrations_preserved"] += 1
                elif not same_instance:
                    counts["registrations_reestablished"] += 1
            if granted and now and now["grant_state"] == "ACTIVE" and now["grant_id"]:
                if same_instance and now["grant_id"] == d["grant_id"]:
                    counts["grants_preserved"] += 1
                elif now["grant_id"] != d["grant_id"]:
                    counts["grants_reestablished"] += 1
            if authorized:
                now_authorized = bool(now and now["authorization_state"] == "AUTHORIZED")
                if same_instance:
                    if now_authorized and now["grant_id"] == d["grant_id"]:
                        counts["authorizations_preserved"] += 1
                    else:
                        counts["devices_not_reauthorized"] += 1
                        not_recovered.append(d["index"])
                else:
                    counts["devices_requiring_reauthorization"] += 1
                    if now_authorized:
                        counts["devices_reauthorized"] += 1
                    else:
                        counts["devices_not_reauthorized"] += 1
                        not_recovered.append(d["index"])
        counts["devices_not_reauthorized_indices"] = not_recovered
        result[group] = counts
    return result


def availability_summary(
    probes: list[dict[str, Any]],
    start: float,
    end: float,
    *,
    probe_interval: float,
    min_observations: int,
) -> dict[str, Any]:
    """Summarize discrete probes. Bounds never claim an exact unavailability duration."""
    selected = sorted(
        (p for p in probes if within(p, start, end)),
        key=lambda p: p["start_monotonic_s"],
    )
    times = [start] + [
        (p["start_monotonic_s"] + p["end_monotonic_s"]) / 2.0 for p in selected
    ] + [end]
    gaps = [max(0.0, b - a) for a, b in zip(times, times[1:])]
    result: dict[str, Any] = {
        "probes": len(selected),
        "configured_probe_interval_s": probe_interval,
        "max_observation_gap_s": max(gaps) if gaps else None,
        "first_observation_offset_s": (
            selected[0]["start_monotonic_s"] - start if selected else None
        ),
        "last_observation_offset_s": (
            selected[-1]["end_monotonic_s"] - start if selected else None
        ),
        "window_duration_s": max(0.0, end - start),
        "temporal_coverage_fraction": (
            (selected[-1]["end_monotonic_s"] - selected[0]["start_monotonic_s"])
            / (end - start)
            if selected and end > start else (0.0 if not selected else None)
        ),
        "request_ids": [p.get("sequence") for p in selected],
    }
    result["sas_not_sent_no_registered_device"] = sum(
        p.get("sas_request_sent") is False
        and p.get("sas_error") == "no_registered_population_device"
        for p in selected
    )
    population_samples = [p for p in selected if "population_authorized" in p]
    result["population_operation"] = {
        "samples": len(population_samples),
        "without_registered_population": (
            sum(p.get("population_registered") == 0 for p in population_samples)
            if population_samples else None
        ),
        "without_authorized_population": (
            sum(p.get("population_authorized") == 0 for p in population_samples)
            if population_samples else None
        ),
        "minimum_registered": (
            min(p["population_registered"] for p in population_samples)
            if population_samples else None
        ),
        "minimum_authorized": (
            min(p["population_authorized"] for p in population_samples)
            if population_samples else None
        ),
    }
    for dimension in ("endpoint", "sas"):
        key = f"{dimension}_available"

        def observed(p: dict[str, Any]) -> bool:
            if dimension == "sas" and p.get("sas_request_sent") is False:
                return False
            return isinstance(p.get(key), bool)

        known = [p for p in selected if observed(p)]
        episodes = []
        i = 0
        while i < len(selected):
            if not observed(selected[i]) or selected[i].get(key) is not False:
                i += 1
                continue
            first = i
            while (
                i + 1 < len(selected) and observed(selected[i + 1])
                and selected[i + 1].get(key) is False
            ):
                i += 1
            last = i
            previous = next(
                (selected[j] for j in range(first - 1, -1, -1) if observed(selected[j])),
                None,
            )
            following = next(
                (selected[j] for j in range(last + 1, len(selected)) if observed(selected[j])),
                None,
            )
            lower = max(
                0.0,
                selected[last]["start_monotonic_s"] - selected[first]["end_monotonic_s"],
            )
            upper_start = previous["start_monotonic_s"] if previous else start
            upper_end = following["end_monotonic_s"] if following else end
            episodes.append({
                "first_unavailable_utc": selected[first].get("start_utc"),
                "last_unavailable_utc": selected[last].get("start_utc"),
                "lower_bound_s": lower,
                "upper_bound_s": max(0.0, upper_end - upper_start),
                "upper_start_monotonic_s": upper_start,
                "upper_end_monotonic_s": upper_end,
                "bounded_before": previous is not None and previous.get(key) is True,
                "bounded_after": following is not None and following.get(key) is True,
                "planned": all(p.get("planned_transition") for p in selected[first:last + 1]),
                "samples": last - first + 1,
            })
            i += 1
        unavailable = sum(p.get(key) is False for p in known)
        unexpected = sum(
            p.get(key) is False and not p.get("planned_transition") for p in known
        )
        sufficient = len(known) >= min_observations
        if unavailable:
            status = "unavailability_observed"
        elif sufficient:
            status = "no_failure_observed"
        else:
            status = "insufficient_data"
        dim_times = [start] + [
            (p["start_monotonic_s"] + p["end_monotonic_s"]) / 2.0 for p in known
        ] + [end]
        # Merge overlapping uncertainty intervals caused by unobserved samples.
        upper_total = 0.0
        covered_until = start
        for e in episodes:
            lo = max(covered_until, e["upper_start_monotonic_s"])
            hi = e["upper_end_monotonic_s"]
            upper_total += max(0.0, hi - lo)
            covered_until = max(covered_until, hi)
        result[dimension] = {
            "status": status,
            "valid_observations": len(known),
            "unobserved_samples": len(selected) - len(known),
            "available_samples": sum(p.get(key) is True for p in known),
            "unavailable_samples": unavailable if known else None,
            "unexpected_unavailable_samples": unexpected if known else None,
            "sufficient_observations": sufficient,
            "max_observation_gap_s": max(
                max(0.0, b - a) for a, b in zip(dim_times, dim_times[1:])
            ),
            "temporal_coverage_fraction": (
                (known[-1]["end_monotonic_s"] - known[0]["start_monotonic_s"])
                / (end - start)
                if known and end > start else (0.0 if not known else None)
            ),
            "episodes": episodes,
            "observed_unavailability_lower_bound_s": (
                sum(e["lower_bound_s"] for e in episodes) if unavailable else None
            ),
            "observed_unavailability_upper_bound_s": upper_total if unavailable else None,
            "exact_unavailability_s": None,
        }
    return result
