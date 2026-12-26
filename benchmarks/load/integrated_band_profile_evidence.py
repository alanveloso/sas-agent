"""Incremental evidence recording and offline metrics for integrated BandProfile runs."""

from __future__ import annotations

import csv
import json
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

from common import percentile, sha256_file  # noqa: E402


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
    if not after.get("running", False):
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
    status = "fail" if failures else ("inconclusive" if insufficient else "pass")
    return {
        "status": status,
        "failures": sorted(set(failures)),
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


def compare_runs(runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Paired descriptive differences; retain incomplete and failed runs."""
    blocks: dict[int, dict[str, dict[str, Any]]] = defaultdict(dict)
    for run in runs:
        blocks[int(run["repeat"])][run["condition"]] = run
    metrics = (
        "restarted_instances",
        "affected_devices",
        "grants_to_reestablish",
        "grants_reestablished",
        "intervention_duration_s",
        "recovery_s",
        "unaffected_downtime_s",
    )
    out = []
    for repeat, pair in sorted(blocks.items()):
        selective = pair.get("selective", {})
        joint = pair.get("joint", {})
        for metric in metrics:
            a = (selective.get("intervention") or {}).get(metric)
            b = (joint.get("intervention") or {}).get(metric)
            out.append({
                "repeat": repeat,
                "metric": metric,
                "selective_run_id": selective.get("run_id"),
                "joint_run_id": joint.get("run_id"),
                "selective_status": selective.get("status", "not_run"),
                "joint_status": joint.get("status", "not_run"),
                "selective": a,
                "joint": b,
                "joint_minus_selective": (
                    b - a if isinstance(a, (int, float)) and isinstance(b, (int, float))
                    else None
                ),
            })
    return out
