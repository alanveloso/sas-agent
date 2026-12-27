#!/usr/bin/env python3
"""Integrated management scenario with independent Docker SAS Agents and BandProfiles.

All measured SAS operations use the real application over mTLS. The harness is
an external experimental manager; it does not migrate state or reload profiles.
"""

from __future__ import annotations

import argparse
import copy
import json
import random
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

LOAD_DIR = Path(__file__).resolve().parent
ROOT = LOAD_DIR.parents[1]
for _p in (str(ROOT), str(LOAD_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import httpx  # noqa: E402

from benchmarks.load import lifecycle_decomp_bench as ldb  # noqa: E402
from benchmarks.load.common import (  # noqa: E402
    DockerRunSpec,
    build_mtls_context,
    capture_manifest,
    chunked,
    docker_run,
    docker_stats_sample_many,
    image_digest,
    new_run_id,
    sha256_file,
    wait_http_200,
    wait_thermal_gate,
)
from benchmarks.load.integrated_band_profile_evidence import (  # noqa: E402
    METRIC_DEFINITIONS,
    RESUME_POLICY,
    SYSTEM_FAILURES,
    TERMINAL_STATUSES,
    Recorder,
    availability_summary,
    compare_devices,
    duration,
    metric_observation,
    resume_eligible,
    assess_continuity,
    atomic_json,
    checksums,
    compare_runs,
    memory_metrics,
    parse_time,
    request_metrics,
    stamp,
    summarize_requests,
    within,
    write_csv,
)
from benchmarks.load.integrated_band_profile_plan import (  # noqa: E402
    AGENTS,
    CONDITIONS,
    FCC_MAX_EIRP,
    PHASES,
    ProfileSpec,
    ResourcePlan,
    bind_vector,
    build_schedule,
    build_vectors,
    canonical_hash,
    channels,
    common_power,
    default_config,
    plan_resources,
    resource_dict,
    schedule_key,
    validate_config,
)

EXPERIMENT = "integrated_band_profile"
OWNER_LABEL = "sas-agent.integrated.run"

ATTRIBUTION = {
    "band_profile": [
        "declarative independent configuration",
        "profile-specific spectrum, power and raster decisions",
        "heterogeneous scopes using the same code and image",
    ],
    "execution_infrastructure": [
        "separate processes and containers",
        "separate SQLite volumes and ports",
        "concurrent execution",
        "process isolation during container replacement",
    ],
    "combined": [
        "selective replacement combines immutable per-instance BandProfiles "
        "with independently managed containers",
    ],
    "limitations": [
        "The joint condition is an experimental comparison strategy, not an inherent "
        "limitation of conventional SAS deployments.",
        "All instances use the existing laboratory mTLS client credentials; instance "
        "identity refers to container, port, profile and storage identity.",
        "Stopping a container establishes endpoint unavailability only; it does not "
        "revoke or expire previously issued grants.",
        "Grant accepts in-band requests that are not aligned to the raster; the raster "
        "is observed through Spectrum Inquiry channelization.",
        "No state migration, hot reload or automatic grant transfer is performed.",
        "No dedicated resource quotas are imposed; resource isolation is not separately "
        "quantified by this scenario.",
    ],
}

DB_READ_SCRIPT = r"""
import json, sqlite3, sys
c = sqlite3.connect("file:" + sys.argv[1] + "?mode=ro", uri=True, timeout=5)
try:
    c.execute("BEGIN")
    regs = [r[0] for r in c.execute("SELECT cbsd_id FROM cbsds ORDER BY cbsd_id")]
    grants = {}
    details = {}
    for gid, cid, low, high, exp, tx, authorized, source in c.execute(
        "SELECT grant_id,cbsd_id,low_frequency,high_frequency,grant_expire_time,"
        "transmit_expire_time,authorized,authorization_source_id "
        "FROM grants WHERE terminated=0 ORDER BY grant_id"
    ):
        grants[gid] = cid
        details[gid] = {
            "low_hz": low, "high_hz": high, "grant_expire_time": exp,
            "transmit_expire_time": tx, "authorized": bool(authorized),
            "authorization_source_id": source,
        }
    all_grants = [r[0] for r in c.execute("SELECT grant_id FROM grants ORDER BY grant_id")]
    print(json.dumps({
        "registrations": regs, "grants": grants, "grant_details": details,
        "all_grant_ids": all_grants,
    }))
finally:
    c.close()
"""


class PreparationError(RuntimeError):
    pass


class SystemFailure(RuntimeError):
    pass


class RunTimeout(TimeoutError):
    pass


class SystemTimeout(TimeoutError):
    pass


class InfrastructureTimeout(TimeoutError):
    pass


def classify_failure(exc: BaseException) -> str:
    if isinstance(exc, KeyboardInterrupt):
        return "interrupted"
    if isinstance(exc, (SystemTimeout, httpx.TimeoutException)):
        return "system_timeout"
    if isinstance(exc, (InfrastructureTimeout, subprocess.TimeoutExpired)):
        return "infrastructure_timeout"
    if isinstance(exc, PreparationError):
        return "preparation"
    if isinstance(exc, SystemFailure):
        return "measured_system"
    if isinstance(exc, RunTimeout):
        # The predefined experimental time budget expired. Retain this outcome
        # rather than automatically replacing it with another attempt.
        return "system_timeout"
    if isinstance(exc, TimeoutError):
        return "infrastructure_timeout"
    return "harness"


def preparation_failure(message: str, exc: BaseException) -> Exception:
    if isinstance(exc, (subprocess.TimeoutExpired, InfrastructureTimeout)):
        return InfrastructureTimeout(message)
    return PreparationError(message)


@dataclass
class Device:
    index: int
    serial: str
    role: str = "population"
    cbsd_id: str | None = None
    registered_id: str | None = None
    grant_id: str | None = None
    state: str = "UNREGISTERED"
    active: bool = False
    busy: bool = False
    heartbeat_interval: float | None = None
    grant_expire: datetime | None = None
    transmit_expire: datetime | None = None
    next_due: float | None = None
    heartbeat_seq: int = 0
    low: int = 0
    high: int = 0


@dataclass
class Instance:
    resource: ResourcePlan
    profile: ProfileSpec
    population: int
    client: Any = None
    container_id: str | None = None
    devices: dict[int, Device] = field(default_factory=dict)
    admission: bool = True
    hb_enabled: bool = False
    probes_enabled: bool = False
    retired: bool = False
    stopped: bool = False
    tasks: int = 0
    threads: list[threading.Thread] = field(default_factory=list)
    timing: dict[str, Any] = field(default_factory=dict)
    baseline_container: dict[str, Any] = field(default_factory=dict)
    lock: Any = field(default_factory=lambda: threading.Condition(threading.RLock()))
    probe_wakeup: Any = field(default_factory=threading.Event)
    transition_complete: bool = False
    reported_expirations: set[str] = field(default_factory=set)

    @property
    def agent(self) -> str:
        return self.resource.agent

    @property
    def base(self) -> str:
        return f"https://127.0.0.1:{self.resource.port}"

    def identity(self) -> dict[str, Any]:
        return {
            "agent": self.agent,
            "instance_id": self.resource.instance_id,
            "generation": self.resource.generation,
            "profile_id": self.profile.profile_id,
        }


def safe_output(path: Path, certs: Path | None = None) -> Path:
    out = path.expanduser().resolve()
    published = (ROOT / "evidence" / "experiments").resolve()
    if out == published or published in out.parents:
        raise PreparationError(f"refusing to write into published evidence: {out}")
    if certs is not None:
        c = certs.expanduser().resolve()
        if out == c or c in out.parents:
            raise PreparationError("output directory must be separate from certificates")
    return out


def schedule_next(
    *,
    sent: float,
    received: float,
    interval: float,
    transmit_expire: datetime | None,
    grant_expire: datetime | None,
    wall_now: datetime,
    safety_margin: float,
) -> tuple[float, str]:
    """Schedule from the interval returned by the server, capped by returned expirations."""
    due = sent + interval
    reason = "server_heartbeat_interval"
    margin = min(safety_margin, interval / 4.0)
    if transmit_expire is not None:
        remaining = (transmit_expire - wall_now).total_seconds()
        margin = min(margin, max(0.0, remaining) / 4.0)
        limit = received + remaining - margin
        if limit < due:
            due = limit
            reason = "transmit_expiration"
    if grant_expire is not None:
        remaining = (grant_expire - wall_now).total_seconds()
        # Request renewal before the grant expires.
        limit = received + remaining - min(safety_margin, max(0.0, remaining) / 4.0)
        if limit < due:
            due = limit
            reason = "grant_expiration"
    return max(received, due), reason


class DockerResources:
    """Track and remove only Docker resources labelled with this run's identifier."""

    def __init__(self, run_id: str, timeout: float, recorder: Recorder) -> None:
        self.run_id = run_id
        self.timeout = timeout
        self.rec = recorder
        self.lock = threading.RLock()
        self.containers: list[str] = []
        self.volumes: list[str] = []
        self.networks: list[str] = []

    def command(self, args: list[str], *, check: bool = True,
                timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        proc = subprocess.run(
            ["docker", *args],
            check=False,
            capture_output=True,
            text=True,
            timeout=self.timeout if timeout is None else timeout,
        )
        if check and proc.returncode != 0:
            raise RuntimeError(
                f"docker {' '.join(args[:2])} failed ({proc.returncode}): {proc.stderr.strip()}"
            )
        return proc

    def inspect(self, kind: str, name: str, *, missing_ok: bool = False) -> dict[str, Any] | None:
        proc = self.command([kind, "inspect", name], check=False)
        if proc.returncode != 0:
            if missing_ok:
                # Distinguish absence from a Docker daemon failure.
                listing = {
                    "container": ["container", "ls", "-a", "--filter", f"name=^/{name}$",
                                  "--format", "{{.Names}}"],
                    "volume": ["volume", "ls", "--filter", f"name={name}",
                               "--format", "{{.Name}}"],
                    "network": ["network", "ls", "--filter", f"name={name}",
                                "--format", "{{.Name}}"],
                }[kind]
                found = self.command(listing).stdout.splitlines()
                if name not in found:
                    return None
            raise RuntimeError(f"docker {kind} inspect {name} failed: {proc.stderr.strip()}")
        data = json.loads(proc.stdout)
        if not data:
            raise RuntimeError(f"empty docker inspection for {kind} {name}")
        return data[0]

    @staticmethod
    def labels(kind: str, data: dict[str, Any]) -> dict[str, str]:
        if kind == "container":
            return (data.get("Config") or {}).get("Labels") or {}
        return data.get("Labels") or {}

    def owned(self, kind: str, name: str, *, missing_ok: bool = False) -> dict[str, Any] | None:
        data = self.inspect(kind, name, missing_ok=missing_ok)
        if data is not None and self.labels(kind, data).get(OWNER_LABEL) != self.run_id:
            raise RuntimeError(f"refusing to operate on unowned {kind}: {name}")
        return data

    def create_network(self) -> str:
        name = f"sas-ibp-{self.run_id}-net"
        if self.inspect("network", name, missing_ok=True) is not None:
            raise PreparationError(f"network already exists: {name}")
        with self.lock:
            self.networks.append(name)
        self.command(["network", "create", "--label", f"{OWNER_LABEL}={self.run_id}", name])
        return name

    def create_volume(self, resource: ResourcePlan) -> None:
        for kind, name in (("volume", resource.volume), ("container", resource.container)):
            if self.inspect(kind, name, missing_ok=True) is not None:
                raise PreparationError(f"{kind} already exists: {name}")
        with self.lock:
            self.volumes.append(resource.volume)
            self.containers.append(resource.container)
        args = ["volume", "create"]
        for k, v in resource.labels.items():
            args += ["--label", f"{k}={v}"]
        self.command([*args, resource.volume])

    def stop(self, inst: Instance, stop_timeout: int) -> dict[str, Any]:
        self.owned("container", inst.resource.container)
        self.command(
            ["container", "stop", "--time", str(stop_timeout), inst.resource.container],
            timeout=self.timeout + stop_timeout,
        )
        data = self.owned("container", inst.resource.container)
        assert data is not None
        return data

    def remove(self, kind: str, name: str) -> None:
        data = self.owned(kind, name, missing_ok=True)
        if data is None:
            return
        if kind == "container":
            self.command(["container", "rm", "-f", "-v", data["Id"]])
        else:
            self.command([kind, "rm", name])

    def cleanup(self) -> list[str]:
        errors = []
        for kind, names in (
            ("container", self.containers),
            ("volume", self.volumes),
            ("network", self.networks),
        ):
            for name in reversed(list(names)):
                try:
                    self.remove(kind, name)
                    names.remove(name)
                    self.rec.event("cleanup_removed", resource_type=kind, resource=name)
                except Exception as exc:  # noqa: BLE001
                    msg = f"{kind} {name}: {type(exc).__name__}: {exc}"
                    errors.append(msg)
                    self.rec.failure("cleanup", msg)
        return errors


def container_configuration(data: dict[str, Any]) -> dict[str, Any]:
    cfg = data.get("Config") or {}
    host = data.get("HostConfig") or {}
    env = {}
    for entry in cfg.get("Env") or []:
        key, _, value = entry.partition("=")
        if key in (
            "BAND_PROFILE", "BAND_PROFILE_FILE", "BAND_LOW", "BAND_HIGH",
            "SAS_DATABASE_PATH", "DATABASE_URL", "SAS_TLS_CLIENT_AUTH", "SAS_TIMING",
        ):
            env[key] = value
    mounts = sorted(
        [
            {
                "type": m.get("Type"),
                "name": m.get("Name"),
                "source": m.get("Source"),
                "destination": m.get("Destination"),
                "rw": m.get("RW"),
            }
            for m in data.get("Mounts") or []
        ],
        key=lambda m: str(m["destination"]),
    )
    return {
        "image_id": data.get("Image"),
        "environment": env,
        "mounts": mounts,
        "port_bindings": host.get("PortBindings"),
        "network_mode": host.get("NetworkMode"),
        "restart_policy": host.get("RestartPolicy"),
        "memory_limit_bytes": host.get("Memory"),
        "nano_cpus": host.get("NanoCpus"),
        "command": cfg.get("Cmd"),
    }


def has_system_observation(
    requests: list[dict[str, Any]],
    checks: list[dict[str, Any]],
    failures: list[dict[str, Any]],
    availability: list[dict[str, Any]],
) -> bool:
    """Identify recorded evidence of a failure in the evaluated system."""
    for r in requests:
        if r.get("deadline_violation_count"):
            return True
        if not r.get("sent", True):
            continue
        if r.get("success") or r.get("expected_rejection"):
            continue
        if r.get("planned_unavailable_probe") and r.get("error_type") == "transport":
            continue
        if r.get("purpose") == "state_preparation":
            # Administrative preparation errors are classified by the exception
            # raised during provisioning.
            continue
        return True
    if any(c.get("status") == "fail" and c.get("attribution") != "harness" for c in checks):
        return True
    if any(f.get("category") in SYSTEM_FAILURES for f in failures):
        return True
    return any(
        not p.get("planned_transition")
        and (
            p.get("endpoint_available") is False
            or (p.get("sas_request_sent") is not False and p.get("sas_available") is False)
        )
        for p in availability
    )


class IntegratedRun:
    def __init__(
        self,
        *,
        config: dict[str, Any],
        profiles: dict[str, ProfileSpec],
        vectors: list[dict[str, Any]],
        item: dict[str, Any],
        directory: Path,
        certs: Path,
        ctx: Any,
        image_id: str,
        run_id: str | None = None,
    ) -> None:
        self.config = config
        self.profiles = profiles
        self.vectors = vectors
        self.item = item
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=False)
        self.certs = certs
        self.ctx = ctx
        self.image_id = image_id
        self.run_id = run_id or new_run_id()
        self.rec = Recorder(directory, {
            "experiment_id": EXPERIMENT,
            "run_id": self.run_id,
            "repeat": item["repeat"],
            "order_in_block": item["order_in_block"],
            "condition": item["condition"],
            "seed": item["seed"],
            "warmup": 0,
        })
        self.docker = DockerResources(self.run_id, config["docker_timeout_sec"], self.rec)
        self.resources = plan_resources(self.run_id, directory, config)
        self.current: dict[str, Instance] = {}
        self.all_instances: list[Instance] = []
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.network: str | None = None
        self.sampler: threading.Thread | None = None
        self.phase_index = -1
        self.phase_records: list[dict[str, Any]] = []
        self.intervention: dict[str, Any] = {}
        self.continuity: dict[str, Any] = {}
        self.power = common_power(profiles)
        self.deadline = time.perf_counter() + config["run_timeout_sec"]
        self.deadline_reported = False
        self.availability_threads: list[threading.Thread] = []
        self.availability_stop = threading.Event()
        self.procedure: dict[str, dict[str, Any]] = {}
        self.provenance: dict[str, Any] = {}

    # ---------- infrastructure ----------

    def check_deadline(self) -> None:
        if time.perf_counter() > self.deadline:
            raise RunTimeout("run timeout exceeded")

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        expected = self.phase_index + 1
        if expected >= len(PHASES) or PHASES[expected] != name:
            raise RuntimeError(f"invalid phase transition to {name}")
        self.check_deadline()
        self.phase_index = expected
        start = stamp()
        with self.rec.lock:
            self.rec.phase = name
        record = {"phase": name, "start": start, "status": "running"}
        self.phase_records.append(record)
        self.rec.event("phase_start", phase_name=name)
        try:
            yield
            self.check_deadline()
            record["status"] = "completed"
        except BaseException:
            record["status"] = "incomplete"
            raise
        finally:
            end = stamp()
            record["end"] = end
            record["duration_s"] = end["monotonic_s"] - start["monotonic_s"]
            self.rec.event("phase_end", phase_name=name, status=record["status"],
                           duration_s=record["duration_s"])

    def parallel(self, fn: Callable[[Any], Any], values: list[Any]) -> list[Any]:
        if not values:
            return []
        with ThreadPoolExecutor(max_workers=len(values)) as pool:
            futures = [pool.submit(fn, v) for v in values]
            results, errors = [], []
            for future in futures:
                try:
                    results.append(future.result())
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)
            if errors:
                # Preserve a measured-system failure even if another parallel task
                # failed for a retryable reason.
                primary = next(
                    (e for e in errors if classify_failure(e) in SYSTEM_FAILURES),
                    errors[0],
                )
                for extra in errors:
                    if extra is not primary:
                        self.rec.failure(
                            classify_failure(extra),
                            f"parallel operation: {type(extra).__name__}: {extra}",
                        )
                raise primary
            return results

    def new_instance(self, agent: str, generation: int) -> Instance:
        key = "C_replacement" if agent == "C" and generation == 1 else agent
        inst = Instance(
            resource=self.resources[f"{agent}{generation}"],
            profile=self.profiles[key],
            population=self.config["populations"][agent],
        )
        seed = self.item["seed"]
        for i in range(inst.population):
            inst.devices[i] = Device(i, f"ibp_{seed}_{agent}_{i:05d}")
        inst.devices[-1] = Device(-1, f"ibp_{seed}_{agent}_probe", role="probe")
        inst.devices[-2] = Device(-2, f"ibp_{seed}_{agent}_isolation", role="isolation")
        inst.devices[-3] = Device(-3, f"ibp_{seed}_shared_isolation", role="isolation")
        with self.lock:
            self.all_instances.append(inst)
            self.current[agent] = inst
        return inst

    # ---------- protocol ----------

    def request(
        self,
        inst: Instance,
        operation: str,
        items: list[dict[str, Any]],
        *,
        purpose: str,
        expected: list[int] | None = None,
        source: Instance | None = None,
        retired_probe: bool = False,
        timing: list[dict[str, Any]] | None = None,
        extra: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        expected = [0] * len(items) if expected is None else list(expected)
        if len(expected) != len(items):
            raise ValueError("expected response count differs from request count")
        base_row: dict[str, Any] = {
            **inst.identity(),
            "source_instance_id": source.resource.instance_id if source else inst.resource.instance_id,
            "operation": operation,
            "purpose": purpose,
            "item_count": len(items),
            "latency_kind": "individual" if len(items) == 1 else "batch",
            "request_items": copy.deepcopy(items),
            "expected_codes": expected,
            "endpoint": inst.base,
            **(extra or {}),
        }
        with inst.lock:
            blocked = False
            if not retired_probe:
                if inst.stopped:
                    blocked = True
                elif not inst.admission and operation in ("registration", "grant"):
                    blocked = True
            if not blocked:
                inst.tasks += 1
        if blocked:
            row = self.rec.append("requests", {
                **base_row, "sent": False, "success": False,
                "error_type": "harness_admission_closed", "latency_ms": None,
                "http_status": None, "response_codes": [],
            })
            return [], row

        start = stamp()
        with self.rec.lock:
            phase = self.rec.phase
        status = None
        responses: list[dict[str, Any]] = []
        error = ""
        error_type = ""
        raw_body: Any = None
        server_timing: dict[str, Any] = {}
        try:
            try:
                if operation == "admin":
                    path = str((extra or {})["admin_path"])
                    resp = inst.client.post(f"{inst.base}{path}", json=items[0])
                else:
                    resp = inst.client.post(
                        f"{inst.base}/v1.2/{operation}",
                        json={f"{operation}Request": items},
                    )
                end_mono = time.perf_counter()
                status = resp.status_code
                server_timing = ldb._parse_timing(resp)
                if resp.content:
                    try:
                        raw_body = resp.json()
                    except ValueError:
                        raw_body = resp.text[:2000]
                if operation == "admin":
                    pass
                elif 200 <= status < 300:
                    candidate = raw_body.get(f"{operation}Response") if isinstance(raw_body, dict) else None
                    if (
                        not isinstance(candidate, list)
                        or len(candidate) != len(items)
                        or any(
                            not isinstance(r, dict)
                            or not isinstance(r.get("response"), dict)
                            or not isinstance(r["response"].get("responseCode"), int)
                            for r in candidate
                        )
                    ):
                        error_type = "protocol"
                        error = "malformed SAS response or mismatched item count"
                    else:
                        responses = candidate
            except httpx.TimeoutException as exc:
                end_mono = time.perf_counter()
                error_type, error = "timeout", f"{type(exc).__name__}: {exc}"
            except httpx.TransportError as exc:
                end_mono = time.perf_counter()
                error_type, error = "transport", f"{type(exc).__name__}: {exc}"

            codes = [r["response"]["responseCode"] for r in responses]
            http_ok = status is not None and 200 <= status < 300
            if operation == "admin":
                success = http_ok and not error_type
            else:
                success = http_ok and not error_type and len(codes) == len(items) and all(
                    c == 0 for c in codes
                )
            matches = (
                http_ok and not error_type and codes == expected
                if operation != "admin" else success
            )
            expected_rejection = bool(
                matches and codes and any(c != 0 for c in codes)
                and all(c != 0 for c in codes)
            )
            end_wall = datetime.now(timezone.utc)
            late_count = 0
            deadline_count = 0
            timing_rows = []
            for t in timing or []:
                t = dict(t)
                scheduled = t.get("scheduled_monotonic_s")
                if scheduled is not None:
                    lateness = max(0.0, (start["monotonic_s"] - scheduled) * 1000.0)
                    t["lateness_ms"] = lateness
                    t["late"] = lateness > self.config["late_threshold_ms"]
                    late_count += int(t["late"])
                violations = []
                sent_wall = parse_time(start["timestamp_utc"])
                for name in ("previous_transmit_expire", "previous_grant_expire"):
                    deadline = parse_time(t.get(name))
                    if deadline is not None and end_wall >= deadline:
                        violations.append({
                            "deadline": name,
                            "sent_after": bool(sent_wall and sent_wall >= deadline),
                            "completed_after": True,
                        })
                t["violations"] = violations
                deadline_count += int(bool(violations))
                timing_rows.append(t)

            with self.rec.lock:
                end_phase = self.rec.phase
            row = self.rec.append("requests", {
                **base_row,
                "phase": phase,
                "end_phase": end_phase,
                "start_utc": start["timestamp_utc"],
                "start_monotonic_s": start["monotonic_s"],
                "end_monotonic_s": end_mono,
                "sent": True,
                "latency_ms": (end_mono - start["monotonic_s"]) * 1000.0,
                "http_status": status,
                "response_codes": codes,
                "response_items": responses,
                "response_body": raw_body if not responses else None,
                "server_timing": server_timing,
                "success": bool(success),
                "matches_expected": bool(matches),
                "expected_rejection": expected_rejection,
                "success_count": sum(c == 0 for c in codes) if http_ok else 0,
                "sas_failure_count": sum(c != 0 for c in codes),
                "unexpected_sas_failure_count": sum(
                    c != 0 and c != expected[i] for i, c in enumerate(codes)
                ),
                "error_type": error_type,
                "error": error,
                "heartbeat_timing": timing_rows,
                "late_count": late_count,
                "deadline_violation_count": deadline_count,
                "planned_unavailable_probe": retired_probe,
            })
            return responses, row
        finally:
            with inst.lock:
                inst.tasks -= 1
                inst.lock.notify_all()

    def simple(self, inst: Instance, op: str, item: dict[str, Any], purpose: str,
               expected: int = 0, **kwargs: Any) -> tuple[dict[str, Any], dict[str, Any]]:
        responses, row = self.request(
            inst, op, [item], purpose=purpose, expected=[expected], **kwargs
        )
        return (responses[0] if responses else {}), row

    def inquiry_item(self, inst: Instance, cbsd_id: str) -> dict[str, Any]:
        low, high = channels(inst.profile.normalized)[0]
        return {
            "cbsdId": cbsd_id,
            "inquiredSpectrum": [{"lowFrequency": low, "highFrequency": high}],
        }

    def grant_item(self, inst: Instance, device: Device) -> dict[str, Any]:
        available = channels(inst.profile.normalized)
        offset = random.Random(
            f"{self.item['seed']}:{inst.agent}"
        ).randrange(len(available))
        low, high = available[(max(device.index, 0) + offset) % len(available)]
        device.low, device.high = low, high
        item = ldb._grant_item(str(device.cbsd_id), low, high)
        item["operationParam"]["maxEirp"] = self.power
        return item

    def registration_item(self, inst: Instance, device: Device) -> dict[str, Any]:
        item = ldb._registration_item(
            inst.profile.normalized, "ibp_fcc", "ibp_operator", device.serial
        )
        # Omit device-specific capability so the profile itself determines the limit.
        item["installationParam"].pop("eirpCapability", None)
        return item

    def register(self, inst: Instance, devices: list[Device], purpose: str) -> None:
        for chunk in chunked(devices, self.config["batch_size"]):
            self.check_deadline()
            responses, row = self.request(
                inst, "registration",
                [self.registration_item(inst, d) for d in chunk],
                purpose=purpose,
            )
            for d, response in zip(chunk, responses):
                if response["response"]["responseCode"] == 0 and response.get("cbsdId"):
                    with inst.lock:
                        d.cbsd_id = response["cbsdId"]
                        d.registered_id = response["cbsdId"]
                        d.state = "REGISTERED"
                    if "first_sas" not in inst.timing:
                        inst.timing["first_sas"] = {
                            "timestamp_utc": row["timestamp_utc"],
                            "monotonic_s": row["end_monotonic_s"],
                        }
                        inst.timing["first_sas_s"] = (
                            row["end_monotonic_s"] - inst.timing["start"]["monotonic_s"]
                        )
                        self.rec.event("first_valid_sas_operation", inst,
                                       request_id=row["sequence"])

    def grant(self, inst: Instance, devices: list[Device], purpose: str) -> None:
        registered = [d for d in devices if d.cbsd_id]
        for chunk in chunked(registered, self.config["batch_size"]):
            self.check_deadline()
            responses, row = self.request(
                inst, "grant", [self.grant_item(inst, d) for d in chunk], purpose=purpose
            )
            with inst.lock:
                for d, response in zip(chunk, responses):
                    if response["response"]["responseCode"] != 0:
                        continue
                    interval = response.get("heartbeatInterval")
                    expire = parse_time(response.get("grantExpireTime"))
                    if not response.get("grantId") or not interval or interval <= 0 or expire is None:
                        self.rec.failure("measured_system", "grant response lacks authorization fields",
                                         inst, request_id=row["sequence"])
                        if response.get("grantId"):
                            d.grant_id = response["grantId"]
                            d.active = True
                            d.state = "INVALID_RESPONSE"
                        continue
                    d.grant_id = response["grantId"]
                    d.active = True
                    d.state = "GRANTED"
                    d.heartbeat_interval = float(interval)
                    d.grant_expire = expire
                    d.transmit_expire = None

    def heartbeat(self, inst: Instance, devices: list[Device], purpose: str,
                  *, initial: bool = False) -> dict[str, Any]:
        items, timings = [], []
        now = datetime.now(timezone.utc)
        for d in devices:
            item: dict[str, Any] = {
                "cbsdId": d.cbsd_id,
                "grantId": d.grant_id,
                "operationState": d.state,
            }
            if d.grant_expire is not None:
                horizon = float(d.heartbeat_interval or 1) + self.config["heartbeat_safety_margin_sec"]
                if (d.grant_expire - now).total_seconds() <= horizon:
                    item["grantRenew"] = True
            items.append(item)
            timings.append({
                "device_index": d.index,
                "scheduled_monotonic_s": None if initial else d.next_due,
                "previous_transmit_expire": (
                    d.transmit_expire.isoformat() if d.transmit_expire else None
                ),
                "previous_grant_expire": (
                    d.grant_expire.isoformat() if d.grant_expire else None
                ),
                "heartbeat_seq": d.heartbeat_seq + 1,
            })
        responses, row = self.request(
            inst, "heartbeat", items, purpose=purpose, timing=timings
        )
        received = row.get("end_monotonic_s", time.perf_counter())
        sent = row.get("start_monotonic_s", received)
        wall = datetime.now(timezone.utc)
        with inst.lock:
            for i, d in enumerate(devices):
                d.heartbeat_seq += 1
                response = responses[i] if i < len(responses) else None
                code = response["response"]["responseCode"] if response else None
                if code == 0 and row.get("http_status") == 200:
                    tx = parse_time(response.get("transmitExpireTime"))
                    interval = response.get("heartbeatInterval")
                    if tx is None or not isinstance(interval, (int, float)) or interval <= 0:
                        self.rec.failure(
                            "measured_system", "heartbeat response lacks valid timing fields",
                            inst, request_id=row["sequence"],
                        )
                        d.active = False
                        d.state = "INVALID_RESPONSE"
                        continue
                    d.state = "AUTHORIZED"
                    d.transmit_expire = tx
                    d.heartbeat_interval = float(interval)
                    renewed = parse_time(response.get("grantExpireTime"))
                    if renewed is not None:
                        d.grant_expire = renewed
                    d.next_due, _ = schedule_next(
                        sent=sent,
                        received=received,
                        interval=float(interval),
                        transmit_expire=tx,
                        grant_expire=d.grant_expire,
                        wall_now=wall,
                        safety_margin=self.config["heartbeat_safety_margin_sec"],
                    )
                elif code in (103, 500):
                    expired = d.grant_expire is not None and wall >= d.grant_expire
                    self.rec.event(
                        "grant_expired" if expired else "grant_no_longer_valid",
                        inst, grant_id=d.grant_id, response_code=code,
                        request_id=row["sequence"],
                    )
                    d.active = False
                    d.state = "EXPIRED" if expired else "TERMINATED"
                    d.next_due = None
                else:
                    # Retain the failure and retry without replacing the grant.
                    d.next_due = received + min(2.0, float(d.heartbeat_interval or 2.0))
        return row

    # ---------- background work ----------

    def start_heartbeats(self, inst: Instance) -> None:
        population = [d for d in inst.devices.values() if d.role == "population" and d.active]
        rng = random.Random(f"{self.item['seed']}:{inst.agent}:heartbeat")
        order = list(population)
        rng.shuffle(order)
        now = time.perf_counter()
        with inst.lock:
            for n, d in enumerate(order):
                if d.next_due is None:
                    continue
                span = max(0.0, d.next_due - now)
                # Initial distribution only; subsequent sends follow server intervals.
                d.next_due = now + span * (n + 1) / len(order)
            inst.hb_enabled = True
        for worker in range(self.config["heartbeat_workers"]):
            thread = threading.Thread(
                target=self._heartbeat_loop, args=(inst,),
                name=f"ibp-hb-{inst.resource.instance_id}-{worker}", daemon=True,
            )
            inst.threads.append(thread)
            thread.start()

    def _heartbeat_loop(self, inst: Instance) -> None:
        try:
            while not self.stop_event.is_set():
                selected: list[Device] = []
                with inst.lock:
                    if inst.retired:
                        return
                    if inst.hb_enabled:
                        now = time.perf_counter()
                        due = [
                            d for d in inst.devices.values()
                            if d.role == "population" and d.active and not d.busy
                            and d.next_due is not None and d.next_due <= now
                        ]
                        due.sort(key=lambda d: float(d.next_due or 0))
                        selected = due[:self.config["heartbeat_batch_size"]]
                        for d in selected:
                            d.busy = True
                        if selected:
                            inst.tasks += 1
                    if not selected:
                        inst.lock.wait(timeout=0.05)
                        continue
                try:
                    self.heartbeat(inst, selected, "periodic_heartbeat")
                finally:
                    with inst.lock:
                        for d in selected:
                            d.busy = False
                        inst.tasks -= 1
                        inst.lock.notify_all()
        except Exception as exc:  # noqa: BLE001
            self.rec.failure("harness", f"heartbeat worker: {type(exc).__name__}: {exc}", inst)

    def start_probes(self, inst: Instance) -> None:
        with inst.lock:
            inst.probes_enabled = True
        thread = threading.Thread(
            target=self._probe_loop, args=(inst,),
            name=f"ibp-probe-{inst.resource.instance_id}", daemon=True,
        )
        inst.threads.append(thread)
        thread.start()

    def probe_once(self, inst: Instance, cycle: int) -> None:
        population = next(
            (d for d in inst.devices.values() if d.role == "population" and d.cbsd_id),
            None,
        )
        if cycle % 2 == 0 and population is not None:
            response, row = self.simple(
                inst, "spectrumInquiry",
                self.inquiry_item(inst, str(population.cbsd_id)),
                "continuity_probe",
            )
            if row.get("success"):
                available = response.get("availableChannel") or []
                rules = {c.get("ruleApplied") for c in available}
                if not available or rules != {inst.profile.normalized["regulatory_rule_id"]}:
                    self.rec.failure(
                        "measured_system", "continuity inquiry returned unexpected profile policy",
                        inst, request_id=row["sequence"],
                    )
            return

        d = inst.devices[-1]
        if not d.cbsd_id:
            self.rec.failure("harness", "continuity probe device is not registered", inst)
            return
        response, _ = self.simple(inst, "grant", self.grant_item(inst, d), "continuity_probe")
        gid = response.get("grantId")
        if response.get("response", {}).get("responseCode") == 0 and gid:
            d.grant_id = gid
            d.active = True
            d.state = "GRANTED"
            d.grant_expire = parse_time(response.get("grantExpireTime"))
            d.transmit_expire = None
            d.heartbeat_interval = response.get("heartbeatInterval")
            d.next_due = None
            try:
                self.heartbeat(inst, [d], "continuity_probe", initial=True)
            finally:
                self.release_grant(inst, d, "continuity_probe")

    def _probe_loop(self, inst: Instance) -> None:
        cycle = 0
        try:
            while not self.stop_event.is_set():
                with inst.lock:
                    if inst.retired or not inst.probes_enabled:
                        return
                    inst.tasks += 1
                try:
                    self.probe_once(inst, cycle)
                finally:
                    with inst.lock:
                        inst.tasks -= 1
                        inst.lock.notify_all()
                cycle += 1
                end = time.perf_counter() + self.config["probe_interval_sec"]
                while not self.stop_event.is_set():
                    remaining = end - time.perf_counter()
                    if remaining <= 0:
                        break
                    if inst.probe_wakeup.wait(min(0.1, remaining)):
                        inst.probe_wakeup.clear()
                        break
                if self.stop_event.is_set():
                    return
        except Exception as exc:  # noqa: BLE001
            self.rec.failure("harness", f"probe worker: {type(exc).__name__}: {exc}", inst)

    def release_grant(self, inst: Instance, d: Device, purpose: str) -> dict[str, Any]:
        _, row = self.simple(
            inst, "relinquishment",
            {"cbsdId": d.cbsd_id, "grantId": d.grant_id}, purpose,
        )
        if row.get("success"):
            d.active = False
            d.grant_id = None
            d.state = "REGISTERED"
            d.next_due = None
        return row

    def record_expired_devices(self, inst: Instance, reason: str) -> None:
        """Record expirations that occurred without a subsequent Heartbeat request."""
        now = datetime.now(timezone.utc)
        expired = []
        with inst.lock:
            for d in inst.devices.values():
                if not d.active or not d.grant_id:
                    continue
                violations = [
                    name for name, value in (
                        ("transmit_expire", d.transmit_expire),
                        ("grant_expire", d.grant_expire),
                    )
                    if value is not None and now >= value
                ]
                if violations and d.grant_id not in inst.reported_expirations:
                    inst.reported_expirations.add(d.grant_id)
                    expired.append({
                        "index": d.index,
                        "role": d.role,
                        "grant_id": d.grant_id,
                        "violations": violations,
                    })
        if expired:
            self.rec.failure(
                "measured_system", "authorization expired without a successful renewal",
                inst, reason=reason, devices=expired,
                deadline_violation_count=len(expired),
            )

    def quiesce(self, inst: Instance) -> None:
        with inst.lock:
            inst.admission = False
            inst.probes_enabled = False
            inst.hb_enabled = False
            inst.retired = True
            inst.lock.notify_all()
            timeout = self.config["request_timeout_sec"] * 3 + 5
            end = time.perf_counter() + timeout
            while inst.tasks:
                remaining = end - time.perf_counter()
                if remaining <= 0:
                    raise SystemTimeout(f"timeout draining requests for {inst.agent}")
                inst.lock.wait(timeout=remaining)
        self.record_expired_devices(inst, "before_planned_withdrawal")

    # ---------- provisioning and snapshots ----------

    def provision(self, inst: Instance) -> None:
        r = inst.resource
        start = stamp()
        inst.timing["start"] = start
        self.rec.event("provisioning_start", inst)
        prep = time.perf_counter()
        profile_path = Path(r.profile_path)
        profile_path.parent.mkdir(parents=True, exist_ok=True)
        with profile_path.open("x", encoding="utf-8") as fh:
            json.dump(inst.profile.data, fh, indent=2, ensure_ascii=False)
            fh.write("\n")
        try:
            self.docker.create_volume(r)
        except Exception as exc:
            raise preparation_failure(
                f"state preparation failed for {inst.agent}: {exc}", exc
            ) from exc
        inst.timing["state_preparation_s"] = time.perf_counter() - prep

        use_file = inst.profile.delivery == "BAND_PROFILE_FILE"
        spec = DockerRunSpec(
            image=self.image_id,
            name=r.container,
            host_port=r.port,
            certs_dir=self.certs,
            database_path=r.database_path,
            band_profile=inst.profile.profile_id,
            band_profile_file=profile_path if use_file else None,
            extra_env={"SAS_TLS_CLIENT_AUTH": "required", "SAS_TIMING": "1"},
            data_volume=r.volume,
            network=self.network,
            labels=r.labels,
            remove_existing=False,
            timeout_sec=self.config["docker_timeout_sec"],
        )
        t = time.perf_counter()
        try:
            inst.container_id = self.docker_start(spec)
        except Exception as exc:
            raise preparation_failure(
                f"container start failed for {inst.agent}: {exc}", exc
            ) from exc
        inst.timing["container_create_start_s"] = time.perf_counter() - t

        trace: dict[str, Any] = {}
        ok, polls, error = wait_http_200(
            f"{inst.base}/ready", self.ctx, self.config["ready_timeout_sec"], trace=trace
        )
        if not ok:
            raise SystemTimeout(f"{inst.agent} authenticated readiness timed out: {error}")
        inst.timing["ready"] = stamp()
        inst.timing["readiness_s"] = inst.timing["ready"]["monotonic_s"] - start["monotonic_s"]
        inst.timing["readiness_polls"] = polls
        self.rec.event("authenticated_readiness", inst, polls=polls)

        inst.client = httpx.Client(
            verify=self.ctx,
            timeout=self.config["request_timeout_sec"],
            trust_env=False,
            limits=httpx.Limits(
                max_connections=self.config["heartbeat_workers"] + 4,
                max_keepalive_connections=self.config["heartbeat_workers"] + 4,
            ),
        )
        data = self.docker.owned("container", r.container)
        assert data is not None
        configuration = container_configuration(data)
        inst.baseline_container = configuration
        env = configuration["environment"]
        expected_env = {
            "SAS_DATABASE_PATH": r.database_path,
            "BAND_PROFILE": inst.profile.profile_id,
            "SAS_TLS_CLIENT_AUTH": "required",
        }
        if use_file:
            expected_env["BAND_PROFILE_FILE"] = "/config/band_profile.json"
        mounted = any(
            m["type"] == "volume" and m["name"] == r.volume and m["destination"] == "/data"
            for m in configuration["mounts"]
        )
        config_ok = (
            configuration["image_id"] == self.image_id
            and all(env.get(k) == v for k, v in expected_env.items())
            and "BAND_LOW" not in env and "BAND_HIGH" not in env
            and mounted
        )
        self.rec.check(
            "effective_container_configuration",
            {"image_id": self.image_id, "environment": expected_env, "volume": r.volume},
            configuration, config_ok, instance=inst, attribution="combined",
        )
        if use_file:
            mounted_hash = self.docker.command([
                "container", "exec", r.container, "sha256sum", "/config/band_profile.json"
            ]).stdout.split()[0]
            self.rec.check(
                "mounted_profile_hash", sha256_file(profile_path), mounted_hash,
                mounted_hash == sha256_file(profile_path),
                instance=inst, attribution="band_profile",
            )

        fresh_start = stamp()
        fresh = self.read_db(inst)
        self.rec.check(
            "fresh_state",
            {"registrations": 0, "grants": 0},
            None if fresh is None else {
                "registrations": len(fresh["registrations"]),
                "grants": len(fresh["grants"]),
            },
            None if fresh is None else (
                not fresh["registrations"] and not fresh["grants"]
                and not fresh.get("all_grant_ids")
            ),
            instance=inst, attribution="execution_infrastructure",
        )
        if r.generation == 1:
            # The consistent SQLite snapshot covers every previous registration and
            # grant, making additional protocol probes before registration redundant.
            baseline = (self.intervention.get("before") or {}).get(inst.agent) or {}
            previous_devices = baseline.get("devices")
            if previous_devices is None:
                self.rec.check(
                    "replacement:previous_identity_available", True, False, None,
                    instance=inst, attribution="harness",
                )
            else:
                old_regs = {
                    d.get("recorded_cbsd_id") or d["cbsd_id"]
                    for d in previous_devices
                    if d.get("recorded_cbsd_id") or d["cbsd_id"]
                }
                old_grants = {d["grant_id"] for d in previous_devices if d["grant_id"]}
                present_regs = (
                    None if fresh is None else sorted(old_regs.intersection(fresh["registrations"]))
                )
                present_grants = (
                    None if fresh is None else sorted(
                        old_grants.intersection(fresh.get("all_grant_ids", fresh["grants"]))
                    )
                )
                self.rec.check(
                    "replacement:previous_registration_absent", [], present_regs,
                    None if present_regs is None else not present_regs,
                    instance=inst, attribution="execution_infrastructure",
                )
                self.rec.check(
                    "replacement:previous_grant_absent", [], present_grants,
                    None if present_grants is None else not present_grants,
                    instance=inst, attribution="execution_infrastructure",
                )
        fresh_end = stamp()
        inst.timing["initial_state_verification"] = {
            "start": fresh_start,
            "end": fresh_end,
            "duration_s": duration(fresh_start, fresh_end),
            "included_in_recovery": r.generation == 1,
        }

        t = time.perf_counter()
        for path, payload in (
            ("/admin/injectdata/user_id", {"userId": "ibp_operator"}),
            ("/admin/injectdata/fcc_id", {"fccId": "ibp_fcc", "fccMaxEirp": FCC_MAX_EIRP}),
        ):
            _, row = self.request(
                inst, "admin", [payload], purpose="state_preparation",
                extra={"admin_path": path},
            )
            if not row.get("success"):
                message = f"{inst.agent}: administrative preparation failed: {path}"
                if row.get("error_type") == "timeout":
                    raise SystemTimeout(message)
                if row.get("http_status") is not None and int(row["http_status"]) >= 500:
                    raise SystemFailure(message)
                raise PreparationError(message)
        inst.timing["admin_preparation_s"] = time.perf_counter() - t

        population_start = time.perf_counter()
        population = [d for d in inst.devices.values() if d.role == "population"]
        self.register(inst, population, "population")
        self.grant(inst, population, "population")
        inst.timing["population_granted"] = stamp()
        active = [d for d in population if d.active and d.grant_id]
        initial_chunks = chunked(active, self.config["heartbeat_batch_size"])

        def activate(worker: int) -> None:
            for chunk in initial_chunks[worker::self.config["heartbeat_workers"]]:
                self.check_deadline()
                self.heartbeat(inst, chunk, "initial_heartbeat", initial=True)

        self.parallel(activate, list(range(self.config["heartbeat_workers"])))
        inst.timing["authorization_complete"] = stamp()
        inst.timing["population_s"] = time.perf_counter() - population_start
        if r.generation == 1:
            # Save recovery state before auxiliary registration and later validation.
            inst.timing["recovery_snapshot"] = {
                **inst.identity(),
                **inst.timing["authorization_complete"],
                "devices": self.device_snapshot(inst),
            }
            inst.transition_complete = True
        self.start_heartbeats(inst)

        auxiliary = [inst.devices[-1], inst.devices[-2], inst.devices[-3]]
        self.register(inst, auxiliary, "auxiliary_registration")
        if "recovery_snapshot" in inst.timing:
            auxiliary_state = [
                d for d in self.device_snapshot(inst) if d["role"] != "population"
            ]
            inst.timing["recovery_snapshot"]["devices"] = [
                d for d in inst.timing["recovery_snapshot"]["devices"]
                if d["role"] == "population"
            ] + auxiliary_state

        counts = self.counts(inst)
        inst.timing["provisioned"] = stamp()
        inst.timing["provisioning_total_s"] = (
            inst.timing["provisioned"]["monotonic_s"] - start["monotonic_s"]
        )
        self.rec.check(
            "effective_population",
            {"requested": inst.population, "authorized": inst.population},
            counts,
            counts["registered"] == inst.population and counts["authorized"] == inst.population,
            instance=inst, attribution="combined",
        )
        self.rec.event("provisioning_complete", inst, timing=inst.timing, counts=counts)

    def docker_start(self, spec: DockerRunSpec) -> str:
        return docker_run(spec)

    def read_db(self, inst: Instance) -> dict[str, Any] | None:
        try:
            self.docker.owned("container", inst.resource.container)
            proc = self.docker.command([
                "container", "exec", inst.resource.container,
                "python", "-c", DB_READ_SCRIPT, inst.resource.database_path,
            ])
            return json.loads(proc.stdout)
        except Exception as exc:  # noqa: BLE001
            self.rec.failure("harness", f"SQLite snapshot failed: {type(exc).__name__}: {exc}", inst)
            return None

    @staticmethod
    def counts(inst: Instance) -> dict[str, int]:
        with inst.lock:
            pop = [d for d in inst.devices.values() if d.role == "population"]
            return {
                "requested": inst.population,
                "registered": sum(d.cbsd_id is not None for d in pop),
                "active_grants": sum(d.active for d in pop),
                "authorized": sum(d.active and d.state == "AUTHORIZED" for d in pop),
            }

    @staticmethod
    def device_snapshot(inst: Instance) -> list[dict[str, Any]]:
        """Capture explicit logical-to-server identifiers while holding the instance lock."""
        now = datetime.now(timezone.utc)
        records = []
        with inst.lock:
            for d in inst.devices.values():
                active = bool(d.active and d.grant_id)
                authorized = bool(
                    active and d.state == "AUTHORIZED"
                    and d.grant_expire is not None and d.grant_expire > now
                    and d.transmit_expire is not None and d.transmit_expire > now
                )
                if authorized:
                    authorization = "AUTHORIZED"
                elif active and d.state == "AUTHORIZED":
                    authorization = "EXPIRED"
                elif active:
                    authorization = "PENDING_HEARTBEAT"
                else:
                    authorization = "NOT_AUTHORIZED"
                records.append({
                    "index": d.index,
                    "serial": d.serial,
                    "role": d.role,
                    "cbsd_id": d.cbsd_id,
                    "recorded_cbsd_id": d.registered_id or d.cbsd_id,
                    "grant_id": d.grant_id,
                    "grant_state": "ACTIVE" if active else (
                        d.state if d.grant_id else "NONE"
                    ),
                    "authorization_state": authorization,
                    "device_state": d.state,
                    "instance_id": inst.resource.instance_id,
                    "generation": inst.resource.generation,
                    "grant_expire": d.grant_expire.isoformat() if d.grant_expire else None,
                    "transmit_expire": (
                        d.transmit_expire.isoformat() if d.transmit_expire else None
                    ),
                })
        return records

    def snapshot(self, inst: Instance, label: str) -> dict[str, Any]:
        snapshot_start = stamp()
        with inst.lock:
            devices = self.device_snapshot(inst)
            pop = [d for d in inst.devices.values() if d.role == "population"]
            registrations = sorted(d.cbsd_id for d in pop if d.cbsd_id)
            grants = {str(d.grant_id): d.cbsd_id for d in pop if d.active and d.grant_id}
            deadlines = {
                str(d.grant_id): {
                    "grant_expire": d.grant_expire.isoformat() if d.grant_expire else None,
                    "transmit_expire": d.transmit_expire.isoformat() if d.transmit_expire else None,
                    "state": d.state,
                }
                for d in pop if d.active and d.grant_id
            }
            counts = self.counts(inst)
            admission = inst.admission
        result: dict[str, Any] = {
            **inst.identity(),
            "label": label,
            **snapshot_start,
            "devices": devices,
            "registrations": registrations,
            "grants": grants,
            "deadlines": deadlines,
            "counts": counts,
            "admission_open": admission,
            "container_id": None,
            "running": False,
            "persisted": None,
        }
        try:
            data = self.docker.owned("container", inst.resource.container, missing_ok=True)
            if data is not None:
                state = data.get("State") or {}
                config = container_configuration(data)
                profile_path = Path(inst.resource.profile_path)
                result.update({
                    "container_id": data.get("Id"),
                    "started_at": state.get("StartedAt"),
                    "restart_count": data.get("RestartCount"),
                    "running": bool(state.get("Running")),
                    "container_status": state.get("Status"),
                    "image_id": data.get("Image"),
                    "configuration": config,
                    "configuration_sha256": canonical_hash(config),
                    "profile_sha256": sha256_file(profile_path),
                })
                if state.get("Running"):
                    db = self.read_db(inst)
                    if db is not None:
                        population_ids = {
                            d["recorded_cbsd_id"] for d in devices
                            if d["role"] == "population" and d["recorded_cbsd_id"]
                        }
                        auxiliary_ids = {
                            d["recorded_cbsd_id"] for d in devices
                            if d["role"] != "population" and d["recorded_cbsd_id"]
                        }
                        result["persisted"] = {
                            "registrations": sorted(
                                c for c in db["registrations"] if c in population_ids
                            ),
                            "grants": {
                                g: c for g, c in db["grants"].items() if c in population_ids
                            },
                        }
                        result["persisted_auxiliary"] = {
                            "registrations": sorted(
                                c for c in db["registrations"] if c in auxiliary_ids
                            ),
                            "grants": {
                                g: c for g, c in db["grants"].items() if c in auxiliary_ids
                            },
                        }
                        result["persisted_unmapped_registrations"] = sorted(
                            c for c in db["registrations"]
                            if c not in population_ids and c not in auxiliary_ids
                        )
                        result["persisted_total_registrations"] = len(db["registrations"])
                        result["persisted_total_active_grants"] = len(db["grants"])
                        result["persisted_grant_details"] = {
                            g: detail for g, detail in db["grant_details"].items()
                            if g in result["persisted"]["grants"]
                        }
        except Exception as exc:  # noqa: BLE001
            self.rec.failure("harness", f"container snapshot failed: {type(exc).__name__}: {exc}", inst)
            result["snapshot_error"] = str(exc)
        result["end"] = stamp()
        result["consistency"] = (
            "client state captured under one lock; SQLite captured in a separate read-only "
            "transaction; the two captures are not mutually atomic"
        )
        self.rec.event("state_snapshot", inst, snapshot=result)
        return result

    # ---------- enforcement and isolation ----------

    def enforce(self, inst: Instance) -> None:
        d = inst.devices[-1]
        if not d.cbsd_id:
            raise SystemFailure(f"{inst.agent}: enforcement device is not registered")
        for vector in self.vectors:
            self.check_deadline()
            expected = vector["expected"][inst.profile.key]
            cbsd = (
                f"ibp_fcc/unregistered_{self.run_id}"
                if vector["identity"] == "unregistered" else str(d.cbsd_id)
            )
            response, row = self.simple(
                inst, vector["operation"], bind_vector(vector, cbsd),
                "enforcement", expected=expected["code"],
                extra={"vector_id": vector["vector_id"], "expected_cause": expected["cause"]},
            )
            codes = row.get("response_codes", [])
            code = codes[0] if codes else None
            observed: dict[str, Any] = {
                "http_status": row.get("http_status"),
                "code": code,
                "error_type": row.get("error_type"),
            }
            passed = bool(row.get("matches_expected"))
            if vector["operation"] == "spectrumInquiry" and expected["code"] == 0:
                available = response.get("availableChannel") or []
                observed["channels"] = [
                    [c.get("frequencyRange", {}).get("lowFrequency"),
                     c.get("frequencyRange", {}).get("highFrequency")]
                    for c in available
                ]
                observed["rules"] = sorted({str(c.get("ruleApplied")) for c in available})
                passed = (
                    passed and observed["channels"] == expected["channels"]
                    and observed["rules"] == [expected["rule_applied"]]
                )
            gid = response.get("grantId")
            if vector["operation"] == "grant":
                passed = passed and (bool(gid) if expected["code"] == 0 else not gid)
            if code is None:
                observed["classification"] = row.get("error_type") or "http_or_protocol_failure"
            elif code == expected["code"]:
                observed["classification"] = expected["cause"]
            elif code in (400, 401):
                observed["classification"] = "interference_or_grant_conflict"
            elif code == 300:
                observed["classification"] = "band_profile_frequency"
            elif code == 103:
                observed["classification"] = "invalid_parameter_or_registration"
            elif code == 0:
                observed["classification"] = "allowed"
            else:
                observed["classification"] = "other_sas_response"
            self.rec.check(
                f"enforcement:{vector['vector_id']}",
                {"http_status": 200, **expected},
                observed, passed, instance=inst,
                attribution=(
                    "control" if vector["family"] == "control" else "band_profile"
                ),
                request_ids=[row["sequence"]],
            )
            if gid:
                d.grant_id = gid
                d.active = True
                released = self.release_grant(inst, d, "enforcement_cleanup")
                if not released.get("success"):
                    raise SystemFailure(f"{inst.agent}: could not relinquish enforcement grant")

    def expect(self, name: str, target: Instance, operation: str,
               item: dict[str, Any], code: int, source: Instance | None = None) -> dict[str, Any]:
        response, row = self.simple(
            target, operation, item,
            "cross_instance" if source is not None and source is not target else "isolation",
            expected=code, source=source,
        )
        self.rec.check(
            name,
            {"http_status": 200, "code": code},
            {
                "http_status": row.get("http_status"),
                "codes": row.get("response_codes"),
                "error_type": row.get("error_type"),
                "source_instance_id": source.resource.instance_id if source else None,
            },
            bool(row.get("matches_expected")),
            instance=target, attribution="execution_infrastructure",
            request_ids=[row["sequence"]],
        )
        return response

    def isolation(self) -> None:
        instances = [self.current[a] for a in AGENTS]
        for inst in instances:
            d = inst.devices[-2]
            if not d.cbsd_id or not inst.devices[-3].cbsd_id:
                raise SystemFailure(f"{inst.agent}: isolation device is not registered")
            self.grant(inst, [d], "isolation")
            if not d.active:
                raise SystemFailure(f"{inst.agent}: isolation grant failed")

        for source in instances:
            sd = source.devices[-2]
            for target in instances:
                td = target.devices[-2]
                if source is target:
                    self.expect(
                        "isolation:local_registration", target, "spectrumInquiry",
                        self.inquiry_item(target, str(td.cbsd_id)), 0,
                    )
                    continue
                self.expect(
                    "isolation:foreign_registration", target, "spectrumInquiry",
                    self.inquiry_item(target, str(sd.cbsd_id)), 103, source,
                )
                for label, cbsd in (
                    ("foreign_cbsd", sd.cbsd_id),
                    ("local_cbsd", td.cbsd_id),
                ):
                    self.expect(
                        f"isolation:foreign_grant_heartbeat:{label}", target, "heartbeat",
                        {"cbsdId": cbsd, "grantId": sd.grant_id, "operationState": "GRANTED"},
                        103, source,
                    )
                    self.expect(
                        f"isolation:foreign_grant_relinquishment:{label}", target,
                        "relinquishment",
                        {"cbsdId": cbsd, "grantId": sd.grant_id},
                        103, source,
                    )

        # Mutating C must leave the corresponding state of A and B intact.
        changed = self.current["C"]
        for inst in [changed, self.current["A"], self.current["B"]]:
            d = inst.devices[-2]
            if inst is not changed:
                row = self.heartbeat(inst, [d], "isolation", initial=True)
                self.rec.check(
                    "isolation:other_grant_preserved_after_mutation",
                    0, row.get("response_codes"), bool(row.get("success")),
                    instance=inst, attribution="execution_infrastructure",
                    request_ids=[row["sequence"]],
                )
            released = self.release_grant(inst, d, "isolation")
            self.rec.check(
                "isolation:local_relinquishment", 0, released.get("response_codes"),
                bool(released.get("success")), instance=inst,
                attribution="execution_infrastructure",
            )
            self.expect(
                "isolation:local_deregistration", inst, "deregistration",
                {"cbsdId": d.cbsd_id}, 0,
            )
            d.cbsd_id = None

        # Same logical identity exists independently in all three instances.
        shared = changed.devices[-3]
        self.expect(
            "isolation:shared_identity_deregistration", changed, "deregistration",
            {"cbsdId": shared.cbsd_id}, 0,
        )
        shared.cbsd_id = None
        for inst in instances:
            d = inst.devices[-3]
            if inst is changed:
                self.expect(
                    "isolation:deregistered_identity_absent", inst, "spectrumInquiry",
                    self.inquiry_item(inst, str(d.registered_id)), 103,
                )
            else:
                self.expect(
                    "isolation:shared_identity_preserved", inst, "spectrumInquiry",
                    self.inquiry_item(inst, str(d.cbsd_id)), 0,
                )
                self.expect(
                    "isolation:shared_identity_cleanup", inst, "deregistration",
                    {"cbsdId": d.cbsd_id}, 0,
                )
                d.cbsd_id = None

        snapshots = {a: self.snapshot(self.current[a], "after_isolation") for a in AGENTS}
        for a in AGENTS:
            own = snapshots[a].get("persisted")
            expected_grants = snapshots[a]["grants"]
            self.rec.check(
                "isolation:persisted_population",
                {"registrations": snapshots[a]["registrations"], "grants": expected_grants},
                own,
                None if own is None else (
                    own["registrations"] == snapshots[a]["registrations"]
                    and own["grants"] == expected_grants
                ),
                instance=self.current[a], attribution="execution_infrastructure",
            )
        for i, a in enumerate(AGENTS):
            for b in AGENTS[i + 1:]:
                overlap = sorted(set(snapshots[a]["grants"]) & set(snapshots[b]["grants"]))
                self.rec.check(
                    f"isolation:distinct_grants:{a}:{b}", [], overlap, not overlap,
                    attribution="execution_infrastructure",
                )

    # ---------- intervention ----------

    def verify_previous_state_absent(self, old: Instance, new: Instance) -> None:
        """Verify the new generation after recovery; CBSD identifiers may be reused."""
        baseline = (self.intervention.get("before") or {}).get(old.agent) or {}
        previous_devices = baseline.get("devices") or []
        candidates = [
            d for d in previous_devices
            if d["role"] == "population" and d["cbsd_id"]
        ]
        previous = next((d for d in candidates if d["grant_id"]), None)
        if previous is None and candidates:
            previous = candidates[0]
        if previous is None:
            self.rec.check(
                "replacement:previous_identity_available", True, False, None,
                instance=new, attribution="harness",
            )
            return

        recovery = new.timing.get("recovery_snapshot") or {}
        current_devices = recovery.get("devices") or []
        current = next(
            (
                d for d in current_devices
                if d["index"] == previous["index"]
                and d["serial"] == previous["serial"]
                and d["role"] == previous["role"]
            ),
            None,
        )
        db = self.read_db(new)
        current_id = current.get("cbsd_id") if current else None
        new_generation = (
            old.resource.instance_id != new.resource.instance_id
            and old.resource.volume != new.resource.volume
            and old.container_id != new.container_id
            and recovery.get("instance_id") == new.resource.instance_id
            and recovery.get("generation") == new.resource.generation
            and current is not None
            and current.get("instance_id") == new.resource.instance_id
            and current.get("generation") == new.resource.generation
        )
        registered = bool(
            new_generation and current_id and db is not None
            and current_id in db["registrations"]
        )
        self.rec.check(
            "replacement:registration_in_new_generation",
            {"instance_id": new.resource.instance_id, "generation": new.resource.generation,
             "registered": True},
            {
                "logical_device": {
                    "index": previous["index"], "serial": previous["serial"],
                    "role": previous["role"],
                },
                "previous_instance_id": old.resource.instance_id,
                "previous_generation": old.resource.generation,
                "previous_cbsd_id": previous["cbsd_id"],
                "instance_id": new.resource.instance_id,
                "generation": new.resource.generation,
                "cbsd_id": current_id,
                "same_cbsd_id": bool(current_id and current_id == previous["cbsd_id"]),
                "persisted": None if db is None else current_id in db["registrations"],
            },
            None if db is None else registered,
            instance=new, attribution="execution_infrastructure",
        )

        old_grants = {d["grant_id"] for d in previous_devices if d["grant_id"]}
        inherited = (
            None if db is None else sorted(
                old_grants.intersection(db.get("all_grant_ids", db["grants"]))
            )
        )
        self.rec.check(
            "replacement:previous_grants_not_inherited", [], inherited,
            None if inherited is None else not inherited,
            instance=new, attribution="execution_infrastructure",
        )

        if current_id:
            self.expect(
                "replacement:current_registration_valid", new, "spectrumInquiry",
                self.inquiry_item(new, current_id), 0,
            )
        if previous["grant_id"]:
            # heartbeat_service returns 103 when the (grantId, cbsdId) pair is absent.
            self.expect(
                "replacement:previous_grant_heartbeat_rejected", new, "heartbeat",
                {
                    "cbsdId": current_id or previous["cbsd_id"],
                    "grantId": previous["grant_id"],
                    "operationState": "AUTHORIZED",
                },
                103, old,
            )
        if previous["grant_id"] or (current and current.get("grant_id")):
            new_grant = current.get("grant_id") if current else None
            detail = (
                db.get("grant_details", {}).get(new_grant)
                if db is not None and new_grant else None
            )
            authorized = bool(
                current and new_grant and new_grant not in old_grants
                and current.get("authorization_state") == "AUTHORIZED"
                and db is not None and db["grants"].get(new_grant) == current_id
                and detail and detail.get("authorized")
            )
            self.rec.check(
                "replacement:new_grant_authorized",
                {"new_grant": True, "authorization_state": "AUTHORIZED"},
                {
                    "previous_grant_id": previous["grant_id"],
                    "grant_id": new_grant,
                    "cbsd_id": current_id,
                    "authorization_state": current.get("authorization_state") if current else None,
                    "persisted": detail,
                },
                None if db is None else authorized,
                instance=new, attribution="combined",
            )

    def retire(self, inst: Instance) -> dict[str, Any]:
        result: dict[str, Any] = {
            **inst.identity(),
            "admission_closed": stamp(),
            "relinquished_grants": 0,
            "unresolved_grants": [],
            "deregistered_devices": 0,
            "unresolved_registrations": [],
        }
        self.procedure.setdefault(inst.agent, {})["withdrawal"] = result
        self.quiesce(inst)
        self.rec.event("admission_suspended", inst, mechanism="external_harness_gate")

        with inst.lock:
            devices = list(inst.devices.values())
            drained = {
                **inst.identity(),
                **stamp(),
                "devices": self.device_snapshot(inst),
            }
            atomic_json(
                self.directory / f"withdrawal_{inst.resource.instance_id}.json", drained
            )
            # Include grants whose last Heartbeat response was invalid: the server
            # may still hold them, and planned withdrawal must relinquish them.
            active = [
                d for d in devices
                if d.grant_id and (d.active or d.state == "INVALID_RESPONSE")
            ]
            representative = next(
                (d for d in devices if d.role == "population" and d.cbsd_id), None
            )
            if representative is not None:
                inst.timing["retired_identity"] = {
                    "cbsd_id": representative.cbsd_id,
                    "grant_id": representative.grant_id,
                }

        result["grant_release_start"] = stamp()
        for chunk in chunked(active, self.config["batch_size"]):
            responses, _ = self.request(
                inst, "relinquishment",
                [{"cbsdId": d.cbsd_id, "grantId": d.grant_id} for d in chunk],
                purpose="planned_withdrawal",
            )
            for i, d in enumerate(chunk):
                if i < len(responses) and responses[i]["response"]["responseCode"] == 0:
                    result["relinquished_grants"] += 1
                    d.active = False
                    d.grant_id = None
                    d.state = "REGISTERED"
                else:
                    result["unresolved_grants"].append({
                        "grant_id": d.grant_id,
                        "cbsd_id": d.cbsd_id,
                        "grant_expire": d.grant_expire.isoformat() if d.grant_expire else None,
                        "transmit_expire": (
                            d.transmit_expire.isoformat() if d.transmit_expire else None
                        ),
                    })
        result["grant_release_end"] = stamp()
        self.rec.event(
            "grants_relinquished", inst,
            relinquished=result["relinquished_grants"],
            unresolved=result["unresolved_grants"],
            semantics="CBSD Relinquishment; distinct from authorization revocation and expiration",
        )

        registered = [d for d in devices if d.cbsd_id]
        for chunk in chunked(registered, self.config["batch_size"]):
            responses, _ = self.request(
                inst, "deregistration", [{"cbsdId": d.cbsd_id} for d in chunk],
                purpose="planned_withdrawal",
            )
            for i, d in enumerate(chunk):
                if i < len(responses) and responses[i]["response"]["responseCode"] == 0:
                    result["deregistered_devices"] += 1
                    d.cbsd_id = None
                    d.active = False
                    d.state = "DEREGISTERED"
                else:
                    result["unresolved_registrations"].append(d.cbsd_id)

        result["deregistration_end"] = stamp()
        self.rec.check(
            "replacement:grants_handled_before_stop", [], result["unresolved_grants"],
            not result["unresolved_grants"], instance=inst, attribution="combined",
        )
        self.rec.check(
            "replacement:registrations_removed_before_stop", [],
            result["unresolved_registrations"],
            not result["unresolved_registrations"], instance=inst, attribution="combined",
        )
        self.save_logs(inst)
        result["stop_started"] = stamp()
        data = self.docker.stop(inst, self.config["stop_timeout_sec"])
        with inst.lock:
            inst.stopped = True
        result["stopped"] = stamp()
        self.rec.event(
            "planned_withdrawal", inst,
            container_status=(data.get("State") or {}).get("Status"),
            semantics="endpoint withdrawal; not authorization revocation",
        )

        saved = inst.timing.get("retired_identity") or {}
        low, high = channels(inst.profile.normalized)[0]
        probe = ldb._grant_item(saved.get("cbsd_id") or "ibp_fcc/retired", low, high)
        probe["operationParam"]["maxEirp"] = self.power
        _, row = self.simple(
            inst, "grant", probe, "retired_endpoint_probe", retired_probe=True
        )
        stopped = not bool((data.get("State") or {}).get("Running"))
        unavailable = row.get("error_type") == "transport" and row.get("http_status") is None
        self.rec.check(
            "replacement:old_endpoint_unavailable",
            {"container_running": False, "transport_failure": True},
            {
                "container_running": not stopped,
                "http_status": row.get("http_status"),
                "error_type": row.get("error_type"),
                "response_codes": row.get("response_codes"),
            },
            stopped and unavailable,
            instance=inst, attribution="execution_infrastructure",
            request_ids=[row["sequence"]],
        )
        if not stopped or row.get("success"):
            raise SystemFailure(f"{inst.agent}: old endpoint was not confirmed unavailable")
        result["withdrawal_end"] = stamp()
        return result

    def availability_once(self, agent: str, client: Any) -> dict[str, Any]:
        """Probe a logical agent independently of its instance's worker threads."""
        with self.lock:
            inst = self.current[agent]

        def planned() -> bool:
            return bool(
                inst.retired
                or (inst.resource.generation == 1 and not inst.transition_complete)
            )

        planned_before = planned()
        now = datetime.now(timezone.utc)
        with inst.lock:
            population = [d for d in inst.devices.values() if d.role == "population"]
            cbsd = next((d.cbsd_id for d in population if d.cbsd_id), None)
            registered_count = sum(bool(d.cbsd_id) for d in population)
            authorized_count = sum(
                bool(
                    d.cbsd_id and d.active and d.grant_id and d.state == "AUTHORIZED"
                    and d.grant_expire is not None and d.grant_expire > now
                    and d.transmit_expire is not None and d.transmit_expire > now
                )
                for d in population
            )
        start = stamp()
        endpoint_available = False
        sas_available: bool | None = None
        endpoint_status = None
        sas_status = None
        sas_code = None
        endpoint_error = None
        sas_error = None
        try:
            resp = client.get(f"{inst.base}/ready")
            endpoint_status = resp.status_code
            endpoint_available = endpoint_status == 200
        except httpx.HTTPError as exc:
            endpoint_error = f"{type(exc).__name__}: {exc}"

        if cbsd:
            try:
                resp = client.post(
                    f"{inst.base}/v1.2/spectrumInquiry",
                    json={"spectrumInquiryRequest": [self.inquiry_item(inst, cbsd)]},
                )
                sas_status = resp.status_code
                body = resp.json() if resp.content else None
                entries = body.get("spectrumInquiryResponse") if isinstance(body, dict) else None
                if (
                    isinstance(entries, list) and len(entries) == 1
                    and isinstance(entries[0], dict)
                    and isinstance(entries[0].get("response"), dict)
                ):
                    sas_code = entries[0]["response"].get("responseCode")
                sas_available = sas_status == 200 and sas_code == 0
            except (httpx.HTTPError, ValueError) as exc:
                sas_error = f"{type(exc).__name__}: {exc}"
                sas_available = False
        else:
            # No Spectrum Inquiry is sent, so SAS availability was not observed.
            sas_available = None
            sas_error = "no_registered_population_device"
        end = stamp()
        if not cbsd:
            sas_observation = "no_registered_population_device"
        elif sas_available is True:
            sas_observation = "available"
        elif sas_available is False:
            sas_observation = "unavailable"
        else:
            sas_observation = "not_observed"
        return self.rec.append("availability", {
            **inst.identity(),
            "endpoint": inst.base,
            "sent": True,
            "start_utc": start["timestamp_utc"],
            "start_monotonic_s": start["monotonic_s"],
            "end_monotonic_s": end["monotonic_s"],
            "endpoint_available": endpoint_available,
            "endpoint_http_status": endpoint_status,
            "endpoint_error": endpoint_error,
            "sas_available": sas_available,
            "sas_request_sent": bool(cbsd),
            "sas_observation": sas_observation,
            "population_registered": registered_count,
            "population_authorized": authorized_count,
            "sas_http_status": sas_status,
            "sas_response_code": sas_code,
            "sas_error": sas_error,
            "sas_cbsd_id": cbsd,
            "planned_transition": planned_before or planned(),
        })

    def _availability_loop(self, agent: str) -> None:
        try:
            timeout = min(self.config["request_timeout_sec"], 2.0)
            with httpx.Client(
                verify=self.ctx, timeout=timeout, trust_env=False,
            ) as client:
                while not self.availability_stop.is_set() and not self.stop_event.is_set():
                    self.availability_once(agent, client)
                    self.availability_stop.wait(self.config["probe_interval_sec"])
        except Exception as exc:  # noqa: BLE001
            self.rec.failure(
                "harness", f"availability probe {agent}: {type(exc).__name__}: {exc}"
            )

    def start_availability(self) -> None:
        for agent in AGENTS:
            thread = threading.Thread(
                target=self._availability_loop, args=(agent,),
                name=f"ibp-availability-{self.run_id}-{agent}", daemon=True,
            )
            self.availability_threads.append(thread)
            thread.start()

    def stop_availability(self) -> None:
        self.availability_stop.set()
        for thread in self.availability_threads:
            thread.join(timeout=2 * min(self.config["request_timeout_sec"], 2.0) + 1)

    def intervene(self) -> None:
        condition = self.item["condition"]
        affected = ["C"] if condition == "selective" else list(AGENTS)
        unaffected = [a for a in AGENTS if a not in affected]
        before = {
            a: copy.deepcopy(self.snapshot(self.current[a], "before_intervention"))
            for a in AGENTS
        }
        # Persist the baseline before any withdrawal changes device state.
        atomic_json(self.directory / "devices_before_intervention.json", {
            a: {
                "instance_id": before[a]["instance_id"],
                "generation": before[a]["generation"],
                "timestamp_utc": before[a]["timestamp_utc"],
                "monotonic_s": before[a]["monotonic_s"],
                "devices": before[a]["devices"],
            }
            for a in AGENTS
        })
        old = dict(self.current)

        start = stamp()
        self.intervention = {
            "condition": condition,
            "start": start,
            "affected_instances": affected,
            "unaffected_instances": unaffected,
            "profile_change_required": ["C"],
            "profile_unchanged": ["A", "B"],
            "preserved_instances": [],
            "restarted_instance_ids": [],
            "before": before,
            "status": "incomplete",
        }
        self.rec.event("intervention_start", affected_instances=affected)
        self.start_availability()
        for agent in unaffected:
            old[agent].probe_wakeup.set()

        def replace(agent: str) -> dict[str, Any]:
            previous = old[agent]
            procedure = self.procedure.setdefault(agent, {})
            procedure["start"] = stamp()
            withdrawal = self.retire(previous)
            replacement = self.new_instance(agent, 1)
            procedure["replacement_instance_id"] = replacement.resource.instance_id
            self.provision(replacement)
            procedure["provisioning_end"] = replacement.timing.get("provisioned") or stamp()
            procedure["post_validation_start"] = stamp()
            try:
                self.verify_previous_state_absent(previous, replacement)
                self.enforce(replacement)
            finally:
                procedure["post_validation_end"] = stamp()
            procedure["end"] = stamp()
            return {
                "agent": agent,
                "withdrawal": withdrawal,
                "replacement_instance_id": replacement.resource.instance_id,
            }

        try:
            results = self.parallel(replace, affected)
        finally:
            end = stamp()
            self.intervention["end"] = end
            self.build_intervention_metrics(old, before, completed=False)

        self.build_intervention_metrics(old, before, completed=True)
        after = {a: self.snapshot(self.current[a], "after_intervention") for a in AGENTS}
        self.intervention.update({"after": after, "status": "completed"})

        for a in affected:
            previous, new = old[a], self.current[a]
            self.rec.check(
                "replacement:new_instance_and_state",
                {"new_container": True, "new_volume": True, "new_port": True,
                 "profile_id": new.profile.profile_id},
                {
                    "previous_container": previous.container_id,
                    "new_container": new.container_id,
                    "previous_volume": previous.resource.volume,
                    "new_volume": new.resource.volume,
                    "previous_port": previous.resource.port,
                    "new_port": new.resource.port,
                    "profile_id": new.profile.profile_id,
                },
                (
                    previous.container_id != new.container_id
                    and previous.resource.volume != new.resource.volume
                    and previous.resource.port != new.resource.port
                ),
                instance=new, attribution="combined",
            )
            self.start_probes(new)

        c_new = self.current["C"]
        checks = [
            c for c in self.rec.snapshot("checks")
            if c.get("instance_id") == c_new.resource.instance_id
            and c["check"] in ("enforcement:frequency_C", "enforcement:frequency_C_replacement")
        ]
        observed = {c["check"]: c["observed"] for c in checks}
        self.rec.check(
            "replacement:policy_changed",
            {"old_frequency_code": 300, "new_frequency_code": 0},
            observed,
            len(checks) == 2 and all(c["status"] == "pass" for c in checks),
            instance=c_new, attribution="band_profile",
        )

        # Post-replacement observations are separate and do not retroactively prove
        # continuity during the operational replacement window.
        operational_end = self.intervention["operational_end"]
        extension_end = time.perf_counter() + self.config["observation_timeout_sec"]
        while time.perf_counter() < extension_end:
            rows = self.rec.snapshot("requests")
            enough = True
            for a in unaffected:
                iid = self.current[a].resource.instance_id
                n = sum(
                    r.get("instance_id") == iid and r.get("success")
                    and within(r, start["monotonic_s"], operational_end["monotonic_s"])
                    for r in rows
                )
                if n < self.config["min_observations"]:
                    later = sum(
                        r.get("instance_id") == iid and r.get("success")
                        and within(r, end["monotonic_s"], time.perf_counter())
                        for r in rows
                    )
                    if later < self.config["min_observations"]:
                        enough = False
            if enough:
                break
            self.stop_event.wait(0.1)
        self.intervention["post_replacement_observation_end"] = stamp()
        self.rec.event(
            "intervention_end",
            total_procedure_duration_s=self.intervention.get("total_procedure_duration_s"),
        )
        atomic_json(self.directory / "intervention.json", self.intervention)

    def build_intervention_metrics(
        self, old: dict[str, Instance], before: dict[str, Any], *, completed: bool,
    ) -> None:
        """Build complete or partial intervention metrics from recorded milestones."""
        start = self.intervention["start"]
        end = self.intervention["end"]
        affected = self.intervention["affected_instances"]
        per_agent: dict[str, Any] = {}
        logical: dict[str, Any] = {}

        for a in AGENTS:
            previous = old[a]
            current = self.current[a]
            restarted = previous.retired or current is not previous
            if a not in affected:
                state = compare_devices(before[a], {
                    **current.identity(),
                    "devices": self.device_snapshot(current),
                })
                logical[a] = {
                    "profile_change_required": a == "C",
                    "restarted": False,
                    "preserved": True,
                    "restarts": 0,
                    "original_instance_id": previous.resource.instance_id,
                    "current_instance_id": current.resource.instance_id,
                    "planned_service_interruption_s": 0.0,
                    "operational_recovery_s": 0.0,
                    "authorization_recovery_s": 0.0,
                    "recovery_basis": "preserved; no recovery procedure required",
                    "metric_states": {
                        "planned_service_interruption_s": "observed",
                        "operational_recovery_s": "observed",
                        "authorization_recovery_s": "observed",
                    },
                }
                self._set_device_metrics(logical[a], state)
                continue

            procedure = self.procedure.get(a, {})
            withdrawal = procedure.get("withdrawal") or {}
            replacement = current if current is not previous else None
            timing = replacement.timing if replacement is not None else {}
            recovery_snapshot = timing.get("recovery_snapshot")
            if recovery_snapshot is None and replacement is not None:
                recovery_snapshot = {
                    **replacement.identity(),
                    "devices": self.device_snapshot(replacement),
                }
            state = compare_devices(before[a], recovery_snapshot)
            population = (state or {}).get("population")

            operational = None
            authorized = None
            if population is not None and timing.get("population_granted"):
                if (
                    population["registrations_reestablished"] == population["registered_before"]
                    and population["grants_reestablished"] == population["active_grants_before"]
                ):
                    operational = timing["population_granted"]
            if population is not None and timing.get("authorization_complete"):
                if population["devices_not_reauthorized"] == 0:
                    authorized = timing["authorization_complete"]

            validation_start = procedure.get("post_validation_start")
            validation_end = procedure.get("post_validation_end")
            milestones = {
                "intervention_start": start,
                "admission_suspended": withdrawal.get("admission_closed"),
                "grant_release_start": withdrawal.get("grant_release_start"),
                "grant_release_end": withdrawal.get("grant_release_end"),
                "deregistration_end": withdrawal.get("deregistration_end"),
                "previous_stopped": withdrawal.get("stopped"),
                "replacement_provisioning_start": timing.get("start"),
                "authenticated_readiness": timing.get("ready"),
                "initial_state_verification_start": (
                    timing.get("initial_state_verification") or {}
                ).get("start"),
                "initial_state_verification_end": (
                    timing.get("initial_state_verification") or {}
                ).get("end"),
                "first_valid_sas": timing.get("first_sas"),
                "population_recovered": operational,
                "authorization_recovered": authorized,
                "post_validation_start": validation_start,
                "post_validation_end": validation_end,
                "procedure_end": procedure.get("end"),
            }
            values = {
                "withdrawal_duration_s": duration(
                    withdrawal.get("admission_closed"), withdrawal.get("stopped")
                ),
                "provisioning_duration_s": duration(
                    timing.get("start"), procedure.get("provisioning_end")
                ),
                "operational_recovery_s": duration(start, operational),
                "authorization_recovery_s": duration(start, authorized),
                "post_replacement_validation_s": (
                    duration(validation_start, validation_end)
                    if procedure.get("end") else None
                ),
                "total_procedure_duration_s": duration(start, procedure.get("end")),
                "planned_service_interruption_s": duration(
                    withdrawal.get("admission_closed"), authorized
                ),
            }
            metric_states = {}
            censored = {}
            origins = {
                "withdrawal_duration_s": withdrawal.get("admission_closed"),
                "provisioning_duration_s": timing.get("start"),
                "operational_recovery_s": start,
                "authorization_recovery_s": start,
                "post_replacement_validation_s": validation_start,
                "total_procedure_duration_s": start,
                "planned_service_interruption_s": withdrawal.get("admission_closed"),
            }
            for name, value in values.items():
                if value is not None:
                    metric_states[name] = "observed"
                elif origins[name] is not None:
                    metric_states[name] = "censored"
                    censored[name] = {
                        "lower_bound_s": duration(origins[name], end),
                        "censored_at": end,
                    }
                else:
                    metric_states[name] = "missing"

            entry = {
                "agent": a,
                "withdrawal": withdrawal,
                "replacement_instance_id": (
                    replacement.resource.instance_id if replacement is not None else None
                ),
                "milestones": milestones,
                **values,
                "metric_states": metric_states,
                "censored_metrics": censored,
                "endpoint_unavailability_s": duration(
                    withdrawal.get("stopped"), timing.get("ready")
                ),
                "admission_to_first_sas_s": duration(
                    withdrawal.get("admission_closed"), timing.get("first_sas")
                ),
                "initial_state_verification_s": (
                    timing.get("initial_state_verification") or {}
                ).get("duration_s"),
            }
            self._set_device_metrics(entry, state)
            entry["affected_devices"] = (
                population["registered_before"] if population is not None else None
            )
            entry["grants_to_reestablish"] = (
                population["active_grants_before"] if population is not None else None
            )
            per_agent[a] = entry
            logical[a] = {
                "profile_change_required": a == "C",
                "restarted": bool(restarted),
                "preserved": False,
                "restarts": int(bool(replacement and replacement.container_id)),
                "original_instance_id": previous.resource.instance_id,
                "current_instance_id": current.resource.instance_id,
                "recovery_basis": "replacement with fresh state",
                **values,
                "metric_states": dict(metric_states),
                "censored_metrics": censored,
            }
            self._set_device_metrics(logical[a], state)
            if state is not None and not timing.get("recovery_snapshot"):
                for name in (
                    "registrations_preserved", "grants_preserved",
                    "registrations_reestablished", "grants_reestablished",
                    "devices_reauthorized", "devices_not_reauthorized",
                ):
                    logical[a]["metric_states"][name] = "partial"

        def aggregate_time(name: str) -> tuple[float | None, str]:
            values = [per_agent[a][name] for a in affected]
            if all(v is not None for v in values):
                return max(values), "observed"
            if any(per_agent[a]["metric_states"][name] == "censored" for a in affected):
                return None, "censored"
            return None, "missing"

        aggregate: dict[str, Any] = {}
        states: dict[str, str] = {}
        for name in (
            "operational_recovery_s", "authorization_recovery_s",
            "total_procedure_duration_s",
        ):
            aggregate[name], states[name] = aggregate_time(name)

        # These intervals do not necessarily share a common origin. Report the
        # longest individual duration, and retain every instance's own value.
        for name in ("withdrawal_duration_s", "provisioning_duration_s"):
            aggregate[name], states[name] = aggregate_time(name)

        validation_starts = [
            per_agent[a]["milestones"]["post_validation_start"] for a in affected
        ]
        validation_ends = [
            per_agent[a]["milestones"]["post_validation_end"] for a in affected
        ]
        if all(
            per_agent[a]["post_replacement_validation_s"] is not None for a in affected
        ):
            aggregate["post_replacement_validation_s"] = (
                max(v["monotonic_s"] for v in validation_ends)
                - min(v["monotonic_s"] for v in validation_starts)
            )
            states["post_replacement_validation_s"] = "observed"
        else:
            aggregate["post_replacement_validation_s"] = None
            states["post_replacement_validation_s"] = (
                "censored" if any(validation_starts) else "missing"
            )

        for name in (
            "affected_devices", "grants_to_reestablish", "grants_reestablished",
            "registrations_reestablished", "devices_reauthorized",
            "devices_not_reauthorized",
        ):
            values = [per_agent[a].get(name) for a in affected]
            aggregate[name] = (
                sum(values) if all(v is not None for v in values) else None
            )
            states[name] = "observed" if aggregate[name] is not None else "missing"
            if not completed and aggregate[name] is not None and name not in (
                "affected_devices", "grants_to_reestablish"
            ):
                states[name] = "partial"

        authorization_ends = [
            per_agent[a]["milestones"]["authorization_recovered"] for a in affected
        ]
        if all(v is not None for v in authorization_ends):
            operational_end = max(authorization_ends, key=lambda v: v["monotonic_s"])
        else:
            operational_end = end

        restarted_ids = [
            logical[a]["current_instance_id"] for a in AGENTS if logical[a]["restarts"]
        ]
        preserved = [a for a in AGENTS if logical[a]["preserved"]]
        self.intervention.update({
            **aggregate,
            "metric_states": {
                **states,
                "restarted_instances": "observed",
            },
            "per_agent": per_agent,
            "logical_agents": logical,
            "comparison_group": ["A", "B"],
            "restarted_instances": len(restarted_ids),
            "restarted_instance_ids": restarted_ids,
            "preserved_instances": preserved,
            "operational_end": operational_end,
        })

    @staticmethod
    def _set_device_metrics(target: dict[str, Any], state: dict[str, Any] | None) -> None:
        population = (state or {}).get("population") or {}
        for name in (
            "registered_before", "authorized_before", "active_grants_before",
            "registrations_preserved", "grants_preserved",
            "registrations_reestablished", "grants_reestablished",
            "devices_reauthorized", "devices_not_reauthorized",
            "devices_requiring_reauthorization", "authorizations_preserved",
        ):
            target[name] = population.get(name)
        target["device_comparison"] = state

    def finalize_logical_metrics(self, final: dict[str, Any] | None = None) -> None:
        """Attach comparable observations for every logical agent, including partial runs."""
        if not self.intervention or "logical_agents" not in self.intervention:
            return
        requests = self.rec.snapshot("requests")
        probes = self.rec.snapshot("availability")
        expiration_failures = [
            f for f in self.rec.snapshot("failures")
            if f.get("deadline_violation_count") and f.get("devices")
        ]
        start = self.intervention["start"]["monotonic_s"]
        end = self.intervention["operational_end"]["monotonic_s"]

        roles: dict[tuple[str, str], str] = {}
        serial_roles: dict[tuple[str, str], str] = {}
        for inst in self.all_instances:
            with inst.lock:
                for d in inst.devices.values():
                    serial_roles[(inst.resource.instance_id, d.serial)] = (
                        "population" if d.role == "population" else "auxiliary"
                    )
                    cid = d.registered_id or d.cbsd_id
                    if cid:
                        roles[(inst.resource.instance_id, cid)] = (
                            "population" if d.role == "population" else "auxiliary"
                        )

        for a, logical in self.intervention["logical_agents"].items():
            if final is not None and logical["preserved"] and a in final:
                self._set_device_metrics(
                    logical, compare_devices(self.intervention["before"][a], final[a])
                )
                report = self.continuity.get(a)
                if report and report["status"] == "fail":
                    # A preserved instance that lost service did not demonstrate
                    # uninterrupted operation; do not report structural zero recovery.
                    for name in ("operational_recovery_s", "authorization_recovery_s"):
                        logical[name] = None
                        logical["metric_states"][name] = "missing"
                    logical["recovery_basis"] = "preserved instance showed continuity failure"

            selected = [
                r for r in requests
                if r.get("agent") == a and within(r, start, end)
                and r.get("operation") in (
                    "registration", "spectrumInquiry", "grant", "heartbeat",
                    "relinquishment", "deregistration",
                )
            ]
            groups: dict[str, list[dict[str, Any]]] = {
                "population": [], "auxiliary": [], "other": [],
            }
            for r in selected:
                kinds = set()
                for item in r.get("request_items", []):
                    if r.get("operation") == "registration":
                        kinds.add(serial_roles.get(
                            (r["instance_id"], str(item.get("cbsdSerialNumber"))), "other"
                        ))
                    else:
                        kinds.add(roles.get(
                            (r["instance_id"], str(item.get("cbsdId"))), "other"
                        ))
                group = next(iter(kinds)) if len(kinds) == 1 else "other"
                groups[group].append(r)

            def summarize(group: list[dict[str, Any]]) -> dict[str, Any]:
                planned = [
                    r for r in group
                    if r.get("planned_unavailable_probe")
                    and r.get("error_type") == "transport"
                ]
                expected = [r for r in group if r.get("expected_rejection")]
                failed = [
                    r for r in group
                    if not r.get("success") and not r.get("expected_rejection")
                    and r not in planned
                ]
                return {
                    "successful_sas_requests": sum(bool(r.get("success")) for r in group),
                    "failed_sas_requests": len(failed),
                    "expected_rejections": len(expected),
                    "planned_unavailable_requests": len(planned),
                    "heartbeats": sum(
                        int(r.get("item_count", 0))
                        for r in group if r.get("operation") == "heartbeat"
                    ),
                    "successful_heartbeats": sum(
                        int(r.get("success_count", 0))
                        for r in group if r.get("operation") == "heartbeat"
                    ),
                    "deadline_violations": sum(
                        int(r.get("deadline_violation_count", 0)) for r in group
                    ),
                }

            availability = availability_summary(
                [p for p in probes if p.get("agent") == a],
                start, end,
                probe_interval=self.config["probe_interval_sec"],
                min_observations=self.config["min_observations"],
            )
            population = summarize(groups["population"])
            expiration_violations = sum(
                1
                for f in expiration_failures
                if f.get("agent") == a and start <= f["monotonic_s"] <= end
                for d in f.get("devices", [])
                if d.get("role") == "population"
            )
            if not selected:
                # No request was observed; retain null rather than implying a measured zero.
                population = {k: None for k in population}
            if expiration_violations:
                population["deadline_violations"] = (
                    (population["deadline_violations"] or 0) + expiration_violations
                )
            logical.update(population)
            logical["auxiliary_requests"] = summarize(groups["auxiliary"])
            logical["other_requests"] = summarize(groups["other"])
            logical["availability"] = availability
            # Compare coverage of actual SAS observations; endpoint coverage is separate.
            logical["temporal_coverage_fraction"] = availability["sas"]["temporal_coverage_fraction"]
            sufficient = (
                availability["endpoint"]["sufficient_observations"]
                and availability["sas"]["sufficient_observations"]
            )
            logical["observation_status"] = "sufficient" if sufficient else "insufficient_data"
            logical["authorization_observation"] = {
                "population_operation": availability["population_operation"],
                "successful_population_heartbeats_during": population["successful_heartbeats"],
                "authorizations_preserved": logical.get("authorizations_preserved"),
                "devices_reauthorized": logical.get("devices_reauthorized"),
                "devices_not_reauthorized": logical.get("devices_not_reauthorized"),
            }
            logical["observation_window"] = {
                "start": self.intervention["start"],
                "end": self.intervention["operational_end"],
            }

        group_rows = []
        for a in AGENTS:
            logical = self.intervention["logical_agents"][a]
            group_rows.append({
                "run_id": self.run_id,
                "repeat": self.item["repeat"],
                "condition": self.item["condition"],
                "agent": a,
                "comparison_group": a in ("A", "B"),
                **{
                    k: logical.get(k) for k in (
                        "profile_change_required", "restarted", "preserved", "restarts",
                        "registrations_preserved", "grants_preserved",
                        "registrations_reestablished", "grants_reestablished",
                        "devices_requiring_reauthorization", "devices_reauthorized",
                        "devices_not_reauthorized", "planned_service_interruption_s",
                        "operational_recovery_s", "authorization_recovery_s",
                        "successful_sas_requests", "failed_sas_requests", "heartbeats",
                        "deadline_violations", "temporal_coverage_fraction",
                        "observation_status",
                    )
                },
                "endpoint_availability": logical["availability"]["endpoint"]["status"],
                "sas_availability": logical["availability"]["sas"]["status"],
            })
        write_csv(self.directory / "logical_agents.csv", group_rows)

    # ---------- telemetry ----------

    def sample_once(self) -> None:
        with self.lock:
            instances = [
                i for i in self.all_instances
                if i.container_id and not i.stopped
            ]
        if not instances:
            return
        start = stamp()
        phase = self.rec.phase
        try:
            values = docker_stats_sample_many([i.resource.container for i in instances])
            error = ""
        except Exception as exc:  # noqa: BLE001
            values = [(None, None)] * len(instances)
            error = f"{type(exc).__name__}: {exc}"
        containers = []
        for inst, (cpu, mem) in zip(instances, values):
            containers.append({
                **inst.identity(),
                "container": inst.resource.container,
                "cpu_percent": cpu,
                "memory_bytes": None if mem is None else mem * 1024 * 1024,
            })
        complete = all(c["memory_bytes"] is not None for c in containers)
        self.rec.append("telemetry", {
            "phase": phase,
            "end_phase": self.rec.phase,
            "start_monotonic_s": start["monotonic_s"],
            "end_monotonic_s": time.perf_counter(),
            "containers": containers,
            "complete": complete,
            "aggregate_memory_bytes": (
                sum(c["memory_bytes"] for c in containers) if complete else None
            ),
            "error": error,
        })

    def _sample_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                self.sample_once()
            except Exception as exc:  # noqa: BLE001
                self.rec.failure("harness", f"telemetry: {type(exc).__name__}: {exc}")
            self.stop_event.wait(self.config["sample_interval_sec"])

    def observe(self, duration: float) -> None:
        end = time.perf_counter() + duration
        while True:
            self.check_deadline()
            remaining = end - time.perf_counter()
            if remaining <= 0:
                return
            self.stop_event.wait(min(0.2, remaining))

    def save_logs(self, inst: Instance) -> None:
        try:
            data = self.docker.owned("container", inst.resource.container, missing_ok=True)
            if data is None:
                return
            proc = self.docker.command(
                ["container", "logs", inst.resource.container], check=False
            )
            path = self.directory / "container_logs" / f"{inst.resource.instance_id}.txt"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(proc.stdout + proc.stderr, encoding="utf-8")
        except Exception as exc:  # noqa: BLE001
            self.rec.failure("cleanup", f"saving container logs: {type(exc).__name__}: {exc}", inst)

    # ---------- orchestration ----------

    def execute(self) -> dict[str, Any]:
        started = stamp()
        status = "incomplete"
        failure_class = None
        error = None
        external_interruption = False
        try:
            try:
                self.network = self.docker.create_network()
            except PreparationError:
                raise
            except Exception as exc:
                raise preparation_failure(f"network preparation failed: {exc}", exc) from exc
            for port in sorted({self.resources[f"{a}{g}"].port for a in AGENTS for g in (0, 1)}):
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                    try:
                        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                        sock.bind(("0.0.0.0", port))
                    except OSError as exc:
                        raise PreparationError(f"host port {port} unavailable: {exc}") from exc

            self.sampler = threading.Thread(target=self._sample_loop, daemon=True,
                                            name=f"ibp-stats-{self.run_id}")
            self.sampler.start()

            with self.phase("provisioning"):
                initial = [self.new_instance(a, 0) for a in AGENTS]
                self.parallel(self.provision, initial)
                images = {
                    a: self.current[a].baseline_container.get("image_id") for a in AGENTS
                }
                self.rec.check(
                    "provisioning:same_image", self.image_id, images,
                    all(v == self.image_id for v in images.values()),
                    attribution="combined",
                )
            with self.phase("enforcement"):
                self.parallel(self.enforce, [self.current[a] for a in AGENTS])
            with self.phase("isolation"):
                self.isolation()
            with self.phase("concurrent"):
                concurrent_start = time.perf_counter()
                for a in AGENTS:
                    self.start_probes(self.current[a])
                self.observe(self.config["concurrent_sec"])
            with self.phase("replacement"):
                self.intervene()
            with self.phase("continuity"):
                continuity_start = time.perf_counter()
                self.observe(self.config["continuity_sec"])
                continuity_end = time.perf_counter()
                final = {
                    a: self.snapshot(self.current[a], "final_continuity") for a in AGENTS
                }
                requests = self.rec.snapshot("requests")
                self.stop_availability()
                windows = {
                    "before": (concurrent_start, self.intervention["start"]["monotonic_s"]),
                    "during": (
                        self.intervention["start"]["monotonic_s"],
                        self.intervention["operational_end"]["monotonic_s"],
                    ),
                    "post_validation": (
                        self.intervention["operational_end"]["monotonic_s"],
                        self.intervention["end"]["monotonic_s"],
                    ),
                    "after": (continuity_start, continuity_end),
                }
                for a in self.intervention["unaffected_instances"]:
                    report = assess_continuity(
                        before=self.intervention["before"][a],
                        after=final[a],
                        requests=requests,
                        windows={
                            name: windows[name] for name in ("before", "during", "after")
                        },
                        min_observations=self.config["min_observations"],
                    )
                    self.continuity[a] = report
                    self.rec.check(
                        "continuity:unaffected_instance",
                        {"status": "pass"},
                        {
                            "status": report["status"],
                            "failures": report["failures"],
                            "insufficient": report["insufficient"],
                            "heartbeat_during_status": report["heartbeat_during_status"],
                        },
                        None if report["status"] == "inconclusive" else report["status"] == "pass",
                        instance=self.current[a], attribution="combined",
                    )

                # Record the same windows for every logical agent, including replaced ones.
                window_rows = []
                for a in AGENTS:
                    for name, (lo, hi) in windows.items():
                        selected = [
                            r for r in requests
                            if r.get("agent") == a and within(r, lo, hi)
                        ]
                        by_instance: dict[str, list[dict[str, Any]]] = {}
                        for r in selected:
                            by_instance.setdefault(r["instance_id"], []).append(r)
                        if not by_instance:
                            window_rows.append({
                                "agent": a, "instance_id": None, "window": name,
                                **summarize_requests([]),
                            })
                        for iid, group in by_instance.items():
                            window_rows.append({
                                "agent": a, "instance_id": iid, "window": name,
                                **summarize_requests(group),
                            })
                write_csv(self.directory / "intervention_windows.csv", window_rows)

                self.finalize_logical_metrics(final)
                for a in ("A", "B"):
                    logical = self.intervention["logical_agents"][a]
                    availability = logical["availability"]
                    unexpected = sum(
                        availability[d]["unexpected_unavailable_samples"] or 0
                        for d in ("endpoint", "sas")
                    )
                    self.rec.check(
                        "continuity:independent_availability",
                        {"unexpected_unavailable_samples": 0,
                         "minimum_probes": self.config["min_observations"]},
                        {
                            "endpoint": availability["endpoint"]["status"],
                            "sas": availability["sas"]["status"],
                            "probes": availability["probes"],
                            "unexpected_unavailable_samples": unexpected,
                        },
                        False if unexpected else (
                            True if logical["observation_status"] == "sufficient" else None
                        ),
                        instance=self.current[a], attribution="combined",
                        request_ids=availability["request_ids"],
                    )
                self.intervention["unchanged_profile_impact"] = {
                    a: {
                        "preserved": self.intervention["logical_agents"][a]["preserved"],
                        "restarted": self.intervention["logical_agents"][a]["restarted"],
                        "grants_preserved": self.intervention["logical_agents"][a]["grants_preserved"],
                        "grants_reestablished": self.intervention["logical_agents"][a]["grants_reestablished"],
                        "registrations_preserved": self.intervention["logical_agents"][a]["registrations_preserved"],
                        "planned_service_interruption_s": self.intervention["logical_agents"][a]["planned_service_interruption_s"],
                        "availability": self.intervention["logical_agents"][a]["availability"],
                    }
                    for a in ("A", "B")
                }
                for a in AGENTS:
                    inst = self.current[a]
                    self.rec.check(
                        "continuity:final_instance_running", True, final[a].get("running"),
                        None if final[a].get("snapshot_error") and not final[a].get("running")
                        else bool(final[a].get("running")),
                        instance=inst,
                        attribution="execution_infrastructure",
                    )
            status = "completed"
        except KeyboardInterrupt:
            status, failure_class, error = "incomplete", "interrupted", "KeyboardInterrupt"
            self.rec.failure("interrupted", error)
            external_interruption = True
        except Exception as exc:  # noqa: BLE001
            failure_class = classify_failure(exc)
            error = f"{type(exc).__name__}: {exc}"
            status = {
                "measured_system": "system_failed",
                "system_timeout": "system_timeout",
            }.get(failure_class, "incomplete")
            self.rec.failure(failure_class, error, traceback=traceback.format_exc())
        finally:
            failure_phase = (
                self.rec.phase if status != "completed" else None
            )
            with self.rec.lock:
                self.rec.phase = "cleanup"
            self.stop_event.set()
            self.availability_stop.set()
            threads = [
                t for i in self.all_instances for t in i.threads
            ] + list(self.availability_threads)
            if self.sampler is not None:
                threads.append(self.sampler)
            for thread in threads:
                thread.join(timeout=self.config["request_timeout_sec"] + 1)
            alive = [t.name for t in threads if t.is_alive()]
            if alive:
                self.rec.failure("cleanup", f"worker threads still running: {alive}")
            for inst in self.all_instances:
                if not inst.retired:
                    self.record_expired_devices(inst, "end_of_run")
            if self.intervention and "logical_agents" in self.intervention:
                if not (self.directory / "logical_agents.csv").exists():
                    self.finalize_logical_metrics()
            for inst in self.all_instances:
                self.save_logs(inst)
            cleanup_errors = self.docker.cleanup()
            for inst in self.all_instances:
                if inst.client is not None:
                    try:
                        inst.client.close()
                    except Exception as exc:  # noqa: BLE001
                        self.rec.failure("cleanup", f"closing HTTP client: {exc}", inst)

        checks = self.rec.snapshot("checks")
        requests = self.rec.snapshot("requests")
        failures = self.rec.snapshot("failures")
        unexpected = [
            r for r in requests
            if not r.get("success") and not r.get("expected_rejection")
            and not (
                r.get("planned_unavailable_probe")
                and r.get("error_type") == "transport"
            )
        ]
        deadline_violations = (
            sum(int(r.get("deadline_violation_count", 0)) for r in requests)
            + sum(int(f.get("deadline_violation_count", 0)) for f in failures)
        )
        observed_system_failure = has_system_observation(
            requests, checks, failures, self.rec.snapshot("availability")
        )
        if status == "completed":
            if (
                failures or unexpected or deadline_violations
                or any(c["status"] == "fail" for c in checks)
            ):
                status = "completed_with_violations"
                if observed_system_failure:
                    failure_class = "measured_system"
                elif cleanup_errors or any(f.get("category") == "cleanup" for f in failures):
                    failure_class = "cleanup"
                else:
                    failure_class = "harness"
            elif any(c["status"] == "inconclusive" for c in checks):
                status = "inconclusive"
        elif status == "incomplete" and observed_system_failure:
            # Preserve an already observed system failure even if a later
            # interruption or harness error ended the run.
            status = "system_failed"
            self.rec.event(
                "failure_reclassified", original_failure_class=failure_class,
                reason="measured-system failure was recorded before termination",
            )
            failure_class = "measured_system"

        metrics = request_metrics(requests)
        write_csv(self.directory / "metrics.csv", metrics)
        write_csv(
            self.directory / "checks.csv", checks,
            fields=[
                "experiment_id", "run_id", "repeat", "order_in_block", "condition",
                "seed", "warmup", "sequence", "timestamp_utc", "monotonic_s", "phase",
                "agent", "instance_id", "generation", "profile_id", "check",
                "attribution", "expected", "observed", "status", "request_ids",
            ],
        )
        write_csv(self.directory / "memory.csv", memory_metrics(self.rec.snapshot("telemetry")))
        instances = []
        for inst in self.all_instances:
            preserved = self.continuity.get(inst.agent, {})
            replacement = self.intervention.get("per_agent", {}).get(inst.agent, {})
            instances.append({
                **inst.identity(),
                **resource_dict({"x": inst.resource})["x"],
                "container_id": inst.container_id,
                "image_id": self.image_id,
                "profile": inst.profile.manifest(),
                "effective_configuration": inst.baseline_container,
                "timing": inst.timing,
                "final_counts": self.counts(inst),
                "grants_preserved": (
                    preserved.get("grants_preserved")
                    if inst.agent in self.continuity else None
                ),
                "grants_reestablished": (
                    replacement.get("grants_reestablished")
                    if inst.resource.generation == 1 else None
                ),
            })
        write_csv(self.directory / "instances.csv", [
            {
                "agent": i["agent"],
                "instance_id": i["instance_id"],
                "generation": i["generation"],
                "profile_id": i["profile_id"],
                "profile_sha256": i["profile"]["normalized_sha256"],
                "image_id": i["image_id"],
                "port": i["port"],
                "container_create_start_s": i["timing"].get("container_create_start_s"),
                "readiness_s": i["timing"].get("readiness_s"),
                "first_sas_s": i["timing"].get("first_sas_s"),
                "state_preparation_s": i["timing"].get("state_preparation_s"),
                "admin_preparation_s": i["timing"].get("admin_preparation_s"),
                "population_s": i["timing"].get("population_s"),
                **{f"final_{k}": v for k, v in i["final_counts"].items()},
                "grants_preserved": i["grants_preserved"],
                "grants_reestablished": i["grants_reestablished"],
            }
            for i in instances
        ])
        ended = stamp()
        completed_phases = [
            p["phase"] for p in self.phase_records if p["status"] == "completed"
        ]
        unavailable_metrics = []
        for name in (
            "restarted_instances", "affected_devices", "grants_to_reestablish",
            "grants_reestablished", "withdrawal_duration_s", "provisioning_duration_s",
            "operational_recovery_s", "authorization_recovery_s",
            "post_replacement_validation_s", "total_procedure_duration_s",
        ):
            if self.intervention.get(name) is None:
                unavailable_metrics.append({
                    "metric": name,
                    "state": (self.intervention.get("metric_states") or {}).get(
                        name, "missing"
                    ),
                    "reason": error or "metric was not observed",
                })
        for a in AGENTS:
            logical = (self.intervention.get("logical_agents") or {}).get(a) or {}
            if logical.get("observation_status") != "sufficient":
                unavailable_metrics.append({
                    "metric": f"{a}.availability",
                    "state": "partial" if logical.get("availability", {}).get("probes") else "missing",
                    "reason": "insufficient independent availability observations",
                })
        result = {
            "experiment_id": EXPERIMENT,
            "run_id": self.run_id,
            **self.item,
            **self.provenance,
            "status": status,
            "failure_class": failure_class,
            "error": error,
            "completed_phases": completed_phases,
            "failed_phase": failure_phase,
            "not_completed_phases": [p for p in PHASES if p not in completed_phases],
            "observed_system_failure": observed_system_failure,
            "external_interruption": external_interruption,
            "unavailable_metrics": unavailable_metrics,
            "start": started,
            "end": ended,
            "duration_s": ended["monotonic_s"] - started["monotonic_s"],
            "image_id": self.image_id,
            "phases": self.phase_records,
            "instances": instances,
            "intervention": self.intervention,
            "continuity": self.continuity,
            "checks_passed": sum(c["status"] == "pass" for c in checks),
            "checks_failed": sum(c["status"] == "fail" for c in checks),
            "checks_inconclusive": sum(c["status"] == "inconclusive" for c in checks),
            "unexpected_requests": len(unexpected),
            "deadline_violations": deadline_violations,
            "cleanup_errors": cleanup_errors,
            "directory": str(self.directory),
        }
        result["resume_eligible"] = resume_eligible(result)
        if self.intervention:
            atomic_json(self.directory / "intervention.json", self.intervention)
        atomic_json(self.directory / "run.json", result)
        self.rec.close()
        atomic_json(self.directory / "checksums.json", checksums(self.directory))
        return result


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", type=Path, help="JSON object overriding default parameters")
    p.add_argument("--seed", type=int)
    p.add_argument("--repeats", type=int)
    p.add_argument("--conditions", nargs="+", choices=CONDITIONS)
    p.add_argument("--order", choices=("randomized", "fixed"))
    p.add_argument("--image")
    p.add_argument("--base-port", type=int)
    for agent in AGENTS:
        p.add_argument(f"--population-{agent.lower()}", type=int)
        p.add_argument(f"--profile-{agent.lower()}")
    p.add_argument("--profile-c-replacement")
    p.add_argument("--profile-delivery", choices=("file", "builtin"))
    for name in (
        "concurrent-sec", "continuity-sec", "observation-timeout-sec",
        "request-timeout-sec", "ready-timeout-sec", "docker-timeout-sec",
        "thermal-timeout-sec", "run-timeout-sec", "sample-interval-sec",
        "probe-interval-sec", "late-threshold-ms", "heartbeat-safety-margin-sec",
        "cooldown-sec",
    ):
        p.add_argument(f"--{name}", type=float)
    for name in (
        "stop-timeout-sec", "min-observations", "batch-size",
        "heartbeat-batch-size", "heartbeat-workers",
    ):
        p.add_argument(f"--{name}", type=int)
    p.add_argument("--skip-thermal-gate", action="store_true")
    p.add_argument("--certs-dir", type=Path)
    p.add_argument("--out-dir", type=Path)
    p.add_argument("--image-id", help="Require this immutable Docker image ID")
    p.add_argument("--resume", action="store_true",
                   help="Preserve previous attempts and rerun only incomplete runs")
    p.add_argument("--plan-only", action="store_true",
                   help="Print the validated plan without starting containers")
    p.add_argument("--freeze-plan", type=Path,
                   help="Create or verify a frozen plan for this configuration")
    p.add_argument("--prepare-only", action="store_true",
                   help="Create/verify --freeze-plan and exit")
    return p.parse_args(argv)


def config_from_args(args: argparse.Namespace) -> dict[str, Any]:
    config = default_config()
    if args.config:
        loaded = json.loads(args.config.read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            raise ValueError("configuration file must contain a JSON object")
        unknown = set(loaded) - set(config)
        if unknown:
            raise ValueError(f"unknown configuration fields: {sorted(unknown)}")
        for key, value in loaded.items():
            if key in ("populations", "profiles") and isinstance(value, dict):
                config[key].update(value)
            else:
                config[key] = value
    for key in default_config():
        if key in ("populations", "profiles", "thermal_gate"):
            continue
        value = getattr(args, key, None)
        if value is not None:
            config[key] = value
    for agent in AGENTS:
        pop = getattr(args, f"population_{agent.lower()}")
        profile = getattr(args, f"profile_{agent.lower()}")
        if pop is not None:
            config["populations"][agent] = pop
        if profile is not None:
            config["profiles"][agent] = profile
    if args.profile_c_replacement is not None:
        config["profiles"]["C_replacement"] = args.profile_c_replacement
    if args.skip_thermal_gate:
        config["thermal_gate"] = False
    return config


def make_plan(config: dict[str, Any]) -> tuple[dict[str, ProfileSpec], dict[str, Any]]:
    profiles = validate_config(config)
    vectors = build_vectors(profiles)
    plan = {
        "experiment_id": EXPERIMENT,
        "configuration": config,
        "profiles": {k: p.manifest() for k, p in profiles.items()},
        "vectors": vectors,
        "schedule": build_schedule(config),
        "phases": list(PHASES),
        "attribution": ATTRIBUTION,
        "metric_definitions": METRIC_DEFINITIONS,
        "resume_policy": RESUME_POLICY,
    }
    return profiles, plan


def freeze_plan(path: Path, plan: dict[str, Any]) -> None:
    frozen = {
        "plan_sha256": canonical_hash(plan),
        "plan": plan,
        "scripts": {
            p.name: sha256_file(p)
            for p in (
                Path(__file__).resolve(),
                LOAD_DIR / "integrated_band_profile_plan.py",
                LOAD_DIR / "integrated_band_profile_evidence.py",
                LOAD_DIR / "common.py",
                LOAD_DIR / "lifecycle_decomp_bench.py",
            )
        },
    }
    if path.exists():
        previous = json.loads(path.read_text(encoding="utf-8"))
        if previous != frozen:
            raise PreparationError(
                f"integrated plan differs from frozen plan: {path}; use a new campaign directory"
            )
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("x", encoding="utf-8") as fh:
            json.dump(frozen, fh, indent=2, ensure_ascii=False)
            fh.write("\n")


RUN_FIELDS = [
    "run_id", "repeat", "order_in_block", "condition", "seed", "status",
    "failure_class", "error", "duration_s", "checks_passed", "checks_failed",
    "checks_inconclusive", "unexpected_requests", "deadline_violations",
    "restarted_instances", "affected_devices", "grants_to_reestablish",
    "grants_reestablished", "operational_recovery_s", "authorization_recovery_s",
    "total_procedure_duration_s", "failed_phase", "resume_eligible", "directory",
]


def run_row(run: dict[str, Any]) -> dict[str, Any]:
    intervention = run.get("intervention") or {}
    return {
        key: run.get(key) if key in run else intervention.get(key)
        for key in RUN_FIELDS
    }


def recover_unfinished_run(directory: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """Finalize evidence left by a process that stopped before writing run.json."""
    started_path = directory / "started.json"
    if not started_path.is_file():
        raise PreparationError(f"cannot identify unfinished run: {directory}")
    started = json.loads(started_path.read_text(encoding="utf-8"))
    streams: dict[str, list[dict[str, Any]]] = {}
    truncated = []
    for name in ("requests", "events", "telemetry", "checks", "failures", "availability"):
        path = directory / f"{name}.jsonl"
        rows = []
        if path.is_file():
            with path.open(encoding="utf-8") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    try:
                        rows.append(json.loads(line))
                    except ValueError:
                        truncated.append(name)
        streams[name] = rows

    instances: dict[str, dict[str, Any]] = {}
    phases: dict[str, dict[str, Any]] = {}
    for rows in streams.values():
        for row in rows:
            iid = row.get("instance_id")
            if iid and iid not in instances:
                instances[iid] = {
                    "instance_id": iid,
                    "agent": row.get("agent"),
                    "profile_id": row.get("profile_id"),
                    "generation": row.get("generation"),
                }
    for event in streams["events"]:
        if event.get("event") == "phase_start":
            phases[event["phase_name"]] = {
                "phase": event["phase_name"], "status": "incomplete",
            }
        elif event.get("event") == "phase_end":
            phases.setdefault(event["phase_name"], {"phase": event["phase_name"]})
            phases[event["phase_name"]]["status"] = event.get("status")

    observed = has_system_observation(
        streams["requests"], streams["checks"], streams["failures"],
        streams["availability"],
    )
    failure_class = "measured_system" if observed else "interrupted"
    status = "system_failed" if observed else "incomplete"
    if truncated and not observed:
        # The missing evidence prevents a safe determination; retain the attempt.
        failure_class = "unknown"
    completed = [name for name, p in phases.items() if p["status"] == "completed"]
    run = {
        **started,
        "experiment_id": EXPERIMENT,
        "status": status,
        "failure_class": failure_class,
        "error": "process terminated before finalizing the run",
        "recovered_after_termination": True,
        "truncated_streams": sorted(set(truncated)),
        "observed_system_failure": observed,
        "phases": list(phases.values()),
        "completed_phases": completed,
        "failed_phase": next(
            (name for name, p in phases.items() if p["status"] != "completed"), None
        ),
        "not_completed_phases": [p for p in PHASES if p not in completed],
        "instances": list(instances.values()),
        "intervention": {},
        "continuity": {},
        "unavailable_metrics": [{
            "metric": "run_summary",
            "state": "missing",
            "reason": "process terminated before finalizing the run",
        }],
        "cleanup_errors": [],
        "directory": str(directory),
        "image_id": started.get("image_id") or (manifest.get("image") or {}).get("id"),
    }
    run["resume_eligible"] = resume_eligible(run)
    atomic_json(directory / "run.json", run)
    atomic_json(directory / "checksums.json", checksums(directory))
    return run


def attempt_history(out: Path, plan_hash: str) -> list[dict[str, Any]]:
    history = []
    for manifest_path in sorted(out.glob("attempt_*/manifest.json")):
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if manifest.get("plan_sha256") != plan_hash:
            raise PreparationError(
                f"cannot resume with a different plan: {manifest_path}"
            )
        for directory in sorted((manifest_path.parent / "runs").glob("*")):
            if not directory.is_dir():
                continue
            run_path = directory / "run.json"
            if run_path.is_file():
                run = json.loads(run_path.read_text(encoding="utf-8"))
            else:
                run = recover_unfinished_run(directory, manifest)
            if run.get("plan_sha256") not in (None, plan_hash):
                raise PreparationError(f"run belongs to a different plan: {run_path}")
            history.append(run)
    return history


def previous_completed(out: Path, plan_hash: str) -> dict[str, dict[str, Any]]:
    """Return retained observations; only explicitly eligible attempts may be repeated."""
    retained: dict[str, dict[str, Any]] = {}
    for run in attempt_history(out, plan_hash):
        key = schedule_key(run)
        if key in retained:
            raise PreparationError(
                f"multiple attempts follow a retained observation for {key}"
            )
        if not resume_eligible(run):
            retained[key] = run
    return retained


def cleanup_previous_attempts(out: Path) -> None:
    """Remove leftover resources only when their recorded run ownership matches."""
    for resource_path in sorted(out.glob("attempt_*/runs/*/resources.json")):
        data = json.loads(resource_path.read_text(encoding="utf-8"))
        run_id = data["run_id"]

        class RecoveryLog:
            def __init__(self, path: Path) -> None:
                self.path = path

            def write(self, value: dict[str, Any]) -> None:
                with self.path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps({**stamp(), **value}) + "\n")

            def event(self, name: str, **kwargs: Any) -> None:
                self.write({"event": name, **kwargs})

            def failure(self, category: str, message: str, **kwargs: Any) -> None:
                self.write({"category": category, "message": message, **kwargs})

        log = RecoveryLog(resource_path.parent / "recovery_cleanup.jsonl")
        docker = DockerResources(run_id, 120, log)  # type: ignore[arg-type]
        for kind, target in (
            ("container", docker.containers),
            ("volume", docker.volumes),
            ("network", docker.networks),
        ):
            listing = {
                "container": ["container", "ls", "-a", "--format", "{{.Names}}"],
                "volume": ["volume", "ls", "--format", "{{.Name}}"],
                "network": ["network", "ls", "--format", "{{.Name}}"],
            }[kind]
            listing[2:2] = ["--filter", f"label={OWNER_LABEL}={run_id}"]
            names = docker.command(listing).stdout.splitlines()
            allowed = set(data[f"{kind}s"])
            for name in names:
                if name in allowed:
                    target.append(name)
        errors = docker.cleanup()
        if errors:
            raise PreparationError(f"previous attempt cleanup failed: {errors}")


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        config = config_from_args(args)
        profiles, plan = make_plan(config)
        if args.plan_only:
            print(json.dumps(plan, indent=2, ensure_ascii=False))
            return 0
        if args.freeze_plan:
            freeze_path = args.freeze_plan.expanduser().resolve()
            safe_output(freeze_path.parent)
            freeze_plan(freeze_path, plan)
        if args.prepare_only:
            if not args.freeze_plan:
                raise PreparationError("--prepare-only requires --freeze-plan")
            return 0
        certs = ldb._resolve_certs(args.certs_dir)
        default_out = ROOT / "artifacts" / "raw" / (
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + EXPERIMENT
        )
        out = safe_output(args.out_dir or default_out, certs)
    except Exception as exc:  # noqa: BLE001
        print(f"PREPARATION ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    out.mkdir(parents=True, exist_ok=True)
    lock_path = out / ".integrated.lock"
    import fcntl

    lock_fh = lock_path.open("a", encoding="utf-8")
    try:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_fh.close()
        print(f"PREPARATION ERROR: another benchmark is using {out}", file=sys.stderr)
        return 2

    previous_handler = None
    if threading.current_thread() is threading.main_thread():
        def terminate(signum: int, frame: Any) -> None:
            raise KeyboardInterrupt
        previous_handler = signal.signal(signal.SIGTERM, terminate)

    try:
        return execute_campaign(args, config, profiles, plan, certs, out)
    finally:
        if previous_handler is not None:
            signal.signal(signal.SIGTERM, previous_handler)
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        lock_fh.close()


def execute_campaign(
    args: argparse.Namespace,
    config: dict[str, Any],
    profiles: dict[str, ProfileSpec],
    plan: dict[str, Any],
    certs: Path,
    out: Path,
) -> int:
    plan_hash = canonical_hash(plan)
    attempt_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "_" + new_run_id()
    attempt = out / f"attempt_{attempt_id}"
    attempt.mkdir(parents=True, exist_ok=False)
    atomic_json(attempt / "plan.json", plan)
    manifest: dict[str, Any] = {
        "experiment_id": EXPERIMENT,
        "status": "preparing",
        "created": stamp(),
        "plan_sha256": plan_hash,
        "configuration": config,
        "schedule": plan["schedule"],
        "profiles": plan["profiles"],
        "reference_evidence_commit": "4550ad9840e661af85b046f7c9775cf2dd87253e",
        "clock": {
            "correlation": "UTC",
            "duration": "time.perf_counter (monotonic)",
        },
        "metric_definitions": METRIC_DEFINITIONS,
        "resume_policy": RESUME_POLICY,
        "attribution": ATTRIBUTION,
        "runs": [],
    }
    manifest_path = attempt / "manifest.json"
    atomic_json(manifest_path, manifest)
    runs: list[dict[str, Any]] = []
    interrupted = False
    preparation_failed = False

    def persist() -> None:
        manifest["runs"] = [run_row(r) for r in runs]
        atomic_json(manifest_path, manifest)
        write_csv(attempt / "runs.csv", [run_row(r) for r in runs], RUN_FIELDS)
        write_csv(attempt / "comparison.csv", compare_runs(runs))

    try:
        reused: dict[str, dict[str, Any]] = {}
        previous_attempts = [
            p for p in out.glob("attempt_*/manifest.json") if p != manifest_path
        ]
        if previous_attempts and not args.resume:
            raise PreparationError(
                "output directory already contains attempts; use --resume or a new directory"
            )
        if args.resume:
            reused = previous_completed(out, plan_hash)
            cleanup_previous_attempts(out)
        required_certs = (
            "ca.cert", "domain_proxy.cert", "domain_proxy.key", "server.cert", "server.key"
        )
        missing = [name for name in required_certs if not (certs / name).is_file()]
        if missing:
            raise PreparationError(f"missing certificate files in {certs}: {missing}")
        ctx = build_mtls_context(certs)
        proc = subprocess.run(
            ["docker", "image", "inspect", "--format", "{{.Id}}", config["image"]],
            capture_output=True, text=True, timeout=config["docker_timeout_sec"],
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            raise PreparationError(f"Docker image unavailable: {config['image']}: {proc.stderr.strip()}")
        image_id = proc.stdout.strip()
        if args.image_id and args.image_id != image_id:
            raise PreparationError(
                f"Docker image differs from required ID: {image_id} != {args.image_id}"
            )
        environment = capture_manifest(
            seed=config["seed"],
            n=sum(config["populations"].values()),
            warmup=0,
            script_paths=[
                Path(__file__).resolve(),
                LOAD_DIR / "integrated_band_profile_plan.py",
                LOAD_DIR / "integrated_band_profile_evidence.py",
                LOAD_DIR / "common.py",
                LOAD_DIR / "lifecycle_decomp_bench.py",
            ],
            certs_dir=certs,
        )
        if args.resume:
            for previous_path in sorted(out.glob("attempt_*/manifest.json")):
                if previous_path == manifest_path:
                    continue
                previous_manifest = json.loads(previous_path.read_text(encoding="utf-8"))
                previous_image = (previous_manifest.get("image") or {}).get("id")
                previous_commit = previous_manifest.get("commit")
                current_commit = environment.get("git", {}).get("commit")
                if previous_image and previous_image != image_id:
                    raise PreparationError(
                        f"cannot resume with a different Docker image: {previous_path}"
                    )
                if previous_commit and previous_commit != current_commit:
                    raise PreparationError(
                        f"cannot resume with a different code commit: {previous_path}"
                    )
                previous_scripts = (
                    previous_manifest.get("environment") or {}
                ).get("script_hashes")
                if previous_scripts is not None and previous_scripts != environment.get(
                    "script_hashes"
                ):
                    raise PreparationError(
                        f"cannot resume with different benchmark scripts: {previous_path}"
                    )
        manifest.update({
            "environment": environment,
            "image": {
                "requested": config["image"],
                "id": image_id,
                "repo_digest": image_digest(config["image"]),
            },
            "commit": environment.get("git", {}).get("commit"),
            "status": "running",
        })
        persist()

        for item in plan["schedule"]:
            key = schedule_key(item)
            if key in reused:
                runs.append(reused[key])
                persist()
                continue
            run_id = new_run_id()
            run_dir = attempt / "runs" / f"{key}_{run_id}"
            gate_path = attempt / "thermal" / f"{key}_{run_id}.json"
            if config["thermal_gate"]:
                gate = wait_thermal_gate(
                    timeout_sec=config["thermal_timeout_sec"],
                    out_path=gate_path,
                    label=f"{EXPERIMENT}_{key}",
                )
                if not gate.get("passed"):
                    runs.append({
                        **item, "run_id": run_id, "status": "preparation_failed",
                        "failure_class": "infrastructure_timeout",
                        "error": "thermal gate timeout",
                        "resume_eligible": True,
                        "directory": None,
                    })
                    preparation_failed = True
                    persist()
                    break

            resources = plan_resources(run_id, run_dir, config)
            run = IntegratedRun(
                config=config, profiles=profiles, vectors=plan["vectors"],
                item=item, directory=run_dir, certs=certs, ctx=ctx,
                image_id=image_id, run_id=run_id,
            )
            run.provenance = {
                "plan_sha256": plan_hash,
                "pairing_sha256": canonical_hash({
                    "configuration": config,
                    "profiles": {
                        k: p["normalized_sha256"] for k, p in plan["profiles"].items()
                    },
                    "seed": item["seed"],
                    "repeat": item["repeat"],
                }),
                "commit": manifest.get("commit"),
                "attempt": attempt.name,
            }
            atomic_json(run_dir / "started.json", {
                **item,
                **run.provenance,
                "run_id": run_id,
                "image_id": image_id,
                "start": stamp(),
            })
            atomic_json(run_dir / "resources.json", {
                "run_id": run_id,
                "containers": [r.container for r in resources.values()],
                "volumes": [r.volume for r in resources.values()],
                "networks": [f"sas-ibp-{run_id}-net"],
                "resources": resource_dict(resources),
            })
            result = run.execute()
            runs.append(result)
            persist()
            if result.get("failure_class") == "interrupted" or result.get(
                "external_interruption"
            ):
                interrupted = True
                break
            if result.get("cleanup_errors"):
                break
            if config["cooldown_sec"]:
                time.sleep(config["cooldown_sec"])
    except KeyboardInterrupt:
        interrupted = True
        manifest["error"] = "KeyboardInterrupt"
    except Exception as exc:  # noqa: BLE001
        preparation_failed = True
        manifest["error"] = f"{type(exc).__name__}: {exc}"
        manifest["failure_class"] = (
            "preparation" if isinstance(exc, (PreparationError, FileNotFoundError))
            else "harness"
        )

    recorded = {schedule_key(r) for r in runs}
    manifest["not_run"] = [
        item for item in plan["schedule"] if schedule_key(item) not in recorded
    ]
    if interrupted:
        manifest["status"] = "interrupted"
    elif preparation_failed:
        manifest["status"] = "preparation_failed"
    elif manifest["not_run"] or any(r["status"] not in TERMINAL_STATUSES for r in runs):
        manifest["status"] = "incomplete"
    elif all(r["status"] == "completed" for r in runs):
        manifest["status"] = "completed"
    else:
        manifest["status"] = "completed_with_violations"
    manifest["finished"] = stamp()

    history = []
    try:
        for run in attempt_history(out, plan_hash):
            history.append({
                "run_id": run.get("run_id"),
                "repeat": run.get("repeat"),
                "condition": run.get("condition"),
                "status": run.get("status"),
                "failure_class": run.get("failure_class"),
                "resume_eligible": resume_eligible(run),
                "directory": run.get("directory"),
            })
    except (PreparationError, OSError, ValueError) as exc:
        manifest["history_error"] = f"{type(exc).__name__}: {exc}"
    manifest["attempt_history"] = history
    write_csv(attempt / "attempt_history.csv", history, fields=[
        "run_id", "repeat", "condition", "status", "failure_class",
        "resume_eligible", "directory",
    ])
    reliability = {}
    for condition in config["conditions"]:
        selected = [r for r in runs if r.get("condition") == condition]
        observed = [
            metric_observation(r, "system_failure", "reliability") for r in selected
        ]
        values = [o["value"] for o in observed if o["state"] == "observed"]
        reliability[condition] = {
            "scheduled": sum(i["condition"] == condition for i in plan["schedule"]),
            "recorded": len(selected),
            "system_outcomes_observed": len(values),
            "system_failures": sum(values) if values else None,
            "system_failure_fraction": sum(values) / len(values) if values else None,
            "inconclusive": sum(r.get("status") == "inconclusive" for r in selected),
            "other_or_incomplete": len(selected) - len(values),
        }
    manifest["reliability"] = reliability
    manifest["cleanup_errors"] = [
        {"run_id": r.get("run_id"), "errors": r.get("cleanup_errors")}
        for r in runs
        if r.get("cleanup_errors")
        and r.get("directory")
        and Path(r["directory"]).parent.parent == attempt
    ]
    persist()
    atomic_json(out / "latest_attempt.json", {
        "attempt": attempt.name,
        "manifest": str(manifest_path),
        "status": manifest["status"],
    })
    print(f"{EXPERIMENT}: {manifest['status']} — {manifest_path}", flush=True)
    if interrupted:
        return 130
    if preparation_failed:
        return 2
    if manifest["cleanup_errors"]:
        return 2
    if manifest["status"] == "completed":
        return 0
    if manifest["status"] == "completed_with_violations":
        # Collection is complete; experimental outcomes are reported separately.
        return 3
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
