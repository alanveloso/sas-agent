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

import lifecycle_decomp_bench as ldb  # noqa: E402
from common import (  # noqa: E402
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
from integrated_band_profile_evidence import (  # noqa: E402
    Recorder,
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
from integrated_band_profile_plan import (  # noqa: E402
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
    print(json.dumps({"registrations": regs, "grants": grants, "grant_details": details}))
finally:
    c.close()
"""


class PreparationError(RuntimeError):
    pass


class SystemFailure(RuntimeError):
    pass


class RunTimeout(TimeoutError):
    pass


@dataclass
class Device:
    index: int
    serial: str
    role: str = "population"
    cbsd_id: str | None = None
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
                for extra in errors[1:]:
                    self.rec.failure("harness", f"parallel operation: {type(extra).__name__}: {extra}")
                raise errors[0]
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
                    d.cbsd_id = response["cbsdId"]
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
                    raise RunTimeout(f"timeout draining requests for {inst.agent}")
                inst.lock.wait(timeout=remaining)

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
            raise PreparationError(f"state preparation failed for {inst.agent}: {exc}") from exc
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
            raise PreparationError(f"container start failed for {inst.agent}: {exc}") from exc
        inst.timing["container_create_start_s"] = time.perf_counter() - t

        trace: dict[str, Any] = {}
        ok, polls, error = wait_http_200(
            f"{inst.base}/ready", self.ctx, self.config["ready_timeout_sec"], trace=trace
        )
        if not ok:
            raise SystemFailure(f"{inst.agent} authenticated readiness failed: {error}")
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

        fresh = self.read_db(inst)
        self.rec.check(
            "fresh_state",
            {"registrations": 0, "grants": 0},
            None if fresh is None else {
                "registrations": len(fresh["registrations"]),
                "grants": len(fresh["grants"]),
            },
            None if fresh is None else not fresh["registrations"] and not fresh["grants"],
            instance=inst, attribution="execution_infrastructure",
        )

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
                raise PreparationError(f"{inst.agent}: administrative preparation failed: {path}")
        inst.timing["admin_preparation_s"] = time.perf_counter() - t

        if r.generation == 1:
            previous = next(
                i for i in self.all_instances
                if i.agent == inst.agent and i.resource.generation == 0
            )
            self.verify_previous_state_absent(previous, inst)

        population_start = time.perf_counter()
        population = [d for d in inst.devices.values() if d.role == "population"]
        self.register(inst, population, "population")
        self.grant(inst, population, "population")
        active = [d for d in population if d.active and d.grant_id]
        initial_chunks = chunked(active, self.config["heartbeat_batch_size"])

        def activate(worker: int) -> None:
            for chunk in initial_chunks[worker::self.config["heartbeat_workers"]]:
                self.check_deadline()
                self.heartbeat(inst, chunk, "initial_heartbeat", initial=True)

        self.parallel(activate, list(range(self.config["heartbeat_workers"])))
        inst.timing["population_s"] = time.perf_counter() - population_start
        self.start_heartbeats(inst)

        auxiliary = [inst.devices[-1], inst.devices[-2], inst.devices[-3]]
        self.register(inst, auxiliary, "auxiliary_registration")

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

    def snapshot(self, inst: Instance, label: str) -> dict[str, Any]:
        with inst.lock:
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
        result: dict[str, Any] = {
            **inst.identity(),
            "label": label,
            **stamp(),
            "registrations": registrations,
            "grants": grants,
            "deadlines": deadlines,
            "counts": self.counts(inst),
            "admission_open": inst.admission,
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
                            f"ibp_fcc/{d.serial}" for d in inst.devices.values()
                            if d.role == "population"
                        }
                        result["persisted"] = {
                            "registrations": sorted(
                                c for c in db["registrations"] if c in population_ids
                            ),
                            "grants": {
                                g: c for g, c in db["grants"].items() if c in population_ids
                            },
                        }
                        result["persisted_total_registrations"] = len(db["registrations"])
                        result["persisted_total_active_grants"] = len(db["grants"])
                        result["persisted_grant_details"] = {
                            g: detail for g, detail in db["grant_details"].items()
                            if g in result["persisted"]["grants"]
                        }
        except Exception as exc:  # noqa: BLE001
            self.rec.failure("harness", f"container snapshot failed: {type(exc).__name__}: {exc}", inst)
            result["snapshot_error"] = str(exc)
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
                    self.inquiry_item(inst, f"ibp_fcc/{d.serial}"), 103,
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
        previous = next(
            (d for d in old.devices.values() if d.role == "population"), None
        )
        saved = old.timing.get("retired_identity")
        if not saved and previous is not None:
            saved = {"cbsd_id": previous.cbsd_id, "grant_id": previous.grant_id}
        if not saved or not saved.get("cbsd_id"):
            self.rec.check(
                "replacement:previous_identity_available", True, False, None,
                instance=new, attribution="harness",
            )
            return
        self.expect(
            "replacement:previous_registration_absent", new, "spectrumInquiry",
            self.inquiry_item(new, saved["cbsd_id"]), 103, old,
        )
        if saved.get("grant_id"):
            self.expect(
                "replacement:previous_grant_absent", new, "heartbeat",
                {
                    "cbsdId": saved["cbsd_id"],
                    "grantId": saved["grant_id"],
                    "operationState": "AUTHORIZED",
                },
                103, old,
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
        self.quiesce(inst)
        self.rec.event("admission_suspended", inst, mechanism="external_harness_gate")

        with inst.lock:
            devices = list(inst.devices.values())
            active = [d for d in devices if d.active and d.grant_id]
            representative = next(
                (d for d in devices if d.role == "population" and d.cbsd_id), None
            )
            if representative is not None:
                inst.timing["retired_identity"] = {
                    "cbsd_id": representative.cbsd_id,
                    "grant_id": representative.grant_id,
                }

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
        return result

    def intervene(self) -> None:
        condition = self.item["condition"]
        affected = ["C"] if condition == "selective" else list(AGENTS)
        unaffected = [a for a in AGENTS if a not in affected]
        before = {a: self.snapshot(self.current[a], "before_intervention") for a in AGENTS}
        old = dict(self.current)

        start = stamp()
        self.intervention = {
            "condition": condition,
            "start": start,
            "affected_instances": affected,
            "unaffected_instances": unaffected,
            "before": before,
            "status": "incomplete",
        }
        self.rec.event("intervention_start", affected_instances=affected)
        # Start valid SAS probes immediately on instances that remain in service.
        for agent in unaffected:
            old[agent].probe_wakeup.set()

        def replace(agent: str) -> dict[str, Any]:
            previous = old[agent]
            withdrawal = self.retire(previous)
            replacement = self.new_instance(agent, 1)
            self.provision(replacement)
            recovered = stamp()
            self.enforce(replacement)
            return {
                "agent": agent,
                "withdrawal": withdrawal,
                "recovered": recovered,
                "replacement_instance_id": replacement.resource.instance_id,
            }

        results = self.parallel(replace, affected)
        end = stamp()
        self.intervention["end"] = end
        self.intervention["intervention_duration_s"] = end["monotonic_s"] - start["monotonic_s"]
        self.intervention["replacement_duration_s"] = (
            end["monotonic_s"] - start["monotonic_s"]
        )

        per_agent: dict[str, Any] = {}
        for result in results:
            a = result["agent"]
            new = self.current[a]
            previous = old[a]
            before_grants = before[a]["grants"]
            restored = 0
            for index, d in new.devices.items():
                if d.role != "population" or not d.active:
                    continue
                prior = previous.devices[index]
                # Serials identify the same logical device across fresh registrations.
                if prior.serial == d.serial and index in self._previously_granted(before[a], previous):
                    restored += 1
            ready = new.timing.get("ready")
            first = new.timing.get("first_sas")
            stopped = result["withdrawal"]["stopped"]["monotonic_s"]
            closed = result["withdrawal"]["admission_closed"]["monotonic_s"]
            per_agent[a] = {
                **result,
                "affected_devices": before[a]["counts"]["registered"],
                "grants_to_reestablish": len(before_grants),
                "grants_reestablished": restored,
                "endpoint_unavailability_s": (
                    ready["monotonic_s"] - stopped if ready else None
                ),
                "admission_to_first_sas_s": (
                    first["monotonic_s"] - closed if first else None
                ),
                "service_interruption_s": result["recovered"]["monotonic_s"] - closed,
                "recovery_s": result["recovered"]["monotonic_s"] - start["monotonic_s"],
            }

        after = {a: self.snapshot(self.current[a], "after_intervention") for a in AGENTS}
        self.intervention.update({
            "after": after,
            "per_agent": per_agent,
            "restarted_instances": len(results),
            "affected_devices": sum(v["affected_devices"] for v in per_agent.values()),
            "grants_to_reestablish": sum(v["grants_to_reestablish"] for v in per_agent.values()),
            "grants_reestablished": sum(v["grants_reestablished"] for v in per_agent.values()),
            "recovery_s": max(v["recovery_s"] for v in per_agent.values()),
            "unaffected_downtime_s": None,
            "status": "completed",
        })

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
            (
                len(checks) == 2
                and all(c["status"] == "pass" for c in checks)
            ),
            instance=c_new, attribution="band_profile",
        )

        # If the actual intervention was too short, collect additional observations
        # separately. These do not retroactively prove continuity during replacement.
        extension_start = time.perf_counter()
        extension_end = extension_start + self.config["observation_timeout_sec"]
        while time.perf_counter() < extension_end:
            rows = self.rec.snapshot("requests")
            enough = True
            for a in unaffected:
                iid = self.current[a].resource.instance_id
                n = sum(
                    r.get("instance_id") == iid and r.get("success")
                    and within(r, start["monotonic_s"], end["monotonic_s"])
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
        self.intervention["supplemental_observation_end"] = stamp()
        self.rec.event("intervention_end", intervention_duration_s=
                       self.intervention["intervention_duration_s"])
        atomic_json(self.directory / "intervention.json", self.intervention)

    @staticmethod
    def _previously_granted(before: dict[str, Any], previous: Instance) -> set[int]:
        owners = set(before["grants"].values())
        saved = before.get("grant_device_indices")
        if saved is not None:
            return set(saved)
        # Deregistration clears cbsd_id; reconstruct deterministic registration IDs.
        return {
            index for index, d in previous.devices.items()
            if d.role == "population" and f"ibp_fcc/{d.serial}" in owners
        }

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
        try:
            try:
                self.network = self.docker.create_network()
            except PreparationError:
                raise
            except Exception as exc:
                raise PreparationError(f"network preparation failed: {exc}") from exc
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
                windows = {
                    "before": (concurrent_start, self.intervention["start"]["monotonic_s"]),
                    "during": (
                        self.intervention["start"]["monotonic_s"],
                        self.intervention["end"]["monotonic_s"],
                    ),
                    "after": (continuity_start, continuity_end),
                }
                for a in self.intervention["unaffected_instances"]:
                    report = assess_continuity(
                        before=self.intervention["before"][a],
                        after=final[a],
                        requests=requests,
                        windows=windows,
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

                unaffected_failures = []
                for a in self.intervention["unaffected_instances"]:
                    unaffected_failures.extend(self.continuity[a]["failures"])
                self.intervention["unaffected_impact"] = {
                    a: {
                        "status": report["status"],
                        "failures": report["failures"],
                        "grants_preserved": report["grants_preserved"],
                        "registrations_preserved": report["registrations_preserved"],
                    }
                    for a, report in self.continuity.items()
                }
                unaffected_agents = self.intervention["unaffected_instances"]
                if (
                    unaffected_agents and not unaffected_failures
                    and all(
                        self.continuity.get(a, {}).get("status") == "pass"
                        for a in unaffected_agents
                    )
                ):
                    self.intervention["unaffected_downtime_s"] = 0.0
                else:
                    # Exact downtime cannot be inferred from discrete failed requests.
                    self.intervention["unaffected_downtime_s"] = None
                self.intervention["unaffected_downtime_definition"] = (
                    "0 means continuity checks passed without observed failure; null means "
                    "a failure occurred, observations were insufficient, or there were no "
                    "unaffected instances"
                )
                for a in AGENTS:
                    inst = self.current[a]
                    self.rec.check(
                        "continuity:final_instance_running", True, final[a].get("running"),
                        bool(final[a].get("running")), instance=inst,
                        attribution="execution_infrastructure",
                    )
            status = "completed"
        except KeyboardInterrupt:
            status, failure_class, error = "incomplete", "interrupted", "KeyboardInterrupt"
            self.rec.failure("interrupted", error)
        except Exception as exc:  # noqa: BLE001
            if isinstance(exc, PreparationError):
                failure_class = "preparation"
            elif isinstance(exc, (RunTimeout, TimeoutError, subprocess.TimeoutExpired)):
                failure_class = "timeout"
            elif isinstance(exc, SystemFailure):
                failure_class = "measured_system"
            else:
                failure_class = "harness"
            error = f"{type(exc).__name__}: {exc}"
            status = "incomplete"
            self.rec.failure(failure_class, error, traceback=traceback.format_exc())
        finally:
            with self.rec.lock:
                self.rec.phase = "cleanup"
            self.stop_event.set()
            threads = [t for i in self.all_instances for t in i.threads]
            if self.sampler is not None:
                threads.append(self.sampler)
            for thread in threads:
                thread.join(timeout=self.config["request_timeout_sec"] + 1)
            alive = [t.name for t in threads if t.is_alive()]
            if alive:
                self.rec.failure("cleanup", f"worker threads still running: {alive}")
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
        deadline_violations = sum(int(r.get("deadline_violation_count", 0)) for r in requests)
        if status == "completed":
            if (
                failures or unexpected or deadline_violations
                or any(c["status"] == "fail" for c in checks)
            ):
                status = "completed_with_failures"
                failure_class = failure_class or (
                    "cleanup" if cleanup_errors and not unexpected
                    and not any(c["status"] == "fail" for c in checks)
                    else "measured_system"
                )
            elif any(c["status"] == "inconclusive" for c in checks):
                status = "inconclusive"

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
        result = {
            "experiment_id": EXPERIMENT,
            "run_id": self.run_id,
            **self.item,
            "status": status,
            "failure_class": failure_class,
            "error": error,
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
    "grants_reestablished", "intervention_duration_s", "recovery_s", "directory",
]


def run_row(run: dict[str, Any]) -> dict[str, Any]:
    intervention = run.get("intervention") or {}
    return {
        key: run.get(key) if key in run else intervention.get(key)
        for key in RUN_FIELDS
    }


def previous_completed(out: Path, plan_hash: str) -> dict[str, dict[str, Any]]:
    completed: dict[str, dict[str, Any]] = {}
    for manifest_path in sorted(out.glob("attempt_*/manifest.json")):
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if manifest.get("plan_sha256") != plan_hash:
            raise PreparationError(
                f"cannot resume with a different plan: {manifest_path}"
            )
        for run_path in sorted((manifest_path.parent / "runs").glob("*/run.json")):
            run = json.loads(run_path.read_text(encoding="utf-8"))
            # Completed measurements, including unfavorable ones, are not repeated.
            if run.get("status") in ("completed", "completed_with_failures", "inconclusive"):
                completed[schedule_key(run)] = run
    return completed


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
        "metric_definitions": {
            "individual_latency_ms": "HTTP round trip of a request containing one SAS item",
            "batch_latency_ms": "HTTP round trip of a request containing multiple SAS items",
            "phase_duration_s": "wall duration of the complete experimental phase",
            "outliers": "all observations retained",
            "continuity_windows": "only requests fully contained in each window",
        },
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
                        "failure_class": "preparation", "error": "thermal gate timeout",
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
            if result.get("failure_class") == "interrupted":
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
    elif manifest["not_run"] or any(r["status"] == "incomplete" for r in runs):
        manifest["status"] = "incomplete"
    elif all(r["status"] == "completed" for r in runs):
        manifest["status"] = "completed"
    else:
        manifest["status"] = "completed_with_failures"
    manifest["finished"] = stamp()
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
    return 0 if manifest["status"] == "completed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
