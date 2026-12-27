"""Opt-in readiness polling sensitivity: paired cold starts and one Registration, no SAS retries."""

from __future__ import annotations

import argparse
import csv
import fcntl
import json
import math
import platform
import random
import re
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import httpx

LOAD = Path(__file__).resolve().parent
ROOT = LOAD.parents[1]
for directory in (ROOT, LOAD):
    if str(directory) not in sys.path:
        sys.path.insert(0, str(directory))

from benchmarks.load import common as c  # noqa: E402
from benchmarks.load import provisioning_validation as pv  # noqa: E402
from benchmarks.load import unified_coldstart as cold  # noqa: E402
from analysis import statistics as stats  # noqa: E402
from benchmarks.load.lifecycle_decomp_bench import _registration_item  # noqa: E402

Row = dict[str, Any]
CAMPAIGN = "readiness_polling_sensitivity"
OWNER = "sas-readiness-polling"
PROFILES = ("cbrs_winnforum", "br_anatel_privativa")
WAITS = (10, 50)
BLOCKS, SEED, PORT = 20, 304242, 19717
BASE = f"https://127.0.0.1:{PORT}"
READY_TIMEOUT, POST_TIMEOUT = 90.0, 30.0
GATE = dict(max_tctl_c=65.0, max_load1=1.0, max_cpu_pct=10.0, timeout_sec=900.0)
ENV = {"SAS_TIMING": "1", "SAS_TLS_CLIENT_AUTH": "required", "DATABASE_URL": ""}
SCRIPTS = (
    "benchmarks/load/readiness_polling_sensitivity.py", "benchmarks/load/common.py",
    "benchmarks/load/unified_coldstart.py", "benchmarks/load/lifecycle_decomp_bench.py",
    "benchmarks/load/provisioning_validation.py", "analysis/statistics.py",
    "analysis/readiness_polling_sensitivity.py", "analysis/provisioning_uncertainty.py",
    "scripts/evaluate.sh", "scripts/lib/run_campaign.sh",
)
CERTS = ("ca.cert", "domain_proxy.cert", "server.cert", "server-ecc.cert")
MARKS = (
    "t0", "t_docker_return", "t_first_probe_start", "t_last_failed_probe_start",
    "t_last_failed_probe_end", "t_ready_success_start", "t_ready_success_end",
    "t_ready_wait_return", "t_admin_start", "t_admin_end", "t_sas_request_start",
    "t_sas_response_end", "t_sas_validated",
)
SPANS = {
    "cold_start_total_ms": ("t0", "t_ready_wait_return"),
    "ready_response_observed_ms": ("t0", "t_ready_success_end"),
    "docker_run_return_ms": ("t0", "t_docker_return"),
    "first_valid_sas_operation_ms": ("t0", "t_sas_response_end"),
    "ready_to_first_valid_sas_ms": ("t_ready_success_end", "t_sas_response_end"),
    "sas_request_latency_ms": ("t_sas_request_start", "t_sas_response_end"),
    "administrative_preparation_ms": ("t_admin_start", "t_admin_end"),
    "readiness_return_overhead_ms": ("t_ready_success_end", "t_ready_wait_return"),
    "successful_probe_duration_ms": ("t_ready_success_start", "t_ready_success_end"),
    "observation_window_ms": ("t_last_failed_probe_start", "t_ready_success_end"),
    "last_failure_end_to_ready_ms": ("t_last_failed_probe_end", "t_ready_success_end"),
    "response_validation_ms": ("t_sas_response_end", "t_sas_validated"),
    "container_started_to_ready_observed_ms": ("t_docker_return", "t_ready_wait_return"),
}
IDENTITY = ("run_id", "deployment_id", "profile_id", "block_id", "wait_ms", "position", "order")
PROBE_FIELDS = [*IDENTITY, "probe_index", "start", "end", "duration_ms", "ok", "error",
                "sleep_after_sec", "effective_probe_period_ms", "end_to_next_start_ms"]
RAW_FIELDS = [
    *IDENTITY, "timestamp_utc", "startup_utc", "finished_utc", "outcome", "stage", "error",
    "container_id", "observed_image_id", "configuration_verified", "volume", "admin_http",
    "sas_attempt", "http_status", "secondary_errors", *MARKS,
]
RUN_FIELDS = [
    *RAW_FIELDS, "retained", "response_code", "cbsd_id", "startup", *SPANS,
    "ready_poll_count", "failed_poll_count", "probe_time_sum_ms", "effective_probe_period_ms",
    "rsa_last_failed_probe_start_ms", "rsa_last_failed_probe_error", "rsa_ready_probe_ms",
    *cold.INTERNAL_ADDITIVE_FIELDS, "internal_total_ms", "diag_bind_to_ready_ms",
]


def schedule() -> list[Row]:
    rng = random.Random(SEED)
    orders = {}
    for profile in PROFILES:
        orders[profile] = [WAITS, WAITS[::-1]] * (BLOCKS // 2)
        rng.shuffle(orders[profile])
    profiles = list(PROFILES)
    rng.shuffle(profiles)
    slots = []
    for index in range(BLOCKS):
        for profile in profiles:
            block = f"{profile}-b{index + 1:02d}"
            pair = orders[profile][index]
            for pos, wait in enumerate(pair, 1):
                slots.append(dict(profile_id=profile, block_id=block, position=pos,
                                  order=f"{pair[0]}-{pair[1]}", wait_ms=wait,
                                  deployment_id=f"{block}-{wait}"))
    return slots


def profile_path(profile: str) -> Path:
    return cold.PROFILES / f"{profile}.json"


def design() -> Row:
    payloads = {}
    for profile in PROFILES:
        data = pv.read_json(profile_path(profile))
        if data["profile_id"] != profile:
            raise ValueError(f"profile file mismatch: {profile}")
        item = _registration_item(data, "fcc_poll", "op_poll", "sn_poll_001")
        payloads[profile] = {"registrationRequest": [item]}
    return {
        "experiment": CAMPAIGN, "seed": SEED, "schedule": schedule(), "warmup": 0,
        "profile_sha256": {p: c.sha256_file(profile_path(p)) for p in PROFILES},
        "scripts": {p: c.sha256_file(ROOT / p) for p in SCRIPTS},
        "transport": {"base": BASE, "tls": "1.2 mTLS", "ciphers": c.RSA_CIPHERS,
                      "ready_timeout_sec": READY_TIMEOUT, "probe_timeout_sec": 2.0,
                      "post_timeout_sec": POST_TIMEOUT, "docker_timeout_sec": 120,
                      "poll_interval_sec_after_failure": [w / 1000 for w in WAITS],
                      "policy": "GET /ready in own pool; sleep wait_ms after failure only. "
                                "Separate shared admin/Registration pool; reuse not assumed."},
        "persistence": "fresh anonymous /data volume, SQLite /data/sas_<run_id>.db",
        "environment": ENV, "thermal_gate": GATE, "registration": payloads,
        "admin": [["user_id", {"userId": "op_poll"}],
                  ["fcc_id", {"fccId": "fcc_poll", "fccMaxEirp": 47}]],
        "operation": "POST /v1.2/registration once after admin; HTTP 200, single SAS result, "
                     "integer responseCode 0 and matching fccId/serial cbsdId",
        "retry": "Explicit resume only, before successful Docker return and without probe evidence.",
        "clock": "Host perf_counter seconds; startup stages on independent container clock.",
        "resources": "One container at a time, Docker defaults; local image ID only, no pull.",
    }


def check_hashes(frozen: Row, plan: Row) -> None:
    profiles = {str(profile_path(p).relative_to(ROOT)): v for p, v in plan["profile_sha256"].items()}
    for name, digest in {**plan["scripts"], **profiles}.items():
        if frozen["script_sha256"].get(name) != digest:
            raise ValueError(f"script or profile differs from freeze: {name}")


def build_plan(out: Path, certs: Path, image: str) -> Row:
    protocol = out.parent / "meta/protocol_frozen.json"
    frozen = pv.read_json(protocol)
    plan = design()
    commit = c.git_snapshot(ROOT).get("commit")
    image_id = pv.inspect_image(image)
    if (not commit or frozen["host_commit"] != commit or frozen["image_id"] != image_id
            or frozen["image_tag"] != image or frozen["smoke"] != 0
            or Path(frozen["out_root"]).resolve() != out.parent
            or Path(frozen["certs_dir"]).resolve() != certs
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_id)):
        raise ValueError("campaign freeze differs from commit, image or protocol")
    check_hashes(frozen, plan)
    subprocess.run(["git", "diff", "--quiet", "HEAD", "--"], cwd=ROOT, check=True)
    return {
        **plan, "commit": commit, "image_id": image_id, "image_tag": image,
        "protocol_sha256": c.sha256_file(protocol), "node": platform.node(),
        "platform": platform.platform(), "python": platform.python_version(), "httpx": httpx.__version__,
        "cert_sha256": {name: c.sha256_file(certs / name) for name in CERTS},
    }


def registration_outcome(status: int, body: Any) -> str:
    if status != 200:
        return "http_failure"
    items = body.get("registrationResponse") if isinstance(body, dict) else None
    if not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict):
        return "invalid_response"
    response = items[0].get("response")
    if not isinstance(response, dict) or type(response.get("responseCode")) is not int:
        return "invalid_response"
    if response["responseCode"] != 0:
        return "sas_failure"
    return "success" if items[0].get("cbsdId") == "fcc_poll/sn_poll_001" else "invalid_response"


def invalid_constant(value: str) -> None:
    raise ValueError(f"invalid JSON constant: {value}")


def measure(a: Row, spec: c.DockerRunSpec, ctx: Any, plan: Row) -> None:
    """No disk writes, telemetry or extra GETs between startup and validation."""
    clock = time.perf_counter
    trace = a["trace"]
    interval = a["wait_ms"] / 1000
    ready_url = BASE + "/ready"
    admin = [(BASE + "/admin/injectdata/" + path, body) for path, body in plan["admin"]]
    url = BASE + "/v1.2/registration"
    payload = plan["registration"][a["profile_id"]]
    client = httpx.Client(verify=ctx, timeout=POST_TIMEOUT)
    try:
        a["stage"] = "docker"
        a["t0"] = clock()
        a["container_id"] = c.docker_run(spec)
        a["t_docker_return"] = clock()
        a["stage"] = "readiness"
        ok, _, error = c.wait_http_200(ready_url, ctx, READY_TIMEOUT, poll_interval_sec=interval,
                                       trace=trace, record_attempts=True)
        a["t_ready_wait_return"] = clock()
        if not ok:
            a.update(outcome="readiness_timeout", error=error)
            return
        a["t_admin_start"] = clock()
        try:
            for endpoint, body in admin:
                a["stage"] = endpoint.rsplit("/", 1)[1]
                response = client.post(endpoint, json=body)
                a["admin_http"].append(response.status_code)
                if response.status_code != 200:
                    a.update(outcome="administrative_failure", error=f"HTTP {response.status_code}")
                    return
        finally:
            a["t_admin_end"] = clock()
        a.update(stage="registration", sas_attempt=1)
        a["t_sas_request_start"] = clock()
        response = client.post(url, json=payload)
        a["t_sas_response_end"] = clock()
        a["http_status"] = response.status_code
        try:
            a["sas_body"] = response.json(parse_constant=invalid_constant)
        except ValueError:
            a["sas_body"] = None
        a["outcome"] = registration_outcome(response.status_code, a["sas_body"])
        a["t_sas_validated"] = clock()
    finally:
        try:
            client.close()
        except Exception as exc:
            a["secondary_errors"].append(f"client.close: {type(exc).__name__}")


def inspect_owned(a: Row) -> Row | None:
    name = f"sas-poll-{a['run_id']}"
    proc = subprocess.run(["docker", "container", "inspect", name], capture_output=True,
                          text=True, timeout=15)
    if proc.returncode:
        if "No such" in proc.stderr:
            return None
        raise RuntimeError("container inspection failed")
    info = json.loads(proc.stdout)[0]
    if ((info["Config"].get("Labels") or {}).get(OWNER) != a["run_id"]
            or info["Name"] != "/" + name or not info["Id"]
            or (a.get("container_id") and info["Id"] != a["container_id"])):
        raise ValueError("refusing to remove unowned container")
    return info


def cleanup(a: Row, *, capture: bool = False) -> None:
    info = inspect_owned(a)
    if info is None:
        if capture and a.get("container_id"):
            raise ValueError("measured container disappeared before inspection")
        return
    try:
        if capture:
            a["observed_image_id"] = info["Image"]
            env = dict(entry.split("=", 1) for entry in info["Config"]["Env"])
            mounts = {m["Destination"]: m for m in info["Mounts"]}
            data = mounts["/data"]
            profile = mounts["/config/band_profile.json"]
            a["volume"] = data.get("Name")
            a["configuration_verified"] = (
                data["Type"] == "volume" and bool(a["volume"])
                and profile["Source"] == str(profile_path(a["profile_id"]).resolve())
                and env.get("BAND_PROFILE") == a["profile_id"]
                and not profile["RW"] and env.get("BAND_PROFILE_FILE") == "/config/band_profile.json"
                and env.get("SAS_DATABASE_PATH") == f"/data/sas_{a['run_id']}.db"
                and all(env.get(key) == value for key, value in ENV.items())
            )
    finally:
        # By immutable ID only. -v removes the anonymous volume created by this run.
        subprocess.run(["docker", "container", "rm", "-f", "-v", info["Id"]],
                       check=True, capture_output=True, timeout=60)


def collect(a: Row, out: Path, plan: Row, certs: Path) -> None:
    rid = a["run_id"]
    gate_path = out / "thermal" / f"{rid}.json"
    try:
        a["stage"] = "preparation"
        ctx = c.build_mtls_context(certs)
        spec = c.DockerRunSpec(
            image=plan["image_id"], name=f"sas-poll-{rid}", host_port=PORT, certs_dir=certs,
            band_profile=a["profile_id"], band_profile_file=profile_path(a["profile_id"]),
            database_path=f"/data/sas_{rid}.db",
            extra_env=ENV, labels={OWNER: rid}, remove_existing=False, pull_never=True,
        )
        gate = c.wait_thermal_gate(**GATE, out_path=gate_path, label=rid)
        a["thermal_sha256"] = c.sha256_file(gate_path)
        if not gate["passed"]:
            a.update(outcome="preparation_failure", error="thermal gate timeout")
            return
        a["startup_utc"] = c.utc_now_iso()
        measure(a, spec, ctx, plan)
    except (Exception, KeyboardInterrupt) as exc:
        if isinstance(exc, KeyboardInterrupt):
            a["interrupted"] = True
        if a.get("outcome"):
            a["secondary_errors"].append(type(exc).__name__)
        else:
            failure = {"preparation": "preparation_failure", "docker": "infrastructure_failure"}
            a["outcome"] = ("transport_failure" if isinstance(exc, httpx.TransportError)
                            else failure.get(a["stage"], "harness_failure"))
            a["error"] = f"{type(exc).__name__}: {exc}"[:300]
    finally:
        if "t0" in a:
            try:
                cleanup(a, capture=True)
            except (Exception, KeyboardInterrupt) as exc:
                a["secondary_errors"].append(f"cleanup: {type(exc).__name__}: {exc}"[:300])
        a["finished_utc"] = c.utc_now_iso()


def retained(a: Row) -> bool:
    """No retries once Docker returned, any probe ran, or a scientific outcome exists."""
    return (a["outcome"] not in ("preparation_failure", "infrastructure_failure", "harness_failure")
            or "container_id" in a or "t_docker_return" in a or bool(a["trace"].get("attempts"))
            or "t_ready_wait_return" in a or "sas_attempt" in a)


def derive(a: Row) -> tuple[Row, list[Row]]:
    """Rebuild both CSVs from the original trace, never from rounded wall segments."""
    # Calculated fields cannot be supplied by attempts (especially on a timeout).
    row: Row = dict.fromkeys(RUN_FIELDS)
    row.update({key: a.get(key) for key in RAW_FIELDS})
    row["retained"] = retained(a)
    trace = a["trace"]
    tries = trace.get("attempts", [])
    probes, periods = [], []
    for i, probe in enumerate(tries):
        start, end = probe["start"], probe["end"]
        sleep = 0.0 if probe["ok"] else a["wait_ms"] / 1000
        if (type(probe["ok"]) is not bool or probe["sleep_after_sec"] != sleep
                or (probe["ok"] and probe["error"] is not None)
                or (not probe["ok"] and not isinstance(probe["error"], str))
                or not math.isfinite(start) or not math.isfinite(end) or start > end
                or start < (tries[i - 1]["end"] if i else a["t_docker_return"])
                or (probe["ok"] and i != len(tries) - 1)):
            raise ValueError(f"{a['run_id']}: invalid probe {i + 1}")
        following = tries[i + 1]["start"] if i + 1 < len(tries) else None
        period = (following - start) * 1000 if following is not None else None
        if period is not None:
            periods.append(period)
        probes.append({
            **probe, **{key: a[key] for key in IDENTITY}, "probe_index": i + 1,
            "duration_ms": (end - start) * 1000, "effective_probe_period_ms": period,
            "end_to_next_start_ms": (following - end) * 1000 if following is not None else None,
        })
    success = tries[-1] if tries and tries[-1]["ok"] else {}
    failed = [p for p in tries if not p["ok"]]
    last = failed[-1] if failed else {}
    if (trace.get("success_start") != success.get("start") or trace.get("success_end") != success.get("end")
            or trace.get("last_failed_start") != last.get("start")
            or trace.get("last_failed_error") != last.get("error")
            or (tries and trace.get("poll_interval_sec") != a["wait_ms"] / 1000)
            or (tries and "t_ready_wait_return" in a and tries[-1]["end"] > a["t_ready_wait_return"])):
        raise ValueError(f"{a['run_id']}: inconsistent polling trace")
    if tries or "t_ready_wait_return" in a:
        row.update(ready_poll_count=len(tries), failed_poll_count=len(failed),
                   t_first_probe_start=tries[0]["start"] if tries else None,
                   t_last_failed_probe_start=last.get("start"), t_last_failed_probe_end=last.get("end"),
                   t_ready_success_start=success.get("start"), t_ready_success_end=success.get("end"),
                   probe_time_sum_ms=math.fsum(p["duration_ms"] for p in probes),
                   effective_probe_period_ms=stats.median(periods))
        row.update(cold._ready_window(trace, a["t0"]))
    if success and isinstance(trace.get("body"), dict):
        startup = trace["body"].get("startup")
        row["startup"] = startup
        if isinstance(startup, dict):
            try:
                stages = cold._extract_stages(startup)
                row.update({k: v if v != "" and math.isfinite(v) else None for k, v in stages.items()})
            except (ValueError, TypeError, AttributeError):
                pass  # A malformed optional stage must not erase the HTTP observation.
    times = [row[k] for k in MARKS if row[k] is not None]
    if not all(math.isfinite(t) for t in times) or times != sorted(times):
        raise ValueError(f"{a['run_id']}: non-monotonic host timestamps")
    if "t_sas_validated" in a:
        body = a["sas_body"]
        expected = registration_outcome(a["http_status"], body)
        if expected != a["outcome"]:
            raise ValueError("Registration outcome differs from response")
        if expected in ("success", "sas_failure"):
            item = body["registrationResponse"][0]
            row.update(response_code=item["response"]["responseCode"], cbsd_id=item.get("cbsdId"))
    for metric, (left, right) in SPANS.items():
        if metric == "administrative_preparation_ms" and a["admin_http"] != [200, 200]:
            continue  # Keep the partial marks, not a completed preparation duration.
        if metric in ("first_valid_sas_operation_ms", "ready_to_first_valid_sas_ms") and a["outcome"] != "success":
            continue
        if metric in ("cold_start_total_ms", "container_started_to_ready_observed_ms") and not success:
            continue
        if row[left] is not None and row[right] is not None:
            row[metric] = (row[right] - row[left]) * 1000
    return row, probes


def validate_attempt(a: Row, plan: Row, slot: Row) -> None:
    rid = a["run_id"]
    if (not re.fullmatch("[0-9a-f]{12}", rid) or a["plan_sha256"] != plan["plan_sha256"]
            or any(a.get(k) != v for k, v in slot.items())):
        raise ValueError(f"{rid}: attempt differs from frozen schedule")
    if a.get("observed_image_id") not in (None, plan["image_id"]):
        raise ValueError(f"{rid}: observed image differs from frozen image")
    if a.get("configuration_verified") is False:
        raise ValueError(f"{rid}: container configuration mismatch")
    outcome = a["outcome"]
    registration = {"http_failure", "invalid_response", "sas_failure", "success"}
    if outcome not in registration | {"administrative_failure", "transport_failure", "readiness_timeout",
                                      "infrastructure_failure", "preparation_failure", "harness_failure"}:
        raise ValueError(f"{rid}: unknown outcome")
    ready = a["trace"].get("success_end") is not None
    required = (
        "t0", "t_docker_return", "t_ready_wait_return", "t_admin_start", "t_admin_end",
        "t_sas_request_start", "t_sas_response_end", "t_sas_validated",
    )
    present = [k for k in required if k in a]
    if (present != list(required[:len(present)]) or any(a[k] is None for k in present)
            or ("t_docker_return" in a and not a.get("container_id"))
            or (ready and "t_docker_return" not in a)
            or (outcome == "readiness_timeout" and (ready or "t_ready_wait_return" not in a))
            or ("t_admin_start" in a and not ready)
            or (outcome in registration and "t_sas_validated" not in a)):
        raise ValueError(f"{rid}: inconsistent outcome and milestones")
    if "t_sas_request_start" in a and (
        a.get("sas_attempt") != 1 or a["admin_http"] != [200, 200]
        or "t_admin_start" not in a or "t_admin_end" not in a
    ):
        raise ValueError(f"{rid}: Registration without successful preparation")
    if outcome == "administrative_failure" and (
        "t_admin_start" not in a or not a["admin_http"] or a["admin_http"][-1] == 200
    ):
        raise ValueError(f"{rid}: missing evidence of administrative failure")


def attempt_path(out: Path, index: int, rid: str) -> Path:
    return out / "attempts" / f"{index:04d}_{rid}.json"


def consolidate(out: Path, plan: Row, attempts: list[Row]) -> tuple[Row, list[Row], list[Row]]:
    """Validate chronological allocation. Only a recoverable attempt leaves its slot open."""
    runs, probes, hashes = [], [], {}
    ids, volumes, containers = set(), set(), set()
    index = 0
    for number, a in enumerate(attempts, 1):
        rid = a["run_id"]
        if rid in ids or index >= len(plan["schedule"]):
            raise ValueError(f"duplicate or excess attempt: {rid}")
        ids.add(rid)
        validate_attempt(a, plan, plan["schedule"][index])
        path = attempt_path(out, number, rid)
        hashes[str(path.relative_to(out))] = c.sha256_file(path)
        for field, used in (("container_id", containers), ("volume", volumes)):
            if a.get(field):
                if a[field] in used:
                    raise ValueError(f"{rid}: reused {field}")
                used.add(a[field])
        if "thermal_sha256" in a:
            gate_path = out / "thermal" / f"{rid}.json"
            gate = pv.read_json(gate_path)
            if (a["thermal_sha256"] != c.sha256_file(gate_path) or gate["label"] != rid
                    or ("t0" in a and gate["passed"] is not True)):
                raise ValueError(f"{rid}: inconsistent thermal evidence")
        elif "t0" in a:
            raise ValueError(f"{rid}: missing thermal gate")
        run, trace = derive(a)
        runs.append(run)
        probes.extend(trace)
        index += int(run["retained"])
    manifest = {
        "experiment": CAMPAIGN, "plan_sha256": plan["plan_sha256"], "commit": plan["commit"],
        "image_id": plan["image_id"], "attempt_sha256": hashes, "retained": index,
        "collection_complete": index == len(plan["schedule"]),
        "unverified_runs": [a["run_id"] for a in attempts if retained(a) and not verified(a, plan)],
    }
    return manifest, runs, probes


def verified(a: Row, plan: Row) -> bool:
    return (a.get("observed_image_id") == plan["image_id"] and a.get("configuration_verified") is True
            and bool(a.get("volume") and a.get("container_id")))


def persist(out: Path, plan: Row, attempts: list[Row]) -> Row:
    manifest, runs, probes = consolidate(out, plan, attempts)
    pv.write_csv(out / "runs.csv", runs, RUN_FIELDS)
    pv.write_csv(out / "probes.csv", probes, PROBE_FIELDS)
    pv.save_json(out / "manifest.json", manifest)
    return manifest


def verify(out: Path, *, complete: bool = False) -> tuple[Row, Row, list[Row], list[Row]]:
    """Read-only, including for offline analysis. Never repair or silently regenerate CSVs."""
    if any((out / name).is_symlink() for name in ("attempts", "thermal", "plan.json", "manifest.json",
                                                  "runs.csv", "probes.csv")):
        raise ValueError("symbolic links are not campaign evidence")
    plan = pv.read_json(out / "plan.json")
    body = {k: v for k, v in plan.items() if k not in ("created_utc", "plan_sha256")}
    if pv.digest(body) != plan["plan_sha256"] or any(plan[k] != v for k, v in design().items()):
        raise ValueError("incompatible frozen plan, scripts or profiles")
    protocol = out.parent / "meta/protocol_frozen.json"
    if c.sha256_file(protocol) != plan["protocol_sha256"]:
        raise ValueError("campaign protocol changed")
    frozen = pv.read_json(protocol)
    check_hashes(frozen, plan)
    if (frozen["image_id"] != plan["image_id"] or frozen["host_commit"] != plan["commit"]
            or frozen["image_tag"] != plan["image_tag"]):
        raise ValueError("plan differs from campaign freeze")
    attempts = pv.load_attempts(out)
    manifest, runs, probes = consolidate(out, plan, attempts)
    if manifest != pv.read_json(out / "manifest.json"):
        raise ValueError("manifest differs from original attempts")
    for name, fields, rows in (("runs.csv", RUN_FIELDS, runs), ("probes.csv", PROBE_FIELDS, probes)):
        with (out / name).open(encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh, strict=True)
            if reader.fieldnames != fields or list(reader) != [
                {k: pv.csv_value(row.get(k)) for k in fields} for row in rows
            ]:
                raise ValueError(f"{name} differs from original attempts")
    if complete and not manifest["collection_complete"]:
        raise ValueError("incomplete collection")
    return plan, manifest, attempts, runs


def execute(args: argparse.Namespace) -> int:
    out = args.out_dir.resolve()
    certs = args.certs_dir.resolve()
    if args.out_dir.is_symlink() or out.is_relative_to((ROOT / "evidence/experiments").resolve()):
        raise ValueError("refusing symbolic link or published evidence")
    previous = args.resume or args.verify_complete
    if previous != out.exists():
        raise ValueError("use a fresh directory or explicitly resume an existing frozen campaign")
    body = build_plan(out, certs, args.image)
    if not previous:
        out.mkdir(parents=True, exist_ok=False)
    with (out / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if previous:
            plan, manifest, attempts, _ = verify(out, complete=args.verify_complete)
            if pv.digest(body) != plan["plan_sha256"]:
                raise ValueError("resume environment differs from frozen campaign")
            if args.verify_complete:
                return 0
            if attempts and attempts[-1]["secondary_errors"]:
                cleanup(attempts[-1])
        else:
            plan = pv.freeze(out, body)
            attempts = []
            manifest = persist(out, plan, attempts)
        if args.prepare_only:
            return 0
        for slot in plan["schedule"][manifest["retained"]:]:
            if build_plan(out, certs, args.image) != body:
                raise ValueError("environment changed during collection")
            rid = c.new_run_id()
            a = dict(slot, run_id=rid, plan_sha256=plan["plan_sha256"], timestamp_utc=c.utc_now_iso(),
                     trace={}, admin_http=[], secondary_errors=[])
            path = attempt_path(out, len(attempts) + 1, rid)
            if path.exists() or any(old["run_id"] == rid for old in attempts):
                raise ValueError("attempt identifier collision")
            # An uncatchable interruption leaves an unresolved intent, never a silent rerun.
            pv.save_json(path, {**a, "outcome": "unresolved"})
            collect(a, out, plan, certs)
            pv.save_json(path, a)
            attempts.append(a)
            manifest = persist(out, plan, attempts)
            if a.get("interrupted") or not retained(a) or a["secondary_errors"]:
                print(f"Stopped after {rid}: {a['outcome']} {a['secondary_errors']}", file=sys.stderr)
                return 130 if a.get("interrupted") else 2
        verify(out, complete=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--certs-dir", type=Path, required=True)
    parser.add_argument("--image", required=True)
    mode = parser.add_mutually_exclusive_group()
    for flag in ("--resume", "--prepare-only", "--verify-complete"):
        mode.add_argument(flag, action="store_true")
    args = parser.parse_args(argv)
    previous = signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        return execute(args)
    except (OSError, ValueError, TypeError, KeyError, csv.Error, subprocess.SubprocessError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    finally:
        signal.signal(signal.SIGTERM, previous)


if __name__ == "__main__":
    raise SystemExit(main())
